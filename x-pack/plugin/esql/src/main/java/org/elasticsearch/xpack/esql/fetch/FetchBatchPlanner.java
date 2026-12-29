/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.fetch;

import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.DocBlock;
import org.elasticsearch.compute.data.DocOrigin;
import org.elasticsearch.compute.data.DocOrigins;
import org.elasticsearch.compute.data.DocVector;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.search.internal.ShardSearchContextId;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Groups the documents of a cut into one fetch request per node, and remembers which response row each row of the cut
 * reads.
 * <p>
 * A node gets the documents of each of its shards sorted by segment and doc, the order it loads them fastest and
 * returns their rows in. A document that several rows reference is asked for once. The nodes answer with their rows in
 * request order, so the rows of the cut find their values by position, without a position column on the wire.
 * <p>
 * Each reader context appears in one request only, so every request asks its node to free its contexts once it answered.
 * The readers of a query's snapshot are the exception: the snapshot keeps them open until the query ends, and frees them
 * then.
 */
final class FetchBatchPlanner {
    private FetchBatchPlanner() {}

    /**
     * The documents of one node.
     *
     * @param shards the documents of each shard, in the order the shards first appeared in the cut
     */
    record NodeBatch(String clusterAlias, String nodeId, List<FetchRequest.ShardDocs> shards) {
        int docCount() {
            int docs = 0;
            for (FetchRequest.ShardDocs shard : shards) {
                docs += shard.docCount();
            }
            return docs;
        }
    }

    /**
     * The requests for the rows of a cut.
     *
     * @param nodes        the documents of each node, in the order the nodes first appeared in the cut
     * @param responseRows for each row of the cut, the row that holds its values when the responses of {@code nodes}
     *                     are read one after the other
     * @param deduplicated whether several rows read the same response row
     */
    record Batch(List<NodeBatch> nodes, int[] responseRows, boolean deduplicated) {
        /**
         * {@link #responseRows} once the responses of the nodes of {@code clusters} are left out: {@code -1} for a row that reads
         * one of them, and the row in the remaining responses for any other.
         */
        int[] responseRowsWithout(Set<String> clusters) {
            // the response rows of each node are consecutive, so one shift moves all of them
            int[] firstRows = new int[nodes.size()];
            int[] shifts = new int[nodes.size()];
            int firstRow = 0;
            int leftOut = 0;
            for (int n = 0; n < nodes.size(); n++) {
                NodeBatch node = nodes.get(n);
                assert node.docCount() > 0 : "a node without documents starts at the response row of the next one";
                firstRows[n] = firstRow;
                shifts[n] = leftOut;
                if (clusters.contains(node.clusterAlias())) {
                    shifts[n] = LEFT_OUT;
                    leftOut += node.docCount();
                }
                firstRow += node.docCount();
            }
            int[] remaining = new int[responseRows.length];
            for (int r = 0; r < remaining.length; r++) {
                int found = Arrays.binarySearch(firstRows, responseRows[r]);
                int node = found >= 0 ? found : -found - 2;
                remaining[r] = shifts[node] == LEFT_OUT ? -1 : responseRows[r] - shifts[node];
            }
            return remaining;
        }

        private static final int LEFT_OUT = -1;
    }

    /**
     * @param pages          the rows of the cut
     * @param docChannel     the channel of the documents, which left the nodes that read them
     * @param freeAfterFetch whether each request asks its node to free its contexts once it answered. Not for the readers
     *                       of a query's snapshot.
     */
    static Batch plan(List<Page> pages, int docChannel, boolean freeAfterFetch) {
        int rows = 0;
        for (Page page : pages) {
            rows += page.getPositionCount();
        }
        Map<FetchNode, NodeAccumulator> nodes = new LinkedHashMap<>();
        ShardAccumulator[] shardOfRow = new ShardAccumulator[rows];
        long[] docOfRow = new long[rows];
        int row = 0;
        for (Page page : pages) {
            Block block = page.getBlock(docChannel);
            DocOrigins origins = block instanceof DocBlock docBlock ? docBlock.asVector().origins() : null;
            if (origins == null) {
                throw new IllegalArgumentException(
                    "expected documents that left their node in channel [" + docChannel + "] but got " + block
                );
            }
            DocVector documents = ((DocBlock) block).asVector();
            IntVector originOrdinals = documents.shards();
            IntVector segments = documents.segments();
            IntVector docs = documents.docs();
            // each page has its own origins, usually a handful for many rows, so the shard is looked up once per origin
            ShardAccumulator[] shardOfOrigin = new ShardAccumulator[origins.size()];
            for (int p = 0; p < page.getPositionCount(); p++) {
                int ordinal = originOrdinals.getInt(p);
                ShardAccumulator shard = shardOfOrigin[ordinal];
                if (shard == null) {
                    DocOrigin origin = origins.get(ordinal);
                    NodeAccumulator node = nodes.computeIfAbsent(
                        new FetchNode(origin.clusterAlias(), origin.nodeId()),
                        NodeAccumulator::new
                    );
                    shard = node.shards.computeIfAbsent(origin.contextId(), id -> new ShardAccumulator(origin));
                    shardOfOrigin[ordinal] = shard;
                }
                shard.rows++;
                shardOfRow[row] = shard;
                docOfRow[row] = segmentAndDoc(segments.getInt(p), docs.getInt(p));
                row++;
            }
        }
        for (int r = 0; r < rows; r++) {
            shardOfRow[r].add(docOfRow[r]);
        }

        List<NodeBatch> batches = new ArrayList<>(nodes.size());
        boolean deduplicated = false;
        int responseRow = 0;
        for (NodeAccumulator node : nodes.values()) {
            List<FetchRequest.ShardDocs> shards = new ArrayList<>(node.shards.size());
            for (ShardAccumulator shard : node.shards.values()) {
                shards.add(shard.sort(responseRow, freeAfterFetch));
                responseRow += shard.distinctDocs;
                deduplicated |= shard.distinctDocs < shard.rows;
            }
            batches.add(new NodeBatch(node.key.clusterAlias(), node.key.nodeId(), shards));
        }
        int[] responseRows = new int[rows];
        for (int r = 0; r < rows; r++) {
            responseRows[r] = shardOfRow[r].responseRowOf(docOfRow[r]);
        }
        return new Batch(batches, responseRows, deduplicated);
    }

    /**
     * Segments and docs are never negative, so the packed values sort by segment and then by doc.
     */
    private static long segmentAndDoc(int segment, int doc) {
        return ((long) segment << 32) | (doc & 0xFFFFFFFFL);
    }

    private static final class NodeAccumulator {
        private final FetchNode key;
        /** By context id, which names exactly one shard on one searcher. */
        private final Map<ShardSearchContextId, ShardAccumulator> shards = new LinkedHashMap<>();

        NodeAccumulator(FetchNode key) {
            this.key = key;
        }
    }

    private static final class ShardAccumulator {
        private final DocOrigin origin;
        private int rows;
        /** The packed document of each row, then sorted, with the distinct documents first. */
        private long[] docs;
        private int added;
        private int distinctDocs;
        private int firstResponseRow;

        ShardAccumulator(DocOrigin origin) {
            this.origin = origin;
        }

        void add(long segmentAndDoc) {
            if (docs == null) {
                docs = new long[rows];
            }
            docs[added++] = segmentAndDoc;
        }

        /**
         * Sorts the documents by segment and doc, the order the node returns their rows in, and drops the duplicates.
         *
         * @param firstResponseRow the response row of the first document of this shard
         * @param freeAfterFetch   whether the node frees the context once it answered
         */
        FetchRequest.ShardDocs sort(int firstResponseRow, boolean freeAfterFetch) {
            this.firstResponseRow = firstResponseRow;
            Arrays.sort(docs);
            distinctDocs = 0;
            for (int i = 0; i < docs.length; i++) {
                if (i == 0 || docs[i] != docs[distinctDocs - 1]) {
                    docs[distinctDocs++] = docs[i];
                }
            }
            int[] segments = new int[distinctDocs];
            int[] docIds = new int[distinctDocs];
            for (int i = 0; i < distinctDocs; i++) {
                segments[i] = (int) (docs[i] >>> 32);
                docIds[i] = (int) docs[i];
            }
            return new FetchRequest.ShardDocs(origin.shardId(), origin.contextId(), freeAfterFetch, segments, docIds);
        }

        int responseRowOf(long segmentAndDoc) {
            return firstResponseRow + Arrays.binarySearch(docs, 0, distinctDocs, segmentAndDoc);
        }
    }
}
