/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.vectors.diskbbq;

import org.apache.lucene.codecs.KnnVectorsFormat;
import org.apache.lucene.codecs.KnnVectorsReader;
import org.apache.lucene.codecs.perfield.PerFieldKnnVectorsFormat;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.KnnByteVectorField;
import org.apache.lucene.document.KnnFloatVectorField;
import org.apache.lucene.index.CodecReader;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.KnnVectorValues;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.VectorEncoding;
import org.apache.lucene.index.VectorSimilarityFunction;
import org.apache.lucene.search.AcceptDocs;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.util.TestUtil;
import org.elasticsearch.index.codec.vectors.diskbbq.IVFVectorsReader.PostingListBounds;
import org.elasticsearch.index.codec.vectors.diskbbq.IVFVectorsReader.PostingVisitor;
import org.elasticsearch.index.codec.vectors.diskbbq.es94.ES940DiskBBQVectorsFormat;
import org.elasticsearch.index.codec.vectors.diskbbq.es95.ES950DiskBBQVectorsFormat;
import org.elasticsearch.index.codec.vectors.diskbbq.next.ESNextDiskASHVectorsFormat;
import org.elasticsearch.index.codec.vectors.diskbbq.next.ESNextDiskBBQVectorsFormat;
import org.elasticsearch.search.vectors.QueryTransformCache;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;

import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;

public class IVFVectorsReaderBudgetTests extends ESTestCase {

    private static final String FIELD = "vector";

    public void testDefaultBudgetOfAMillionVectorSegment() {
        // k=10 with the default num_candidates of 15 scans about 1% of the vectors
        assertEquals(0.00976f, IVFVectorsReader.segmentVisitRatio(15, 10, 1_000_000), 1e-5f);
        // twice the ratio in posting list entries: SOAR puts a vector in up to two posting lists
        assertEquals(1_000_000, IVFVectorsReader.visitBudget(0.5f, 1_000_000));
    }

    /**
     * Lists are listed until the fewest entries they hold reach the budget: their length, less the overhead, over the most bytes
     * an entry takes.
     */
    public void testListsAreListedUntilTheFewestEntriesTheyHoldReachTheBudget() throws IOException {
        PostingListBounds bounds = new PostingListBounds(30, 10); // at least (100 - 10) / 30 = 3 entries a list of 100 bytes
        assertEquals(1, IVFVectorsReader.postingOrder(centroidOrder(listsOf(6, 100)), 1, bounds).length);
        assertEquals(1, IVFVectorsReader.postingOrder(centroidOrder(listsOf(6, 100)), 3, bounds).length);
        assertEquals(2, IVFVectorsReader.postingOrder(centroidOrder(listsOf(6, 100)), 4, bounds).length);
        assertEquals(4, IVFVectorsReader.postingOrder(centroidOrder(listsOf(6, 100)), 10, bounds).length); // 9 entries in three
        assertEquals(6, IVFVectorsReader.postingOrder(centroidOrder(listsOf(6, 100)), 1_000, bounds).length); // as many as there are
        assertEquals(6, IVFVectorsReader.postingOrder(centroidOrder(listsOf(6, 10)), 1, bounds).length); // no entry is sure in any
    }

    /**
     * A filtered search goes on past its budget until it scored twice the filter's share of the budget, at most half the budget
     * and at least k docs. Its parts take lists past the budget too: the entries it is expected to visit, if the filter's matches
     * are spread evenly, and at least the budget.
     */
    public void testAFilteredSearchListsTheEntriesItIsExpectedToVisit() {
        assertEquals(1_000, IVFVectorsReader.filteredContinuationBudget(1_000, 0f, 10)); // nothing passes the filter
        assertEquals(2_000, IVFVectorsReader.filteredContinuationBudget(1_000, 0.1f, 10)); // 200 docs scored at 10%: 2,000 entries
        assertEquals(2_000, IVFVectorsReader.filteredContinuationBudget(1_000, 0.25f, 10)); // half the budget: 500 docs, 2,000 entries
        assertEquals(1_250, IVFVectorsReader.filteredContinuationBudget(1_000, 0.4f, 10)); // half the budget at 40%: 1,250 entries
        assertEquals(1_000, IVFVectorsReader.filteredContinuationBudget(1_000, 1f, 10)); // within the budget: at least the budget
        assertEquals(20_000, IVFVectorsReader.filteredContinuationBudget(10_000, 0.001f, 10)); // 20 docs at 0.1%: 20,000 entries
        assertEquals(100_000, IVFVectorsReader.filteredContinuationBudget(1_000, 0.001f, 100)); // k docs at 0.1%: 100,000 entries
    }

    /**
     * A scan's plan goes by what its format says of the fewest entries a posting list holds, by its length: that holds for every
     * list of a segment, whatever its format, quantization, similarity, doc ids and whether it was flushed or merged.
     */
    public void testPostingListBoundsHoldForEveryList() throws IOException {
        int dims = randomIntBetween(8, 300);
        VectorSimilarityFunction similarity = randomFrom(
            VectorSimilarityFunction.EUCLIDEAN,
            VectorSimilarityFunction.MAXIMUM_INNER_PRODUCT
        );
        int vectors = randomIntBetween(1_000, 3_000);
        int docsPerVector = randomFrom(1, 1, 3, 50); // gaps between the doc ids of a list
        boolean byteVectors = randomBoolean();
        KnnVectorsFormat format = byteVectors
            ? new ESNextDiskBBQVectorsFormat(randomFrom(QuantEncoding.values()), randomIntBetween(64, 128), randomIntBetween(2, 8), null)
            : randomFormat();
        // one flushed segment, unless it is merged
        IndexWriterConfig config = new IndexWriterConfig().setCodec(TestUtil.alwaysKnnVectorsFormat(format)).setRAMBufferSizeMB(256);
        // segment,
        // unless
        // it
        // is
        // merged
        int checked = 0;
        try (Directory dir = newDirectory(); IndexWriter writer = new IndexWriter(dir, config)) {
            boolean merge = randomBoolean();
            for (int i = 0; i < vectors * docsPerVector; i++) {
                Document doc = new Document();
                if (i % docsPerVector == 0) {
                    doc.add(
                        byteVectors
                            ? new KnnByteVectorField(FIELD, randomBytes(dims), similarity)
                            : new KnnFloatVectorField(FIELD, randomVector(dims), similarity)
                    );
                }
                writer.addDocument(doc);
                if (merge && i % (vectors * docsPerVector / 3) == 0) {
                    writer.flush();
                }
            }
            if (merge) {
                writer.forceMerge(1);
            }
            try (DirectoryReader reader = DirectoryReader.open(writer)) {
                for (LeafReaderContext context : reader.leaves()) {
                    checked += checkEveryList(context.reader(), dims);
                }
            }
        }
        assertThat(checked, greaterThan(1));
    }

    /** Checks the bounds of each posting list of the leaf, and returns how many lists there are. */
    private static int checkEveryList(LeafReader leaf, int dims) throws IOException {
        KnnVectorsReader vectorsReader = ((CodecReader) leaf).getVectorReader();
        if (vectorsReader instanceof PerFieldKnnVectorsFormat.FieldsReader perField) {
            vectorsReader = perField.getFieldReader(FIELD);
        }
        IVFVectorsReader<?> reader = (IVFVectorsReader<?>) vectorsReader;
        if (reader.hasIvfStructure(FIELD) == false) {
            return 0; // its vectors are searched flat
        }
        return checkEveryList(reader, leaf.getFieldInfos().fieldInfo(FIELD), leaf.maxDoc(), dims);
    }

    private static <E extends IVFVectorsReader.FieldEntry> int checkEveryList(
        IVFVectorsReader<E> reader,
        FieldInfo fieldInfo,
        int maxDoc,
        int dims
    ) throws IOException {
        E entry = reader.fields.get(fieldInfo.number);
        PostingListBounds bounds = reader.postingListBounds(fieldInfo, entry);
        boolean isByte = fieldInfo.getVectorEncoding() == VectorEncoding.BYTE;
        KnnVectorValues values = isByte ? reader.getByteVectorValues(FIELD) : reader.getFloatVectorValues(FIELD);
        IVFVectorsReader.QueryTarget target = isByte
            ? new IVFVectorsReader.QueryTarget.ByteQuery(randomBytes(dims), QueryTransformCache.NONE)
            : new IVFVectorsReader.QueryTarget.FloatQuery(randomVector(dims), QueryTransformCache.NONE);
        CentroidIterator lists = reader.getCentroidIterator(
            fieldInfo,
            entry.numCentroids,
            entry.centroidSlice(reader.ivfCentroids),
            target,
            AcceptDocs.fromLiveDocs(null, maxDoc),
            values.size(),
            values,
            1f // every list
        );
        PostingVisitor visitor = reader.getPostingVisitor(
            fieldInfo,
            values,
            entry.postingListSlice(reader.ivfClusters),
            target,
            null,
            entry.centroidSlice(reader.ivfCentroids),
            null
        );
        int listed = 0;
        while (lists.hasNext()) {
            PostingMetadata list = lists.nextPosting();
            long entries = visitor.resetPostingsScorer(list);
            assertThat("list of [" + list.length() + "] bytes", entries, greaterThanOrEqualTo(bounds.fewestEntries(list.length())));
            listed++;
        }
        assertEquals(entry.numCentroids, listed);
        return listed;
    }

    private static KnnVectorsFormat randomFormat() {
        int vectorsPerCluster = randomIntBetween(64, 128);
        return switch (randomIntBetween(0, 4)) {
            case 0 -> new ES920DiskBBQVectorsFormat(vectorsPerCluster, randomIntBetween(2, 8));
            case 1 -> new ES940DiskBBQVectorsFormat(
                randomFrom(
                    ES940DiskBBQVectorsFormat.QuantEncoding.ONE_BIT_4BIT_QUERY,
                    ES940DiskBBQVectorsFormat.QuantEncoding.TWO_BIT_4BIT_QUERY_PACKED,
                    ES940DiskBBQVectorsFormat.QuantEncoding.FOUR_BIT_SYMMETRIC_PACKED,
                    ES940DiskBBQVectorsFormat.QuantEncoding.SEVEN_BIT_SYMMETRIC
                ),
                vectorsPerCluster,
                randomIntBetween(2, 8)
            );
            case 2 -> new ES950DiskBBQVectorsFormat(randomFrom(QuantEncoding.values()), vectorsPerCluster, randomIntBetween(2, 8));
            case 3 -> new ESNextDiskBBQVectorsFormat(randomFrom(QuantEncoding.values()), vectorsPerCluster, randomIntBetween(2, 8), null);
            case 4 -> new ESNextDiskASHVectorsFormat(vectorsPerCluster, randomIntBetween(2, 8), null);
            default -> throw new AssertionError();
        };
    }

    private static PostingMetadata[] listsOf(int lists, long length) {
        PostingMetadata[] order = new PostingMetadata[lists];
        for (int i = 0; i < lists; i++) {
            order[i] = new PostingMetadata(i * length, length, PostingMetadata.NO_ORDINAL, 0f);
        }
        return order;
    }

    private static CentroidIterator centroidOrder(PostingMetadata[] lists) {
        return new CentroidIterator() {
            private int next;

            @Override
            public boolean hasNext() {
                return next < lists.length;
            }

            @Override
            public PostingMetadata nextPosting() {
                return lists[next++];
            }
        };
    }

    private static float[] randomVector(int dims) {
        float[] vector = new float[dims];
        for (int i = 0; i < dims; i++) {
            vector[i] = randomFloat();
        }
        return vector;
    }

    private static byte[] randomBytes(int dims) {
        byte[] vector = new byte[dims];
        random().nextBytes(vector);
        return vector;
    }
}
