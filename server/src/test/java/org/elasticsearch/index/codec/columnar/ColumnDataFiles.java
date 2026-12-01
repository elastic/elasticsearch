/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.columnar;

import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.SegmentInfo;
import org.apache.lucene.index.SegmentReader;
import org.apache.lucene.store.Directory;
import org.elasticsearch.cluster.routing.SplitShardCountSummary;
import org.elasticsearch.common.lucene.Lucene;
import org.elasticsearch.index.engine.Engine;
import org.elasticsearch.index.shard.IndexShard;

import java.io.IOException;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

final class ColumnDataFiles {

    private static final String DATA_EXTENSION = ".cnd";

    private ColumnDataFiles() {}

    static Map<String, Long> bySegment(IndexShard shard) throws IOException {
        final Map<String, Long> bytes = new LinkedHashMap<>();
        try (Engine.Searcher searcher = shard.acquireExternalSearcher("test", SplitShardCountSummary.IRRELEVANT)) {
            for (LeafReaderContext leaf : searcher.getDirectoryReader().leaves()) {
                final SegmentReader segment = Lucene.segmentReader(leaf.reader());
                final SegmentInfo info = segment.getSegmentInfo().info;
                // NOTE: a flush may write a segment as a compound file, which then holds the column data files inside it
                if (info.getUseCompoundFile()) {
                    try (Directory compound = info.getCodec().compoundFormat().getCompoundReader(shard.store().directory(), info)) {
                        bytes.put(segment.getSegmentName(), dataBytes(compound, List.of(compound.listAll())));
                    }
                } else {
                    bytes.put(segment.getSegmentName(), dataBytes(shard.store().directory(), segment.getSegmentInfo().files()));
                }
            }
        }
        return bytes;
    }

    static long total(IndexShard shard) throws IOException {
        return bySegment(shard).values().stream().mapToLong(Long::longValue).sum();
    }

    private static long dataBytes(Directory directory, Collection<String> files) throws IOException {
        long length = 0;
        for (String file : files) {
            if (file.endsWith(DATA_EXTENSION)) {
                length += directory.fileLength(file);
            }
        }
        return length;
    }
}
