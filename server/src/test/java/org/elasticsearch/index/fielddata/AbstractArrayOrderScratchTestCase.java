/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.fielddata;

import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.util.TestUtil;
import org.apache.lucene.util.ArrayUtil;
import org.apache.lucene.util.BytesRefBuilder;
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.index.codec.tsdb.es819.ES819TSDBDocValuesFormat;
import org.elasticsearch.index.mapper.LuceneDocument;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import static org.hamcrest.Matchers.lessThanOrEqualTo;

public abstract class AbstractArrayOrderScratchTestCase extends ESTestCase {

    protected static void withLeaf(List<LuceneDocument> documents, CheckedConsumer<LeafReader, IOException> consumer) throws IOException {
        final IndexWriterConfig config = newIndexWriterConfig().setMergePolicy(NoMergePolicy.INSTANCE)
            .setMaxBufferedDocs(IndexWriterConfig.DISABLE_AUTO_FLUSH)
            .setRAMBufferSizeMB(IndexWriterConfig.DEFAULT_RAM_BUFFER_SIZE_MB)
            .setCodec(TestUtil.alwaysDocValuesFormat(new ES819TSDBDocValuesFormat()));
        try (Directory directory = newDirectory(); IndexWriter writer = new IndexWriter(directory, config)) {
            for (final LuceneDocument document : documents) {
                writer.addDocument(document);
            }
            try (DirectoryReader reader = DirectoryReader.open(writer)) {
                assertEquals(1, reader.leaves().size());
                consumer.accept(reader.leaves().get(0).reader());
            }
        }
    }

    protected static List<String> read(SortingBinaryDocValues values, int doc) throws IOException {
        final List<String> read = new ArrayList<>();
        if (values.advanceExact(doc)) {
            for (int i = 0; i < values.docValueCount(); i++) {
                read.add(values.nextValue().utf8ToString());
            }
        }
        return read;
    }

    protected static int scratchCapacity(int retained) {
        return ArrayUtil.oversize(retained, RamUsageEstimator.NUM_BYTES_OBJECT_REF);
    }

    protected static void assertScratchSizedOnce(SortingBinaryDocValues reader, int retained) {
        assertEquals(scratchCapacity(retained), reader.values.length);
    }

    protected static void assertScratchGrowsOnlyBeyondCapacity(
        SortingBinaryDocValues reader,
        int sizingDoc,
        int docAtCapacity,
        int docBeyond
    ) throws IOException {
        read(reader, sizingDoc);
        final BytesRefBuilder[] scratch = reader.values;
        read(reader, docAtCapacity);
        assertSame(scratch, reader.values);
        read(reader, docBeyond);
        assertNotSame(scratch, reader.values);
    }

    protected static void assertScratchBounded(SortingBinaryDocValues reader, int maxRetained) {
        final int bound = ArrayUtil.oversize(Math.max(maxRetained, 1), RamUsageEstimator.NUM_BYTES_OBJECT_REF);
        assertThat(reader.values.length, lessThanOrEqualTo(bound));
    }
}
