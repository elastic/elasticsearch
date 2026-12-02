/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.read;

import org.apache.lucene.document.BinaryDocValuesField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.analysis.MockAnalyzer;
import org.apache.lucene.tests.util.TestUtil;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.BytesRefVector;
import org.elasticsearch.compute.data.LocalCircuitBreaker;
import org.elasticsearch.compute.test.ComputeTestCase;
import org.elasticsearch.index.codec.tsdb.AbstractTSDBDocValuesProducer.TSDBBinaryDocValues;
import org.elasticsearch.index.codec.tsdb.BinaryDVCompressionMode;
import org.elasticsearch.index.codec.tsdb.es819.ES819Version3TSDBDocValuesFormat;
import org.elasticsearch.index.mapper.TestBlock;
import org.elasticsearch.indices.CrankyCircuitBreakerService;

import java.io.IOException;
import java.util.List;
import java.util.stream.IntStream;

import static org.hamcrest.Matchers.equalTo;

public class SingletonBytesRefBuilderTests extends ComputeTestCase {

    public void testRead() throws IOException {
        BlockFactory parent = blockFactory();
        LocalCircuitBreaker local = new LocalCircuitBreaker(parent.breaker(), 0, 0);
        readPages(parent.newChildFactory(local));
        local.close();
        assertThat(parent.breaker().getUsed(), equalTo(0L));
    }

    public void testReadWithCranky() throws IOException {
        BlockFactory parent = crankyBlockFactory();
        LocalCircuitBreaker local = new LocalCircuitBreaker(parent.breaker(), 0, 0);
        try {
            readPages(parent.newChildFactory(local));
        } catch (CircuitBreakingException e) {
            assertThat(e.getMessage(), equalTo(CrankyCircuitBreakerService.ERROR_MESSAGE));
        }
        local.close();
        assertThat(parent.breaker().getUsed(), equalTo(0L));
    }

    /**
     * Reads pages of varying size, so later pages reuse buffers that are longer than needed and still
     * hold an earlier page's bytes and offsets. Covers the fixed-length, variable-length and compressed paths.
     */
    private void readPages(BlockFactory factory) throws IOException {
        boolean compressed = randomBoolean();
        int fixedLength = randomBoolean() ? between(1, 100) : -1;
        String[] values = new String[between(2_000, 10_000)];
        try (Directory directory = newDirectory()) {
            var format = new ES819Version3TSDBDocValuesFormat(
                4096,
                512,
                randomBoolean(),
                compressed ? BinaryDVCompressionMode.COMPRESSED_ZSTD_LEVEL_1 : BinaryDVCompressionMode.NO_COMPRESS,
                true,
                7,
                false
            );
            IndexWriterConfig iwc = new IndexWriterConfig(new MockAnalyzer(random())).setCodec(TestUtil.alwaysDocValuesFormat(format));
            try (IndexWriter writer = new IndexWriter(directory, iwc)) {
                for (int i = 0; i < values.length; i++) {
                    values[i] = randomAlphaOfLength(fixedLength >= 0 ? fixedLength : between(0, 200));
                    writer.addDocument(List.of(new BinaryDocValuesField("field", new BytesRef(values[i]))));
                }
                writer.forceMerge(1);
            }
            try (DirectoryReader reader = DirectoryReader.open(directory)) {
                var docValues = (TSDBBinaryDocValues) reader.leaves().getFirst().reader().getBinaryDocValues("field");
                BytesRef scratch = new BytesRef();
                for (int from = 0; from < values.length;) {
                    int[] docs = IntStream.range(from, Math.min(values.length, from + between(1, 3_000))).toArray();
                    try (
                        var loaderFactory = new ComputeBlockLoaderFactory(factory);
                        var block = (BytesRefBlock) docValues.tryRead(loaderFactory, TestBlock.docs(docs), 0, false, null, false, false)
                    ) {
                        BytesRefVector vector = block.asVector();
                        assertThat(vector.getPositionCount(), equalTo(docs.length));
                        for (int i = 0; i < docs.length; i++) {
                            assertThat(vector.getBytesRef(i, scratch).utf8ToString(), equalTo(values[docs[i]]));
                        }
                    }
                    from += docs.length;
                }
            }
        }
    }
}
