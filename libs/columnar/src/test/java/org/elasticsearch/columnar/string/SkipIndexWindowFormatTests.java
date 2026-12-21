/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.columnar.string;

import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.FieldType;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.store.Directory;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.BytesRefBuilder;
import org.elasticsearch.columnar.ColumNARDocValuesFormat;
import org.elasticsearch.columnar.ColumnarFieldType;
import org.elasticsearch.columnar.ColumnarTestUtils;
import org.elasticsearch.columnar.FormatVersion;
import org.elasticsearch.columnar.numeric.ColumnarNumericBinaryDocValues;
import org.elasticsearch.columnar.numeric.NumericBinaryPayload;
import org.elasticsearch.columnar.numeric.NumericPipeline;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;

import static org.elasticsearch.columnar.numeric.SkipIndexWindowTests.assertIntervalsFollowWindows;

/**
 * A segment written through the format keeps the skip intervals of its numeric columns, and of its dictionary columns'
 * ordinals, on the format's block windows.
 */
public class SkipIndexWindowFormatTests extends ESTestCase {

    private static final String LONG = "long";
    private static final String KEYWORD = "keyword";

    public void testSkipIntervalsFollowTheFormatsWindows() throws IOException {
        final int windowSize = randomFrom(ColumNARDocValuesFormat.MIN_BLOCK_WINDOW_SIZE, 2 * ColumNARDocValuesFormat.MIN_BLOCK_WINDOW_SIZE);
        final int maxDoc = between(3, 6) * windowSize;
        final boolean[] hasLong = new boolean[maxDoc];
        final boolean[] hasKeyword = new boolean[maxDoc];
        // Dense, sparse and dense again first, which intervals of a fixed number of documents cannot follow; then any mix of
        // empty, sparse, half full and dense windows.
        final double[] first = { 1.0, 0.01, 1.0 };
        for (int window = 0, start = 0; start < maxDoc; window++, start += windowSize) {
            final double density = window < first.length ? first[window] : randomFrom(0.0, 0.01, 0.5, 1.0);
            for (int doc = start; doc < start + windowSize; doc++) {
                hasLong[doc] = randomDouble() < density;
                hasKeyword[doc] = randomDouble() < density;
            }
        }

        final StringColumnOptions dictionary = StringColumnOptions.DEFAULT.withPolicies(
            new DictionaryPolicy(512 * 1024, 0.0, Double.MAX_VALUE),
            StringColumnOptions.DEFAULT_SUMMARY
        );
        final ColumNARDocValuesFormat format = new ColumNARDocValuesFormat(
            (field, type) -> NumericPipeline::defaultPipeline,
            field -> field.name.equals(LONG) ? ColumnarFieldType.LONG : ColumnarFieldType.STRING,
            ColumNARDocValuesFormat.DEFAULT_BLOCK_SIZE,
            StringColumnOptionsSelector.always(dictionary),
            FormatVersion.CURRENT,
            windowSize
        );
        final FieldType type = ColumnarTestUtils.columnarBinaryFieldType();
        final BytesRefBuilder builder = new BytesRefBuilder();
        try (Directory dir = newDirectory()) {
            final IndexWriterConfig config = new IndexWriterConfig().setCodec(ColumnarTestUtils.columnarCodec(format))
                .setRAMBufferSizeMB(256);
            try (IndexWriter writer = new IndexWriter(dir, config)) {
                for (int doc = 0; doc < maxDoc; doc++) {
                    final Document document = new Document();
                    if (hasLong[doc]) {
                        final long[] value = { randomLongBetween(0, 1000) };
                        document.add(new Field(LONG, BytesRef.deepCopyOf(NumericBinaryPayload.encode(value, 1, builder)), type));
                    }
                    if (hasKeyword[doc]) {
                        document.add(new Field(KEYWORD, ColumnarTestUtils.stringPayload("term-" + between(0, 20)), type));
                    }
                    writer.addDocument(document);
                }
                writer.forceMerge(1);
            }
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                final LeafReader leaf = reader.leaves().getFirst().reader();
                final var numbers = (ColumnarNumericBinaryDocValues) leaf.getBinaryDocValues(LONG);
                assertIntervalsFollowWindows(numbers.skipper(), doc -> hasLong[doc], maxDoc, windowSize);
                final var keywords = (DictionaryStringColumnReader) ((ColumnarStringBinaryDocValues) leaf.getBinaryDocValues(KEYWORD))
                    .reader();
                assertNotNull("a dictionary column without escapes keeps an ordinal skip index", keywords.ordinalSkipper());
                assertIntervalsFollowWindows(keywords.ordinalSkipper(), doc -> hasKeyword[doc], maxDoc, windowSize);
            }
        }
    }
}
