/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.fielddata;

import org.apache.lucene.index.BinaryDocValues;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.index.mapper.BlockLoader;
import org.elasticsearch.index.mapper.LuceneDocument;
import org.elasticsearch.index.mapper.MultiValuedBinaryDocValuesField;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

public class SortingArrayOrderBinaryDocValuesTests extends AbstractArrayOrderScratchTestCase {

    private static final String FIELD = "passengers";

    public void testNullElementsDoNotGrowTheScratch() throws IOException {
        final List<String> elements = new ArrayList<>(Collections.nCopies(300, null));
        elements.add(randomIntBetween(0, elements.size()), "han solo");

        withLeaf(List.of(document(elements)), leaf -> {
            final SortingArrayOrderBinaryDocValues reader = SortingArrayOrderBinaryDocValues.from(leaf, FIELD);
            assertEquals(List.of("han solo"), read(reader, 0));
            assertScratchBounded(reader, 1);
        });
    }

    public void testScratchIsSizedOnceToTheNonNullValues() throws IOException {
        final List<LuceneDocument> docs = new ArrayList<>();
        for (int nonNull = 2; nonNull <= 40; nonNull++) {
            docs.add(document(passengersAmongNulls(nonNull)));
        }

        withLeaf(docs, leaf -> {
            for (int doc = 0; doc < docs.size(); doc++) {
                final SortingArrayOrderBinaryDocValues reader = SortingArrayOrderBinaryDocValues.from(leaf, FIELD);
                assertEquals(doc + 2, read(reader, doc).size());
                assertScratchSizedOnce(reader, doc + 2);
            }
        });
    }

    public void testScratchGrowsOnlyBeyondItsCapacity() throws IOException {
        final int capacity = scratchCapacity(5);
        final List<LuceneDocument> docs = List.of(
            document(passengersAmongNulls(5)),
            document(passengersAmongNulls(capacity)),
            document(passengersAmongNulls(capacity + 1))
        );

        withLeaf(docs, leaf -> assertScratchGrowsOnlyBeyondCapacity(SortingArrayOrderBinaryDocValues.from(leaf, FIELD), 0, 1, 2));
    }

    public void testReaderIsReusedAcrossDocumentsOfDifferentSizes() throws IOException {
        final List<List<String>> docs = List.of(
            Arrays.asList("princess leia", null, "han solo", "chewbacca"),
            List.of("luke"),
            Arrays.asList(null, null),
            Arrays.asList("yoda", null, "yoda"),
            List.of(),
            Arrays.asList((String) null)
        );

        withLeaf(docs.stream().map(SortingArrayOrderBinaryDocValuesTests::document).toList(), leaf -> {
            final SortingArrayOrderBinaryDocValues reader = SortingArrayOrderBinaryDocValues.from(leaf, FIELD);
            assertEquals(List.of("chewbacca", "han solo", "princess leia"), read(reader, 0));
            assertEquals(List.of("luke"), read(reader, 1));
            assertEquals(List.of(), read(reader, 2));
            assertEquals(List.of("yoda", "yoda"), read(reader, 3));
            assertEquals(List.of(), read(reader, 4));
            assertEquals(List.of(), read(reader, 5));
        });
    }

    public void testRandomizedAgainstTheInput() throws IOException {
        final List<List<String>> docs = new ArrayList<>();
        for (int i = randomIntBetween(1, 30); i > 0; i--) {
            docs.add(randomElements());
        }
        docs.add(randomIntBetween(0, docs.size()), mostlyNullElements());

        withLeaf(docs.stream().map(SortingArrayOrderBinaryDocValuesTests::document).toList(), leaf -> {
            final SortingArrayOrderBinaryDocValues reader = SortingArrayOrderBinaryDocValues.from(leaf, FIELD);
            int maxNonNull = 0;
            for (int doc = 0; doc < docs.size(); doc++) {
                assertEquals("doc=" + doc, expected(docs.get(doc)), read(reader, doc));
                maxNonNull = Math.max(maxNonNull, expected(docs.get(doc)).size());
            }
            assertScratchBounded(reader, maxNonNull);
        });
    }

    public void testForwardsTheDecodeEstimateOfTheUnderlyingReader() {
        long estimate = randomLongBetween(0, 1L << 20);
        var values = new SortingArrayOrderBinaryDocValues(new EstimatingBinaryDocValues(estimate), null);

        assertEquals(estimate, values.maxDecodeBytes());
    }

    public void testHasNoEstimateWhenTheUnderlyingReaderHasNone() {
        var values = new SortingArrayOrderBinaryDocValues(new EstimatingBinaryDocValues(-1L), null);
        assertEquals(-1L, values.maxDecodeBytes());

        var plain = new SortingArrayOrderBinaryDocValues(new PlainBinaryDocValues(), null);
        assertEquals(-1L, plain.maxDecodeBytes());
    }

    private static class PlainBinaryDocValues extends BinaryDocValues {
        @Override
        public BytesRef binaryValue() {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean advanceExact(int target) {
            throw new UnsupportedOperationException();
        }

        @Override
        public int docID() {
            throw new UnsupportedOperationException();
        }

        @Override
        public int nextDoc() {
            throw new UnsupportedOperationException();
        }

        @Override
        public int advance(int target) {
            throw new UnsupportedOperationException();
        }

        @Override
        public long cost() {
            throw new UnsupportedOperationException();
        }
    }

    /** A reader that reports how much its decoder can allocate, as the TSDB binary doc values readers do. */
    private static final class EstimatingBinaryDocValues extends PlainBinaryDocValues
        implements
            BlockLoader.OptionalDecodeMemoryUsageEstimator {
        private final long maxDecodeBytes;

        EstimatingBinaryDocValues(long maxDecodeBytes) {
            this.maxDecodeBytes = maxDecodeBytes;
        }

        @Override
        public long maxDecodeBytes() {
            return maxDecodeBytes;
        }
    }

    private static List<String> passengersAmongNulls(int nonNull) {
        final List<String> elements = new ArrayList<>();
        for (int i = 0; i < nonNull; i++) {
            elements.add("passenger" + i);
            elements.add(null);
        }
        return elements;
    }

    private List<String> randomElements() {
        final List<String> elements = new ArrayList<>();
        for (int i = randomIntBetween(0, 10); i > 0; i--) {
            elements.add(rarely() ? null : randomFrom("han solo", "chewbacca", "leia", "", randomRealisticUnicodeOfLengthBetween(0, 10)));
        }
        return elements;
    }

    private List<String> mostlyNullElements() {
        final List<String> elements = new ArrayList<>();
        for (int i = randomIntBetween(200, 300); i > 0; i--) {
            elements.add(i % 20 == 0 ? randomAlphaOfLengthBetween(0, 10) : null);
        }
        return elements;
    }

    private static LuceneDocument document(List<String> elements) {
        final LuceneDocument document = new LuceneDocument();
        if (elements.isEmpty()) {
            MultiValuedBinaryDocValuesField.ArrayOrderInlineNull.recordEmptyArray(document, FIELD);
        }
        for (final String element : elements) {
            if (element == null) {
                MultiValuedBinaryDocValuesField.ArrayOrderInlineNull.recordNull(document, FIELD);
            } else {
                MultiValuedBinaryDocValuesField.ArrayOrderInlineNull.recordValue(document, FIELD, new BytesRef(element));
            }
        }
        return document;
    }

    private static List<String> expected(List<String> elements) {
        final List<BytesRef> nonNull = new ArrayList<>();
        for (final String element : elements) {
            if (element != null) {
                nonNull.add(new BytesRef(element));
            }
        }
        Collections.sort(nonNull);
        final List<String> expected = new ArrayList<>();
        for (final BytesRef value : nonNull) {
            expected.add(value.utf8ToString());
        }
        return expected;
    }
}
