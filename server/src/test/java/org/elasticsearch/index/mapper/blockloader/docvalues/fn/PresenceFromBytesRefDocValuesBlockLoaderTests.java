/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper.blockloader.docvalues.fn;

import org.apache.lucene.document.BinaryDocValuesField;
import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.document.SortedDocValuesField;
import org.apache.lucene.document.SortedSetDocValuesField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexableField;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.index.RandomIndexWriter;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.index.mapper.BinaryDocValuesFormat;
import org.elasticsearch.index.mapper.BlockLoader;
import org.elasticsearch.index.mapper.ColumnarBinaryDocValuesField;
import org.elasticsearch.index.mapper.MultiValuedBinaryDocValuesField;
import org.elasticsearch.index.mapper.TestBlock;
import org.elasticsearch.index.mapper.blockloader.docvalues.BlockDocValuesReader;
import org.elasticsearch.index.mapper.blockloader.docvalues.BytesRefsFromBinaryBlockLoader;
import org.elasticsearch.index.mapper.blockloader.docvalues.BytesRefsFromBinaryMultiSeparateCountBlockLoader;
import org.elasticsearch.index.mapper.blockloader.docvalues.BytesRefsFromOrdsBlockLoader;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.function.Function;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasToString;

/**
 * Checks that {@link PresenceFromBytesRefDocValuesBlockLoader} answers {@code true} exactly where the value loader of the same doc
 * values loads a non-null value, for every way a keyword field writes its doc values. The documents mix single values, multi-values,
 * null slots, lone nulls, all-null and empty arrays, empty strings and missing documents, which is where the formats differ in what
 * they write.
 */
public class PresenceFromBytesRefDocValuesBlockLoaderTests extends ESTestCase {

    private static final String FIELD = "field";
    private static final CircuitBreaker BREAKER = NoopCircuitBreaker.INSTANCE;

    public void testSortedSet() throws IOException {
        check(PresenceFromBytesRefDocValuesBlockLoaderTests::sortedSet, null, ordsReference(), "PresenceFromBytesRefDocValues.Ords");
    }

    public void testSorted() throws IOException {
        check(PresenceFromBytesRefDocValuesBlockLoaderTests::sorted, null, ordsReference(), "PresenceFromBytesRefDocValues.Ords");
    }

    public void testPlain() throws IOException {
        check(
            PresenceFromBytesRefDocValuesBlockLoaderTests::plain,
            BinaryDocValuesFormat.PLAIN,
            new BytesRefsFromBinaryBlockLoader(FIELD),
            "PresenceFromBytesRefDocValues.Binary"
        );
    }

    public void testSeparateCount() throws IOException {
        check(
            PresenceFromBytesRefDocValuesBlockLoaderTests::separateCount,
            BinaryDocValuesFormat.SEPARATE_COUNT,
            new BytesRefsFromBinaryMultiSeparateCountBlockLoader(FIELD, BinaryDocValuesFormat.SEPARATE_COUNT),
            "PresenceFromBytesRefDocValues.Binary"
        );
    }

    public void testArrayOrderInlineNull() throws IOException {
        check(
            PresenceFromBytesRefDocValuesBlockLoaderTests::arrayOrderInlineNull,
            BinaryDocValuesFormat.ARRAY_ORDER_INLINE_NULL,
            new BytesRefsFromBinaryMultiSeparateCountBlockLoader(FIELD, BinaryDocValuesFormat.ARRAY_ORDER_INLINE_NULL),
            "PresenceFromBytesRefDocValues.Binary"
        );
    }

    /** The format that can write a payload holding only null slots, or none at all, for a document. */
    public void testColumnarPayload() throws IOException {
        check(
            PresenceFromBytesRefDocValuesBlockLoaderTests::columnarPayload,
            BinaryDocValuesFormat.COLUMNAR_PAYLOAD,
            new BytesRefsFromBinaryMultiSeparateCountBlockLoader(FIELD, BinaryDocValuesFormat.COLUMNAR_PAYLOAD),
            "PresenceFromBytesRefDocValues.ColumnarPayload"
        );
    }

    /** A segment where no document has the field reads as absent everywhere. */
    public void testFieldMissingFromSegment() throws IOException {
        for (BinaryDocValuesFormat format : new BinaryDocValuesFormat[] { null, BinaryDocValuesFormat.COLUMNAR_PAYLOAD }) {
            List<List<BytesRef>> docs = Collections.nCopies(between(1, 20), null);
            withIndex(docs, slots -> List.of(), ctx -> {
                var loader = new PresenceFromBytesRefDocValuesBlockLoader(FIELD, ordinalsSize(), format);
                try (var reader = loader.reader(BREAKER, ctx); TestBlock block = read(reader, TestBlock.docs(ctx))) {
                    assertThat(reader, hasToString("PresenceFromBytesRefDocValues.Absent"));
                    for (int i = 0; i < block.size(); i++) {
                        assertThat(block.get(i), equalTo(false));
                    }
                }
            });
        }
    }

    private static BytesRefsFromOrdsBlockLoader ordsReference() {
        return new BytesRefsFromOrdsBlockLoader(FIELD, ordinalsSize());
    }

    private static ByteSizeValue ordinalsSize() {
        return ByteSizeValue.ofBytes(randomLongBetween(1, 1000));
    }

    private void check(
        Function<List<BytesRef>, List<IndexableField>> fields,
        BinaryDocValuesFormat format,
        BlockDocValuesReader.DocValuesBlockLoader reference,
        String readerName
    ) throws IOException {
        withIndex(scenarioDocs(), fields, ctx -> {
            var loader = new PresenceFromBytesRefDocValuesBlockLoader(FIELD, ordinalsSize(), format);
            try (var referenceReader = reference.reader(BREAKER, ctx); var reader = loader.reader(BREAKER, ctx)) {
                assertThat(reader, hasToString(readerName));
                BlockLoader.Docs docs = TestBlock.docs(ctx);
                try (TestBlock values = read(referenceReader, docs); TestBlock presence = read(reader, docs)) {
                    checkBlocks(values, presence);
                }
            }
            // Read in small ascending batches, reusing the readers, as the values reader does across pages.
            try (var referenceReader = reference.reader(BREAKER, ctx); var reader = loader.reader(BREAKER, ctx)) {
                for (int start = 0; start < ctx.reader().maxDoc(); start += 10) {
                    int[] batch = new int[Math.min(10, ctx.reader().maxDoc() - start)];
                    for (int d = 0; d < batch.length; d++) {
                        batch[d] = start + d;
                    }
                    BlockLoader.Docs docs = TestBlock.docs(batch);
                    try (TestBlock values = read(referenceReader, docs); TestBlock presence = read(reader, docs)) {
                        checkBlocks(values, presence);
                    }
                }
            }
        });
    }

    private static void checkBlocks(TestBlock values, TestBlock presence) {
        assertThat(presence.size(), equalTo(values.size()));
        for (int i = 0; i < values.size(); i++) {
            assertThat("position " + i + " holds " + values.get(i), presence.get(i), equalTo(values.get(i) != null));
        }
    }

    /** A document's slots: a {@code null} element is a null slot, an empty list an empty array and a {@code null} document is missing. */
    private static List<BytesRef> doc(String... slots) {
        List<BytesRef> doc = new ArrayList<>(slots.length);
        for (String slot : slots) {
            doc.add(slot == null ? null : new BytesRef(slot));
        }
        return doc;
    }

    private List<List<BytesRef>> scenarioDocs() {
        List<List<BytesRef>> docs = new ArrayList<>();
        docs.add(doc("abc"));
        docs.add(doc("a", "z", "m"));
        docs.add(doc(null, "abc"));
        docs.add(doc("a", null, "b"));
        docs.add(doc((String) null));
        docs.add(doc(null, null));
        docs.add(doc());
        docs.add(doc(""));
        docs.add(null);
        int random = between(20, 200);
        for (int i = 0; i < random; i++) {
            docs.add(randomDoc());
        }
        Collections.shuffle(docs, random());
        return docs;
    }

    private List<BytesRef> randomDoc() {
        if (randomBoolean()) {
            return null;
        }
        int slotCount = between(0, 5);
        List<BytesRef> slots = new ArrayList<>(slotCount);
        for (int i = 0; i < slotCount; i++) {
            slots.add(randomBoolean() ? null : new BytesRef(randomAlphanumericOfLength(between(0, 10))));
        }
        return slots;
    }

    private static List<BytesRef> nonNull(List<BytesRef> slots) {
        return slots.stream().filter(Objects::nonNull).toList();
    }

    private static List<IndexableField> sortedSet(List<BytesRef> slots) {
        return nonNull(slots).stream().<IndexableField>map(v -> new SortedSetDocValuesField(FIELD, v)).toList();
    }

    private static List<IndexableField> sorted(List<BytesRef> slots) {
        List<BytesRef> values = nonNull(slots);
        return values.isEmpty() ? List.of() : List.of(new SortedDocValuesField(FIELD, values.getFirst()));
    }

    private static List<IndexableField> plain(List<BytesRef> slots) {
        List<BytesRef> values = nonNull(slots);
        return values.isEmpty() ? List.of() : List.of(new BinaryDocValuesField(FIELD, values.getFirst()));
    }

    private static List<IndexableField> separateCount(List<BytesRef> slots) {
        List<BytesRef> values = nonNull(slots);
        if (values.isEmpty()) {
            return List.of();
        }
        var field = new MultiValuedBinaryDocValuesField.SeparateCount(FIELD, MultiValuedBinaryDocValuesField.ValueOrdering.SORTED_UNIQUE);
        values.forEach(field::add);
        return List.of(field, NumericDocValuesField.indexedField(field.countFieldName(), field.count()));
    }

    private static List<IndexableField> arrayOrderInlineNull(List<BytesRef> slots) {
        var field = new MultiValuedBinaryDocValuesField.ArrayOrderInlineNull(FIELD);
        for (BytesRef slot : slots) {
            if (slot == null) {
                field.addNull();
            } else {
                field.add(slot);
            }
        }
        List<IndexableField> fields = new ArrayList<>(2);
        if (field.hasNonNullValue()) {
            fields.add(field); // no blob for an all-null or empty array, only a count
        }
        fields.add(NumericDocValuesField.indexedField(field.countFieldName(), field.count()));
        return fields;
    }

    private static List<IndexableField> columnarPayload(List<BytesRef> slots) {
        // Every present document writes a payload, even one of null slots only or of none at all.
        var field = new ColumnarBinaryDocValuesField(FIELD, MultiValuedBinaryDocValuesField.ValueOrdering.UNSORTED);
        for (BytesRef slot : slots) {
            if (slot == null) {
                field.addNull();
            } else {
                field.add(slot);
            }
        }
        return List.of(field);
    }

    private void withIndex(
        List<List<BytesRef>> docs,
        Function<List<BytesRef>, List<IndexableField>> fields,
        CheckedConsumer<LeafReaderContext, IOException> body
    ) throws IOException {
        try (Directory dir = newDirectory(); RandomIndexWriter iw = new RandomIndexWriter(random(), dir)) {
            for (List<BytesRef> slots : docs) {
                iw.addDocument(slots == null ? List.of() : fields.apply(slots));
            }
            iw.forceMerge(1);
            try (DirectoryReader dr = iw.getReader()) {
                body.accept(getOnlyLeafReader(dr).getContext());
            }
        }
    }

    private static TestBlock read(BlockLoader.ColumnAtATimeReader reader, BlockLoader.Docs docs) throws IOException {
        return (TestBlock) reader.read(TestBlock.factory(), docs, 0, false);
    }
}
