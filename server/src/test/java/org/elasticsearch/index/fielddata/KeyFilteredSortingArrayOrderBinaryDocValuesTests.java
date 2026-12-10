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
import org.apache.lucene.index.DocValues;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.NumericDocValues;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.mapper.LuceneDocument;
import org.elasticsearch.index.mapper.MultiValuedBinaryDocValuesField;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.TreeSet;

public class KeyFilteredSortingArrayOrderBinaryDocValuesTests extends AbstractArrayOrderScratchTestCase {

    private static final String FIELD = "field._keyed";
    private static final String COUNTS_FIELD = FIELD + ".counts";

    private record Slot(String key, String value) {}

    public void testNullSlotsDoNotGrowTheScratchOfAllKeys() throws IOException {
        final List<Slot> slots = new ArrayList<>();
        for (int i = 0; i < 300; i++) {
            slots.add(new Slot("key" + (i % 7), null));
        }
        slots.add(randomIntBetween(0, slots.size()), new Slot("key3", "han solo"));

        withKeyedLeaf(List.of(slots), leaf -> {
            final KeyFilteredSortingArrayOrderBinaryDocValues reader = reader(leaf, null);
            assertEquals(List.of("han solo"), read(reader, 0));
            assertScratchBounded(reader, 1);
        });
    }

    public void testSlotsOfOtherKeysDoNotGrowTheScratchOfForKey() throws IOException {
        final List<Slot> slots = new ArrayList<>();
        for (int i = 0; i < 300; i++) {
            slots.add(new Slot("passenger" + i, "name" + i));
        }
        for (final String value : List.of("princess leia", "chewbacca", "luke skywalker")) {
            slots.add(randomIntBetween(0, slots.size()), new Slot("pilot", value));
        }

        withKeyedLeaf(List.of(slots), leaf -> {
            final KeyFilteredSortingArrayOrderBinaryDocValues reader = reader(leaf, "pilot");
            assertEquals(List.of("chewbacca", "luke skywalker", "princess leia"), read(reader, 0));
            assertScratchBounded(reader, 3);
        });
    }

    public void testScratchIsSizedOnceToTheRetainedValues() throws IOException {
        final List<List<Slot>> docs = new ArrayList<>();
        for (int retained = 2; retained <= 40; retained++) {
            docs.add(pilotsAmongNullSlots(retained));
        }

        withKeyedLeaf(docs, leaf -> {
            for (int doc = 0; doc < docs.size(); doc++) {
                final KeyFilteredSortingArrayOrderBinaryDocValues reader = reader(leaf, "pilot");
                assertEquals(doc + 2, read(reader, doc).size());
                assertScratchSizedOnce(reader, doc + 2);
            }
        });
    }

    public void testScratchGrowsOnlyBeyondItsCapacity() throws IOException {
        final int capacity = scratchCapacity(5);
        final List<List<Slot>> docs = List.of(pilotsAmongNullSlots(5), pilotsAmongNullSlots(capacity), pilotsAmongNullSlots(capacity + 1));

        withKeyedLeaf(docs, leaf -> assertScratchGrowsOnlyBeyondCapacity(reader(leaf, "pilot"), 0, 1, 2));
    }

    public void testKeysSharingAPrefixAreMatchedExactly() throws IOException {
        final List<Slot> slots = new ArrayList<>(List.of(new Slot("k1", "han solo"), new Slot("k1", "chewbacca")));
        for (int i = 0; i < 8; i++) {
            slots.add(new Slot(i % 2 == 0 ? "k10" : "k100", "droid" + i));
        }
        slots.add(new Slot("k1", "leia"));

        withKeyedLeaf(List.of(slots), leaf -> {
            final KeyFilteredSortingArrayOrderBinaryDocValues reader = reader(leaf, "k1");
            assertEquals(List.of("chewbacca", "han solo", "leia"), read(reader, 0));
            assertScratchSizedOnce(reader, 3);
        });
    }

    public void testReaderIsReusedAcrossDocumentsOfDifferentSizes() throws IOException {
        final List<List<Slot>> docs = List.of(
            List.of(new Slot("pilot", "han solo"), new Slot("pilot", "chewbacca"), new Slot("copilot", "r2-d2"), new Slot("pilot", "leia")),
            List.of(new Slot("pilot", "luke")),
            List.of(new Slot("copilot", "r2-d2")),
            List.of(new Slot("pilot", "yoda"), new Slot("pilot", "yoda"), new Slot("pilot", null)),
            List.of()
        );

        withKeyedLeaf(docs, leaf -> {
            final KeyFilteredSortingArrayOrderBinaryDocValues reader = reader(leaf, "pilot");
            assertEquals(List.of("chewbacca", "han solo", "leia"), read(reader, 0));
            assertEquals(List.of("luke"), read(reader, 1));
            assertEquals(List.of(), read(reader, 2));
            assertEquals(List.of("yoda"), read(reader, 3));
            assertEquals(List.of(), read(reader, 4));
        });
    }

    public void testRandomizedAgainstTheInput() throws IOException {
        final List<String> keys = new ArrayList<>();
        final int keyCount = randomIntBetween(1, 12);
        for (int i = 0; i < keyCount; i++) {
            keys.add("key" + i);
        }
        final List<List<Slot>> docs = new ArrayList<>();
        for (int i = randomIntBetween(1, 30); i > 0; i--) {
            docs.add(randomSlots(keys));
        }
        docs.add(randomIntBetween(0, docs.size()), mostlyNullSlots(keys));

        final List<String> selectedKeys = new ArrayList<>(keys);
        selectedKeys.add(null);
        withKeyedLeaf(docs, leaf -> {
            for (final String key : selectedKeys) {
                final KeyFilteredSortingArrayOrderBinaryDocValues reader = reader(leaf, key);
                int maxMatching = 0;
                for (int doc = 0; doc < docs.size(); doc++) {
                    assertEquals("key=" + key + " doc=" + doc, expected(docs.get(doc), key), read(reader, doc));
                    maxMatching = Math.max(maxMatching, matchingSlots(docs.get(doc), key));
                }
                assertScratchBounded(reader, maxMatching);
            }
        });
    }

    private static List<Slot> pilotsAmongNullSlots(int pilots) {
        final List<Slot> slots = new ArrayList<>();
        for (int i = 0; i < pilots; i++) {
            slots.add(new Slot("pilot", "pilot" + i));
            slots.add(new Slot("copilot", null));
        }
        return slots;
    }

    private List<Slot> randomSlots(List<String> keys) {
        final List<Slot> slots = new ArrayList<>();
        for (int i = randomIntBetween(0, 10); i > 0; i--) {
            final String value = rarely()
                ? null
                : randomFrom("han solo", "chewbacca", "leia", "", randomRealisticUnicodeOfLengthBetween(0, 10));
            slots.add(new Slot(randomFrom(keys), value));
        }
        return slots;
    }

    private List<Slot> mostlyNullSlots(List<String> keys) {
        final List<Slot> slots = new ArrayList<>();
        for (int i = randomIntBetween(200, 300); i > 0; i--) {
            slots.add(new Slot(randomFrom(keys), i % 20 == 0 ? randomAlphaOfLengthBetween(0, 10) : null));
        }
        return slots;
    }

    private static void withKeyedLeaf(List<List<Slot>> docs, CheckedConsumer<LeafReader, IOException> consumer) throws IOException {
        withLeaf(docs.stream().map(KeyFilteredSortingArrayOrderBinaryDocValuesTests::document).toList(), consumer);
    }

    private static LuceneDocument document(List<Slot> slots) {
        final LuceneDocument document = new LuceneDocument();
        for (final Slot slot : slots) {
            if (slot.value() == null) {
                MultiValuedBinaryDocValuesField.KeyedArrayOrderInlineNull.recordNull(
                    document,
                    FIELD,
                    new BytesRef(slot.key() + "\0"),
                    null
                );
            } else {
                MultiValuedBinaryDocValuesField.KeyedArrayOrderInlineNull.recordValue(
                    document,
                    FIELD,
                    new BytesRef(slot.key() + "\0" + slot.value())
                );
            }
        }
        return document;
    }

    private static KeyFilteredSortingArrayOrderBinaryDocValues reader(LeafReader leaf, @Nullable String key) throws IOException {
        final BinaryDocValues binary = DocValues.getBinary(leaf, FIELD);
        final NumericDocValues counts = leaf.getNumericDocValues(COUNTS_FIELD);
        return key == null
            ? KeyFilteredSortingArrayOrderBinaryDocValues.allKeys(binary, counts)
            : KeyFilteredSortingArrayOrderBinaryDocValues.forKey(binary, counts, new BytesRef(key));
    }

    private static List<String> expected(List<Slot> slots, @Nullable String key) {
        final TreeSet<BytesRef> distinct = new TreeSet<>();
        for (final Slot slot : slots) {
            if (slot.value() != null && (key == null || key.equals(slot.key()))) {
                distinct.add(new BytesRef(slot.value()));
            }
        }
        final List<String> expected = new ArrayList<>();
        for (final BytesRef value : distinct) {
            expected.add(value.utf8ToString());
        }
        return Collections.unmodifiableList(expected);
    }

    private static int matchingSlots(List<Slot> slots, @Nullable String key) {
        int matching = 0;
        for (final Slot slot : slots) {
            if (slot.value() != null && (key == null || key.equals(slot.key()))) {
                matching++;
            }
        }
        return matching;
    }
}
