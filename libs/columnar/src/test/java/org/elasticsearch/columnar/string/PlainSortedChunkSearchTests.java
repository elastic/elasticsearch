/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.columnar.string;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.columnar.numeric.MultiLevelSkipIndexCodec;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.NavigableSet;
import java.util.TreeSet;

import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.lessThan;

public class PlainSortedChunkSearchTests extends ColumnarStringTestCase {

    /** One window larger than any column here, since the chunks these tests expect are worked out without windows. */
    @Override
    protected int blockWindowSize() {
        return 1 << 30;
    }

    private static final int VALUES_PER_BLOCK = 128;

    private static StringColumnOptions.Sizes smallChunks() {
        return PlainStringColumnSkipperTests.sizes(VALUES_PER_BLOCK, randomFrom(256, 512, 1024), randomFrom(128, 256, 1024));
    }

    /** One value for each document in term order, or in reverse term order, each value repeated {@code repeat} times. */
    private static BytesRef[][] ordered(BytesRef[] pool, int repeat, boolean descending) {
        final BytesRef[][] docSlots = new BytesRef[pool.length * repeat][];
        for (int doc = 0; doc < docSlots.length; doc++) {
            final int index = doc / repeat;
            docSlots[doc] = new BytesRef[] { pool[descending ? pool.length - 1 - index : index] };
        }
        return docSlots;
    }

    private static int[] entryStarts(BytesRef[][] docSlots, StringColumnOptions.Sizes sizes) {
        final List<BytesRef> slots = new ArrayList<>();
        for (BytesRef[] slotsOfDoc : docSlots) {
            if (slotsOfDoc != null) {
                slots.addAll(Arrays.asList(slotsOfDoc));
            }
        }
        final int[] owners = PlainChunkModel.owners(slots, sizes.plainChunks(), sizes.valuesPerBlock(), sizes.lengthBlockSize());
        final List<Integer> starts = new ArrayList<>();
        for (int slot = 0; slot < owners.length; slot++) {
            if (slot == 0 || owners[slot] != owners[slot - 1]) {
                starts.add(slot);
            }
        }
        return starts.stream().mapToInt(Integer::intValue).toArray();
    }

    /** The values around the edges of some chunks, and just above and below each, which is where a bound can disagree with a separator. */
    private static List<BytesRef> boundsAround(BytesRef[][] docSlots, int[] starts) {
        final List<BytesRef> slots = new ArrayList<>();
        for (BytesRef[] slotsOfDoc : docSlots) {
            if (slotsOfDoc != null) {
                slots.addAll(Arrays.asList(slotsOfDoc));
            }
        }
        final TreeSet<BytesRef> bounds = new TreeSet<>();
        final List<Integer> edges = new ArrayList<>();
        edges.add(0);
        edges.add(slots.size() - 1);
        for (int i = 0; i < 6; i++) {
            final int start = starts[between(0, starts.length - 1)];
            edges.add(start);
            edges.add(Math.max(0, start - 1));
        }
        for (int edge : edges) {
            final BytesRef value = slots.get(edge);
            bounds.add(BytesRef.deepCopyOf(value));
            bounds.add(new BytesRef(Arrays.copyOf(value.bytes, value.offset + value.length + 1), value.offset, value.length + 1));
            if (value.length > 0) {
                bounds.add(new BytesRef(Arrays.copyOfRange(value.bytes, value.offset, value.offset + value.length - 1)));
            }
        }
        return new ArrayList<>(bounds);
    }

    public void testBoundsAtTheEdgesOfChunksAreExact() throws IOException {
        for (int round = 0; round < 10; round++) {
            final BytesRef[] pool = PlainSkipTestValues.sortedPool(between(40, 400));
            final BytesRef[][] docSlots = ordered(pool, between(1, 4), round % 2 == 1);
            final StringColumnOptions.Sizes sizes = smallChunks();
            final int[] starts = entryStarts(docSlots, sizes);
            final List<BytesRef> bounds = boundsAround(docSlots, starts);
            bounds.add(null);
            withColumn(docSlots, PlainStringColumnSkipperTests.plain(true, sizes), (metadata, reader) -> {
                assertNotNull(((StringColumnMetadata.Plain) metadata).skipper());
                for (BytesRef lower : bounds) {
                    for (BytesRef upper : bounds) {
                        for (boolean includeLower : new boolean[] { true, false }) {
                            for (boolean includeUpper : new boolean[] { true, false }) {
                                StringMatchOracle.assertRange(reader, docSlots, lower, includeLower, upper, includeUpper);
                            }
                        }
                    }
                }
                for (BytesRef term : bounds) {
                    if (term != null) {
                        StringMatchOracle.assertMatches(docSlots, term::equals, () -> reader.matchTerm(term));
                        StringMatchOracle.assertMatches(
                            docSlots,
                            value -> StringMatchOracle.startsWith(value, term),
                            () -> reader.matchPrefix(term)
                        );
                    }
                }
            });
        }
    }

    public void testRunsOfOneValueSpanningManyChunksAreExact() throws IOException {
        for (int round = 0; round < 5; round++) {
            final BytesRef[] pool = PlainSkipTestValues.sortedPool(between(1, 5));
            final BytesRef[][] docSlots = ordered(pool, between(300, 1500), randomBoolean());
            final StringColumnOptions.Sizes sizes = smallChunks();
            final List<BytesRef> bounds = new ArrayList<>(Arrays.asList(pool));
            bounds.add(null);
            bounds.add(new BytesRef());
            withColumn(docSlots, PlainStringColumnSkipperTests.plain(true, sizes), (metadata, reader) -> {
                for (BytesRef lower : bounds) {
                    for (BytesRef upper : bounds) {
                        StringMatchOracle.assertRange(reader, docSlots, lower, true, upper, true);
                        StringMatchOracle.assertRange(reader, docSlots, lower, false, upper, true);
                        StringMatchOracle.assertRange(reader, docSlots, lower, true, upper, false);
                        StringMatchOracle.assertRange(reader, docSlots, lower, false, upper, false);
                    }
                    if (lower != null) {
                        StringMatchOracle.assertMatches(docSlots, lower::equals, () -> reader.matchTerm(lower));
                    }
                }
            });
        }
    }

    public void testQueriesOutsideTheColumnMatchNothing() throws IOException {
        final BytesRef[] pool = PlainSkipTestValues.sortedPool(between(30, 100));
        final BytesRef[][] docSlots = ordered(pool, 3, randomBoolean());
        final BytesRef below = new BytesRef();
        final BytesRef above = new BytesRef(new byte[] { (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, 1 });
        withColumn(docSlots, PlainStringColumnSkipperTests.plain(true, smallChunks()), (metadata, reader) -> {
            StringMatchOracle.assertRange(reader, docSlots, above, true, null, true);
            StringMatchOracle.assertRange(reader, docSlots, null, true, below, false);
            StringMatchOracle.assertRange(reader, docSlots, above, true, above, true);
            StringMatchOracle.assertRange(reader, docSlots, pool[pool.length - 1], false, null, true);
            StringMatchOracle.assertRange(reader, docSlots, null, true, pool[0], false);
            StringMatchOracle.assertRange(reader, docSlots, pool[pool.length - 1], true, pool[0], true);
            StringMatchOracle.assertMatches(docSlots, above::equals, () -> reader.matchTerm(above));
            StringMatchOracle.assertMatches(docSlots, value -> StringMatchOracle.startsWith(value, above), () -> reader.matchPrefix(above));
        });
    }

    public void testOneChunkAndOneValueAreExact() throws IOException {
        for (BytesRef[] pool : new BytesRef[][] { PlainSkipTestValues.sortedPool(1), PlainSkipTestValues.sortedPool(2) }) {
            final BytesRef[][] docSlots = ordered(pool, 1, randomBoolean());
            withColumn(docSlots, PlainStringColumnSkipperTests.plain(true, smallChunks()), (metadata, reader) -> {
                StringMatchOracle.checkRandomQueries(reader, docSlots, pool, 40);
                for (BytesRef value : pool) {
                    StringMatchOracle.assertRange(reader, docSlots, value, true, value, true);
                    StringMatchOracle.assertRange(reader, docSlots, value, false, value, true);
                    StringMatchOracle.assertRange(reader, docSlots, value, true, value, false);
                }
            });
        }
    }

    public void testDocumentsWithoutAValueMoveRanksAwayFromDocumentIds() throws IOException {
        for (int round = 0; round < 5; round++) {
            final BytesRef[] pool = PlainSkipTestValues.sortedPool(between(20, 200));
            final BytesRef[][] dense = ordered(pool, between(1, 5), randomBoolean());
            final BytesRef[][] docSlots = new BytesRef[dense.length * 2][];
            for (int doc = 0; doc < dense.length; doc++) {
                docSlots[doc * 2 + (randomBoolean() ? 1 : 0)] = dense[doc];
            }
            withColumn(docSlots, PlainStringColumnSkipperTests.plain(true, smallChunks()), (metadata, reader) -> {
                StringMatchOracle.checkRandomQueries(reader, docSlots, pool, 60);
            });
        }
    }

    public void testRandomColumnsAndQueriesAgreeWithTheValues() throws IOException {
        for (int round = 0; round < 10; round++) {
            final BytesRef[] pool = PlainSkipTestValues.sortedPool(between(1, 600));
            final BytesRef[][] docSlots = ordered(pool, between(1, 6), randomBoolean());
            final StringColumnOptions.Sizes sizes = PlainStringColumnSkipperTests.sizes(
                randomFrom(128, 256, 512),
                randomFrom(64, 256, 1024, 4096),
                randomFrom(128, 1000, 16384)
            );
            withColumn(docSlots, PlainStringColumnSkipperTests.plain(true, sizes), (metadata, reader) -> {
                StringMatchOracle.checkRandomQueries(reader, docSlots, pool, 80);
            });
            withColumn(docSlots, PlainStringColumnSkipperTests.plain(false, sizes), (metadata, reader) -> {
                StringMatchOracle.checkRandomQueries(reader, docSlots, pool, 20);
            });
        }
    }

    public void testTheWindowsOfAQueryAreOneChunkAtEachEnd() throws IOException {
        for (int round = 0; round < 5; round++) {
            final BytesRef[] pool = PlainSkipTestValues.sortedPool(between(100, 500));
            final BytesRef[][] docSlots = ordered(pool, between(1, 3), false);
            final StringColumnOptions.Sizes sizes = smallChunks();
            final int[] starts = entryStarts(docSlots, sizes);
            final List<BytesRef> bounds = boundsAround(docSlots, starts);
            bounds.add(null);
            final BytesRef[] slots = Arrays.stream(docSlots).map(slotsOfDoc -> slotsOfDoc[0]).toArray(BytesRef[]::new);
            withColumn(docSlots, PlainStringColumnSkipperTests.plain(true, sizes), (metadata, reader) -> {
                assertThat(reader, instanceOf(PlainStringColumnReader.class));
                final PlainStringColumnReader plain = (PlainStringColumnReader) reader;
                for (BytesRef lower : bounds) {
                    for (BytesRef upper : bounds) {
                        if (lower != null && upper != null && lower.compareTo(upper) > 0) {
                            continue;
                        }
                        for (boolean includeLower : new boolean[] { true, false }) {
                            for (boolean includeUpper : new boolean[] { true, false }) {
                                final StringColumnReader.SortedWindows windows = plain.sortedWindows(
                                    PlainSkipQuery.range(lower, includeLower, upper, includeUpper)
                                );
                                if (windows.isNone()) {
                                    StringMatchOracle.assertRange(reader, docSlots, lower, includeLower, upper, includeUpper);
                                    continue;
                                }
                                int from = 0;
                                while (from < slots.length && below(slots[from], lower, includeLower)) {
                                    from++;
                                }
                                int to = 0;
                                while (to < slots.length && above(slots[to], upper, includeUpper) == false) {
                                    to++;
                                }
                                assertTrue(
                                    windows.startLow() + " <= " + from + " <= " + windows.startHigh(),
                                    inside(from, windows.startLow(), windows.startHigh())
                                );
                                assertTrue(
                                    windows.endLow() + " <= " + to + " <= " + windows.endHigh(),
                                    inside(to, windows.endLow(), windows.endHigh())
                                );
                                assertTrue(
                                    "the start window is one chunk",
                                    oneChunk(starts, slots.length, windows.startLow(), windows.startHigh())
                                );
                                assertTrue(
                                    "the end window is one chunk",
                                    oneChunk(starts, slots.length, windows.endLow(), windows.endHigh())
                                );
                            }
                        }
                    }
                }
            });
        }
    }

    public void testChunksInsideARunOfOneValueAreAcceptedWithoutReadingTheirValues() throws IOException {
        final int docs = 20_000;
        final int hosts = 4;
        final BytesRef[][] docSlots = new BytesRef[docs][];
        for (int doc = 0; doc < docs; doc++) {
            final int host = hosts - 1 - doc * hosts / docs;
            docSlots[doc] = new BytesRef[] { new BytesRef(String.format(Locale.ROOT, "host-%d.eu-west-1.compute.internal", host)) };
        }
        final BytesRef term = new BytesRef(String.format(Locale.ROOT, "host-%d.eu-west-1.compute.internal", 1));
        final BytesRef prefix = new BytesRef("host-1.");
        for (boolean byTerm : new boolean[] { true, false }) {
            final long[] seeks = new long[2];
            for (int arm = 0; arm < 2; arm++) {
                final Counter counter = new Counter();
                final int index = arm;
                withColumnAndSkipIndex(
                    docSlots,
                    PlainStringColumnSkipperTests.plain(arm == 0, PlainStringColumnSkipperTests.sizes(128, 1024)),
                    directory -> new SeekCountingDirectory(directory, counter),
                    (metadata, reader, skip) -> {
                        final long before = counter.get();
                        if (byTerm) {
                            StringMatchOracle.assertMatches(docSlots, term::equals, () -> reader.matchTerm(term));
                        } else {
                            StringMatchOracle.assertMatches(
                                docSlots,
                                value -> StringMatchOracle.startsWith(value, prefix),
                                () -> reader.matchPrefix(prefix)
                            );
                        }
                        seeks[index] = counter.get() - before;
                    }
                );
            }
            assertThat("seeks with the region " + seeks[0] + ", without " + seeks[1], seeks[0] * 10, lessThan(seeks[1]));
        }
    }

    private static NavigableSet<BytesRef> someOf(List<BytesRef> candidates, int count, boolean reversed) {
        final NavigableSet<BytesRef> terms = new TreeSet<>(reversed ? Collections.reverseOrder() : null);
        for (int i = 0; i < count; i++) {
            terms.add(randomFrom(candidates));
        }
        return terms;
    }

    public void testAnyOfTermsAtTheEdgesOfChunksAreExact() throws IOException {
        for (int round = 0; round < 10; round++) {
            final BytesRef[] pool = PlainSkipTestValues.sortedPool(between(40, 400));
            final BytesRef[][] docSlots = ordered(pool, between(1, 4), false);
            final StringColumnOptions.Sizes sizes = smallChunks();
            final List<BytesRef> candidates = boundsAround(docSlots, entryStarts(docSlots, sizes));
            withColumn(docSlots, PlainStringColumnSkipperTests.plain(true, sizes), (metadata, reader) -> {
                assertNotNull(((StringColumnMetadata.Plain) metadata).skipper());
                for (int query = 0; query < 40; query++) {
                    final NavigableSet<BytesRef> terms = someOf(candidates, between(1, 12), false);
                    StringMatchOracle.assertMatches(docSlots, terms::contains, () -> reader.matchAnyOf(terms, terms));
                }
            });
        }
    }

    public void testAnyOfIsTheUnionOfItsTermsWhateverTheOrderOfTheSet() throws IOException {
        for (int round = 0; round < 10; round++) {
            final BytesRef[] pool = PlainSkipTestValues.sortedPool(between(20, 300));
            final BytesRef[][] docSlots = ordered(pool, between(1, 4), false);
            final StringColumnOptions.Sizes sizes = smallChunks();
            final List<BytesRef> candidates = boundsAround(docSlots, entryStarts(docSlots, sizes));
            candidates.addAll(Arrays.asList(pool));
            withColumn(docSlots, PlainStringColumnSkipperTests.plain(true, sizes), (metadata, reader) -> {
                for (int query = 0; query < 20; query++) {
                    final int count = between(1, 12);
                    final NavigableSet<BytesRef> ascending = someOf(candidates, count, false);
                    final NavigableSet<BytesRef> descending = new TreeSet<>(Collections.reverseOrder());
                    descending.addAll(ascending);
                    final List<Integer> union = new ArrayList<>();
                    for (BytesRef term : ascending) {
                        union.addAll(StringMatchOracle.matched(reader.matchTerm(term)));
                    }
                    Collections.sort(union);
                    assertEquals(union, StringMatchOracle.matched(reader.matchAnyOf(ascending, ascending)));
                    assertEquals(union, StringMatchOracle.matched(reader.matchAnyOf(descending, descending)));
                }
            });
        }
    }

    public void testAnyOfMatchesTheSameDocumentsWithAndWithoutTheRegion() throws IOException {
        for (int round = 0; round < 10; round++) {
            final BytesRef[] pool = PlainSkipTestValues.sortedPool(between(1, 400));
            final BytesRef[][] docSlots = ordered(pool, between(1, 6), false);
            final StringColumnOptions.Sizes sizes = smallChunks();
            final List<BytesRef> candidates = boundsAround(docSlots, entryStarts(docSlots, sizes));
            candidates.addAll(Arrays.asList(pool));
            final List<NavigableSet<BytesRef>> sets = new ArrayList<>();
            for (int query = 0; query < 20; query++) {
                sets.add(someOf(candidates, between(1, 16), false));
            }
            final List<List<Integer>> answers = new ArrayList<>();
            for (boolean region : new boolean[] { true, false }) {
                withColumn(docSlots, PlainStringColumnSkipperTests.plain(region, sizes), (metadata, reader) -> {
                    for (NavigableSet<BytesRef> terms : sets) {
                        answers.add(StringMatchOracle.matched(reader.matchAnyOf(terms, terms)));
                    }
                });
            }
            assertEquals(answers.subList(0, sets.size()), answers.subList(sets.size(), answers.size()));
        }
    }

    public void testAnyOfTermsTheColumnDoesNotHoldMatchNothingAndDoNotHideTheOthers() throws IOException {
        for (int round = 0; round < 10; round++) {
            final BytesRef[] pool = PlainSkipTestValues.sortedPool(between(10, 200));
            final BytesRef[][] docSlots = ordered(pool, between(1, 3), false);
            final StringColumnOptions.Sizes sizes = smallChunks();
            final BytesRef below = new BytesRef();
            final BytesRef above = new BytesRef(new byte[] { (byte) 0xff, (byte) 0xff, (byte) 0xff, (byte) 0xff });
            withColumn(docSlots, PlainStringColumnSkipperTests.plain(true, sizes), (metadata, reader) -> {
                final NavigableSet<BytesRef> absent = new TreeSet<>(List.of(below, above));
                StringMatchOracle.assertMatches(docSlots, absent::contains, () -> reader.matchAnyOf(absent, absent));
                if (Arrays.asList(pool).contains(below) == false && Arrays.asList(pool).contains(above) == false) {
                    assertEquals(List.of(), StringMatchOracle.matched(reader.matchAnyOf(absent, absent)));
                }
                for (int query = 0; query < 30; query++) {
                    final NavigableSet<BytesRef> terms = new TreeSet<>(List.of(below, above));
                    for (int t = between(1, 8); t > 0; t--) {
                        final BytesRef present = randomFrom(pool);
                        terms.add(present);
                        terms.add(
                            new BytesRef(
                                Arrays.copyOf(present.bytes, present.offset + present.length + 1),
                                present.offset,
                                present.length + 1
                            )
                        );
                    }
                    StringMatchOracle.assertMatches(docSlots, terms::contains, () -> reader.matchAnyOf(terms, terms));
                }
            });
        }
    }

    public void testAnyOfTermsOfRunsSpanningManyChunksAreExact() throws IOException {
        for (int round = 0; round < 5; round++) {
            final BytesRef[] pool = PlainSkipTestValues.sortedPool(between(1, 6));
            final BytesRef[][] docSlots = ordered(pool, between(300, 1500), false);
            final StringColumnOptions.Sizes sizes = smallChunks();
            withColumn(docSlots, PlainStringColumnSkipperTests.plain(true, sizes), (metadata, reader) -> {
                for (int query = 0; query < 20; query++) {
                    final NavigableSet<BytesRef> terms = someOf(Arrays.asList(pool), between(1, pool.length), randomBoolean());
                    StringMatchOracle.assertMatches(docSlots, terms::contains, () -> reader.matchAnyOf(terms, terms));
                }
            });
        }
    }

    public void testAnyOfEveryValueOfTheColumnIsEveryDocument() throws IOException {
        final BytesRef[] pool = PlainSkipTestValues.sortedPool(between(50, 400));
        final BytesRef[][] docSlots = ordered(pool, between(1, 3), false);
        withColumn(docSlots, PlainStringColumnSkipperTests.plain(true, smallChunks()), (metadata, reader) -> {
            final NavigableSet<BytesRef> terms = new TreeSet<>(Arrays.asList(pool));
            StringMatchOracle.assertMatches(docSlots, terms::contains, () -> reader.matchAnyOf(terms, terms));
            assertEquals(docSlots.length, StringMatchOracle.matched(reader.matchAnyOf(terms, terms)).size());
        });
    }

    public void testAnyOfOnOneChunkAndOneValueIsExact() throws IOException {
        final BytesRef[] pool = PlainSkipTestValues.sortedPool(between(1, 3));
        final BytesRef[][] docSlots = ordered(pool, 1, false);
        withColumn(docSlots, PlainStringColumnSkipperTests.plain(true, smallChunks()), (metadata, reader) -> {
            for (BytesRef term : pool) {
                final NavigableSet<BytesRef> terms = new TreeSet<>(List.of(term));
                StringMatchOracle.assertMatches(docSlots, terms::contains, () -> reader.matchAnyOf(terms, terms));
            }
            final NavigableSet<BytesRef> all = new TreeSet<>(Arrays.asList(pool));
            StringMatchOracle.assertMatches(docSlots, all::contains, () -> reader.matchAnyOf(all, all));
        });
    }

    public void testAnyOfOnDescendingColumnsIsExact() throws IOException {
        for (int round = 0; round < 10; round++) {
            final BytesRef[] pool = PlainSkipTestValues.sortedPool(between(20, 400));
            final BytesRef[][] docSlots = ordered(pool, between(1, 4), true);
            final StringColumnOptions.Sizes sizes = smallChunks();
            final List<BytesRef> candidates = boundsAround(docSlots, entryStarts(docSlots, sizes));
            candidates.addAll(Arrays.asList(pool));
            withColumn(docSlots, PlainStringColumnSkipperTests.plain(true, sizes), (metadata, reader) -> {
                for (int query = 0; query < 30; query++) {
                    final NavigableSet<BytesRef> terms = someOf(candidates, between(1, 12), randomBoolean());
                    StringMatchOracle.assertMatches(docSlots, terms::contains, () -> reader.matchAnyOf(terms, terms));
                }
            });
        }
    }

    public void testAnyOfReadsFewerBlocksThanWithoutTheRegion() throws IOException {
        final int docs = 200_000;
        final BytesRef[][] docSlots = new BytesRef[docs][];
        for (int doc = 0; doc < docs; doc++) {
            docSlots[doc] = new BytesRef[] { new BytesRef(String.format(Locale.ROOT, "value-%08d", doc)) };
        }
        final NavigableSet<BytesRef> terms = new TreeSet<>();
        for (int doc : new int[] { 17, docs / 3, docs / 2 + 5, docs - 3 }) {
            terms.add(docSlots[doc][0]);
        }
        final long[] seeks = new long[2];
        for (int arm = 0; arm < 2; arm++) {
            final Counter counter = new Counter();
            final int index = arm;
            withColumnAndSkipIndex(
                docSlots,
                PlainStringColumnSkipperTests.plain(arm == 0, PlainStringColumnSkipperTests.sizes(128, 1024)),
                directory -> new SeekCountingDirectory(directory, counter),
                (metadata, reader, skip) -> {
                    final long before = counter.get();
                    StringMatchOracle.assertMatches(docSlots, terms::contains, () -> reader.matchAnyOf(terms, terms));
                    seeks[index] = counter.get() - before;
                }
            );
        }
        assertThat("seeks with the region " + seeks[0] + ", without " + seeks[1], seeks[0], lessThan(seeks[1]));
    }

    public void testNullsAndSeveralValuesNeverAcceptWhatTheValuesDoNotMatch() throws IOException {
        for (int round = 0; round < 10; round++) {
            final BytesRef[] pool = PlainSkipTestValues.sortedPool(between(2, 60));
            final BytesRef[][] docSlots = PlainSkipTestValues.orderedDocSlots(between(200, 3000), pool, randomBoolean());
            final StringColumnOptions.Sizes sizes = smallChunks();
            final List<BytesRef> bounds = new ArrayList<>(Arrays.asList(pool));
            bounds.add(null);
            withColumn(docSlots, PlainStringColumnSkipperTests.plain(true, sizes), (metadata, reader) -> {
                for (BytesRef lower : bounds) {
                    for (BytesRef upper : bounds) {
                        StringMatchOracle.assertRange(reader, docSlots, lower, true, upper, true);
                        StringMatchOracle.assertRange(reader, docSlots, lower, false, upper, false);
                    }
                }
                StringMatchOracle.checkRandomQueries(reader, docSlots, pool, 60);
            });
        }
    }

    public void testChunksInsideADescendingRangeAreAcceptedWithoutReadingTheirValues() throws IOException {
        final int docs = 20_000;
        final BytesRef[][] docSlots = new BytesRef[docs][];
        for (int doc = 0; doc < docs; doc++) {
            docSlots[doc] = new BytesRef[] { new BytesRef(String.format(Locale.ROOT, "value-%08d", docs - 1 - doc)) };
        }
        final BytesRef lower = new BytesRef(String.format(Locale.ROOT, "value-%08d", docs / 10));
        final BytesRef upper = new BytesRef(String.format(Locale.ROOT, "value-%08d", docs - docs / 10));
        final long[] seeks = new long[2];
        for (int arm = 0; arm < 2; arm++) {
            final Counter counter = new Counter();
            final int index = arm;
            withColumnAndSkipIndex(
                docSlots,
                PlainStringColumnSkipperTests.plain(arm == 0, PlainStringColumnSkipperTests.sizes(128, 1024)),
                directory -> new SeekCountingDirectory(directory, counter),
                (metadata, reader, skip) -> {
                    final long before = counter.get();
                    StringMatchOracle.assertRange(reader, docSlots, lower, true, upper, false);
                    seeks[index] = counter.get() - before;
                }
            );
        }
        assertThat("seeks with the region " + seeks[0] + ", without " + seeks[1], seeks[0] * 5, lessThan(seeks[1]));
    }

    private static boolean inside(int rank, int low, int high) {
        return low <= rank && rank <= high;
    }

    private static boolean below(BytesRef value, BytesRef lower, boolean includeLower) {
        if (lower == null) {
            return false;
        }
        final int comparison = value.compareTo(lower);
        return comparison < 0 || (comparison == 0 && includeLower == false);
    }

    private static boolean above(BytesRef value, BytesRef upper, boolean includeUpper) {
        if (upper == null) {
            return false;
        }
        final int comparison = value.compareTo(upper);
        return comparison > 0 || (comparison == 0 && includeUpper == false);
    }

    /** Whether {@code [low, high]} is the slots of one chunk, whose end is the first slot of the next. */
    private static boolean oneChunk(int[] starts, int numSlots, int low, int high) {
        for (int entry = 0; entry < starts.length; entry++) {
            final int end = entry + 1 < starts.length ? starts[entry + 1] : numSlots;
            if (starts[entry] == low && end == high) {
                return true;
            }
        }
        return false;
    }

    public void testQueriesAtTheEdgesOfAnIntervalAreExact() throws IOException {
        final int bands = 4;
        final BytesRef[][] docSlots = new BytesRef[bands * MultiLevelSkipIndexCodec.INTERVAL_SIZE][];
        for (int doc = 0; doc < docSlots.length; doc++) {
            final int band = bands - 1 - doc / MultiLevelSkipIndexCodec.INTERVAL_SIZE;
            docSlots[doc] = new BytesRef[] {
                new BytesRef(
                    "band"
                        + band
                        + "-"
                        + (char) ('c' - (doc % MultiLevelSkipIndexCodec.INTERVAL_SIZE) * 3 / MultiLevelSkipIndexCodec.INTERVAL_SIZE)
                ) };
        }
        final List<BytesRef> edges = new ArrayList<>();
        for (String edge : new String[] { "band1-a", "band1-c", "band1-b", "band1-", "band0-c", "band2-a", "band1-d", "band1" }) {
            edges.add(new BytesRef(edge));
            edges.add(new BytesRef(edge + "\0"));
        }
        edges.add(null);
        withColumn(
            docSlots,
            PlainStringColumnSkipperTests.plain(true, PlainStringColumnSkipperTests.sizes(128, 4096)),
            (metadata, reader) -> {
                assertNotNull(((StringColumnMetadata.Plain) metadata).skipper());
                for (BytesRef lower : edges) {
                    for (BytesRef upper : edges) {
                        for (boolean includeLower : new boolean[] { true, false }) {
                            for (boolean includeUpper : new boolean[] { true, false }) {
                                StringMatchOracle.assertRange(reader, docSlots, lower, includeLower, upper, includeUpper);
                            }
                        }
                    }
                }
                for (BytesRef term : edges) {
                    if (term != null) {
                        assertEquals(StringMatchOracle.expected(docSlots, term::equals), StringMatchOracle.matched(reader.matchTerm(term)));
                    }
                }
            }
        );
    }

    public void testNullsAndEmptyArraysNeverMatchAndMultiValuedDocumentsAreBoundedByTheirValues() throws IOException {
        final BytesRef[][] docSlots = new BytesRef[3 * MultiLevelSkipIndexCodec.INTERVAL_SIZE + 7][];
        for (int doc = 0; doc < docSlots.length; doc++) {
            final int interval = doc / MultiLevelSkipIndexCodec.INTERVAL_SIZE;
            docSlots[doc] = switch (doc % 5) {
                case 0 -> new BytesRef[] { new BytesRef("m" + interval), new BytesRef("m" + interval), new BytesRef("m" + interval) };
                case 1 -> new BytesRef[] { null };
                case 2 -> new BytesRef[0];
                case 3 -> null;
                case 4 -> new BytesRef[] { null, new BytesRef("m" + interval) };
                default -> throw new AssertionError(doc);
            };
        }
        withColumn(
            docSlots,
            PlainStringColumnSkipperTests.plain(true, PlainStringColumnSkipperTests.sizes(128, 4096)),
            (metadata, reader) -> {
                assertNotNull(((StringColumnMetadata.Plain) metadata).skipper());
                final List<BytesRef> probes = List.of(
                    new BytesRef("m0"),
                    new BytesRef("m1"),
                    new BytesRef("m2"),
                    new BytesRef("m3"),
                    new BytesRef(),
                    new BytesRef("a"),
                    new BytesRef("z")
                );
                for (BytesRef probe : probes) {
                    assertEquals(StringMatchOracle.expected(docSlots, probe::equals), StringMatchOracle.matched(reader.matchTerm(probe)));
                    StringMatchOracle.assertRange(reader, docSlots, probe, true, probe, true);
                    StringMatchOracle.assertRange(reader, docSlots, probe, false, null, true);
                    StringMatchOracle.assertRange(reader, docSlots, null, true, probe, false);
                }
                StringMatchOracle.assertRange(reader, docSlots, null, true, null, true);
                final NavigableSet<BytesRef> terms = new TreeSet<>(probes);
                StringMatchOracle.assertMatches(docSlots, terms::contains, () -> reader.matchAnyOf(terms, terms));
            }
        );
    }
}
