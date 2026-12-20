/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.columnar.string;

import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.columnar.ColumnarTestUtils;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.NavigableSet;
import java.util.Set;
import java.util.TreeSet;

import static org.hamcrest.Matchers.anyOf;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;

public class PlainMembershipSkipTests extends ColumnarStringTestCase {

    private static final int BITS = 10;

    private static StringColumnOptions membership(StringColumnOptions.Sizes sizes, int bits) {
        return PlainStringColumnSkipperTests.plain(false, sizes).withMembershipFilter(bits);
    }

    private static BytesRef[] randomPool(int size, int length) {
        final BytesRef[] pool = new BytesRef[size];
        for (int i = 0; i < size; i++) {
            pool[i] = new BytesRef(randomAlphaOfLength(length) + i);
        }
        return pool;
    }

    public void testTermQueriesAgreeWithTheValuesWhateverTheShape() throws IOException {
        for (int round = 0; round < 10; round++) {
            final StringColumnOptions.Sizes sizes = PlainStringColumnSkipperTests.sizes(
                randomValidBlockSize(),
                randomFrom(256, 1024, 8192),
                randomFrom(32, 200, 4096)
            );
            final BytesRef[] pool = randomPool(between(2, 3000), between(0, 20));
            final BytesRef[][] docSlots = randomDocSlotsFrom(pool, between(300, 3000), randomBoolean(), randomBoolean());
            withColumn(docSlots, membership(sizes, between(1, 32)), (metadata, reader) -> {
                final StringColumnMetadata.Plain.Skipper skipper = ((StringColumnMetadata.Plain) metadata).skipper();
                if (skipper != null) {
                    assertEquals(BloomSkip.ID, skipper.kind());
                }
                for (int q = 0; q < 20; q++) {
                    final BytesRef term = randomBoolean() ? randomFrom(pool) : new BytesRef(randomAlphaOfLengthBetween(0, 24));
                    StringMatchOracle.assertMatches(docSlots, term::equals, () -> reader.matchTerm(term));
                }
                StringMatchOracle.assertMatches(docSlots, value -> true, () -> reader.matchRange(null, true, null, true));
            });
        }
    }

    public void testSegmentFilterAgreesWithTheValuesWhateverTheShape() throws IOException {
        for (int round = 0; round < 10; round++) {
            final StringColumnOptions.Sizes sizes = PlainStringColumnSkipperTests.sizes(
                randomValidBlockSize(),
                randomFrom(256, 1024, 8192),
                randomFrom(32, 200, 4096)
            );
            final BytesRef[] pool = randomPool(between(2, 3000), between(0, 20));
            final BytesRef[][] docSlots = randomDocSlotsFrom(pool, between(300, 3000), randomBoolean(), randomBoolean());
            final StringColumnOptions options = membership(sizes, between(2, 32)).withMembershipSegmentFilter(true);
            withColumn(docSlots, options, (metadata, reader) -> {
                final StringColumnMetadata.Plain.Skipper skipper = ((StringColumnMetadata.Plain) metadata).skipper();
                if (skipper != null) {
                    // The filters, or the intervals where the values are in runs.
                    assertThat(skipper.kind(), anyOf(equalTo(BloomSkip.SEGMENT_ID), equalTo(IntervalSkip.ID)));
                }
                for (int q = 0; q < 20; q++) {
                    final BytesRef term = randomBoolean() ? randomFrom(pool) : new BytesRef(randomAlphaOfLengthBetween(0, 24));
                    StringMatchOracle.assertMatches(docSlots, term::equals, () -> reader.matchTerm(term));
                }
                StringMatchOracle.assertMatches(docSlots, value -> true, () -> reader.matchRange(null, true, null, true));
            });
        }
    }

    public void testGroupFiltersAgreeWithTheValuesAcrossManyGroups() throws IOException {
        for (int round = 0; round < 5; round++) {
            final StringColumnOptions.Sizes sizes = PlainStringColumnSkipperTests.sizes(128, 256, 32);
            final BytesRef[] pool = randomPool(between(2000, 4000), between(8, 20));
            final BytesRef[][] docSlots = randomDocSlotsFrom(pool, between(3000, 4000), randomBoolean(), randomBoolean());
            final StringColumnOptions options = membership(sizes, between(2, 32)).withMembershipSegmentFilter(true);
            withColumn(docSlots, options, (metadata, reader) -> {
                final StringColumnMetadata.Plain.Skipper skipper = ((StringColumnMetadata.Plain) metadata).skipper();
                assertNotNull(skipper);
                assertEquals(BloomSkip.SEGMENT_ID, skipper.kind());
                assertThat("the column spans several groups", skipper.entryCount(), greaterThan(3 * BloomSkip.GROUP_SIZE));
                for (int q = 0; q < 30; q++) {
                    final BytesRef term = randomBoolean() ? randomFrom(pool) : new BytesRef(randomAlphaOfLengthBetween(0, 24));
                    StringMatchOracle.assertMatches(docSlots, term::equals, () -> reader.matchTerm(term));
                }
                for (int q = 0; q < 5; q++) {
                    final NavigableSet<BytesRef> terms = new TreeSet<>();
                    final int size = between(1, 40);
                    while (terms.size() < size) {
                        terms.add(randomBoolean() ? randomFrom(pool) : new BytesRef(randomAlphaOfLength(14) + terms.size()));
                    }
                    final Set<BytesRef> membership = new HashSet<>(terms);
                    StringMatchOracle.assertMatches(docSlots, terms::contains, () -> reader.matchAnyOf(terms, membership));
                }
            });
        }
    }

    /** Values that fall in runs, as the ids a node generates do: each run counts down by a few, then the counter jumps. */
    private static BytesRef[][] runsOfValues(int docs) {
        final BytesRef[][] docSlots = new BytesRef[docs][];
        long counter = between(1_000_000, 2_000_000);
        int left = 0;
        for (int doc = 0; doc < docs; doc++) {
            if (left-- <= 0) {
                counter = between(1_000_000, 90_000_000);
                left = between(20, 200);
            }
            counter -= between(1, 4);
            docSlots[doc] = new BytesRef[] { new BytesRef(String.format(Locale.ROOT, "id-%010d", counter)) };
        }
        return docSlots;
    }

    public void testIntervalsStandInForFiltersWhereValuesFallInRuns() throws IOException {
        for (int round = 0; round < 5; round++) {
            final StringColumnOptions.Sizes sizes = PlainStringColumnSkipperTests.sizes(128, 4096, 1024);
            final BytesRef[][] docSlots = runsOfValues(between(5000, 8000));
            final StringColumnOptions options = membership(sizes, between(12, 24)).withMembershipSegmentFilter(true);
            withColumn(docSlots, options, (metadata, reader) -> {
                final StringColumnMetadata.Plain.Skipper skipper = ((StringColumnMetadata.Plain) metadata).skipper();
                assertNotNull(skipper);
                assertEquals(IntervalSkip.ID, skipper.kind());
                assertThat(skipper.entryCount(), greaterThan(10));
                for (int q = 0; q < 40; q++) {
                    final BytesRef held = randomFrom(randomFrom(docSlots));
                    final BytesRef term = switch (between(0, 2)) {
                        case 0 -> held;
                        // Next to a value that is there, where an interval may hold what a chunk does not.
                        case 1 -> new BytesRef(
                            String.format(Locale.ROOT, "id-%010d", Long.parseLong(held.utf8ToString().substring(3)) + between(-2, 2))
                        );
                        case 2 -> new BytesRef(randomAlphaOfLengthBetween(0, 24));
                        default -> throw new AssertionError();
                    };
                    StringMatchOracle.assertMatches(docSlots, term::equals, () -> reader.matchTerm(term));
                }
                for (int q = 0; q < 5; q++) {
                    final NavigableSet<BytesRef> terms = new TreeSet<>();
                    final int size = between(1, 40);
                    while (terms.size() < size) {
                        terms.add(
                            randomBoolean() ? randomFrom(randomFrom(docSlots)) : new BytesRef(randomAlphaOfLength(14) + terms.size())
                        );
                    }
                    final Set<BytesRef> membership = new HashSet<>(terms);
                    StringMatchOracle.assertMatches(docSlots, terms::contains, () -> reader.matchAnyOf(terms, membership));
                }
                StringMatchOracle.assertMatches(docSlots, value -> true, () -> reader.matchRange(null, true, null, true));
            });
        }
    }

    public void testOverlappingRunsKeepIntervalsWithSmallFilters() throws IOException {
        for (int round = 0; round < 3; round++) {
            final StringColumnOptions.Sizes sizes = PlainStringColumnSkipperTests.sizes(128, 4096, 1024);
            final int streams = between(4, 8);
            final int docs = between(20_000, 30_000);
            final long[] counters = new long[streams];
            Arrays.fill(counters, 9_000_000_000L);
            final BytesRef[][] docSlots = new BytesRef[docs][];
            int doc = 0;
            while (doc < docs) {
                final int stream = between(0, streams - 1);
                for (int left = between(20, 200); left > 0 && doc < docs; left--) {
                    counters[stream] -= between(1, 4);
                    docSlots[doc++] = new BytesRef[] { new BytesRef(String.format(Locale.ROOT, "id-%010d", counters[stream])) };
                }
            }
            final StringColumnOptions options = membership(sizes, 16).withMembershipSegmentFilter(true);
            withColumnAndSkipIndex(docSlots, options, (metadata, reader, skipIndex) -> {
                final StringColumnMetadata.Plain.Skipper skipper = ((StringColumnMetadata.Plain) metadata).skipper();
                assertNotNull(skipper);
                assertEquals(IntervalSkip.ID, skipper.kind());
                assertTrue(new IntervalSkipReader(skipper, docSlots.length, skipIndex).hasFilters());
                for (int q = 0; q < 60; q++) {
                    final BytesRef held = randomFrom(randomFrom(docSlots));
                    final BytesRef term = switch (between(0, 2)) {
                        case 0 -> held;
                        case 1 -> new BytesRef(
                            String.format(Locale.ROOT, "id-%010d", Long.parseLong(held.utf8ToString().substring(3)) + between(-3, 3))
                        );
                        case 2 -> new BytesRef(randomAlphaOfLengthBetween(0, 24));
                        default -> throw new AssertionError();
                    };
                    StringMatchOracle.assertMatches(docSlots, term::equals, () -> reader.matchTerm(term));
                }
                for (int q = 0; q < 5; q++) {
                    final NavigableSet<BytesRef> terms = new TreeSet<>();
                    final int size = between(1, 40);
                    while (terms.size() < size) {
                        terms.add(
                            randomBoolean() ? randomFrom(randomFrom(docSlots)) : new BytesRef(randomAlphaOfLength(14) + terms.size())
                        );
                    }
                    final Set<BytesRef> membership = new HashSet<>(terms);
                    StringMatchOracle.assertMatches(docSlots, terms::contains, () -> reader.matchAnyOf(terms, membership));
                }
            });
        }
    }

    public void testIntervalsSurviveValuesFromElsewhereInTheRuns() throws IOException {
        final StringColumnOptions.Sizes sizes = PlainStringColumnSkipperTests.sizes(128, 4096, 1024);
        final int docs = between(8000, 12000);
        final BytesRef[][] docSlots = new BytesRef[docs][];
        long counter = 9_000_000_000L;
        for (int doc = 0; doc < docs; doc++) {
            if (doc > 0 && randomInt(99) == 0) {
                // A document that was updated: its id is one from far back in the column.
                docSlots[doc] = docSlots[between(0, doc - 1)];
            } else {
                counter -= between(1, 4);
                docSlots[doc] = new BytesRef[] { new BytesRef(String.format(Locale.ROOT, "id-%010d", counter)) };
            }
        }
        final StringColumnOptions options = membership(sizes, 16).withMembershipSegmentFilter(true);
        withColumn(docSlots, options, (metadata, reader) -> {
            final StringColumnMetadata.Plain.Skipper skipper = ((StringColumnMetadata.Plain) metadata).skipper();
            assertNotNull(skipper);
            assertEquals(IntervalSkip.ID, skipper.kind());
            for (int q = 0; q < 60; q++) {
                final BytesRef term = randomBoolean()
                    ? randomFrom(randomFrom(docSlots))
                    : new BytesRef(String.format(Locale.ROOT, "id-%010d", 9_000_000_000L - between(0, 50_000)));
                StringMatchOracle.assertMatches(docSlots, term::equals, () -> reader.matchTerm(term));
            }
        });
    }

    public void testValuesInNoOrderKeepTheirFilters() throws IOException {
        final StringColumnOptions.Sizes sizes = PlainStringColumnSkipperTests.sizes(128, 4096, 1024);
        final BytesRef[][] docSlots = runsOfValues(6000);
        final List<BytesRef[]> shuffled = new ArrayList<>(Arrays.asList(docSlots));
        Collections.shuffle(shuffled, random());
        final BytesRef[][] shuffledSlots = shuffled.toArray(new BytesRef[0][]);
        withColumn(shuffledSlots, membership(sizes, 16).withMembershipSegmentFilter(true), (metadata, reader) -> {
            final StringColumnMetadata.Plain.Skipper skipper = ((StringColumnMetadata.Plain) metadata).skipper();
            assertNotNull(skipper);
            assertThat(skipper.kind(), anyOf(equalTo(BloomSkip.SEGMENT_ID), equalTo(IntervalSkip.ID)));
            final BytesRef term = randomFrom(randomFrom(shuffledSlots));
            StringMatchOracle.assertMatches(shuffledSlots, term::equals, () -> reader.matchTerm(term));
        });
    }

    public void testSetQueriesAgreeWithTheValuesWhateverTheSizeOfTheSet() throws IOException {
        for (int round = 0; round < 5; round++) {
            final StringColumnOptions.Sizes sizes = PlainStringColumnSkipperTests.sizes(128, randomFrom(512, 2048), randomFrom(32, 128));
            final BytesRef[] pool = randomPool(between(50, 2000), between(1, 12));
            final BytesRef[][] docSlots = randomDocSlotsFrom(pool, between(500, 4000), randomBoolean(), randomBoolean());
            withColumn(docSlots, membership(sizes, between(6, 24)), (metadata, reader) -> {
                final StringColumnMetadata.Plain.Skipper skipper = ((StringColumnMetadata.Plain) metadata).skipper();
                assertNotNull(skipper);
                for (int q = 0; q < 15; q++) {
                    // Sizes either side of the entry count, where the filters are put to the query or not.
                    final int size = randomFrom(1, 2, between(1, skipper.entryCount()), skipper.entryCount() + 1, between(1, 300));
                    final NavigableSet<BytesRef> terms = new TreeSet<>();
                    final boolean absent = randomBoolean();
                    while (terms.size() < size) {
                        terms.add(absent ? new BytesRef(randomAlphaOfLength(14) + terms.size()) : randomFrom(pool));
                        if (absent == false && terms.size() == pool.length) {
                            break;
                        }
                    }
                    final Set<BytesRef> membership = new HashSet<>(terms);
                    StringMatchOracle.assertMatches(docSlots, terms::contains, () -> reader.matchAnyOf(terms, membership));
                }
            });
        }
    }

    public void testASetOfTermsNoChunkHoldsIsAnsweredWithoutReadingAChunk() throws IOException {
        final StringColumnOptions.Sizes sizes = PlainStringColumnSkipperTests.sizes(128, 4096, 256);
        final BytesRef[] pool = randomPool(4000, 12);
        final BytesRef[][] docSlots = randomDocSlotsFrom(pool, 4000, false, false);
        final long[] seeks = new long[2];
        for (int arm = 0; arm < 2; arm++) {
            final int index = arm;
            final Counter counted = new Counter();
            withColumnAndSkipIndex(
                docSlots,
                arm == 0 ? membership(sizes, 64) : PlainStringColumnSkipperTests.plain(false, sizes),
                directory -> new SeekCountingDirectory(directory, counted),
                (metadata, reader, skip) -> {
                    final long before = counted.get();
                    int rejected = 0;
                    for (int q = 0; q < 10; q++) {
                        final NavigableSet<BytesRef> terms = new TreeSet<>();
                        for (int t = 0; t < 4; t++) {
                            terms.add(new BytesRef(randomAlphaOfLength(12) + t));
                        }
                        final DocIdSetIterator matches = reader.matchAnyOf(terms, new HashSet<>(terms));
                        assertEquals(DocIdSetIterator.NO_MORE_DOCS, matches.nextDoc());
                        // A filter may pass an absent term, so most queries, not all, are rejected.
                        if (matches.cost() == 0L) {
                            rejected++;
                        }
                    }
                    if (index == 0) {
                        assertThat(rejected, greaterThan(5));
                    }
                    seeks[index] = counted.get() - before;
                }
            );
        }
        assertThat("seeks without the filter " + seeks[1] + ", with " + seeks[0], seeks[1], greaterThan(seeks[0] * 4));
    }

    public void testTheFiltersAreOfferedOnlyToQueriesWhoseTermsTheyPayFor() throws IOException {
        final StringColumnOptions.Sizes sizes = PlainStringColumnSkipperTests.sizes(128, 2048, 64);
        final BytesRef[] pool = randomPool(2000, 10);
        final BytesRef[][] docSlots = randomDocSlotsFrom(pool, 3000, false, false);
        final long numValues = Arrays.stream(docSlots).mapToLong(slots -> slots.length).sum();
        withColumnAndSkipIndex(docSlots, membership(sizes, BITS), (metadata, reader, skipIndex) -> {
            final StringColumnMetadata.Plain.Skipper skipper = ((StringColumnMetadata.Plain) metadata).skipper();
            assertNotNull(skipper);
            final PlainSkipKind.Reader bounds = PlainSkipKind.forId(skipper.kind()).newReader(skipper, numValues, skipIndex);
            final int limit = Math.min(skipper.entryCount(), BloomSkip.ANY_OF_MAX_TERMS);
            assertTrue(bounds.mayExclude(PlainSkipQuery.term(pool[0])));
            assertTrue(bounds.mayExclude(PlainSkipQuery.anyOf(Arrays.asList(pool).subList(0, limit))));
            assertFalse(bounds.mayExclude(PlainSkipQuery.anyOf(Arrays.asList(pool).subList(0, limit + 1))));
            assertFalse(bounds.mayExclude(PlainSkipQuery.anyOf(List.of())));
            assertFalse(bounds.mayExclude(PlainSkipQuery.range(pool[0], true, pool[1], true)));
            assertFalse(bounds.mayExclude(PlainSkipQuery.prefix(pool[0])));
            // A null query, which a dictionary column passes when no escape can match, offers nothing to probe.
            assertFalse(bounds.mayExclude(null));
        });
    }

    public void testAFilterIsSizedForTheDistinctValuesOfItsChunk() throws IOException {
        final StringColumnOptions.Sizes sizes = PlainStringColumnSkipperTests.sizes(128, 1 << 20, 100);
        final long[] filterBytes = new long[2];
        final int[] entries = new int[2];
        for (int arm = 0; arm < 2; arm++) {
            final int index = arm;
            // Every chunk of 100 values holds at most 10 distinct ones in the first column, and 100 in the second.
            final BytesRef[] pool = randomPool(arm == 0 ? 10 : 5000, 10);
            final BytesRef[][] docSlots = randomDocSlotsFrom(pool, 3000, false, false);
            withColumn(docSlots, membership(sizes, BITS), (metadata, reader) -> {
                final StringColumnMetadata.Plain.Skipper skipper = ((StringColumnMetadata.Plain) metadata).skipper();
                assertNotNull(skipper);
                filterBytes[index] = skipper.payloadLength();
                entries[index] = skipper.entryCount();
                assertEquals(
                    "the region is the directory and the filters",
                    (long) BloomSkip.ENTRY_BYTES * skipper.entryCount() + skipper.payloadLength(),
                    skipper.regionLength()
                );
            });
        }
        assertEquals("10 values fit one bucket of 32 bytes", 32L * entries[0], filterBytes[0]);
        assertThat("100 distinct values take more than one bucket", filterBytes[1], greaterThan(32L * entries[1]));
    }

    public void testARepeatThatOpensAChunkIsStillFound() throws IOException {
        final StringColumnOptions.Sizes sizes = PlainStringColumnSkipperTests.sizes(128, 4096, 64);
        final BytesRef[] pool = randomPool(6, 8);
        final BytesRef[][] docSlots = new BytesRef[1500][];
        int value = 0;
        for (int doc = 0; doc < docSlots.length; doc++) {
            if (doc % 200 == 0) {
                value = (value + between(1, pool.length - 1)) % pool.length;
            }
            docSlots[doc] = new BytesRef[] { pool[value] };
        }
        withColumn(docSlots, membership(sizes, BITS), (metadata, reader) -> {
            assertNotNull(((StringColumnMetadata.Plain) metadata).skipper());
            for (BytesRef term : pool) {
                StringMatchOracle.assertMatches(docSlots, term::equals, () -> reader.matchTerm(term));
            }
        });
    }

    public void testATermNoChunkHoldsIsAnsweredWithoutReadingAChunk() throws IOException {
        final StringColumnOptions.Sizes sizes = PlainStringColumnSkipperTests.sizes(128, 4096, 256);
        final BytesRef[] pool = randomPool(4000, 12);
        final BytesRef[][] docSlots = randomDocSlotsFrom(pool, 4000, false, false);
        final long[] seeks = new long[2];
        for (int arm = 0; arm < 2; arm++) {
            final int index = arm;
            final Counter counted = new Counter();
            withColumnAndSkipIndex(
                docSlots,
                arm == 0 ? membership(sizes, 64) : PlainStringColumnSkipperTests.plain(false, sizes),
                directory -> new SeekCountingDirectory(directory, counted),
                (metadata, reader, skip) -> {
                    assertEquals(index == 0, ((StringColumnMetadata.Plain) metadata).skipper() != null);
                    final long before = counted.get();
                    int rejected = 0;
                    for (int q = 0; q < 20; q++) {
                        final DocIdSetIterator matches = reader.matchTerm(new BytesRef(randomAlphaOfLength(12) + q));
                        assertEquals(DocIdSetIterator.NO_MORE_DOCS, matches.nextDoc());
                        // A filter may pass an absent term, so most queries, not all, are rejected.
                        if (matches.cost() == 0L) {
                            rejected++;
                        }
                    }
                    if (index == 0) {
                        assertThat(rejected, greaterThan(10));
                    }
                    seeks[index] = counted.get() - before;
                }
            );
        }
        assertThat("seeks without the filter " + seeks[1] + ", with " + seeks[0], seeks[1], greaterThan(seeks[0] * 4));
    }

    public void testAColumnWhoseValuesAscendKeepsItsOwnOrderAndWritesNoFilter() throws IOException {
        final BytesRef[] pool = PlainSkipTestValues.sortedPool(500);
        final BytesRef[][] docSlots = new BytesRef[2000][];
        for (int doc = 0; doc < docSlots.length; doc++) {
            docSlots[doc] = new BytesRef[] { pool[doc * pool.length / docSlots.length] };
        }
        withColumn(docSlots, membership(PlainStringColumnSkipperTests.sizes(128, 256, 64), BITS), (metadata, reader) -> {
            assertNull(((StringColumnMetadata.Plain) metadata).skipper());
            assertTrue(metadata.valuesSorted());
            final BytesRef term = pool[between(0, pool.length - 1)];
            StringMatchOracle.assertMatches(docSlots, term::equals, () -> reader.matchTerm(term));
        });
    }

    public void testAColumnWhoseValuesAscendLeavesNothingInTheSkipIndex() throws IOException {
        final BytesRef[] pool = PlainSkipTestValues.sortedPool(500);
        final BytesRef[][] docSlots = new BytesRef[2000][];
        for (int doc = 0; doc < docSlots.length; doc++) {
            docSlots[doc] = new BytesRef[] { pool[doc * pool.length / docSlots.length] };
        }
        final StringColumnOptions.Sizes sizes = PlainStringColumnSkipperTests.sizes(128, 256, 64);
        final long[] bytes = new long[2];
        withColumnAndSkipIndex(docSlots, membership(sizes, BITS), (metadata, reader, skip) -> bytes[0] = skip.length());
        withColumnAndSkipIndex(
            docSlots,
            PlainStringColumnSkipperTests.plain(false, sizes),
            (metadata, reader, skip) -> bytes[1] = skip.length()
        );
        assertEquals(bytes[1], bytes[0]);
    }

    public void testValuesThatAscendForAWhileAndThenDoNotStillGetTheirFilters() throws IOException {
        final StringColumnOptions.Sizes sizes = PlainStringColumnSkipperTests.sizes(128, 256, 64);
        final BytesRef[] pool = PlainSkipTestValues.sortedPool(1500);
        final BytesRef[][] docSlots = new BytesRef[3000][];
        final int turn = between(3, 2999);
        for (int doc = 0; doc < docSlots.length; doc++) {
            // Ascending until the turn, then back to the start, so the filters waiting for a sorted column are wanted.
            docSlots[doc] = new BytesRef[] { pool[(doc < turn ? doc : doc - turn) / 2] };
        }
        withColumn(docSlots, membership(sizes, BITS), (metadata, reader) -> {
            assertFalse(metadata.valuesSorted());
            assertEquals(BloomSkip.ID, ((StringColumnMetadata.Plain) metadata).skipper().kind());
            for (int q = 0; q < 20; q++) {
                final BytesRef term = randomBoolean() ? randomFrom(pool) : new BytesRef(randomAlphaOfLengthBetween(0, 12));
                StringMatchOracle.assertMatches(docSlots, term::equals, () -> reader.matchTerm(term));
            }
        });
    }

    public void testDescendingValuesKeepTheirFilters() throws IOException {
        final StringColumnOptions.Sizes sizes = PlainStringColumnSkipperTests.sizes(128, 256, 64);
        final BytesRef[] pool = PlainSkipTestValues.sortedPool(500);
        final BytesRef[][] docSlots = new BytesRef[2000][];
        for (int doc = 0; doc < docSlots.length; doc++) {
            docSlots[doc] = new BytesRef[] { pool[pool.length - 1 - doc * pool.length / docSlots.length] };
        }
        withColumn(docSlots, membership(sizes, BITS), (metadata, reader) -> {
            assertEquals(BloomSkip.ID, ((StringColumnMetadata.Plain) metadata).skipper().kind());
            for (int q = 0; q < 20; q++) {
                final BytesRef term = randomBoolean() ? randomFrom(pool) : new BytesRef(randomAlphaOfLengthBetween(0, 12));
                StringMatchOracle.assertMatches(docSlots, term::equals, () -> reader.matchTerm(term));
            }
        });
    }

    public void testAColumnOfOneChunkWritesNoFilter() throws IOException {
        final BytesRef[] pool = randomPool(20, 5);
        final BytesRef[][] docSlots = randomDocSlotsFrom(pool, 30, false, false);
        withColumn(docSlots, membership(StringColumnOptions.DEFAULT_SIZES, BITS), (metadata, reader) -> {
            assertNull(((StringColumnMetadata.Plain) metadata).skipper());
        });
    }

    public void testBoundsTakePrecedenceOverFilters() throws IOException {
        final BytesRef[] pool = PlainSkipTestValues.sortedPool(500);
        final BytesRef[][] docSlots = new BytesRef[2000][];
        for (int doc = 0; doc < docSlots.length; doc++) {
            docSlots[doc] = new BytesRef[] { pool[doc * pool.length / docSlots.length] };
        }
        final StringColumnOptions options = PlainStringColumnSkipperTests.plain(true, PlainStringColumnSkipperTests.sizes(128, 256, 64))
            .withMembershipFilter(BITS);
        withColumn(docSlots, options, (metadata, reader) -> {
            assertEquals(SortedSeparatorsSkip.ID, ((StringColumnMetadata.Plain) metadata).skipper().kind());
        });
    }

    public void testEntriesCoverTheSlotsInOrder() throws IOException {
        final StringColumnOptions.Sizes sizes = PlainStringColumnSkipperTests.sizes(128, 2048, 128);
        final BytesRef[] pool = randomPool(3000, 10);
        final BytesRef[][] docSlots = randomDocSlotsFrom(pool, 2500, true, true);
        withColumnAndSkipIndex(docSlots, membership(sizes, BITS), (metadata, reader, skip) -> {
            final StringColumnMetadata.Plain column = (StringColumnMetadata.Plain) metadata;
            final StringColumnMetadata.Plain.Skipper skipper = column.skipper();
            assertNotNull(skipper);
            final PlainSkipKind.Reader entries = PlainSkipKind.forId(skipper.kind()).newReader(skipper, column.values().numValues(), skip);
            assertTrue(entries.entryCount() > 1);
            assertEquals(0L, entries.firstSlot(0));
            for (int entry = 0; entry < entries.entryCount(); entry++) {
                assertEquals(entry == 0 ? 0L : entries.endSlot(entry - 1), entries.firstSlot(entry));
                assertEquals(entry, entries.entryOf(entries.firstSlot(entry)));
                assertEquals(entry, entries.entryOf(entries.endSlot(entry) - 1));
            }
            assertEquals(column.values().numValues(), entries.endSlot(entries.entryCount() - 1));
        });
    }

    public void testNegativeBitsAreRefused() {
        expectThrows(IllegalArgumentException.class, () -> StringColumnOptions.DEFAULT.withMembershipFilter(-1));
        assertEquals(0, StringColumnOptions.DEFAULT.membershipBitsPerValue());
    }

    private static BytesRef[][] randomDocSlotsFrom(BytesRef[] pool, int maxDoc, boolean sparse, boolean multiValuedWithNulls) {
        final BytesRef[][] docSlots = new BytesRef[maxDoc][];
        for (int doc = 0; doc < maxDoc; doc++) {
            if (sparse && randomInt(3) == 0) {
                continue;
            }
            final BytesRef[] slots = new BytesRef[multiValuedWithNulls ? between(0, 4) : 1];
            for (int slot = 0; slot < slots.length; slot++) {
                slots[slot] = multiValuedWithNulls && randomInt(9) == 0 ? null : randomFrom(pool);
            }
            docSlots[doc] = slots;
        }
        return docSlots;
    }

    private static int randomValidBlockSize() {
        return ColumnarTestUtils.randomValidBlockSize();
    }
}
