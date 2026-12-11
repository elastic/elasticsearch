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

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.NavigableSet;
import java.util.TreeSet;

import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

public class PlainStringColumnChunkRangeTests extends ColumnarStringTestCase {

    private static final int GROUPS = 20;
    private static final int PER_GROUP = 640;

    public void testQueriesOnAClusteredColumnAgreeWithItsValues() throws IOException {
        for (int round = 0; round < 4; round++) {
            final BytesRef[] pool = pool();
            final BytesRef[][] docSlots = clustered(pool, randomBoolean(), randomBoolean(), randomBoolean());
            final StringColumnOptions.Sizes sizes = PlainStringColumnSkipperTests.sizes(randomFrom(128, 256, 512), randomFrom(1024, 4096));
            withColumn(docSlots, adaptive(sizes), (metadata, reader) -> {
                assertEquals(ChunkRangeSkip.ID, skipperOf(metadata).kind());
                assertFalse(reader.valuesSorted());
                StringMatchOracle.checkRandomQueries(reader, docSlots, pool, 30);
            });
            withColumn(docSlots, adaptive(sizes).withAdaptivePlainSkipIndex(false), (metadata, reader) -> {
                assertNull(skipperOf(metadata));
                StringMatchOracle.checkRandomQueries(reader, docSlots, pool, 30);
            });
        }
    }

    public void testChunksRuledOutAreNotReadFromTheDataFile() throws IOException {
        final BytesRef[] pool = pool();
        final BytesRef[][] docSlots = clustered(pool, false, false, false);
        final BytesRef term = docSlots[between(0, docSlots.length - 1)][0];
        final long[] seeks = new long[2];
        for (int arm = 0; arm < 2; arm++) {
            final Counter counter = new Counter();
            final int index = arm;
            withColumnAndSkipIndex(
                docSlots,
                adaptive(PlainStringColumnSkipperTests.sizes(128, 1024)).withAdaptivePlainSkipIndex(arm == 0),
                directory -> new SeekCountingDirectory(directory, counter),
                (metadata, reader, skip) -> {
                    final long before = counter.get();
                    assertEquals(StringMatchOracle.expected(docSlots, term::equals), StringMatchOracle.matched(reader.matchTerm(term)));
                    seeks[index] = counter.get() - before;
                }
            );
        }
        assertThat("with the bounds " + seeks[0] + ", without " + seeks[1], seeks[1], greaterThan(seeks[0] * 2));
    }

    public void testChunksRuledOutByAnyOfAreNotReadFromTheDataFile() throws IOException {
        final BytesRef[] pool = pool();
        final BytesRef[][] docSlots = clustered(pool, false, false, false);
        final NavigableSet<BytesRef> terms = new TreeSet<>();
        for (int i = between(1, 3); i > 0; i--) {
            terms.add(docSlots[between(0, docSlots.length - 1)][0]);
        }
        final long[] seeks = new long[2];
        for (int arm = 0; arm < 2; arm++) {
            final Counter counter = new Counter();
            final int index = arm;
            withColumnAndSkipIndex(
                docSlots,
                adaptive(PlainStringColumnSkipperTests.sizes(128, 1024)).withAdaptivePlainSkipIndex(arm == 0),
                directory -> new SeekCountingDirectory(directory, counter),
                (metadata, reader, skip) -> {
                    final long before = counter.get();
                    assertEquals(
                        StringMatchOracle.expected(docSlots, terms::contains),
                        StringMatchOracle.matched(reader.matchAnyOf(terms, terms))
                    );
                    seeks[index] = counter.get() - before;
                }
            );
        }
        assertThat("with the bounds " + seeks[0] + ", without " + seeks[1], seeks[1], greaterThan(seeks[0] * 2));
    }

    public void testAnAnyOfThatNoChunkCanBeRuledOutForMatchesItsValues() throws IOException {
        final BytesRef[] pool = pool();
        final BytesRef[][] docSlots = clustered(pool, randomBoolean(), randomBoolean(), randomBoolean());
        final NavigableSet<BytesRef> terms = new TreeSet<>(Arrays.asList(pool));
        withColumn(docSlots, adaptive(PlainStringColumnSkipperTests.sizes(128, 1024)), (metadata, reader) -> {
            assertEquals(ChunkRangeSkip.ID, skipperOf(metadata).kind());
            assertEquals(StringMatchOracle.expected(docSlots, terms::contains), StringMatchOracle.matched(reader.matchAnyOf(terms, terms)));
        });
    }

    public void testAdvancingOverAClusteredColumnLandsOnTheNextMatch() throws IOException {
        final BytesRef[] pool = pool();
        final BytesRef[][] docSlots = clustered(pool, randomBoolean(), randomBoolean(), randomBoolean());
        withColumn(docSlots, adaptive(PlainStringColumnSkipperTests.sizes(128, 1024)), (metadata, reader) -> {
            assertEquals(ChunkRangeSkip.ID, skipperOf(metadata).kind());
            for (int round = 0; round < 10; round++) {
                final BytesRef term = randomFrom(pool);
                assertAdvances(StringMatchOracle.expected(docSlots, term::equals), reader.matchTerm(term));

                final BytesRef other = randomFrom(pool);
                final BytesRef lower = term.compareTo(other) <= 0 ? term : other;
                final BytesRef upper = term.compareTo(other) <= 0 ? other : term;
                assertAdvances(
                    StringMatchOracle.expected(docSlots, value -> StringMatchOracle.inRange(value, lower, true, upper, true)),
                    reader.matchRange(lower, true, upper, true)
                );

                final BytesRef prefix = new BytesRef(term.bytes, term.offset, between(1, term.length));
                assertAdvances(
                    StringMatchOracle.expected(docSlots, value -> StringMatchOracle.startsWith(value, prefix)),
                    reader.matchPrefix(prefix)
                );

                final NavigableSet<BytesRef> terms = new TreeSet<>(List.of(term, other));
                assertAdvances(StringMatchOracle.expected(docSlots, terms::contains), reader.matchAnyOf(terms, terms));
            }
        });
    }

    private static void assertAdvances(List<Integer> expected, DocIdSetIterator iterator) throws IOException {
        int doc = -1;
        while (doc != DocIdSetIterator.NO_MORE_DOCS) {
            final boolean step = randomBoolean();
            final int target = step ? doc + 1 : doc + between(1, 2 * PER_GROUP);
            doc = step ? iterator.nextDoc() : iterator.advance(target);
            final int found = Collections.binarySearch(expected, target);
            final int next = found >= 0 ? found : -found - 1;
            assertEquals("from " + target, next < expected.size() ? expected.get(next) : DocIdSetIterator.NO_MORE_DOCS, doc);
        }
    }

    public void testTheBoundsOfAChunkKeepAsManyBytesAsTheOptionSays() throws IOException {
        final BytesRef[] pool = new BytesRef[GROUPS * 8];
        for (int i = 0; i < pool.length; i++) {
            pool[i] = new BytesRef(String.format(Locale.ROOT, "value-%04d-%s", i, randomAlphaOfLength(300)));
        }
        final BytesRef[][] docSlots = clustered(pool, false, false, false);
        final StringColumnOptions.Sizes sizes = PlainStringColumnSkipperTests.sizes(128, 1024);
        final long[] payload = new long[2];
        final int[] bytes = { AdaptivePlainSkip.MIN_BOUND_BYTES, AdaptivePlainSkip.MAX_BOUND_BYTES };
        for (int arm = 0; arm < 2; arm++) {
            final int index = arm;
            withColumn(
                docSlots,
                adaptive(sizes).withAdaptivePlainSkip(AdaptivePlainSkip.DEFAULT.withBoundBytes(bytes[arm])),
                (metadata, reader) -> {
                    assertEquals(ChunkRangeSkip.ID, skipperOf(metadata).kind());
                    payload[index] = skipperOf(metadata).payloadLength();
                    StringMatchOracle.checkRandomQueries(reader, docSlots, pool, 30);
                }
            );
        }
        assertThat(
            "with " + bytes[1] + " bytes " + payload[1] + ", with " + bytes[0] + " " + payload[0],
            payload[1],
            greaterThan(payload[0])
        );
    }

    public void testAColumnWhoseChunksAllLookAlikeRecordsARejection() throws IOException {
        final BytesRef[] pool = pool();
        final BytesRef[][] docSlots = new BytesRef[GROUPS * PER_GROUP][];
        for (int doc = 0; doc < docSlots.length; doc++) {
            docSlots[doc] = new BytesRef[] { randomFrom(pool) };
        }
        withColumn(docSlots, adaptive(PlainStringColumnSkipperTests.sizes(128, 4096)), (metadata, reader) -> {
            assertEquals(StringColumnMetadata.Plain.Skipper.REJECTION, skipperOf(metadata));
            StringMatchOracle.checkRandomQueries(reader, docSlots, pool, 20);
        });
    }

    public void testAColumnInOrderKeepsItsSortedSearchAndRecordsNothing() throws IOException {
        final BytesRef[] pool = pool();
        final BytesRef[][] docSlots = new BytesRef[GROUPS * PER_GROUP][];
        for (int doc = 0; doc < docSlots.length; doc++) {
            docSlots[doc] = new BytesRef[] { pool[(int) ((long) doc * pool.length / docSlots.length)] };
        }
        withColumn(docSlots, adaptive(PlainStringColumnSkipperTests.sizes(128, 4096)), (metadata, reader) -> {
            assertNull(skipperOf(metadata));
            assertTrue(reader.valuesSorted());
            StringMatchOracle.checkRandomQueries(reader, docSlots, pool, 20);
        });
    }

    public void testAFieldInTheIndexSortKeepsItsSeparators() throws IOException {
        final BytesRef[] pool = pool();
        final BytesRef[][] docSlots = new BytesRef[GROUPS * PER_GROUP][];
        for (int doc = 0; doc < docSlots.length; doc++) {
            docSlots[doc] = new BytesRef[] { pool[pool.length - 1 - (int) ((long) doc * pool.length / docSlots.length)] };
        }
        final StringColumnOptions options = adaptive(PlainStringColumnSkipperTests.sizes(128, 4096)).withPlainSkipIndex(true);
        withColumn(docSlots, options, (metadata, reader) -> assertEquals(SortedSeparatorsSkip.ID, skipperOf(metadata).kind()));
    }

    public void testNoColumnHoldsMoreEntriesThanTheBoundSays() throws IOException {
        for (int round = 0; round < 30; round++) {
            final int valuesPerBlock = randomFrom(128, 256, 512);
            final int chunkBytes = randomFrom(64, 256, 1024, 4096);
            final int maxValues = randomFrom(valuesPerBlock, valuesPerBlock * 2, valuesPerBlock * 3, 16384);
            final int maxLength = randomFrom(0, 1, 8, chunkBytes / 2, chunkBytes);
            final int shape = between(0, 3);
            final BytesRef[][] docSlots = new BytesRef[between(1, 4000)][];
            BytesRef previous = new BytesRef(randomAlphaOfLength(between(0, maxLength)));
            for (int doc = 0; doc < docSlots.length; doc++) {
                if (randomInt(9) == 0) {
                    continue;
                }
                final BytesRef[] slots = new BytesRef[shape == 3 ? between(1, 4) : 1];
                for (int slot = 0; slot < slots.length; slot++) {
                    if (randomInt(14) == 0) {
                        slots[slot] = null;
                    } else if (shape == 1 && randomBoolean()) {
                        slots[slot] = previous;
                    } else {
                        final int length = shape == 2 ? randomFrom(0, maxLength) : between(0, maxLength);
                        previous = new BytesRef(randomAlphaOfLength(length));
                        slots[slot] = previous;
                    }
                }
                docSlots[doc] = slots;
            }
            final StringColumnOptions.Sizes sizes = PlainStringColumnSkipperTests.sizes(valuesPerBlock, chunkBytes, maxValues);
            final SkipEligibility keepEverything = new SkipEligibility(256, 1, 1.0, 1, 1.0);
            final StringColumnOptions options = adaptive(sizes).withAdaptivePlainSkip(
                AdaptivePlainSkip.DEFAULT.withEligibility(keepEverything)
            );
            withColumn(docSlots, options, (metadata, reader) -> {
                final StringColumnMetadata.Plain plain = (StringColumnMetadata.Plain) metadata;
                final long bound = SkipEligibility.maxEntries(plain.numValues(), plain.maxLength(), sizes.plainChunks(), valuesPerBlock);
                assertThat((long) plain.values().chunks().numChunks(), lessThanOrEqualTo(bound));
                if (plain.skipper() != null) {
                    assertThat((long) plain.skipper().entryCount(), lessThanOrEqualTo(bound));
                }
            });
        }
    }

    private static StringColumnOptions adaptive(StringColumnOptions.Sizes sizes) {
        return PlainStringColumnSkipperTests.plain(false, sizes).withAdaptivePlainSkipIndex(true);
    }

    private static StringColumnMetadata.Plain.Skipper skipperOf(StringColumnMetadata metadata) {
        return ((StringColumnMetadata.Plain) metadata).skipper();
    }

    private static BytesRef[] pool() {
        final BytesRef[] pool = new BytesRef[GROUPS * 8];
        for (int i = 0; i < pool.length; i++) {
            pool[i] = new BytesRef(String.format(Locale.ROOT, "value-%04d-%s", i, randomAlphaOfLength(between(0, 12))));
        }
        return pool;
    }

    /** Documents in groups, each drawing from its own eight values of the pool, with the groups in a random order. */
    private static BytesRef[][] clustered(BytesRef[] pool, boolean multiValued, boolean nulls, boolean sparse) {
        final List<Integer> groups = new ArrayList<>();
        for (int group = 0; group < GROUPS; group++) {
            groups.add(group);
        }
        Collections.shuffle(groups, random());
        final BytesRef[][] docSlots = new BytesRef[GROUPS * PER_GROUP][];
        for (int doc = 0; doc < docSlots.length; doc++) {
            if (sparse && randomInt(9) == 0) {
                continue;
            }
            final int first = groups.get(doc / PER_GROUP) * 8;
            final BytesRef[] slots = new BytesRef[multiValued ? between(1, 3) : 1];
            Arrays.setAll(slots, i -> nulls && randomInt(19) == 0 ? null : pool[first + between(0, 7)]);
            docSlots[doc] = slots;
        }
        return docSlots;
    }
}
