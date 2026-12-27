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
import static org.hamcrest.Matchers.greaterThanOrEqualTo;

public class PlainStringColumnChunkRangeTests extends ColumnarStringTestCase {

    private static final int GROUPS = 20;
    private static final int PER_GROUP = 640;

    public void testQueriesOnAClusteredColumnAgreeWithItsValues() throws IOException {
        for (int round = 0; round < 4; round++) {
            final BytesRef[] pool = pool();
            final BytesRef[][] docSlots = clustered(pool, randomBoolean(), randomBoolean());
            final StringColumnOptions.Sizes sizes = PlainStringColumnSkipperTests.sizes(randomFrom(128, 256, 512), randomFrom(1024, 4096));
            withColumn(docSlots, withBounds(sizes), (metadata, reader) -> {
                assertEquals(ChunkRangeSkip.ID, chunkRangesOf(metadata).kind());
                assertFalse(reader.valuesSorted());
                StringMatchOracle.checkRandomQueries(reader, docSlots, pool, 30);
            });
            withColumn(docSlots, withBounds(sizes).withChunkRanges(false), (metadata, reader) -> {
                assertNull(skipperOf(metadata));
                assertNull(chunkRangesOf(metadata));
                StringMatchOracle.checkRandomQueries(reader, docSlots, pool, 30);
            });
        }
    }

    public void testChunksRuledOutAreNotReadFromTheDataFile() throws IOException {
        final BytesRef[] pool = pool();
        final BytesRef[][] docSlots = clustered(pool, false, false);
        final BytesRef term = docSlots[between(0, docSlots.length - 1)][0];
        final NavigableSet<BytesRef> terms = new TreeSet<>(List.of(term));
        final StringColumnOptions.Sizes sizes = PlainStringColumnSkipperTests.sizes(128, 1024);
        // Written with no region, with the bounds of the chunks, and with the bounds and the filters of the chunks.
        final StringColumnOptions[] arms = {
            withBounds(sizes).withChunkRanges(false),
            withBounds(sizes),
            withBounds(sizes).withMembershipFilter(10) };
        final long[] termSeeks = new long[arms.length];
        final long[] anyOfSeeks = new long[arms.length];
        final long[] rangeSeeks = new long[arms.length];
        final long[] prefixSeeks = new long[arms.length];
        for (int arm = 0; arm < arms.length; arm++) {
            final Counter counter = new Counter();
            final int index = arm;
            withColumnAndSkipIndex(
                docSlots,
                arms[arm],
                directory -> new SeekCountingDirectory(directory, counter),
                (metadata, reader, skip) -> {
                    long before = counter.get();
                    assertEquals(StringMatchOracle.expected(docSlots, term::equals), StringMatchOracle.matched(reader.matchTerm(term)));
                    termSeeks[index] = counter.get() - before;
                    before = counter.get();
                    assertEquals(
                        StringMatchOracle.expected(docSlots, terms::contains),
                        StringMatchOracle.matched(reader.matchAnyOf(terms, terms))
                    );
                    anyOfSeeks[index] = counter.get() - before;
                    before = counter.get();
                    assertEquals(
                        StringMatchOracle.expected(docSlots, term::equals),
                        StringMatchOracle.matched(reader.matchRange(term, true, term, true))
                    );
                    rangeSeeks[index] = counter.get() - before;
                    before = counter.get();
                    assertEquals(
                        StringMatchOracle.expected(docSlots, value -> StringMatchOracle.startsWith(value, term)),
                        StringMatchOracle.matched(reader.matchPrefix(term))
                    );
                    prefixSeeks[index] = counter.get() - before;
                }
            );
        }
        assertThat("the bounds rule out chunks of a range", rangeSeeks[0], greaterThan(rangeSeeks[1]));
        assertThat("the bounds rule out chunks of a prefix", prefixSeeks[0], greaterThan(prefixSeeks[1]));
        assertThat("the bounds do not serve a term", termSeeks[1] * 5, greaterThanOrEqualTo(termSeeks[0] * 4));
        assertThat("the bounds do not serve a term set", anyOfSeeks[1] * 5, greaterThanOrEqualTo(anyOfSeeks[0] * 4));
        assertThat("the filters rule out chunks of a term", termSeeks[0], greaterThan(termSeeks[2]));
        assertThat("the filters rule out chunks of a term set", anyOfSeeks[0], greaterThan(anyOfSeeks[2]));
        assertThat("the bounds still serve a range beside the filters", rangeSeeks[0], greaterThan(rangeSeeks[2]));
        assertThat("the bounds still serve a prefix beside the filters", prefixSeeks[0], greaterThan(prefixSeeks[2]));
    }

    public void testAnAnyOfThatNoChunkCanBeRuledOutForMatchesItsValues() throws IOException {
        final BytesRef[] pool = pool();
        final BytesRef[][] docSlots = clustered(pool, randomBoolean(), randomBoolean());
        final NavigableSet<BytesRef> terms = new TreeSet<>(Arrays.asList(pool));
        withColumn(docSlots, withBounds(PlainStringColumnSkipperTests.sizes(128, 1024)), (metadata, reader) -> {
            assertEquals(ChunkRangeSkip.ID, chunkRangesOf(metadata).kind());
            assertEquals(StringMatchOracle.expected(docSlots, terms::contains), StringMatchOracle.matched(reader.matchAnyOf(terms, terms)));
        });
    }

    public void testAdvancingOverAClusteredColumnLandsOnTheNextMatch() throws IOException {
        final BytesRef[] pool = pool();
        final BytesRef[][] docSlots = clustered(pool, randomBoolean(), randomBoolean());
        withColumn(docSlots, withBounds(PlainStringColumnSkipperTests.sizes(128, 1024)), (metadata, reader) -> {
            assertEquals(ChunkRangeSkip.ID, chunkRangesOf(metadata).kind());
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

    public void testAColumnAskingForBoundsAndFiltersKeepsBothRegions() throws IOException {
        final BytesRef[] pool = pool();
        final BytesRef[][] docSlots = clustered(pool, false, false);
        final StringColumnOptions options = withBounds(PlainStringColumnSkipperTests.sizes(128, 1024)).withMembershipFilter(10);
        withColumn(docSlots, options, (metadata, reader) -> {
            assertEquals(BloomSkip.ID, skipperOf(metadata).kind());
            assertEquals(ChunkRangeSkip.ID, chunkRangesOf(metadata).kind());
            StringMatchOracle.checkRandomQueries(reader, docSlots, pool, 20);
        });
    }

    public void testAColumnWhoseChunksAllLookAlikeStillKeepsItsBounds() throws IOException {
        final BytesRef[] pool = pool();
        final BytesRef[][] docSlots = new BytesRef[GROUPS * PER_GROUP][];
        for (int doc = 0; doc < docSlots.length; doc++) {
            docSlots[doc] = new BytesRef[] { randomFrom(pool) };
        }
        withColumn(docSlots, withBounds(PlainStringColumnSkipperTests.sizes(128, 4096)), (metadata, reader) -> {
            assertEquals(ChunkRangeSkip.ID, chunkRangesOf(metadata).kind());
            StringMatchOracle.checkRandomQueries(reader, docSlots, pool, 20);
        });
    }

    public void testAColumnInOrderKeepsItsSortedSearchAndRecordsNothing() throws IOException {
        final BytesRef[] pool = pool();
        final BytesRef[][] docSlots = new BytesRef[GROUPS * PER_GROUP][];
        for (int doc = 0; doc < docSlots.length; doc++) {
            docSlots[doc] = new BytesRef[] { pool[(int) ((long) doc * pool.length / docSlots.length)] };
        }
        withColumn(docSlots, withBounds(PlainStringColumnSkipperTests.sizes(128, 4096)), (metadata, reader) -> {
            assertNull(skipperOf(metadata));
            assertNull(chunkRangesOf(metadata));
            assertTrue(reader.valuesSorted());
            StringMatchOracle.checkRandomQueries(reader, docSlots, pool, 20);
        });
    }

    public void testAnAscendingColumnWithSeveralValuesPerDocumentKeepsItsBoundsAndAnswersEveryQuery() throws IOException {
        final BytesRef[] pool = pool();
        final BytesRef[][] docSlots = new BytesRef[GROUPS * PER_GROUP][];
        for (int doc = 0; doc < docSlots.length; doc++) {
            final BytesRef value = pool[(int) ((long) doc * pool.length / docSlots.length)];
            docSlots[doc] = doc % 5 == 0 ? new BytesRef[] { value, value } : new BytesRef[] { value };
        }
        withColumn(docSlots, withBounds(PlainStringColumnSkipperTests.sizes(128, 4096)), (metadata, reader) -> {
            assertEquals(ChunkRangeSkip.ID, chunkRangesOf(metadata).kind());
            StringMatchOracle.checkRandomQueries(reader, docSlots, pool, 20);
        });
    }

    public void testAFieldInTheIndexSortKeepsItsSeparators() throws IOException {
        final BytesRef[] pool = pool();
        final BytesRef[][] docSlots = new BytesRef[GROUPS * PER_GROUP][];
        for (int doc = 0; doc < docSlots.length; doc++) {
            docSlots[doc] = new BytesRef[] { pool[pool.length - 1 - (int) ((long) doc * pool.length / docSlots.length)] };
        }
        final StringColumnOptions options = withBounds(PlainStringColumnSkipperTests.sizes(128, 4096)).withPlainSkipIndex(true);
        withColumn(docSlots, options, (metadata, reader) -> assertEquals(SortedSeparatorsSkip.ID, skipperOf(metadata).kind()));
    }

    public void testADocumentWhoseValuesSitInARuledOutChunkAndAKeptOneMatchesOnce() throws IOException {
        final String filler = "-" + "x".repeat(96);
        final BytesRef[][] docSlots = new BytesRef[24][];
        for (int doc = 0; doc < docSlots.length; doc++) {
            docSlots[doc] = new BytesRef[] {
                new BytesRef(String.format(Locale.ROOT, "%s%02d%s", doc < 12 ? "zebra" : "apple", doc, filler)) };
        }
        final BytesRef[] spanning = new BytesRef[50];
        for (int i = 0; i < spanning.length; i++) {
            spanning[i] = new BytesRef((i < 40 ? "banana" : "mango") + String.format(Locale.ROOT, "%02d", i) + filler);
        }
        docSlots[12] = spanning;
        final BytesRef prefix = new BytesRef("mango");
        withColumn(docSlots, withBounds(PlainStringColumnSkipperTests.sizes(128, 1024)), (metadata, reader) -> {
            assertThat(chunkRangesOf(metadata).entryCount(), greaterThan(4));
            assertEquals(List.of(12), StringMatchOracle.matched(reader.matchPrefix(prefix)));
            assertEquals(
                List.of(12),
                StringMatchOracle.matched(reader.matchRange(new BytesRef("mango"), true, new BytesRef("mangp"), false))
            );
        });
    }

    private static StringColumnOptions withBounds(StringColumnOptions.Sizes sizes) {
        return PlainStringColumnSkipperTests.plain(false, sizes).withChunkRanges(true);
    }

    private static StringColumnMetadata.Plain.Skipper skipperOf(StringColumnMetadata metadata) {
        return ((StringColumnMetadata.Plain) metadata).skipper();
    }

    private static StringColumnMetadata.Plain.Skipper chunkRangesOf(StringColumnMetadata metadata) {
        return ((StringColumnMetadata.Plain) metadata).chunkRanges();
    }

    private static BytesRef[] pool() {
        final BytesRef[] pool = new BytesRef[GROUPS * 8];
        for (int i = 0; i < pool.length; i++) {
            pool[i] = new BytesRef(String.format(Locale.ROOT, "value-%04d-%s", i, randomAlphaOfLength(between(0, 12))));
        }
        return pool;
    }

    /** Documents in groups, each drawing from its own eight values of the pool, with the groups in a random order. */
    private static BytesRef[][] clustered(BytesRef[] pool, boolean multiValued, boolean sparse) {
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
            Arrays.setAll(slots, i -> pool[first + between(0, 7)]);
            docSlots[doc] = slots;
        }
        return docSlots;
    }
}
