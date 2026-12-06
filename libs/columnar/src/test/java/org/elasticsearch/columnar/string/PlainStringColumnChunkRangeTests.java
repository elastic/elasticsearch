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

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Locale;

import static org.hamcrest.Matchers.greaterThan;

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
