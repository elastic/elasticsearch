/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.aggregation.blockhash;

import com.carrotsearch.randomizedtesting.annotations.Name;
import com.carrotsearch.randomizedtesting.annotations.ParametersFactory;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.compute.aggregation.GroupRuns;
import org.elasticsearch.compute.aggregation.GroupingAggregatorFunction;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.BytesRefVector;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.IntArrayBlock;
import org.elasticsearch.compute.data.IntBigArrayBlock;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.test.ComputeTestCase;
import org.elasticsearch.swisshash.LongSwissHash;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;

/**
 * The int and the long hash find the runs of equal adjacent keys and hand them to the aggregators as {@link GroupRuns}, unless the
 * page has too few repeated keys to gain from it. The runs are only a statement about the shape of the group ids, so whatever the
 * order of the keys, expanding the runs must give exactly the group ids that hashing row by row gives. Every test describes its keys
 * as small ints, and the long variant maps them to values that need a long, like the milliseconds of a date, which keeps the
 * equality of the keys and so the runs.
 */
public class BlockHashRunsTests extends ComputeTestCase {

    @ParametersFactory
    public static List<Object[]> params() {
        return List.of(new Object[] { ElementType.INT }, new Object[] { ElementType.LONG }, new Object[] { ElementType.BYTES_REF });
    }

    /** The long key of the int key {@code k}: far outside the int range, equal exactly when the int keys are equal. */
    private static final long LONG_BASE = 1_700_000_000_000L;
    private static final long LONG_STRIDE = 86_400_000L;

    private final ElementType keyType;

    public BlockHashRunsTests(@Name("keyType") ElementType keyType) {
        this.keyType = keyType;
    }

    private static long toLongKey(int key) {
        return LONG_BASE + key * LONG_STRIDE;
    }

    /** The bytes key of the int key {@code k}: equal exactly when the int keys are equal, and of varying length like a real domain. */
    private static BytesRef toBytesRefKey(int key) {
        return new BytesRef("host" + key + ".example." + "x".repeat(Math.floorMod(key, 5)) + ".com");
    }

    private BlockHash newHash() {
        return switch (keyType) {
            case INT -> new IntBlockHash(0, blockFactory());
            case LONG -> new LongBlockHash(0, blockFactory());
            case BYTES_REF -> new BytesRefBlockHash(0, blockFactory());
            default -> throw new AssertionError(keyType);
        };
    }

    /** How many rows the search for runs of the hash looked at. */
    private static long scannedRows(BlockHash hash) {
        return switch (hash) {
            case IntBlockHash h -> h.scannedRows();
            case LongBlockHash h -> h.scannedRows();
            case BytesRefBlockHash h -> h.scannedRows();
            default -> throw new AssertionError(hash);
        };
    }

    private Block keysBlock(int[] keys) {
        return switch (keyType) {
            case INT -> blockFactory().newIntArrayVector(keys.clone(), keys.length).asBlock();
            case LONG -> blockFactory().newLongArrayVector(
                Arrays.stream(keys).mapToLong(BlockHashRunsTests::toLongKey).toArray(),
                keys.length
            ).asBlock();
            case BYTES_REF -> {
                try (BytesRefVector.Builder builder = blockFactory().newBytesRefVectorBuilder(keys.length)) {
                    for (int key : keys) {
                        builder.appendBytesRef(toBytesRefKey(key));
                    }
                    yield builder.build().asBlock();
                }
            }
            default -> throw new AssertionError(keyType);
        };
    }

    /** What a hash handed to its {@link GroupingAggregatorFunction.AddInput}, for one page. */
    private record Seen(String how, int[] groupIds, List<int[]> runBounds) {}

    public void testRunsHaveTheBoundariesOfTheKeys() {
        int[] keys = new int[19];
        int[] lengths = { 4, 5, 4, 6 };
        int[] values = { 5, 7, 5, 9 };
        for (int run = 0, p = 0; run < lengths.length; run++) {
            for (int i = 0; i < lengths[run]; i++) {
                keys[p++] = values[run];
            }
        }
        try (BlockHash hash = newHash()) {
            Seen seen = add(hash, keys);
            assertThat(seen.how, equalTo("runs"));
            assertThat(seen.groupIds, equalTo(new int[] { 1, 1, 1, 1, 2, 2, 2, 2, 2, 1, 1, 1, 1, 3, 3, 3, 3, 3, 3 }));
            // a key that comes back later is a new run of the same group
            assertRuns(seen, new int[][] { { 0, 4, 1 }, { 4, 9, 2 }, { 9, 13, 1 }, { 13, 19, 3 } });
        }
    }

    public void testASingleRunPage() {
        int[] keys = new int[between(4, 500)];
        Arrays.fill(keys, randomInt());
        try (BlockHash hash = newHash()) {
            Seen seen = add(hash, keys);
            assertThat(seen.how, equalTo("runs"));
            assertThat(seen.runBounds.size(), equalTo(1));
            assertThat(seen.runBounds.get(0)[0], equalTo(0));
            assertThat(seen.runBounds.get(0)[1], equalTo(keys.length));
        }
    }

    /**
     * Whichever path a page takes gives the ids of first appearance, and so does a hash that sees several pages, with
     * keys that are in long runs, in short runs or in no order at all.
     */
    public void testGroupIdsAreTheOrderOfFirstAppearance() {
        Map<Integer, Integer> expected = new HashMap<>();
        try (BlockHash hash = newHash()) {
            for (int page = 0; page < between(2, 6); page++) {
                int[] keys = new int[between(1, 3000)];
                int shape = between(0, 2);
                int key = randomIntBetween(0, 5);
                for (int i = 0; i < keys.length; i++) {
                    keys[i] = switch (shape) {
                        case 0 -> (key += randomInt(30) == 0 ? randomIntBetween(1, 5) : 0);
                        case 1 -> (key += randomInt(3) == 0 ? randomIntBetween(1, 5) : 0);
                        case 2 -> randomIntBetween(0, 40);
                        default -> throw new AssertionError();
                    };
                }
                int[] expectedIds = new int[keys.length];
                for (int i = 0; i < keys.length; i++) {
                    expectedIds[i] = expected.computeIfAbsent(keys[i], k -> expected.size() + 1);
                }
                assertThat("shape " + shape, ids(hash, keys), equalTo(expectedIds));
            }
        }
    }

    /** Unique keys make every run one row long: the page is hashed row by row, and the scan stops after the probe. */
    public void testUniqueKeysAreHashedRowByRow() {
        try (BlockHash hash = newHash()) {
            int key = 0;
            for (int page = 0; page < 20; page++) {
                int[] keys = new int[8192];
                int[] expected = new int[keys.length];
                for (int i = 0; i < keys.length; i++) {
                    keys[i] = key += randomIntBetween(1, 2);
                    expected[i] = page * keys.length + i + 1;
                }
                assertThat("page " + page, ids(hash, keys), equalTo(expected));
            }
            assertThat(hash.toString(), containsString("runPages=0, rowByRowPages=20"));
            // Every row of these pages is a new run, so each page is given up on at the first run end after the 256 probe rows,
            // which is the 257th row looked at, not after its 8192 rows.
            assertThat(scannedRows(hash), equalTo(20L * 257));
        }
    }

    /** With {@code positions / 4} runs the runs path still pays, with one more run the page is hashed row by row. */
    public void testTheThresholdIsAnAverageRunLengthOfFour() {
        int positions = 100;
        // 25 runs of 4 rows
        int[] atTheLimit = new int[positions];
        for (int i = 0; i < positions; i++) {
            atTheLimit[i] = i / 4;
        }
        // 24 runs of 4 rows and 4 runs of 1 row: 28 runs
        int[] overTheLimit = new int[positions];
        for (int i = 0; i < 96; i++) {
            overTheLimit[i] = i / 4;
        }
        for (int i = 96; i < positions; i++) {
            overTheLimit[i] = 1000 + i;
        }
        try (BlockHash hash = newHash()) {
            assertThat(add(hash, atTheLimit).how, equalTo("runs"));
        }
        try (BlockHash hash = newHash()) {
            assertThat(add(hash, overTheLimit).how, equalTo("vector"));
        }
    }

    /** A few short runs at the start of a page do not decide for the page: the average is only checked after the probe rows. */
    public void testShortRunsAtTheStartDoNotDecide() {
        int[] keys = new int[10 + 10 * 1000];
        for (int i = 0; i < 10; i++) {
            keys[i] = i;
        }
        for (int i = 10; i < keys.length; i++) {
            keys[i] = 100 + (i - 10) / 1000;
        }
        try (BlockHash hash = newHash()) {
            assertThat(add(hash, keys).how, equalTo("runs"));
        }
    }

    /** A sparse start shorter than the probe does not decide for the page: unique keys, then one long run, still take the runs path. */
    public void testASparseStartShorterThanTheProbeDoesNotDecide() {
        int[] keys = new int[8192];
        for (int i = 0; i < 200; i++) {
            keys[i] = i;
        }
        Arrays.fill(keys, 200, keys.length, 5000);
        try (BlockHash hash = newHash()) {
            Seen seen = add(hash, keys);
            assertThat(seen.how, equalTo("runs"));
            assertThat(seen.runBounds.size(), equalTo(201));
        }
    }

    /** A sparse start longer than the probe decides: the page is hashed row by row, and nothing but the speedup is lost. */
    public void testASparseStartLongerThanTheProbeIsHashedRowByRow() {
        int[] keys = new int[8192];
        for (int i = 0; i < 300; i++) {
            keys[i] = i;
        }
        Arrays.fill(keys, 300, keys.length, 5000);
        int[] expected = new int[keys.length];
        for (int i = 0; i < 300; i++) {
            expected[i] = i + 1;
        }
        Arrays.fill(expected, 300, keys.length, 301);
        try (BlockHash hash = newHash()) {
            Seen seen = add(hash, keys);
            assertThat(seen.how, equalTo("vector"));
            assertThat(seen.groupIds, equalTo(expected));
        }
    }

    /**
     * A short page whose adjacent keys never repeat, like the page a selective filter leaves, is hashed row by row. It is
     * shorter than the probe, so only the bound on the runs the page can still reach lets the scan stop before the end.
     */
    public void testShortPagesOfAlternatingKeysAreHashedRowByRow() {
        for (int positions : new int[] { 5, 40, 100, 255 }) {
            int[] keys = new int[positions];
            int[] expected = new int[positions];
            for (int i = 0; i < positions; i++) {
                keys[i] = i % 2;
                expected[i] = i % 2 + 1;
            }
            try (BlockHash hash = newHash()) {
                Seen seen = add(hash, keys);
                assertThat("positions " + positions, seen.how, equalTo("vector"));
                assertThat("positions " + positions, seen.groupIds, equalTo(expected));
                assertThat(hash.toString(), containsString("runPages=0, rowByRowPages=1"));
                // Every key is a new run, so the scan gives up at the first row where the completed runs plus the open one
                // make more than positions / 4 runs: after looking at positions / 4 + 1 rows, not all of them.
                assertThat("positions " + positions, scannedRows(hash), equalTo(positions / 4L + 1));
            }
        }
    }

    /** A page of one row has no repeated key to gain from. */
    public void testAOneRowPageIsHashedRowByRow() {
        try (BlockHash hash = newHash()) {
            Seen seen = add(hash, new int[] { 42 });
            assertThat(seen.how, equalTo("vector"));
            assertThat(seen.groupIds, equalTo(new int[] { 1 }));
        }
    }

    /** The choice is made for every page on its own: a page of long runs after a unique one takes the runs path again. */
    public void testEveryPageChoosesOnItsOwn() {
        int[] unique = new int[1000];
        int[] runs = new int[1000];
        for (int i = 0; i < unique.length; i++) {
            unique[i] = i;
            runs[i] = i / 100;
        }
        try (BlockHash hash = newHash()) {
            assertThat(add(hash, unique).how, equalTo("vector"));
            assertThat(add(hash, runs).how, equalTo("runs"));
            assertThat(add(hash, unique).how, equalTo("vector"));
            assertThat(add(hash, runs).how, equalTo("runs"));
            assertThat(hash.toString(), containsString("runPages=2, rowByRowPages=2"));
        }
    }

    /** A page with a null or a multivalue has ids that are not a vector, so it never takes the runs path. */
    public void testNullsAndMultivaluesFallBack() {
        try (BlockHash hash = newHash(); Block.Builder builder = keyType.newBlockBuilder(4, blockFactory())) {
            switch (builder) {
                case IntBlock.Builder b -> {
                    b.appendInt(1).appendNull();
                    b.beginPositionEntry().appendInt(1).appendInt(2).endPositionEntry();
                    b.appendInt(2);
                }
                case LongBlock.Builder b -> {
                    b.appendLong(1).appendNull();
                    b.beginPositionEntry().appendLong(1).appendLong(2).endPositionEntry();
                    b.appendLong(2);
                }
                case BytesRefBlock.Builder b -> {
                    b.appendBytesRef(toBytesRefKey(1)).appendNull();
                    b.beginPositionEntry().appendBytesRef(toBytesRefKey(1)).appendBytesRef(toBytesRefKey(2)).endPositionEntry();
                    b.appendBytesRef(toBytesRefKey(2));
                }
                default -> throw new AssertionError(builder);
            }
            try (Block block = builder.build()) {
                RecordingAddInput recorder = new RecordingAddInput();
                hash.add(new Page(block), recorder);
                assertThat(recorder.seen().how, not(equalTo("runs")));
            }
        }
    }

    /**
     * Keys that differ only above the low 32 bits are different keys. The other tests map their keys to values that need a long,
     * but with that stride the low 32 bits already differ, so a comparison that truncated to an int would pass them. Here four
     * runs of four rows share their low 32 bits, and a truncating comparison would merge them into one run.
     */
    public void testKeysThatDifferOnlyInTheHighBitsAreDifferentRuns() {
        assumeTrue("only long keys have bits above 32", keyType == ElementType.LONG);
        long[] keys = new long[16];
        for (int i = 0; i < keys.length; i++) {
            keys[i] = ((long) (i / 4) << 32) | 0x1234L;
        }
        try (BlockHash hash = newHash(); LongBlock block = blockFactory().newLongArrayVector(keys, keys.length).asBlock()) {
            RecordingAddInput recorder = new RecordingAddInput();
            hash.add(new Page(block), recorder);
            Seen seen = recorder.seen();
            assertThat(seen.how, equalTo("runs"));
            assertRuns(seen, new int[][] { { 0, 4, 1 }, { 4, 8, 2 }, { 8, 12, 3 }, { 12, 16, 4 } });
        }
    }

    /** The hash the planner builds for a group of this type takes the runs path, not only the one made by hand. */
    public void testTheHashBuiltForAGroupTakesRuns() {
        int[] keys = new int[64];
        Arrays.fill(keys, 0, 32, 1);
        Arrays.fill(keys, 32, 64, 2);
        try (BlockHash hash = BlockHash.build(List.of(new BlockHash.GroupSpec(0, keyType)), blockFactory(), 8192, false)) {
            Seen seen = add(hash, keys);
            assertThat(seen.how, equalTo("runs"));
            assertRuns(seen, new int[][] { { 0, 32, 1 }, { 32, 64, 2 } });
            assertThat(hash.toString(), containsString("runPages=1, rowByRowPages=0"));
        }
    }

    /**
     * A long hash that has grown into a big core prefetches when it hashes row by row, and the runs path must give the same
     * group ids next to it: a page of runs, and a page that gives up on runs after its probe and falls back to the prefetching
     * path. The prefetch threshold is lowered so that the primed table prefetches, and it is restored afterwards.
     */
    public void testRunsAndTheFallbackNextToAPrefetchingHash() {
        assumeTrue("only the long hash prefetches", keyType == ElementType.LONG);
        final int oldThreshold = LongSwissHash.PREFETCH_THRESHOLD;
        LongSwissHash.PREFETCH_THRESHOLD = 1;
        try (BlockHash hash = newHash()) {
            Map<Integer, Integer> expected = new HashMap<>();
            // Unique keys give up on runs at once, so every priming page is hashed row by row and the table grows into a big core.
            for (int page = 0; page < 3; page++) {
                int[] keys = new int[4000];
                for (int i = 0; i < keys.length; i++) {
                    keys[i] = page * keys.length + i;
                }
                assertThat("priming page " + page, ids(hash, keys), equalTo(expectedIds(expected, keys)));
            }
            LongBlockHash longHash = (LongBlockHash) hash;
            // Without a swiss hash implementation there is no prefetching path to test. With one, a primed table that does not
            // prefetch is a regression, not an unsupported environment, so that is asserted.
            assumeTrue("the long hash is not a swiss hash, so it cannot prefetch", longHash.hash instanceof LongSwissHash);
            assertThat(
                "the primed table prefetches, so the fallback below goes through the prefetching path",
                ((LongSwissHash) longHash.hash).shouldPrefetch(),
                equalTo(true)
            );

            // Runs of 40 rows over keys that are known, new, and known again.
            int[] runs = new int[2000];
            for (int i = 0; i < runs.length; i++) {
                int run = i / 40;
                runs[i] = switch (run % 3) {
                    case 0 -> 100_000 + run;
                    case 1 -> 7;
                    case 2 -> 5_000 + run;
                    default -> throw new AssertionError();
                };
            }
            Seen seen = add(hash, runs);
            assertThat(seen.how, equalTo("runs"));
            assertThat(seen.groupIds, equalTo(expectedIds(expected, runs)));

            // 300 keys that all differ, known and new, then one long run: the probe decides against runs.
            int[] sparseStart = new int[8192];
            for (int i = 0; i < 300; i++) {
                sparseStart[i] = i % 2 == 0 ? i : 200_000 + i;
            }
            Arrays.fill(sparseStart, 300, sparseStart.length, 7);
            seen = add(hash, sparseStart);
            assertThat(seen.how, equalTo("vector"));
            assertThat(seen.groupIds, equalTo(expectedIds(expected, sparseStart)));
            assertThat(hash.toString(), containsString("runPages=1, rowByRowPages=4"));
        } finally {
            LongSwissHash.PREFETCH_THRESHOLD = oldThreshold;
        }
    }

    /** The group ids of the keys by first appearance, 1 based because this hash reserves 0 for null. */
    private static int[] expectedIds(Map<Integer, Integer> seenKeys, int[] keys) {
        int[] ids = new int[keys.length];
        for (int i = 0; i < keys.length; i++) {
            ids[i] = seenKeys.computeIfAbsent(keys[i], k -> seenKeys.size() + 1);
        }
        return ids;
    }

    /**
     * A key that straddles pages of the vector is copied out of them, and a large one is copied into a buffer that the next read
     * reuses. Keys that differ only in their last byte, and are longer than a page, so they always straddle, must still be told apart.
     */
    public void testLargeKeysThatStraddlePagesAreComparedByContent() {
        assumeTrue("only the bytes hash copies keys out of pages", keyType == ElementType.BYTES_REF);
        int[] keys = { 1, 1, 1, 1, 2, 2, 2, 2, 1, 1, 1, 1, 3, 3, 3, 3 };
        try (BytesRefVector.Builder builder = blockFactory().newBytesRefVectorBuilder(keys.length)) {
            for (int key : keys) {
                byte[] bytes = new byte[PageCacheRecycler.PAGE_SIZE_IN_BYTES * 3 / 2];
                Arrays.fill(bytes, (byte) 'a');
                bytes[bytes.length - 1] = (byte) ('a' + key);
                builder.appendBytesRef(new BytesRef(bytes));
            }
            try (BytesRefBlock block = builder.build().asBlock(); BlockHash hash = newHash()) {
                RecordingAddInput recorder = new RecordingAddInput();
                hash.add(new Page(block), recorder);
                Seen seen = recorder.seen();
                assertThat(seen.how, equalTo("runs"));
                assertRuns(seen, new int[][] { { 0, 4, 1 }, { 4, 8, 2 }, { 8, 12, 1 }, { 12, 16, 3 } });
            }
        }
    }

    public void testToStringSaysWhichPathWasTaken() {
        int[] keys = new int[16];
        Arrays.fill(keys, 0, 8, 1);
        Arrays.fill(keys, 8, 16, 2);
        try (BlockHash hash = newHash()) {
            assertThat(hash.toString(), not(containsString("runPages")));
            ids(hash, keys);
            ids(hash, keys);
            assertThat(hash.toString(), containsString("runPages=2, rowByRowPages=0"));
        }
    }

    private Seen add(BlockHash hash, int[] keys) {
        try (Block block = keysBlock(keys)) {
            RecordingAddInput recorder = new RecordingAddInput();
            hash.add(new Page(block), recorder);
            return recorder.seen();
        }
    }

    /** The group id of every key of a page, however the hash handed them over. */
    private int[] ids(BlockHash hash, int[] keys) {
        return add(hash, keys).groupIds;
    }

    private static void assertRuns(Seen seen, int[][] expectedStartEndGroup) {
        assertThat(seen.runBounds.size(), equalTo(expectedStartEndGroup.length));
        for (int r = 0; r < expectedStartEndGroup.length; r++) {
            assertThat("run " + r, seen.runBounds.get(r), equalTo(expectedStartEndGroup[r]));
        }
    }

    /** An {@link GroupingAggregatorFunction.AddInput} that records how the group ids were handed over. */
    private static class RecordingAddInput implements GroupingAggregatorFunction.AddInput {
        private String how = "none";
        private int[] groupIds;
        private final List<int[]> runBounds = new ArrayList<>();

        Seen seen() {
            return new Seen(how, groupIds, runBounds);
        }

        @Override
        public void add(int positionOffset, IntArrayBlock groupIds) {
            how = "block";
            this.groupIds = new int[0];
        }

        @Override
        public void add(int positionOffset, IntBigArrayBlock groupIds) {
            how = "big block";
            this.groupIds = new int[0];
        }

        @Override
        public void add(int positionOffset, IntVector groupIds) {
            how = "vector";
            this.groupIds = new int[groupIds.getPositionCount()];
            for (int p = 0; p < this.groupIds.length; p++) {
                this.groupIds[p] = groupIds.getInt(p);
            }
        }

        @Override
        public void addRuns(int positionOffset, GroupRuns runs) {
            how = "runs";
            groupIds = new int[runs.positionCount()];
            for (int run = 0; run < runs.runCount(); run++) {
                runBounds.add(new int[] { runs.start(run), runs.end(run), runs.groupId(run) });
                for (int p = runs.start(run); p < runs.end(run); p++) {
                    groupIds[p] = runs.groupId(run);
                }
            }
        }

        @Override
        public void close() {}
    }
}
