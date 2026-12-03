/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.aggregation;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.BytesRefVector;
import org.elasticsearch.compute.data.IntArrayBlock;
import org.elasticsearch.compute.data.IntBigArrayBlock;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.test.ComputeTestCase;

import java.util.Arrays;

import static org.hamcrest.Matchers.equalTo;

/**
 * {@code MIN} of a {@code BytesRef} reduces each run of group ids to its smallest value before it meets the state. The values it
 * compares are views of the page where they can be, but a value that straddles two pages is copied out of them, into a buffer that
 * the next read of a large value reuses. The smallest value so far must survive that.
 */
public class MinBytesRefAggregatorRunsTests extends ComputeTestCase {

    public void testTheSmallestOfLargeValuesThatStraddlePages() {
        DriverContext driverContext = new DriverContext(blockFactory().bigArrays(), blockFactory(), null);
        int valueLength = PageCacheRecycler.PAGE_SIZE_IN_BYTES * 3 / 2;
        // Each value differs only in its last byte, and the smallest of the first run is neither the first nor the last.
        char[][] groups = { "dbcea".toCharArray(), "cab".toCharArray(), "zyx".toCharArray() };
        int positions = Arrays.stream(groups).mapToInt(g -> g.length).sum();
        GroupRuns runs = new GroupRuns(blockFactory());
        try (
            BytesRefVector.Builder builder = blockFactory().newBytesRefVectorBuilder(positions);
            MinBytesRefAggregator.GroupingState state = MinBytesRefAggregator.initGrouping(driverContext)
        ) {
            runs.reset();
            int end = 0;
            for (char[] group : groups) {
                for (char last : group) {
                    byte[] bytes = new byte[valueLength];
                    Arrays.fill(bytes, (byte) 'm');
                    bytes[valueLength - 1] = (byte) last;
                    builder.appendBytesRef(new BytesRef(bytes));
                }
                end += group.length;
                runs.appendRunEnd(end);
            }
            for (int run = 0; run < groups.length; run++) {
                runs.setGroupId(run, run);
            }
            state.ensureCapacity(groups.length);
            try (
                BytesRefVector values = builder.build();
                GroupingAggregatorFunction.AddInput input = MinBytesRefAggregator.wrapAddInput(new NoAddInput(), state, values);
                IntVector selected = blockFactory().newIntArrayVector(new int[] { 0, 1, 2 }, 3)
            ) {
                input.addRuns(0, runs);
                try (BytesRefBlock result = (BytesRefBlock) state.toBlock(selected, driverContext)) {
                    assertThat(lastByte(result, 0, valueLength), equalTo((byte) 'a'));
                    assertThat(lastByte(result, 1, valueLength), equalTo((byte) 'a'));
                    assertThat(lastByte(result, 2, valueLength), equalTo((byte) 'x'));
                }
            }
        } finally {
            runs.release();
        }
    }

    private static byte lastByte(BytesRefBlock block, int position, int valueLength) {
        BytesRef value = block.getBytesRef(block.getFirstValueIndex(position), new BytesRef());
        assertThat(value.length, equalTo(valueLength));
        return value.bytes[value.offset + value.length - 1];
    }

    /** The runs are what the test drives, so the delegate for the other shapes of group ids must never be reached. */
    private static class NoAddInput implements GroupingAggregatorFunction.AddInput {
        @Override
        public void add(int positionOffset, IntArrayBlock groupIds) {
            throw new AssertionError();
        }

        @Override
        public void add(int positionOffset, IntBigArrayBlock groupIds) {
            throw new AssertionError();
        }

        @Override
        public void add(int positionOffset, IntVector groupIds) {
            throw new AssertionError();
        }

        @Override
        public void close() {}
    }
}
