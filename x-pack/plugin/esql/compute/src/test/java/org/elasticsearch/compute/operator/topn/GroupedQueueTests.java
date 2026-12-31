/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.operator.topn;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.MockBigArrays;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.test.ESTestCase;

import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.not;

public class GroupedQueueTests extends ESTestCase {
    private final CircuitBreakerService breakerService = newLimitedBreakerService(ByteSizeValue.ofMb(1));
    private final CircuitBreaker breaker = breakerService.getBreaker(CircuitBreaker.REQUEST);
    private final BigArrays bigArrays = new MockBigArrays(PageCacheRecycler.NON_RECYCLING_INSTANCE, breakerService);
    private final BlockFactory blockFactory = new BlockFactory(breaker, bigArrays);

    public void testGroupIsolation() {
        try (GroupedQueue queue = new GroupedQueue(breaker, bigArrays, 2)) {
            addRows(queue, 0, 10, 30, 5);
            addRows(queue, 1, 20, 40, 15);
            assertThat(queue.size(), equalTo(4));
            assertQueueContents(queue, List.of(5, 10, 15, 20));
        }
    }

    public void testRamBytesUsed() {
        try (GroupedQueue queue = new GroupedQueue(breaker, bigArrays, 5)) {
            long emptySize = queue.ramBytesUsed();
            assertThat("ramBytesUsed should be positive", emptySize, greaterThan(0L));

            addRows(queue, 0, 10, 20, 30);
            long oneGroupSize = queue.ramBytesUsed();
            assertThat("RAM should grow with first group", oneGroupSize, greaterThan(emptySize));

            addRows(queue, 1, 10, 20, 30);
            assertThat("RAM should grow with more groups", queue.ramBytesUsed(), greaterThan(oneGroupSize));
        }
    }

    /**
     * The sample reads sixteen rows however many are held, comes to what a walk comes to where the rows are alike, and
     * reaches every group over its turns.
     */
    public void testSampledBytesReadsAFixedNumberOfRows() {
        int topCount = between(1, 3);
        int groups = between(GroupedQueue.SAMPLE_ROWS, 400);
        int[] reads = new int[1];
        Set<Long> read = new HashSet<>();
        try (GroupedQueue queue = new GroupedQueue(breaker, bigArrays, topCount) {
            @Override
            TopNQueue queueOrNull(long groupId) {
                reads[0]++;
                read.add(groupId);
                return super.queueOrNull(groupId);
            }
        }) {
            for (int group = 0; group < groups; group++) {
                for (int row = 0; row < topCount; row++) {
                    addRow(queue, group, row);
                }
            }
            long walked = queue.ramBytesUsed();
            for (int turn = 0; turn < groups; turn++) {
                reads[0] = 0;
                long sampled = queue.sampledBytes(groups, turn);
                assertThat(reads[0], equalTo(GroupedQueue.SAMPLE_ROWS));
                // but for the queue's own few bytes and a byte per group the mean may lose
                assertThat(sampled, lessThanOrEqualTo(walked));
                assertThat(sampled, greaterThan(walked - 1024));
            }
            assertThat("every group came up, the last ones of a count the sample does not divide too", read.size(), equalTo(groups));
        }
    }

    /**
     * A row that grows in place is seen wherever it is: in the last groups of a count the sample does not divide, in
     * any row of its queue, among groups that have no queue or an empty one, with a single group, and with fewer rows
     * than the sample reads. Each row in turn grows, and the samples of the turns in which every group has come up
     * once for each of its rows add up to more than before.
     */
    public void testSampledBytesSeesEveryRowOfEveryGroup() {
        for (int groups : new int[] { 1, 5, GroupedQueue.SAMPLE_ROWS, 17, 31, 32, 48 }) {
            for (int topCount : new int[] { 1, 2, 4 }) {
                try (GroupedQueue queue = new GroupedQueue(breaker, bigArrays, topCount)) {
                    for (int group = 0; group < groups; group++) {
                        if (group < groups - 1 && randomInt(9) == 0) {
                            // no queue
                            continue;
                        }
                        queue.getOrCreateQueue(group);
                        // the last group's queue is full; of the others some are empty
                        int rows = group == groups - 1 ? topCount : between(0, topCount);
                        for (int row = 0; row < rows; row++) {
                            addRow(queue, group, row);
                        }
                    }
                    int turns = groups * topCount;
                    long seen = sampledOverTurns(queue, groups, turns);
                    for (int group = 0; group < groups; group++) {
                        TopNQueue rows = queue.queueOrNull(group);
                        for (int slot = 1; rows != null && slot <= rows.size(); slot++) {
                            rows.slot(slot).values.grow(1024);
                            long now = sampledOverTurns(queue, groups, turns);
                            assertThat(
                                "row [" + slot + "] of group [" + group + "] of [" + groups + "], top [" + topCount + "]",
                                now,
                                greaterThan(seen)
                            );
                            seen = now;
                        }
                    }
                }
            }
        }
    }

    private static long sampledOverTurns(GroupedQueue queue, int groups, int turns) {
        long sum = 0;
        for (int turn = 0; turn < turns; turn++) {
            sum += queue.sampledBytes(groups, turn);
        }
        return sum;
    }

    /**
     * With fewer groups than rows to sample every group is read, with its share of the rows.
     */
    public void testSampledBytesOfAFewGroups() {
        int topCount = between(4, 8);
        int groups = between(1, 3);
        try (GroupedQueue queue = new GroupedQueue(breaker, bigArrays, topCount)) {
            for (int group = 0; group < groups; group++) {
                for (int row = 0; row < topCount; row++) {
                    addRow(queue, group, row);
                }
            }
            long walked = queue.ramBytesUsed();
            for (int turn = 0; turn < 2 * topCount; turn++) {
                long sampled = queue.sampledBytes(groups, turn);
                assertThat(sampled, lessThanOrEqualTo(walked));
                assertThat(sampled, greaterThan(walked - 1024));
            }
        }
    }

    /**
     * A group that holds much more than the others: the turn that reads it takes it for a sixteenth of the groups, the
     * turn that does not misses it, and both turns come.
     */
    public void testSampledBytesOfAGroupUnlikeTheRest() {
        int groups = 2 * GroupedQueue.SAMPLE_ROWS;
        try (GroupedQueue queue = new GroupedQueue(breaker, bigArrays, 1)) {
            for (int group = 0; group < groups; group++) {
                addRow(queue, group, group);
            }
            long alike = queue.sampledBytes(groups, 0);
            assertThat(queue.sampledBytes(groups, 1), equalTo(alike));
            TopNRow wide = queue.queueOrNull(between(0, groups - 1)).slot(1);
            wide.values.grow(16 * 1024);
            long walked = queue.ramBytesUsed();
            long low = Math.min(queue.sampledBytes(groups, 0), queue.sampledBytes(groups, 1));
            long high = Math.max(queue.sampledBytes(groups, 0), queue.sampledBytes(groups, 1));
            assertThat("the turn that misses the group", low, equalTo(alike));
            assertThat("the turn that reads the group", high, greaterThan(walked));
        }
    }

    public void testPopAllSortedBySortKey() {
        try (GroupedQueue queue = new GroupedQueue(breaker, bigArrays, 5)) {
            addRows(queue, 0, 30, 10, 50);
            addRows(queue, 1, 20, 40);
            addRows(queue, 2, 15, 25, 35);
            assertQueueContents(queue, List.of(10, 15, 20, 25, 30, 35, 40, 50));
        }
    }

    public void testPopAllWithoutSort() {
        try (GroupedQueue queue = new GroupedQueue(breaker, bigArrays, 5)) {
            addRows(queue, 0, 200, 100);
            addRows(queue, 1, 20, 10);
            assertThat(queue.size(), equalTo(4));
            List<TopNRow> actual = queue.popAll(GroupedTopNOperator.OutputOrdering.NOT_SORTED);
            assertThat(actual.size(), equalTo(4));
            assertThat(sortKeys(actual), equalTo(Set.of(10, 20, 100, 200)));
            assertThat(sortKeysInOrder(actual), not(equalTo(List.of(10, 20, 100, 200))));
            Releasables.close(actual);
        }
    }

    private static List<Integer> sortKeysInOrder(List<TopNRow> rows) {
        return rows.stream().map(GroupedQueueTests::sortKey).toList();
    }

    private static Set<Integer> sortKeys(List<TopNRow> rows) {
        return new HashSet<>(sortKeysInOrder(rows));
    }

    private static int sortKey(TopNRow row) {
        BytesRef keys = row.keys.bytesRefView();
        return TopNEncoder.DEFAULT_SORTABLE.decodeInt(new BytesRef(keys.bytes, keys.offset + 1, keys.length - 1));
    }

    private TopNRow createRow(CircuitBreaker breaker, int sortKey) {
        IntBlock groupKeyBlock = blockFactory.newIntBlockBuilder(1).appendInt(0).build();
        IntBlock keyBlock = blockFactory.newIntBlockBuilder(1).appendInt(sortKey).build();
        IntBlock valueBlock = blockFactory.newIntBlockBuilder(1).appendInt(sortKey * 2).build();
        TopNRow row = new TopNRow(breaker, 32, 64);
        var filler = new TopNOperator.RowFiller(
            List.of(ElementType.INT, ElementType.INT, ElementType.INT),
            List.of(TopNEncoder.DEFAULT_SORTABLE, TopNEncoder.DEFAULT_SORTABLE, TopNEncoder.DEFAULT_UNSORTABLE),
            SORT_ORDERS,
            new boolean[] { false, true, false },
            new Page(groupKeyBlock, keyBlock, valueBlock)
        );
        try {
            filler.writeKey(0, row);
            filler.writeValues(0, row);
        } finally {
            Releasables.close(groupKeyBlock, keyBlock, valueBlock);
        }
        return row;
    }

    private void addRows(GroupedQueue queue, int groupKey, int... values) {
        for (int value : values) {
            addRow(queue, groupKey, value);
        }
    }

    private void addRow(GroupedQueue queue, int groupKey, int value) {
        TopNRow row = createRow(breaker, value);
        Releasables.close(queue.getOrCreateQueue(groupKey).addRow(row));
    }

    private static final List<TopNOperator.SortOrder> SORT_ORDERS = List.of(new TopNOperator.SortOrder(1, true, false));

    private void assertQueueContents(GroupedQueue queue, List<Integer> expectedSortKeys) {
        assertThat(queue.size(), equalTo(expectedSortKeys.size()));
        List<TopNRow> actual = queue.popAll(GroupedTopNOperator.OutputOrdering.SORTED);
        for (int i = 0; i < expectedSortKeys.size(); i++) {
            int sortKey = expectedSortKeys.get(i);
            assertRowValues(actual.get(i), sortKey, sortKey * 2);
        }
        Releasables.close(actual);
    }

    private static void assertRowValues(TopNRow row, int expectedSortKey, int expectedValue) {
        BytesRef keys = row.keys.bytesRefView();
        assertThat(
            TopNEncoder.DEFAULT_SORTABLE.decodeInt(new BytesRef(keys.bytes, keys.offset + 1, keys.length - 1)),
            equalTo(expectedSortKey)
        );

        BytesRef values = row.values.bytesRefView();
        BytesRef reader = new BytesRef(values.bytes, values.offset, values.length);
        assertThat(TopNEncoder.DEFAULT_UNSORTABLE.decodeVInt(reader), equalTo(1));
        TopNEncoder.DEFAULT_UNSORTABLE.decodeInt(reader);
        assertThat(TopNEncoder.DEFAULT_UNSORTABLE.decodeVInt(reader), equalTo(1));
        assertThat(TopNEncoder.DEFAULT_UNSORTABLE.decodeVInt(reader), equalTo(1));
        assertThat(TopNEncoder.DEFAULT_UNSORTABLE.decodeInt(reader), equalTo(expectedValue));
    }
}
