/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.compute.operator;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.compute.aggregation.AggregatorMode;
import org.elasticsearch.compute.aggregation.CountAggregatorFunction;
import org.elasticsearch.compute.aggregation.blockhash.BlockHash;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.test.CannedSourceOperator;
import org.elasticsearch.compute.test.ComputeTestCase;
import org.elasticsearch.compute.test.TestDriverFactory;
import org.elasticsearch.compute.test.TestDriverRunner;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.notNullValue;

public class HashCountTopNOperatorTests extends ComputeTestCase {
    private static final int TOP_N = 10;
    private static final int PAGE_SIZE = 1000;
    private static final String NULL = "<null>";

    /** A few values counted a lot among many counted once: the case counting by hash is for. */
    public void testSkewedInputIsCountedByHash() {
        List<List<String>> input = skewed(4, 150_000, 40, 0);
        Run run = run(input, blockFactory());
        assertTrue("counted by hash", run.countedByHash);
        assertTopCounts(input, run);
    }

    public void testNullsAreCounted() {
        List<List<String>> input = skewed(4, 150_000, 40, 5_000);
        Run run = run(input, blockFactory());
        assertTrue("counted by hash", run.countedByHash);
        assertThat(run.counts.get(NULL), equalTo(20_000L));
        assertTopCounts(input, run);
    }

    /** No value is counted more than a few times: the regular aggregation runs. */
    public void testFlatInputFallsBack() {
        List<List<String>> input = skewed(4, 80_000, 0, 0);
        Run run = run(input, blockFactory());
        assertFalse("counted by hash", run.countedByHash);
        assertTopCounts(input, run);
    }

    public void testSmallInputFallsBack() {
        List<List<String>> input = skewed(4, 1_000, 40, 0);
        Run run = run(input, blockFactory());
        assertFalse("counted by hash", run.countedByHash);
        assertTopCounts(input, run);
    }

    /** All the input in one driver: the regular aggregation, as the sketches are not worth it. */
    public void testInputInOneDriverFallsBack() {
        List<List<String>> input = skewed(1, 80_000, 40, 0);
        input.add(List.of());
        input.add(List.of());
        input.add(List.of());
        Run run = run(input, blockFactory());
        assertFalse("counted by hash", run.countedByHash);
        assertTopCounts(input, run);
    }

    public void testNoInput() {
        List<List<String>> input = new ArrayList<>(List.of(List.of(), List.of(), List.of()));
        Run run = run(input, blockFactory());
        assertThat(run.counts.size(), equalTo(0));
    }

    /** The memory is asked from the breaker: when it says no, the query fails and no driver waits for the one that failed. */
    public void testBreakerTrips() {
        List<List<String>> input = skewed(4, 150_000, 40, 0);
        Exception e = expectThrows(Exception.class, () -> run(input, blockFactory(ByteSizeValue.ofKb(512))));
        assertThat(ExceptionsHelper.unwrap(e, CircuitBreakingException.class), notNullValue());
    }

    private record Run(Map<String, Long> counts, boolean countedByHash) {}

    private Run run(List<List<String>> input, BlockFactory driverBlockFactory) {
        BlockFactory inputBlockFactory = blockFactory();
        // Partial emits, as the regular aggregation does them, but few enough pages for the block tracking of the tests
        Operator.OperatorFactory fallback = new HashAggregationOperator.Builder().partialEmit(between(5_000, 50_000), 1.0)
            .maxPageSize(between(1_000, 10_000))
            .aggregationBatchSize(between(1_000, 10_000))
            .groups(List.of(new BlockHash.GroupSpec(0, ElementType.BYTES_REF)))
            .mode(AggregatorMode.INITIAL)
            .aggregators(List.of(CountAggregatorFunction.supplier().groupingAggregatorFactory(AggregatorMode.INITIAL, List.of(1))))
            .build();
        HashCountTopNOperator.Factory factory = new HashCountTopNOperator.Factory(0, TOP_N, fallback);
        List<HashCountTopNOperator> operators = new ArrayList<>();
        List<Page> results = Collections.synchronizedList(new ArrayList<>());
        List<Driver> drivers = new ArrayList<>();
        try {
            for (List<String> keys : input) {
                DriverContext context = new DriverContext(driverBlockFactory.bigArrays(), driverBlockFactory, null);
                HashCountTopNOperator operator = (HashCountTopNOperator) factory.get(context);
                operators.add(operator);
                drivers.add(
                    TestDriverFactory.create(
                        context,
                        new CannedSourceOperator(pages(inputBlockFactory, keys).iterator()),
                        List.of(operator),
                        new PageConsumerOperator(results::add)
                    )
                );
            }
            new TestDriverRunner().run(drivers);
            Map<String, Long> counts = new HashMap<>();
            for (Page page : results) {
                BytesRefBlock keys = page.getBlock(0);
                LongBlock values = page.getBlock(1);
                for (int p = 0; p < page.getPositionCount(); p++) {
                    String key = keys.isNull(p) ? NULL : keys.getBytesRef(keys.getFirstValueIndex(p), new BytesRef()).utf8ToString();
                    counts.merge(key, values.getLong(values.getFirstValueIndex(p)), Long::sum);
                }
            }
            boolean countedByHash = operators.stream().allMatch(HashCountTopNOperator::countedByHash);
            assertTrue("the drivers agree", countedByHash || operators.stream().noneMatch(HashCountTopNOperator::countedByHash));
            return new Run(counts, countedByHash);
        } finally {
            for (Page page : results) {
                page.releaseBlocks();
            }
        }
    }

    /** The largest counts are the true ones, and every count returned is the true count of its value. */
    private static void assertTopCounts(List<List<String>> input, Run run) {
        Map<String, Long> expected = new HashMap<>();
        input.forEach(keys -> keys.forEach(k -> expected.merge(k == null ? NULL : k, 1L, Long::sum)));
        List<Long> expectedTop = expected.values().stream().sorted(Collections.reverseOrder()).limit(TOP_N).toList();
        List<Long> actualTop = run.counts.values().stream().sorted(Collections.reverseOrder()).limit(TOP_N).toList();
        assertThat(actualTop, equalTo(expectedTop));
        // A value with a count above the n-th is in the result, whatever way the ties go
        long nth = expectedTop.get(expectedTop.size() - 1);
        expected.forEach((key, count) -> {
            if (count > nth) {
                assertThat(key, run.counts.get(key), equalTo(count));
            }
        });
        if (run.countedByHash) {
            run.counts.forEach((key, count) -> assertThat(key, count, equalTo(expected.get(key))));
            assertThat(run.counts.keySet(), hasSize(TOP_N + (run.counts.containsKey(NULL) ? 1 : 0)));
        }
    }

    /**
     * Rows for each driver: {@code hot} values with counts that fall like {@code 1/rank}, {@code nulls} nulls and the rest all different.
     */
    private List<List<String>> skewed(int drivers, int rowsPerDriver, int hot, int nulls) {
        Random random = random();
        double total = 0;
        for (int i = 0; i < hot; i++) {
            total += 1.0 / (i + 1);
        }
        List<List<String>> input = new ArrayList<>();
        long unique = 0;
        for (int d = 0; d < drivers; d++) {
            List<String> keys = new ArrayList<>(rowsPerDriver);
            for (int r = 0; r < rowsPerDriver; r++) {
                if (r < nulls) {
                    keys.add(null);
                } else if (hot > 0 && random.nextDouble() < 0.3) {
                    double x = random.nextDouble() * total;
                    int rank = 0;
                    while (rank < hot - 1 && (x -= 1.0 / (rank + 1)) > 0) {
                        rank++;
                    }
                    keys.add("hot-" + rank);
                } else {
                    keys.add("unique-" + unique++);
                }
            }
            Collections.shuffle(keys, random);
            input.add(keys);
        }
        return input;
    }

    private static List<Page> pages(BlockFactory blockFactory, List<String> keys) {
        List<Page> pages = new ArrayList<>();
        for (int start = 0; start < keys.size(); start += PAGE_SIZE) {
            int end = Math.min(keys.size(), start + PAGE_SIZE);
            try (BytesRefBlock.Builder builder = blockFactory.newBytesRefBlockBuilder(end - start)) {
                for (int i = start; i < end; i++) {
                    String key = keys.get(i);
                    if (key == null) {
                        builder.appendNull();
                    } else {
                        builder.appendBytesRef(new BytesRef(key));
                    }
                }
                pages.add(new Page(builder.build(), blockFactory.newConstantLongBlockWith(1L, end - start)));
            }
        }
        return pages;
    }
}
