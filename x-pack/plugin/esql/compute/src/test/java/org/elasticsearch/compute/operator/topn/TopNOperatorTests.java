/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.operator.topn;

import org.apache.lucene.document.InetAddressPoint;
import org.apache.lucene.tests.util.RamUsageTester;
import org.apache.lucene.util.Accountable;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.network.NetworkAddress;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.BytesRefHashTable;
import org.elasticsearch.common.util.LimitedBreaker;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.compute.aggregation.blockhash.RowKeyHash;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BlockUtils;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.DocBlock;
import org.elasticsearch.compute.data.DocOrigin;
import org.elasticsearch.compute.data.DocOrigins;
import org.elasticsearch.compute.data.DocVector;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.lucene.AlwaysReferencedIndexedByShardId;
import org.elasticsearch.compute.lucene.IndexedByShardIdFromList;
import org.elasticsearch.compute.operator.CountingCircuitBreaker;
import org.elasticsearch.compute.operator.Driver;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.compute.operator.PageConsumerOperator;
import org.elasticsearch.compute.operator.SourceOperator;
import org.elasticsearch.compute.operator.topn.TopNOperator.InputOrdering;
import org.elasticsearch.compute.test.AbstractTypedBlockSourceOperator;
import org.elasticsearch.compute.test.CannedSourceOperator;
import org.elasticsearch.compute.test.OperatorTestCase;
import org.elasticsearch.compute.test.RandomBlock;
import org.elasticsearch.compute.test.TestBlockBuilder;
import org.elasticsearch.compute.test.TestBlockFactory;
import org.elasticsearch.compute.test.TestDriverFactory;
import org.elasticsearch.compute.test.TestDriverRunner;
import org.elasticsearch.compute.test.operator.blocksource.SequenceLongBlockSourceOperator;
import org.elasticsearch.compute.test.operator.blocksource.TupleDocLongBlockSourceOperator;
import org.elasticsearch.compute.test.operator.blocksource.TupleLongLongBlockSourceOperator;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.RefCounted;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.core.SimpleRefCounted;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.indices.CrankyCircuitBreakerService;
import org.elasticsearch.test.ListMatcher;
import org.elasticsearch.xpack.versionfield.Version;
import org.hamcrest.Matcher;

import java.lang.reflect.Field;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import static java.util.Comparator.naturalOrder;
import static java.util.Comparator.reverseOrder;
import static org.elasticsearch.compute.data.BlockUtils.toJavaObject;
import static org.elasticsearch.compute.data.ElementType.AGGREGATE_METRIC_DOUBLE;
import static org.elasticsearch.compute.data.ElementType.BOOLEAN;
import static org.elasticsearch.compute.data.ElementType.BYTES_REF;
import static org.elasticsearch.compute.data.ElementType.COMPOSITE;
import static org.elasticsearch.compute.data.ElementType.DOUBLE;
import static org.elasticsearch.compute.data.ElementType.DOUBLE_RANGE;
import static org.elasticsearch.compute.data.ElementType.EXPONENTIAL_HISTOGRAM;
import static org.elasticsearch.compute.data.ElementType.FLOAT;
import static org.elasticsearch.compute.data.ElementType.INT;
import static org.elasticsearch.compute.data.ElementType.LONG;
import static org.elasticsearch.compute.data.ElementType.LONG_RANGE;
import static org.elasticsearch.compute.data.ElementType.TDIGEST;
import static org.elasticsearch.compute.operator.topn.TopNEncoder.DEFAULT_SORTABLE;
import static org.elasticsearch.compute.operator.topn.TopNEncoder.DEFAULT_UNSORTABLE;
import static org.elasticsearch.compute.operator.topn.TopNEncoder.UTF8;
import static org.elasticsearch.compute.operator.topn.TopNEncoderTests.randomPointAsWKB;
import static org.elasticsearch.compute.test.BlockTestUtils.append;
import static org.elasticsearch.compute.test.BlockTestUtils.randomValue;
import static org.elasticsearch.compute.test.BlockTestUtils.readInto;
import static org.elasticsearch.core.Tuple.tuple;
import static org.elasticsearch.test.ListMatcher.matchesList;
import static org.elasticsearch.test.MapMatcher.assertMap;
import static org.hamcrest.Matchers.both;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.number.OrderingComparison.lessThanOrEqualTo;

public class TopNOperatorTests extends OperatorTestCase {
    protected final int pageSize = randomPageSize();

    /**
     * Accumulator for {@link RamUsageTester} that excludes shared objects not owned by the operator.
     */
    protected static final RamUsageTester.Accumulator RAM_USAGE_ACCUMULATOR = new RamUsageTester.Accumulator() {
        @Override
        public long accumulateObject(Object o, long shallowSize, Map<Field, Object> fieldValues, Collection<Object> queue) {
            if (o instanceof ElementType) {
                return 0; // shared
            }
            if (o instanceof TopNEncoder) {
                return 0; // shared
            }
            if (o instanceof CircuitBreaker) {
                return 0; // shared
            }
            if (o instanceof BlockFactory) {
                return 0; // shared
            }
            if (o instanceof DriverContext) {
                return 0; // the driver's, held for the value store's operations
            }
            if (o instanceof BigArrays) {
                return 0; // shared
            }
            if (o instanceof BytesRefHashTable h) {
                return h.ramBytesUsed();
            }
            if (o instanceof RowKeyHash) {
                return 0; // charged to the breaker but not reported by the operator, like the hash of STATS ... BY
            }
            return super.accumulateObject(o, shallowSize, fieldValues, queue);
        }
    };

    // versions taken from org.elasticsearch.xpack.versionfield.VersionTests
    private static final List<String> VERSIONS = List.of(
        "1",
        "1.0",
        "1.0.0.0.0.0.0.0.0.1",
        "1.0.0",
        "2.0.0",
        "11.0.0",
        "2.1.0",
        "2.1.1",
        "2.1.1.0",
        "2.0.0",
        "11.0.0",
        "2.0",
        "1.0.0-a",
        "1.0.0-b",
        "1.0.0-1.0.0",
        "1.0.0-2.0",
        "1.0.0-alpha",
        "1.0.0-alpha.1",
        "1.0.0-alpha.beta",
        "1.0.0-beta",
        "1.0.0-beta.2",
        "1.0.0-beta.11",
        "1.0.0-beta11",
        "1.0.0-beta2",
        "1.0.0-rc.1",
        "2.0.0-pre127",
        "2.0.0-pre128",
        "2.0.0-pre128-somethingelse",
        "2.0.0-pre20201231z110026",
        "2.0.0-pre227",
        "99999.99999.99999",
        "1.invalid",
        "",
        "a",
        "lkjlaskdjf",
        "1.2.3-rc1"
    );

    protected int[] groupKeys() {
        return new int[0];
    }

    @Override
    protected Operator.OperatorFactory simple(SimpleOptions options) {
        List<ElementType> elementTypes = List.of(LONG);
        List<TopNEncoder> encoders = List.of(DEFAULT_UNSORTABLE);
        List<TopNOperator.SortOrder> sortOrders = List.of(new TopNOperator.SortOrder(0, true, false));
        SharedMinCompetitive.Supplier minCompetitive = randomBoolean()
            ? null
            : new SharedMinCompetitive.Supplier(blockFactory().breaker(), keyConfigs(elementTypes, encoders, sortOrders));
        return new TopNOperator.TopNOperatorFactory(
            4,
            elementTypes,
            encoders,
            sortOrders,
            pageSize,
            Long.MAX_VALUE,
            InputOrdering.NOT_SORTED,
            minCompetitive
        );
    }

    @Override
    protected boolean supportsSpilling() {
        // the values of the kept rows go to a value run once they no longer fit, the output order being the sort's; the
        // grouped variant, which the subclasses with group keys test, stays resident
        return groupKeys().length == 0;
    }

    @Override
    protected Matcher<String> expectedDescriptionOfSimple() {
        return equalTo(
            "TopNOperator[count=4, elementTypes=[LONG], encoders=[DefaultUnsortable], "
                + "sortOrders=[SortOrder[channel=0, asc=true, nullsFirst=false]], inputOrdering=NOT_SORTED]"
        );
    }

    @Override
    protected Matcher<String> expectedToStringOfSimple() {
        return equalTo(
            "TopNOperator[count=0/4, elementTypes=[LONG], encoders=[DefaultUnsortable], "
                + "sortOrders=[SortOrder[channel=0, asc=true, nullsFirst=false]], inputOrdering=NOT_SORTED]"
        );
    }

    @Override
    protected SourceOperator simpleInput(BlockFactory blockFactory, int size) {
        return new SequenceLongBlockSourceOperator(blockFactory, LongStream.range(0, size).map(l -> randomLong()), between(1, size * 2));
    }

    @Override
    protected void assertSimpleOutput(List<Page> input, List<Page> results) {
        for (int i = 0; i < results.size() - 1; i++) {
            assertThat(results.get(i).getPositionCount(), equalTo(pageSize));
        }
        assertThat(results.get(results.size() - 1).getPositionCount(), lessThanOrEqualTo(pageSize));
        long[] topN = input.stream()
            .flatMapToLong(
                page -> IntStream.range(0, page.getPositionCount())
                    .filter(p -> false == page.getBlock(0).isNull(p))
                    .mapToLong(p -> ((LongBlock) page.getBlock(0)).getLong(p))
            )
            .sorted()
            .limit(4)
            .toArray();
        assertThat(
            results.stream()
                .flatMapToLong(page -> IntStream.range(0, page.getPositionCount()).mapToLong(i -> page.<LongBlock>getBlock(0).getLong(i)))
                .toArray(),
            equalTo(topN)
        );
    }

    /**
     * Creates the appropriate top-N operator factory for the test subclass.
     */
    protected Operator.OperatorFactory createTopNOperatorFactory(
        int topCount,
        List<ElementType> elementTypes,
        List<TopNEncoder> encoders,
        List<TopNOperator.SortOrder> sortOrders,
        int[] groupKeys,
        int maxPageSize,
        long jumboPageBytes,
        TopNOperator.InputOrdering inputOrdering,
        @Nullable SharedMinCompetitive.Supplier minCompetitive
    ) {
        if (groupKeys.length > 0) {
            return new GroupedTopNOperator.GroupedTopNOperatorFactory(
                topCount,
                elementTypes,
                encoders,
                sortOrders,
                IntStream.of(groupKeys).boxed().toList(),
                maxPageSize,
                jumboPageBytes,
                GroupedTopNOperator.OutputOrdering.SORTED
            );
        }
        return new TopNOperator.TopNOperatorFactory(
            topCount,
            elementTypes,
            encoders,
            sortOrders,
            maxPageSize,
            jumboPageBytes,
            inputOrdering,
            minCompetitive
        );
    }

    public void testRandomTopN() {
        for (boolean asc : List.of(true, false)) {
            testRandomTopN(asc, driverContext());
        }
    }

    public void testRandomTopNCranky() {
        try {
            testRandomTopN(randomBoolean(), crankyDriverContext());
            logger.info("cranky didn't break us");
        } catch (CircuitBreakingException e) {
            logger.info("broken", e);
            assertThat(e.getMessage(), equalTo(CrankyCircuitBreakerService.ERROR_MESSAGE));
        }
    }

    protected void testRandomTopN(boolean asc, DriverContext context) {
        int limit = randomIntBetween(1, 20);
        List<Long> inputValues = randomList(0, 5000, () -> randomLong());
        List<Long> expectedValues = inputValues.stream().sorted(asc ? naturalOrder() : reverseOrder()).limit(limit).toList();
        List<Long> outputValues = topNLong(context, inputValues, limit, asc, false);
        assertThat(outputValues, equalTo(expectedValues));
    }

    private void testTopNSortedInput(int topNCount, List<List<Integer>> pagesValues, List<List<Integer>> expectedResult, boolean asc) {
        testTopNSortedInput(topNCount, pagesValues, expectedResult, asc, true);
    }

    public static boolean isSorted(List<Integer> list, boolean asc, boolean nullsFirst) {
        Comparator<Integer> comparator = Integer::compare;

        if (asc == false) {
            comparator = comparator.reversed();
        }
        comparator = nullsFirst ? Comparator.nullsFirst(comparator) : Comparator.nullsLast(comparator);

        for (int i = 1; i < list.size(); i++) {
            if (comparator.compare(list.get(i - 1), list.get(i)) > 0) {
                return false;
            }
        }

        return true;
    }

    private void testTopNSortedInput(
        int topNCount,
        List<List<Integer>> pagesValues,
        List<List<Integer>> expectedResult,
        boolean asc,
        boolean nullsFirst
    ) {
        var layout = ChannelLayout.forDataColumns(1, groupKeys());

        List<Page> pages = new ArrayList<>(pagesValues.size());
        for (var pageValues : pagesValues) {
            assert isSorted(pageValues, asc, nullsFirst);
            try (Block.Builder column = INT.newBlockBuilder(8, driverContext().blockFactory())) {
                for (var value : pageValues) {
                    append(column, value);
                }
                pages.add(new Page(layout.buildPageBlocks(pageValues.size(), driverContext().blockFactory(), column.build())));
            }
        }
        List<List<Object>> actual = new ArrayList<>();
        DriverContext driverContext = driverContext();

        List<ElementType> elementTypes = new ArrayList<>();
        List<TopNEncoder> encoders = new ArrayList<>();
        for (int ch = 0; ch < layout.totalChannels(); ch++) {
            elementTypes.add(INT);
            encoders.add(layout.groupKeySet().contains(ch) ? DEFAULT_UNSORTABLE : DEFAULT_SORTABLE);
        }

        try (
            Driver driver = TestDriverFactory.create(
                driverContext,
                new CannedSourceOperator(pages.iterator()),
                List.of(
                    createTopNOperatorFactory(
                        topNCount,
                        elementTypes,
                        encoders,
                        List.of(new TopNOperator.SortOrder(layout.dataChannel(0), asc, nullsFirst)),
                        groupKeys(),
                        randomPageSize(),
                        randomJumboPageBytes(),
                        InputOrdering.SORTED,
                        null
                    ).get(driverContext)
                ),
                new PageConsumerOperator(p -> readInto(actual, p))
            )
        ) {
            new TestDriverRunner().run(driver);
        }

        assertThat(layout.extractDataColumns(actual), equalTo(expectedResult));
    }

    private void testTopNSortedInputWithTwoColumns(
        int topNCount,
        List<List<Tuple<Integer, Integer>>> pagesValues,
        List<List<Integer>> expectedResult,
        boolean asc,
        boolean nullsFirst
    ) {
        var layout = ChannelLayout.forDataColumns(2, groupKeys());

        List<Page> pages = new ArrayList<>(pagesValues.size());
        for (var pageValues : pagesValues) {
            try (
                Block.Builder firstColumn = INT.newBlockBuilder(8, driverContext().blockFactory());
                Block.Builder secondColumn = INT.newBlockBuilder(8, driverContext().blockFactory());
            ) {
                for (var value : pageValues) {
                    append(firstColumn, value.v1());
                    append(secondColumn, value.v2());
                }
                pages.add(
                    new Page(
                        layout.buildPageBlocks(pageValues.size(), driverContext().blockFactory(), firstColumn.build(), secondColumn.build())
                    )
                );
            }
        }
        List<List<Object>> actual = new ArrayList<>();
        DriverContext driverContext = driverContext();

        List<ElementType> elementTypes = new ArrayList<>();
        List<TopNEncoder> encoders = new ArrayList<>();
        for (int ch = 0; ch < layout.totalChannels(); ch++) {
            elementTypes.add(INT);
            encoders.add(layout.groupKeySet().contains(ch) ? DEFAULT_UNSORTABLE : DEFAULT_SORTABLE);
        }

        try (
            Driver driver = TestDriverFactory.create(
                driverContext,
                new CannedSourceOperator(pages.iterator()),
                List.of(
                    createTopNOperatorFactory(
                        topNCount,
                        elementTypes,
                        encoders,
                        List.of(
                            new TopNOperator.SortOrder(layout.dataChannel(0), asc, nullsFirst),
                            new TopNOperator.SortOrder(layout.dataChannel(1), asc, nullsFirst)
                        ),
                        groupKeys(),
                        randomPageSize(),
                        randomJumboPageBytes(),
                        InputOrdering.SORTED,
                        null
                    ).get(driverContext)
                ),
                new PageConsumerOperator(p -> readInto(actual, p))
            )
        ) {
            new TestDriverRunner().run(driver);
        }

        assertThat(layout.extractDataColumns(actual), equalTo(expectedResult));
    }

    public final void testTopNWithSortedInputToString() {
        var topN = createTopNOperatorFactory(
            4,
            List.of(LONG),
            List.of(DEFAULT_UNSORTABLE),
            List.of(new TopNOperator.SortOrder(0, true, false)),
            groupKeys(),
            pageSize,
            randomJumboPageBytes(),
            InputOrdering.SORTED,
            null
        );
        if (groupKeys().length > 0) {
            var expectedDescription = "GroupedTopNOperator[count=0/0/4"
                + ", elementTypes=[LONG], encoders=[DefaultUnsortable], "
                + "sortOrders=[SortOrder[channel=0, asc=true, nullsFirst=false]]"
                + ", groupKeys="
                + Arrays.toString(groupKeys())
                + ", outputOrdering=SORTED]";
            try (Operator operator = topN.get(driverContext())) {
                assertThat(operator.toString(), equalTo(expectedDescription));
            }
        } else {
            var expectedDescription = "TopNOperator[count=0/4"
                + ", elementTypes=[LONG], encoders=[DefaultUnsortable], "
                + "sortOrders=[SortOrder[channel=0, asc=true, nullsFirst=false]]"
                + ", inputOrdering=SORTED]";
            try (Operator operator = topN.get(driverContext())) {
                assertThat(operator.toString(), equalTo(expectedDescription));
            }
        }
    }

    public void testTopNWithSortedInputAsc() {
        testTopNSortedInput(
            5,
            Arrays.asList(Arrays.asList(1, 2, 4), Arrays.asList(4, 20, 100), Arrays.asList(5, 10)),
            Arrays.asList(Arrays.asList(1, 2, 4, 4, 5)),
            true
        );

        testTopNSortedInput(
            6,
            Arrays.asList(Arrays.asList(1, 2, 4), Arrays.asList(4, 20, 100), Arrays.asList(5, 10)),
            Arrays.asList(Arrays.asList(1, 2, 4, 4, 5, 10)),
            true
        );

        testTopNSortedInput(
            3,
            Arrays.asList(Arrays.asList(1, 2, 4), Arrays.asList(4, 20, 100), Arrays.asList(5, 10)),
            Arrays.asList(Arrays.asList(1, 2, 4)),
            true
        );

        testTopNSortedInput(
            1,
            Arrays.asList(Arrays.asList(1, 2, 4), Arrays.asList(4, 20, 100), Arrays.asList(5, 10)),
            Arrays.asList(Arrays.asList(1)),
            true
        );

        testTopNSortedInput(
            0,
            Arrays.asList(Arrays.asList(1, 2, 4), Arrays.asList(4, 20, 100), Arrays.asList(5, 10)),
            Arrays.asList(),
            true,
            true
        );
    }

    public void testTopNWithSortedInputDesc() {
        testTopNSortedInput(
            6,
            Arrays.asList(Arrays.asList(100, 20, 4), Arrays.asList(4, 2, 1), Arrays.asList(10, 5)),
            Arrays.asList(Arrays.asList(100, 20, 10, 5, 4, 4)),
            false
        );

        testTopNSortedInput(
            3,
            Arrays.asList(Arrays.asList(100, 20, 4), Arrays.asList(4, 2, 1), Arrays.asList(10, 5)),
            Arrays.asList(Arrays.asList(100, 20, 10)),
            false
        );

        testTopNSortedInput(
            2,
            Arrays.asList(Arrays.asList(100, 20, 4), Arrays.asList(4, 2, 1), Arrays.asList(10, 5)),
            Arrays.asList(Arrays.asList(100, 20)),
            false
        );

        testTopNSortedInput(
            1,
            Arrays.asList(Arrays.asList(100, 20, 4), Arrays.asList(4, 2, 1), Arrays.asList(10, 5)),
            Arrays.asList(Arrays.asList(100)),
            false
        );

        testTopNSortedInput(
            0,
            Arrays.asList(Arrays.asList(100, 20, 4), Arrays.asList(4, 2, 1), Arrays.asList(10, 5)),
            Arrays.asList(),
            false
        );
    }

    public void testTopNWithSortedInputAscAndTwoColumns() {
        testTopNSortedInputWithTwoColumns(
            3,
            Arrays.asList(
                Arrays.asList(new Tuple<>(1, 0), new Tuple<>(2, 0), new Tuple<>(4, 2)),
                Arrays.asList(new Tuple<>(4, 1), new Tuple<>(10, 2), new Tuple<>(100, 0)),
                Arrays.asList(new Tuple<>(5, 0), new Tuple<>(10, 1))
            ),
            Arrays.asList(Arrays.asList(1, 2, 4), Arrays.asList(0, 0, 1)),
            true,
            true
        );

        testTopNSortedInputWithTwoColumns(
            3,
            Arrays.asList(
                Arrays.asList(new Tuple<>(null, 0), new Tuple<>(2, 0), new Tuple<>(4, 2)),
                Arrays.asList(new Tuple<>(4, null), new Tuple<>(10, 2), new Tuple<>(100, 0)),
                Arrays.asList(new Tuple<>(5, 0), new Tuple<>(10, 1))
            ),
            Arrays.asList(Arrays.asList(null, 2, 4), Arrays.asList(0, 0, null)),
            true,
            true
        );

        testTopNSortedInputWithTwoColumns(
            3,
            Arrays.asList(
                Arrays.asList(new Tuple<>(2, 0), new Tuple<>(4, 2), new Tuple<>(null, 0)),
                Arrays.asList(new Tuple<>(4, null), new Tuple<>(10, 2), new Tuple<>(100, 0)),
                Arrays.asList(new Tuple<>(5, 0), new Tuple<>(10, 1))
            ),
            Arrays.asList(Arrays.asList(2, 4, 4), Arrays.asList(0, 2, null)),
            true,
            false
        );

    }

    public void testTopNWithSortedInputAscWithEmptyPages() {
        testTopNSortedInput(
            4,
            Arrays.asList(Arrays.asList(), Arrays.asList(4, 20, 100), Arrays.asList(5, 10)),
            Arrays.asList(Arrays.asList(4, 5, 10, 20)),
            true
        );

        testTopNSortedInput(
            20,
            Arrays.asList(Arrays.asList(), Arrays.asList(4, 20, 100), Arrays.asList()),
            Arrays.asList(Arrays.asList(4, 20, 100)),
            true
        );

        testTopNSortedInput(
            3,
            Arrays.asList(Arrays.asList(), Arrays.asList(100, 20, 4), Arrays.asList(10, 5)),
            Arrays.asList(Arrays.asList(100, 20, 10)),
            false
        );

        testTopNSortedInput(
            20,
            Arrays.asList(Arrays.asList(), Arrays.asList(100, 20, 4), Arrays.asList()),
            Arrays.asList(Arrays.asList(100, 20, 4)),
            false
        );
    }

    public void testTopNWithSortedInputAscWithNulls() {
        testTopNSortedInput(
            5,
            Arrays.asList(Arrays.asList(1, 2, 4, null), Arrays.asList(4, 20, 100, null), Arrays.asList(5, 10, null)),
            Arrays.asList(Arrays.asList(1, 2, 4, 4, 5)),
            true,
            false
        );

        testTopNSortedInput(
            10,
            Arrays.asList(Arrays.asList(1, 2, 4, null), Arrays.asList(4, 20, 100, null), Arrays.asList(5, 10, null)),
            Arrays.asList(Arrays.asList(1, 2, 4, 4, 5, 10, 20, 100, null, null)),
            true,
            false
        );

        testTopNSortedInput(
            10,
            Arrays.asList(Arrays.asList(null, 1, 2, 4), Arrays.asList(null, 4, 20, 100), Arrays.asList(null, 5, 10)),
            Arrays.asList(Arrays.asList(null, null, null, 1, 2, 4, 4, 5, 10, 20)),
            true,
            true
        );

        testTopNSortedInput(
            3,
            Arrays.asList(Arrays.asList(null, 1, 2, 4), Arrays.asList(null, 4, 20, 100), Arrays.asList(null, 5, 10)),
            Arrays.asList(Arrays.asList(null, null, null)),
            true,
            true
        );

        testTopNSortedInput(
            5,
            Arrays.asList(Arrays.asList(null, 1, 2, 4), Arrays.asList(null, 4, 20, 100), Arrays.asList(null, 5, 10)),
            Arrays.asList(Arrays.asList(null, null, null, 1, 2)),
            true,
            true
        );

        testTopNSortedInput(
            7,
            Arrays.asList(Arrays.asList(null, 1, 2, 4), Arrays.asList(null, 4, 20, 100), Arrays.asList(null, 5, 10)),
            Arrays.asList(Arrays.asList(null, null, null, 1, 2, 4, 4)),
            true,
            true
        );
    }

    public void testTopNWithSortedInputDescWithNulls() {
        testTopNSortedInput(
            6,
            Arrays.asList(Arrays.asList(100, 20, 4, null), Arrays.asList(4, 2, 1, null), Arrays.asList(10, 5, null)),
            Arrays.asList(Arrays.asList(100, 20, 10, 5, 4, 4)),
            false,
            false
        );

        testTopNSortedInput(
            6,
            Arrays.asList(Arrays.asList(null, 100, 20, 4), Arrays.asList(4, 2, 1), Arrays.asList(null, 10, 5)),
            Arrays.asList(Arrays.asList(null, null, 100, 20, 10, 5)),
            false,
            true
        );

        testTopNSortedInput(
            3,
            Arrays.asList(Arrays.asList(null, 100, 20, 4), Arrays.asList(4, 2, 1), Arrays.asList(null, 10, 5)),
            Arrays.asList(Arrays.asList(null, null, 100)),
            false,
            true
        );

        testTopNSortedInput(
            2,
            Arrays.asList(Arrays.asList(null, 100, 20, 4), Arrays.asList(4, 2, 1), Arrays.asList(null, 10, 5)),
            Arrays.asList(Arrays.asList(null, null)),
            false,
            true
        );
    }

    public void testBasicTopN() {
        List<Long> values = Arrays.asList(2L, 1L, 4L, null, 5L, 10L, null, 20L, 4L, 100L);
        assertThat(topNLong(values, 1, true, false), equalTo(Arrays.asList(1L)));
        assertThat(topNLong(values, 1, false, false), equalTo(Arrays.asList(100L)));
        assertThat(topNLong(values, 2, true, false), equalTo(Arrays.asList(1L, 2L)));
        assertThat(topNLong(values, 2, false, false), equalTo(Arrays.asList(100L, 20L)));
        assertThat(topNLong(values, 3, true, false), equalTo(Arrays.asList(1L, 2L, 4L)));
        assertThat(topNLong(values, 3, false, false), equalTo(Arrays.asList(100L, 20L, 10L)));
        assertThat(topNLong(values, 4, true, false), equalTo(Arrays.asList(1L, 2L, 4L, 4L)));
        assertThat(topNLong(values, 4, false, false), equalTo(Arrays.asList(100L, 20L, 10L, 5L)));
        assertThat(topNLong(values, 100, true, false), equalTo(Arrays.asList(1L, 2L, 4L, 4L, 5L, 10L, 20L, 100L, null, null)));
        assertThat(topNLong(values, 100, false, false), equalTo(Arrays.asList(100L, 20L, 10L, 5L, 4L, 4L, 2L, 1L, null, null)));
        assertThat(topNLong(values, 1, true, true), equalTo(Arrays.asList(new Long[] { null })));
        assertThat(topNLong(values, 1, false, true), equalTo(Arrays.asList(new Long[] { null })));
        assertThat(topNLong(values, 2, true, true), equalTo(Arrays.asList(null, null)));
        assertThat(topNLong(values, 2, false, true), equalTo(Arrays.asList(null, null)));
        assertThat(topNLong(values, 3, true, true), equalTo(Arrays.asList(null, null, 1L)));
        assertThat(topNLong(values, 3, false, true), equalTo(Arrays.asList(null, null, 100L)));
        assertThat(topNLong(values, 4, true, true), equalTo(Arrays.asList(null, null, 1L, 2L)));
        assertThat(topNLong(values, 4, false, true), equalTo(Arrays.asList(null, null, 100L, 20L)));
        assertThat(topNLong(values, 100, true, true), equalTo(Arrays.asList(null, null, 1L, 2L, 4L, 4L, 5L, 10L, 20L, 100L)));
        assertThat(topNLong(values, 100, false, true), equalTo(Arrays.asList(null, null, 100L, 20L, 10L, 5L, 4L, 4L, 2L, 1L)));
    }

    protected List<Long> topNLong(List<Long> inputValues, int limit, boolean ascendingOrder, boolean nullsFirst) {
        return topNLong(driverContext(), inputValues, limit, ascendingOrder, nullsFirst);
    }

    protected List<Long> topNLong(
        DriverContext driverContext,
        List<Long> inputValues,
        int limit,
        boolean ascendingOrder,
        boolean nullsFirst
    ) {
        return topNTwoLongColumns(
            driverContext,
            inputValues.stream().map(v -> tuple(v, 0L)).toList(),
            limit,
            List.of(DEFAULT_UNSORTABLE, DEFAULT_UNSORTABLE),
            List.of(new TopNOperator.SortOrder(0, ascendingOrder, nullsFirst)),
            groupKeys()
        ).stream().map(Tuple::v1).toList();
    }

    private static TupleLongLongBlockSourceOperator longLongSourceOperator(DriverContext driverContext, List<Tuple<Long, Long>> values) {
        return new TupleLongLongBlockSourceOperator(driverContext.blockFactory(), values, randomIntBetween(1, 1000));
    }

    public void testCompareInts() {
        BlockFactory blockFactory = blockFactory();
        testCompare(
            new Page(
                blockFactory.newIntBlockBuilder(2).appendInt(Integer.MIN_VALUE).appendInt(randomIntBetween(-1000, -1)).build(),
                blockFactory.newIntBlockBuilder(2).appendInt(randomIntBetween(-1000, -1)).appendInt(0).build(),
                blockFactory.newIntBlockBuilder(2).appendInt(0).appendInt(randomIntBetween(1, 1000)).build(),
                blockFactory.newIntBlockBuilder(2).appendInt(randomIntBetween(1, 1000)).appendInt(Integer.MAX_VALUE).build(),
                blockFactory.newIntBlockBuilder(2).appendInt(0).appendInt(Integer.MAX_VALUE).build()
            ),
            INT,
            DEFAULT_SORTABLE
        );
    }

    public void testCompareLongs() {
        BlockFactory blockFactory = blockFactory();
        testCompare(
            new Page(
                blockFactory.newLongBlockBuilder(2).appendLong(Long.MIN_VALUE).appendLong(randomLongBetween(-1000, -1)).build(),
                blockFactory.newLongBlockBuilder(2).appendLong(randomLongBetween(-1000, -1)).appendLong(0).build(),
                blockFactory.newLongBlockBuilder(2).appendLong(0).appendLong(randomLongBetween(1, 1000)).build(),
                blockFactory.newLongBlockBuilder(2).appendLong(randomLongBetween(1, 1000)).appendLong(Long.MAX_VALUE).build(),
                blockFactory.newLongBlockBuilder(2).appendLong(0).appendLong(Long.MAX_VALUE).build()
            ),
            LONG,
            DEFAULT_SORTABLE
        );
    }

    public void testCompareFloats() {
        BlockFactory blockFactory = blockFactory();
        testCompare(
            new Page(
                blockFactory.newFloatBlockBuilder(2).appendFloat(-Float.MAX_VALUE).appendFloat(randomFloatBetween(-1000, -1, true)).build(),
                blockFactory.newFloatBlockBuilder(2).appendFloat(randomFloatBetween(-1000, -1, true)).appendFloat(0.0f).build(),
                blockFactory.newFloatBlockBuilder(2).appendFloat(0).appendFloat(randomFloatBetween(1, 1000, true)).build(),
                blockFactory.newFloatBlockBuilder(2).appendFloat(randomLongBetween(1, 1000)).appendFloat(Float.MAX_VALUE).build(),
                blockFactory.newFloatBlockBuilder(2).appendFloat(0.0f).appendFloat(Float.MAX_VALUE).build()
            ),
            FLOAT,
            DEFAULT_SORTABLE
        );
    }

    public void testCompareDoubles() {
        BlockFactory blockFactory = blockFactory();
        testCompare(
            new Page(
                blockFactory.newDoubleBlockBuilder(2)
                    .appendDouble(-Double.MAX_VALUE)
                    .appendDouble(randomDoubleBetween(-1000, -1, true))
                    .build(),
                blockFactory.newDoubleBlockBuilder(2).appendDouble(randomDoubleBetween(-1000, -1, true)).appendDouble(0.0).build(),
                blockFactory.newDoubleBlockBuilder(2).appendDouble(0).appendDouble(randomDoubleBetween(1, 1000, true)).build(),
                blockFactory.newDoubleBlockBuilder(2).appendDouble(randomLongBetween(1, 1000)).appendDouble(Double.MAX_VALUE).build(),
                blockFactory.newDoubleBlockBuilder(2).appendDouble(0.0).appendDouble(Double.MAX_VALUE).build()
            ),
            DOUBLE,
            DEFAULT_SORTABLE
        );
    }

    public void testCompareUtf8() {
        BlockFactory blockFactory = blockFactory();
        testCompare(
            new Page(
                blockFactory.newBytesRefBlockBuilder(2).appendBytesRef(new BytesRef("bye")).appendBytesRef(new BytesRef("hello")).build()
            ),
            BYTES_REF,
            UTF8
        );
    }

    public void testCompareBooleans() {
        BlockFactory blockFactory = blockFactory();
        testCompare(
            new Page(blockFactory.newBooleanBlockBuilder(2).appendBoolean(false).appendBoolean(true).build()),
            BOOLEAN,
            DEFAULT_SORTABLE
        );
    }

    private void testCompare(Page page, ElementType elementType, TopNEncoder encoder) {
        Block nullBlock = TestBlockFactory.getNonBreakingInstance().newConstantNullBlock(1);
        Page nullPage = new Page(nullBlock, nullBlock, nullBlock, nullBlock, nullBlock);

        for (int b = 0; b < page.getBlockCount(); b++) {
            // Non-null identity
            for (int p = 0; p < page.getPositionCount(); p++) {
                TopNRow row = row(elementType, encoder, b, randomBoolean(), randomBoolean(), page, p);
                assertThat(row, equalTo(row));
                assertThat(row.compareTo(row), equalTo(0));
            }

            // Null identity
            for (int p = 0; p < page.getPositionCount(); p++) {
                TopNRow row = row(elementType, encoder, b, randomBoolean(), randomBoolean(), nullPage, p);
                assertThat(row, equalTo(row));
                assertThat(row.compareTo(row), equalTo(0));
            }

            // nulls first
            for (int p = 0; p < page.getPositionCount(); p++) {
                boolean asc = randomBoolean();
                TopNRow nonNullRow = row(elementType, encoder, b, asc, true, page, p);
                TopNRow nullRow = row(elementType, encoder, b, asc, true, nullPage, p);
                assertThat(nonNullRow, not(equalTo(nullRow)));
                assertThat(nonNullRow, lessThan(nullRow));
                assertThat(nullRow, greaterThan(nonNullRow));
            }

            // nulls last
            for (int p = 0; p < page.getPositionCount(); p++) {
                boolean asc = randomBoolean();
                TopNRow nonNullRow = row(elementType, encoder, b, asc, false, page, p);
                TopNRow nullRow = row(elementType, encoder, b, asc, false, nullPage, p);
                assertThat(nonNullRow, not(equalTo(nullRow)));
                assertThat(nonNullRow, greaterThan(nullRow));
                assertThat(nullRow, lessThan(nonNullRow));
            }

            // ascending
            {
                boolean nullsFirst = randomBoolean();
                TopNRow r1 = row(elementType, encoder, b, true, nullsFirst, page, 0);
                TopNRow r2 = row(elementType, encoder, b, true, nullsFirst, page, 1);
                assertThat(r1, not(equalTo(r2)));
                assertThat(r1, greaterThan(r2));
                assertThat(r2, lessThan(r1));
            }
            // descending
            {
                boolean nullsFirst = randomBoolean();
                TopNRow r1 = row(elementType, encoder, b, false, nullsFirst, page, 0);
                TopNRow r2 = row(elementType, encoder, b, false, nullsFirst, page, 1);
                assertThat(r1, not(equalTo(r2)));
                assertThat(r1, lessThan(r2));
                assertThat(r2, greaterThan(r1));
            }
        }
        page.releaseBlocks();
    }

    private TopNRow row(
        ElementType elementType,
        TopNEncoder encoder,
        int channel,
        boolean asc,
        boolean nullsFirst,
        Page page,
        int position
    ) {
        final var sortOrders = List.of(new TopNOperator.SortOrder(channel, asc, nullsFirst));
        boolean[] channelInKey = new boolean[page.getBlockCount()];
        channelInKey[channel] = true;
        TopNOperator.RowFiller rf = new TopNOperator.RowFiller(
            IntStream.range(0, page.getBlockCount()).mapToObj(i -> elementType).toList(),
            IntStream.range(0, page.getBlockCount()).mapToObj(i -> encoder).toList(),
            sortOrders,
            channelInKey,
            page
        );
        TopNRow row = new TopNRow(nonBreakingBigArrays().breakerService().getBreaker("request"), 0, 0);
        rf.writeKey(position, row);
        rf.writeValues(position, row);
        return row;
    }

    public void testTopNTwoColumns() {
        List<Tuple<Long, Long>> values = Arrays.asList(tuple(1L, 1L), tuple(1L, 2L), tuple(null, null), tuple(null, 1L), tuple(1L, null));
        assertThat(
            topNTwoLongColumns(
                driverContext(),
                values,
                5,
                List.of(TopNEncoder.DEFAULT_SORTABLE, TopNEncoder.DEFAULT_SORTABLE),
                List.of(new TopNOperator.SortOrder(0, true, false), new TopNOperator.SortOrder(1, true, false)),
                groupKeys()
            ),
            equalTo(List.of(tuple(1L, 1L), tuple(1L, 2L), tuple(1L, null), tuple(null, 1L), tuple(null, null)))
        );
        assertThat(
            topNTwoLongColumns(
                driverContext(),
                values,
                5,
                List.of(TopNEncoder.DEFAULT_SORTABLE, TopNEncoder.DEFAULT_SORTABLE),
                List.of(new TopNOperator.SortOrder(0, true, true), new TopNOperator.SortOrder(1, true, false)),
                groupKeys()
            ),
            equalTo(List.of(tuple(null, 1L), tuple(null, null), tuple(1L, 1L), tuple(1L, 2L), tuple(1L, null)))
        );
        assertThat(
            topNTwoLongColumns(
                driverContext(),
                values,
                5,
                List.of(TopNEncoder.DEFAULT_SORTABLE, TopNEncoder.DEFAULT_SORTABLE),
                List.of(new TopNOperator.SortOrder(0, true, false), new TopNOperator.SortOrder(1, true, true)),
                groupKeys()
            ),
            equalTo(List.of(tuple(1L, null), tuple(1L, 1L), tuple(1L, 2L), tuple(null, null), tuple(null, 1L)))
        );
    }

    public void testCollectAllValues() {
        DriverContext driverContext = driverContext();
        BlockFactory blockFactory = driverContext.blockFactory();

        int size = 10;
        int topCount = 3;
        List<Block> blocks = new ArrayList<>();
        List<List<Object>> rawValues = new ArrayList<>();

        IntBlock keys = blockFactory.newIntArrayVector(IntStream.range(0, size).toArray(), size).asBlock();
        blocks.add(keys);
        rawValues.add(IntStream.range(0, size).<Object>mapToObj(Integer::valueOf).toList());

        List<ElementType> elementTypes = new ArrayList<>();
        List<TopNEncoder> encoders = new ArrayList<>();

        // Add the keys
        elementTypes.add(INT);
        encoders.add(DEFAULT_SORTABLE);

        for (ElementType e : ElementType.values()) {
            if (e == ElementType.UNKNOWN || e == COMPOSITE || e == EXPONENTIAL_HISTOGRAM || e == TDIGEST) {
                continue;
            }
            elementTypes.add(e);
            encoders.add(nonKeyEncoder(e));
            try (Block.Builder builder = e.newBlockBuilder(size, driverContext().blockFactory())) {
                var rawValuesForElement = new ArrayList<>(size);
                for (int i = 0; i < size; i++) {
                    Object value = randomValue(e);
                    append(builder, value);
                    rawValuesForElement.add(value);
                }
                blocks.add(builder.build());
                rawValues.add(rawValuesForElement);
            }
        }

        List<List<Object>> actualTop = new ArrayList<>();
        List<TopNOperator.SortOrder> sortOrders = List.of(new TopNOperator.SortOrder(0, false, false));
        try (
            Driver driver = TestDriverFactory.create(
                driverContext,
                new CannedSourceOperator(List.of(new Page(blocks.toArray(Block[]::new))).iterator()),
                List.of(
                    createTopNOperatorFactory(
                        topCount,
                        elementTypes,
                        encoders,
                        sortOrders,
                        groupKeys(),
                        randomPageSize(),
                        randomJumboPageBytes(),
                        InputOrdering.NOT_SORTED,
                        null
                    ).get(driverContext)
                ),
                new PageConsumerOperator(page -> readInto(actualTop, page))
            )
        ) {
            new TestDriverRunner().run(driver);
        }

        assertMap(actualTop, matchesList(expectedTop(rawValues, sortOrders, topCount)));
        assertDriverContext(driverContext);
    }

    protected List<List<Object>> expectedTop(List<List<Object>> input, List<TopNOperator.SortOrder> sortOrders, int topCount) {
        // input is channel-oriented, transpose to row-oriented for processing and then back format.
        return transpose(expectedTopRowOriented(transpose(input), sortOrders, topCount));
    }

    protected List<List<Object>> expectedTopRowOriented(
        List<List<Object>> rowOriented,
        List<TopNOperator.SortOrder> sortOrders,
        int topCount
    ) {
        Comparator<List<Object>> comparator = (row1, row2) -> {
            for (TopNOperator.SortOrder order : sortOrders) {
                Object v1 = row1.get(order.channel());
                Object v2 = row2.get(order.channel());
                boolean firstIsNull = v1 == null;
                boolean secondIsNull = v2 == null;

                if (firstIsNull || secondIsNull) {
                    int nullCompare = Boolean.compare(firstIsNull, secondIsNull) * (order.nullsFirst() ? -1 : 1);
                    if (nullCompare != 0) {
                        return nullCompare;
                    }
                    continue;
                }

                @SuppressWarnings("unchecked")
                int cmp = ((Comparable<Object>) v1).compareTo(v2);
                if (cmp != 0) {
                    return order.asc() ? cmp : -cmp;
                }
            }
            return 0;
        };

        return rowOriented.stream().sorted(comparator).limit(topCount).toList();
    }

    private static List<List<Object>> transpose(List<List<Object>> input) {
        if (input.isEmpty()) {
            return new ArrayList<>();
        }
        int numRows = input.getFirst().size();
        return IntStream.range(0, numRows).mapToObj(row -> input.stream().map(channel -> channel.get(row)).toList()).toList();
    }

    public void testCollectAllValues_RandomMultiValues() {
        DriverContext driverContext = driverContext();
        BlockFactory blockFactory = driverContext.blockFactory();

        int rows = 10;
        int topCount = 3;
        int blocksCount = 20;
        List<Block> blocks = new ArrayList<>();
        List<List<Object>> rawValues = new ArrayList<>();

        IntBlock keys = blockFactory.newIntArrayVector(IntStream.range(0, rows).toArray(), rows).asBlock();
        blocks.add(keys);
        rawValues.add(IntStream.range(0, rows).<Object>mapToObj(Integer::valueOf).toList());

        List<ElementType> elementTypes = new ArrayList<>(blocksCount);
        List<TopNEncoder> encoders = new ArrayList<>(blocksCount);

        // Add the keys
        elementTypes.add(INT);
        encoders.add(DEFAULT_UNSORTABLE);

        for (int type = 0; type < blocksCount; type++) {
            ElementType e = randomFrom(ElementType.values());
            if (e == ElementType.UNKNOWN || e == COMPOSITE || e == AGGREGATE_METRIC_DOUBLE || e == EXPONENTIAL_HISTOGRAM || e == TDIGEST) {
                continue;
            }
            elementTypes.add(e);
            encoders.add(nonKeyEncoder(e));
            List<Object> channelValues = new ArrayList<>();
            try (Block.Builder builder = e.newBlockBuilder(rows, driverContext().blockFactory())) {
                for (int i = 0; i < rows; i++) {
                    if (e != ElementType.DOC && e != ElementType.NULL && randomBoolean()) {
                        // generate a multi-value block
                        int mvCount = randomIntBetween(5, 10);
                        List<Object> mvValues = new ArrayList<>(mvCount);
                        builder.beginPositionEntry();
                        for (int j = 0; j < mvCount; j++) {
                            Object value = randomValue(e);
                            append(builder, value);
                            mvValues.add(value);
                        }
                        builder.endPositionEntry();
                        channelValues.add(mvValues);
                    } else {
                        Object value = randomValue(e);
                        append(builder, value);
                        channelValues.add(value);
                    }
                }
                blocks.add(builder.build());
                rawValues.add(channelValues);
            }
        }

        List<List<Object>> actualTop = new ArrayList<>();
        List<TopNOperator.SortOrder> sortOrders = List.of(new TopNOperator.SortOrder(0, false, false));
        try (
            Driver driver = TestDriverFactory.create(
                driverContext,
                new CannedSourceOperator(List.of(new Page(blocks.toArray(Block[]::new))).iterator()),
                List.of(
                    createTopNOperatorFactory(
                        topCount,
                        elementTypes,
                        encoders,
                        sortOrders,
                        groupKeys(),
                        randomPageSize(),
                        randomJumboPageBytes(),
                        InputOrdering.NOT_SORTED,
                        null
                    ).get(driverContext)
                ),
                new PageConsumerOperator(page -> readInto(actualTop, page))
            )
        ) {
            new TestDriverRunner().run(driver);
        }

        assertMap(actualTop, matchesList(expectedTop(rawValues, sortOrders, topCount)));
        assertDriverContext(driverContext);
    }

    private static TopNEncoder nonKeyEncoder(ElementType elementType) {
        return switch (elementType) {
            case BYTES_REF -> UTF8;
            case DOC -> new DocVectorEncoder(AlwaysReferencedIndexedByShardId.INSTANCE);
            default -> DEFAULT_UNSORTABLE;
        };
    }

    protected List<Tuple<Long, Long>> topNTwoLongColumns(
        DriverContext driverContext,
        List<Tuple<Long, Long>> values,
        int limit,
        List<TopNEncoder> encoder,
        List<TopNOperator.SortOrder> sortOrders,
        int[] groupKeys
    ) {
        var pages = topNMultipleColumns(
            driverContext,
            new TupleLongLongBlockSourceOperator(driverContext.blockFactory(), values, randomIntBetween(1, 1000)),
            limit,
            encoder,
            sortOrders,
            groupKeys
        );
        return pageToTuples(
            (block, i) -> block.isNull(i) ? null : ((LongBlock) block).getLong(i),
            (block, i) -> block.isNull(i) ? null : ((LongBlock) block).getLong(i),
            pages
        );
    }

    protected <T, S> List<Page> topNMultipleColumns(
        DriverContext driverContext,
        AbstractTypedBlockSourceOperator sourceOperator,
        int limit,
        List<TopNEncoder> encoder,
        List<TopNOperator.SortOrder> sortOrders,
        int[] groupKeys
    ) {
        var pages = new ArrayList<Page>();
        boolean success = false;
        try {
            try (
                Driver driver = TestDriverFactory.create(
                    driverContext,
                    sourceOperator,
                    List.of(
                        createTopNOperatorFactory(
                            limit,
                            sourceOperator.elementTypes(),
                            encoder,
                            sortOrders,
                            groupKeys,
                            randomPageSize(),
                            randomJumboPageBytes(),
                            InputOrdering.NOT_SORTED,
                            null
                        ).get(driverContext)
                    ),
                    new PageConsumerOperator(pages::add)
                )
            ) {
                new TestDriverRunner().run(driver);
            }
            assertDriverContext(driverContext);
            success = true;
        } finally {
            if (success == false) {
                Releasables.close(pages);
            }
        }
        return pages;
    }

    protected static <T, S> List<Tuple<T, S>> pageToTuples(
        BiFunction<Block, Integer, T> getFirstBlockValue,
        BiFunction<Block, Integer, S> getSecondBlockValue,
        List<Page> pages
    ) {
        var result = new ArrayList<Tuple<T, S>>();
        for (Page page : pages) {
            var block1 = page.getBlock(0);
            var block2 = page.getBlock(1);
            for (int i = 0; i < block1.getPositionCount(); i++) {
                result.add(
                    tuple(
                        block1.isNull(i) ? null : getFirstBlockValue.apply(block1, i),
                        block2.isNull(i) ? null : getSecondBlockValue.apply(block2, i)
                    )
                );
            }
            page.releaseBlocks();
        }

        return result;
    }

    public void testTopNManyDescriptionAndToString() {
        int fixedLength = between(1, 100);
        Operator.OperatorFactory factory = createTopNOperatorFactory(
            10,
            List.of(BYTES_REF, BYTES_REF),
            List.of(UTF8, new FixedLengthAscTopNEncoder(fixedLength)),
            List.of(new TopNOperator.SortOrder(0, false, false), new TopNOperator.SortOrder(1, false, true)),
            groupKeys(),
            randomPageSize(),
            randomJumboPageBytes(),
            InputOrdering.NOT_SORTED,
            null
        );
        String sorts = List.of("SortOrder[channel=0, asc=false, nullsFirst=false]", "SortOrder[channel=1, asc=false, nullsFirst=true]")
            .stream()
            .collect(Collectors.joining(", "));
        if (groupKeys().length > 0) {
            String tail = ", elementTypes=[BYTES_REF, BYTES_REF], encoders=[Utf8Asc, FixedLengthAsc["
                + fixedLength
                + "]], sortOrders=["
                + sorts
                + "], groupKeys="
                + Arrays.toString(groupKeys())
                + ", outputOrdering=SORTED]";
            assertThat(factory.describe(), equalTo("GroupedTopNOperator[count=10" + tail));
            try (Operator operator = factory.get(driverContext())) {
                assertThat(operator.toString(), equalTo("GroupedTopNOperator[count=0/0/10" + tail));
            }
        } else {
            String tail = ", elementTypes=[BYTES_REF, BYTES_REF], encoders=[Utf8Asc, FixedLengthAsc["
                + fixedLength
                + "]], sortOrders=["
                + sorts
                + "], inputOrdering=NOT_SORTED]";
            assertThat(factory.describe(), equalTo("TopNOperator[count=10" + tail));
            try (Operator operator = factory.get(driverContext())) {
                assertThat(operator.toString(), equalTo("TopNOperator[count=0/10" + tail));
            }
        }
    }

    private static final List<List<Object>> INT_MV = List.of(
        List.of(100),
        List.of(63, 61, 62),
        List.of(22, 21, 22),
        List.of(50),
        List.of(-1, 63, 2)
    );

    private static final List<List<Object>> LONG_MV = List.of(
        List.of(17, -1, -5, 0, 4),
        List.of(1, 2, 3, 4, 5),
        List.of(5, 4, 3, 2, 2),
        List.of(),
        List.of(5000, 1000, 7000),
        List.of(),
        List.of(-10000)
    );

    private static final List<List<Object>> DOUBLE_MV = List.of(
        List.of(0.01, 0.01, 1, 1, 1),
        List.of(-1, -0.01, 1, 0.01),
        List.of(0, 0, 17),
        List.of(),
        List.of(1, 5, -1, -0.01, -5),
        List.of(100),
        List.of(63, -61, -62.123)
    );

    private static final List<List<Object>> BOOL_MV = List.of(
        List.of(true, true, true),
        List.of(true, false),
        List.of(true),
        List.of(false),
        List.of(false, false, false),
        List.of(true, false)
    );

    public void testTopNWithSortingOnSameField_DESC_then_ASC_int() {
        assertSortingOnMV(
            INT_MV,
            List.of(100, List.of(-1, 63, 2), List.of(63, 61, 62), 50, List.of(22, 21, 22)),
            INT,
            DEFAULT_SORTABLE,
            new TopNOperator.SortOrder(0, false, false),
            new TopNOperator.SortOrder(0, true, false)
        );
    }

    public void testTopNWithSortingOnSameField_DESC_then_ASC_long() {
        List<Object> expectedValues = new ArrayList<>();
        expectedValues.addAll(
            List.of(
                List.of(5000L, 1000L, 7000L),
                List.of(17L, -1L, -5L, 0L, 4L),
                List.of(1L, 2L, 3L, 4L, 5L),
                List.of(5L, 4L, 3L, 2L, 2L),
                -10000L
            )
        );
        expectedValues.add(null);
        expectedValues.add(null);

        assertSortingOnMV(
            LONG_MV,
            expectedValues,
            LONG,
            DEFAULT_SORTABLE,
            new TopNOperator.SortOrder(0, false, false),
            new TopNOperator.SortOrder(0, true, false)
        );
    }

    public void testTopNWithSortingOnSameField_DESC_then_ASC_double() {
        List<Object> expectedValues = new ArrayList<>();
        expectedValues.addAll(
            List.of(
                100d,
                List.of(63d, -61d, -62.123d),
                List.of(0d, 0d, 17d),
                List.of(1d, 5d, -1d, -0.01d, -5d),
                List.of(-1d, -0.01d, 1d, 0.01d),
                List.of(0.01d, 0.01d, 1d, 1d, 1d)
            )
        );
        expectedValues.add(null);

        assertSortingOnMV(
            DOUBLE_MV,
            expectedValues,
            DOUBLE,
            DEFAULT_SORTABLE,
            new TopNOperator.SortOrder(0, false, false),
            new TopNOperator.SortOrder(0, true, false)
        );
    }

    public void testTopNWithSortingOnSameField_DESC_then_ASC_boolean() {
        assertSortingOnMV(
            BOOL_MV,
            List.of(List.of(true, false), List.of(true, false), true, List.of(true, true, true), List.of(false, false, false), false),
            BOOLEAN,
            DEFAULT_SORTABLE,
            new TopNOperator.SortOrder(0, false, false),
            new TopNOperator.SortOrder(0, true, false)
        );
    }

    public void testTopNWithSortingOnSameField_DESC_then_ASC_BytesRef() {
        assertSortingOnMV(
            INT_MV,
            List.of(
                List.of(new BytesRef("-1"), new BytesRef("63"), new BytesRef("2")),
                List.of(new BytesRef("63"), new BytesRef("61"), new BytesRef("62")),
                new BytesRef("50"),
                List.of(new BytesRef("22"), new BytesRef("21"), new BytesRef("22")),
                new BytesRef("100")
            ),
            BYTES_REF,
            UTF8,
            new TopNOperator.SortOrder(0, false, false),
            new TopNOperator.SortOrder(0, true, false)
        );
    }

    public void testTopNWithSortingOnSameField_ASC_then_DESC_int() {
        assertSortingOnMV(
            INT_MV,
            List.of(List.of(-1, 63, 2), List.of(22, 21, 22), 50, List.of(63, 61, 62), 100),
            INT,
            DEFAULT_SORTABLE,
            new TopNOperator.SortOrder(0, true, false),
            new TopNOperator.SortOrder(0, false, false)
        );
    }

    public void testTopNWithSortingOnSameField_ASC_then_DESC_long() {
        List<Object> expectedValues = new ArrayList<>();
        expectedValues.addAll(
            List.of(
                -10000L,
                List.of(17L, -1L, -5L, 0L, 4L),
                List.of(1L, 2L, 3L, 4L, 5L),
                List.of(5L, 4L, 3L, 2L, 2L),
                List.of(5000L, 1000L, 7000L)
            )
        );
        expectedValues.add(null);
        expectedValues.add(null);

        assertSortingOnMV(
            LONG_MV,
            expectedValues,
            LONG,
            DEFAULT_SORTABLE,
            new TopNOperator.SortOrder(0, true, false),
            new TopNOperator.SortOrder(0, false, false)
        );
    }

    public void testTopNWithSortingOnSameField_ASC_then_DESC_double() {
        List<Object> expectedValues = new ArrayList<>();
        expectedValues.addAll(
            List.of(
                List.of(63d, -61d, -62.123d),
                List.of(1d, 5d, -1d, -0.01d, -5d),
                List.of(-1d, -0.01d, 1d, 0.01d),
                List.of(0d, 0d, 17d),
                List.of(0.01d, 0.01d, 1d, 1d, 1d),
                100d
            )
        );
        expectedValues.add(null);

        assertSortingOnMV(
            DOUBLE_MV,
            expectedValues,
            DOUBLE,
            DEFAULT_SORTABLE,
            new TopNOperator.SortOrder(0, true, false),
            new TopNOperator.SortOrder(0, false, false)
        );
    }

    public void testTopNWithSortingOnSameField_ASC_then_DESC_BytesRef() {
        assertSortingOnMV(
            INT_MV,
            List.of(
                List.of(new BytesRef("-1"), new BytesRef("63"), new BytesRef("2")),
                new BytesRef("100"),
                List.of(new BytesRef("22"), new BytesRef("21"), new BytesRef("22")),
                new BytesRef("50"),
                List.of(new BytesRef("63"), new BytesRef("61"), new BytesRef("62"))
            ),
            BYTES_REF,
            UTF8,
            new TopNOperator.SortOrder(0, true, false),
            new TopNOperator.SortOrder(0, false, false)
        );
    }

    private void assertSortingOnMV(
        List<List<Object>> values,
        List<Object> expectedValues,
        ElementType blockType,
        TopNEncoder encoder,
        TopNOperator.SortOrder... sortOrders
    ) {
        DriverContext driverContext = driverContext();
        Block block = TestBlockBuilder.blockFromValues(values, blockType);
        assert block.mvOrdering() == Block.MvOrdering.UNORDERED : "Blocks created for this test must have unordered multi-values";
        Page page = new Page(block);

        List<List<Object>> actualValues = new ArrayList<>();
        int topCount = randomIntBetween(1, values.size());
        try (
            Driver driver = TestDriverFactory.create(
                driverContext,
                new CannedSourceOperator(List.of(page).iterator()),
                List.of(
                    new TopNOperator(
                        driverContext.blockFactory(),
                        nonBreakingBigArrays().breakerService().getBreaker("request"),
                        topCount,
                        List.of(blockType),
                        List.of(encoder),
                        List.of(sortOrders),
                        pageSize,
                        randomJumboPageBytes(),
                        InputOrdering.NOT_SORTED,
                        null
                    )
                ),
                new PageConsumerOperator(p -> readInto(actualValues, p))
            )
        ) {
            new TestDriverRunner().run(driver);
        }
        assertMap(actualValues, matchesList(List.of(expectedValues.subList(0, topCount))));
    }

    public void testRandomMultiValuesTopN() {
        DriverContext driverContext = driverContext();
        int pageCount = between(1, 100);
        int rowsPerPage = between(50, 100);
        int topCount = between(1, rowsPerPage * pageCount);
        int blocksCount = between(20, 30);
        int sortingByColumns = between(1, 10);

        boolean[] validSortKeys = new boolean[blocksCount];
        List<ElementType> elementTypes = new ArrayList<>(blocksCount);
        List<TopNEncoder> encoders = new ArrayList<>(blocksCount);
        List<Supplier<Object>> randomValueSuppliers = new ArrayList<>(blocksCount);

        for (int type = 0; type < blocksCount; type++) {
            ElementType e = randomValueOtherThanMany(
                t -> t == ElementType.UNKNOWN
                    || t == ElementType.DOC
                    || t == COMPOSITE
                    || t == AGGREGATE_METRIC_DOUBLE
                    || t == EXPONENTIAL_HISTOGRAM
                    || t == TDIGEST
                    || t == LONG_RANGE
                    || t == DOUBLE_RANGE,
                () -> randomFrom(ElementType.values())
            );
            elementTypes.add(e);
            validSortKeys[type] = e != LONG_RANGE && e != DOUBLE_RANGE;
            Supplier<Object> randomValueSupplier = () -> randomValue(e);
            if (e == BYTES_REF) {
                if (rarely()) {
                    randomValueSupplier = switch (randomInt(2)) {
                        case 0 -> {
                            // Simulate ips
                            encoders.add(TopNEncoder.IP);
                            yield () -> new BytesRef(InetAddressPoint.encode(randomIp(randomBoolean())));
                        }
                        case 1 -> {
                            // Simulate version fields
                            encoders.add(TopNEncoder.VERSION);
                            yield () -> randomVersion().toBytesRef();
                        }
                        case 2 -> {
                            // Simulate geo_shape and geo_point
                            encoders.add(DEFAULT_UNSORTABLE);
                            validSortKeys[type] = false;
                            yield TopNEncoderTests::randomPointAsWKB;
                        }
                        default -> throw new UnsupportedOperationException();
                    };
                } else {
                    encoders.add(UTF8);
                }
            } else {
                encoders.add(DEFAULT_SORTABLE);
            }
            randomValueSuppliers.add(randomValueSupplier);
        }

        int[] gk = groupKeys();
        var layout = ChannelLayout.forDataColumns(blocksCount, gk);
        if (gk.length > 0) {
            layout.insertGroupKeyEntries(elementTypes, INT);
            layout.insertGroupKeyEntries(encoders, DEFAULT_UNSORTABLE);
        }

        /*
         * Build sort keys, making sure not to include duplicates. This could
         * build fewer than the desired sort columns, but it's more important
         * to make sure that we don't include dups
         * (to simulate LogicalPlanOptimizer.PruneRedundantSortClauses) and
         * not to include sort keys that simulate geo objects. Those aren't
         * sortable at all.
         */
        Set<TopNOperator.SortOrder> uniqueOrders = new LinkedHashSet<>(sortingByColumns);
        for (int i = 0; i < sortingByColumns; i++) {
            int column = randomValueOtherThanMany(c -> false == validSortKeys[c], () -> randomIntBetween(0, blocksCount - 1));
            uniqueOrders.add(new TopNOperator.SortOrder(layout.dataChannel(column), randomBoolean(), randomBoolean()));
        }
        List<TopNOperator.SortOrder> sortOrders = uniqueOrders.stream().toList();

        List<List<List<Object>>> expectedValues = new ArrayList<>(rowsPerPage * pageCount);
        List<List<List<Object>>> actualValues = new ArrayList<>();
        try (
            Operator operator = createTopNOperatorFactory(
                topCount,
                elementTypes,
                encoders,
                sortOrders,
                gk,
                rowsPerPage,
                Long.MAX_VALUE,
                InputOrdering.NOT_SORTED,
                null
            ).get(driverContext)
        ) {
            for (int p = 0; p < pageCount; p++) {
                assertThat(operator.needsInput(), equalTo(true));
                assertThat(operator.isFinished(), equalTo(false));
                assertThat(operator.getOutput(), nullValue());

                for (int r = 0; r < rowsPerPage; r++) {
                    expectedValues.add(new ArrayList<>(blocksCount + gk.length));
                }
                Block[] dataBlocks = new Block[blocksCount];
                for (int b = 0; b < blocksCount; b++) {
                    ElementType elementType = elementTypes.get(layout.dataChannel(b));
                    try (Block.Builder builder = elementType.newBlockBuilder(rowsPerPage, driverContext().blockFactory())) {
                        List<Object> previousValue = null;
                        for (int r = 0; r < rowsPerPage; r++) {
                            List<Object> values = new ArrayList<>();
                            if (rarely() && previousValue != null) {
                                values = previousValue;
                            } else {
                                if (elementType != ElementType.NULL && randomBoolean()) {
                                    int mvCount = randomIntBetween(5, 10);
                                    for (int j = 0; j < mvCount; j++) {
                                        values.add(randomValueSuppliers.get(b).get());
                                    }
                                } else {
                                    values.add(randomValueSuppliers.get(b).get());
                                }
                                if (usually() && randomBoolean()) {
                                    previousValue = values;
                                }
                            }
                            if (values.size() == 1) {
                                append(builder, values.get(0));
                            } else {
                                builder.beginPositionEntry();
                                for (Object o : values) {
                                    append(builder, o);
                                }
                                builder.endPositionEntry();
                            }
                            expectedValues.get(p * rowsPerPage + r).add(values);
                        }
                        dataBlocks[b] = builder.build();
                    }
                }
                if (gk.length > 0) {
                    for (int r = 0; r < rowsPerPage; r++) {
                        layout.insertGroupKeyEntries(expectedValues.get(p * rowsPerPage + r), List.of(0));
                    }
                }
                Block[] pageBlocks = gk.length > 0
                    ? layout.buildPageBlocks(rowsPerPage, driverContext.blockFactory(), dataBlocks)
                    : dataBlocks;
                operator.addInput(new Page(pageBlocks));
            }
            operator.finish();
            assertThat(operator.needsInput(), equalTo(false));
            assertThat(operator.isFinished(), equalTo(false));
            while (operator.isFinished() == false) {
                Page p = operator.getOutput();
                assertThat(operator.needsInput(), equalTo(false));
                if (p != null) {
                    readAsRows(actualValues, p);
                    p.releaseBlocks();
                }
            }
        }

        List<List<List<Object>>> topNExpectedValues = expectedValues.stream()
            .sorted(new NaiveTopNComparator(sortOrders))
            .limit(topCount)
            .toList();
        List<List<Object>> actualReducedValues = extractAndReduceSortedValues(actualValues, uniqueOrders);
        List<List<Object>> expectedReducedValues = extractAndReduceSortedValues(topNExpectedValues, uniqueOrders);

        assertMap(actualReducedValues, matchesList(expectedReducedValues));
    }

    protected List<SharedMinCompetitive.KeyConfig> keyConfigs(
        List<ElementType> elementTypes,
        List<TopNEncoder> encoders,
        List<TopNOperator.SortOrder> sortOrders
    ) {
        return sortOrders.stream()
            .map(
                so -> new SharedMinCompetitive.KeyConfig(
                    elementTypes.get(so.channel()),
                    encoders.get(so.channel()),
                    so.asc(),
                    so.nullsFirst()
                )
            )
            .toList();
    }

    /**
     * A single keyword/text sort key feeds its competitive bound to {@link SharedMinCompetitive} so
     * external format readers can prune row groups. As more competitive (smaller, for ASC) pages are
     * consumed the published bound must tighten monotonically.
     */
    public void testBytesRefMinCompetitiveTightensAsPagesConsumed() {
        BlockFactory blockFactory = driverContext().blockFactory();
        List<ElementType> elementTypes = List.of(BYTES_REF);
        List<TopNEncoder> encoders = List.of(UTF8);
        List<TopNOperator.SortOrder> sortOrders = List.of(new TopNOperator.SortOrder(0, true, false)); // ASC NULLS LAST
        SharedMinCompetitive.Supplier supplier = new SharedMinCompetitive.Supplier(
            blockFactory.breaker(),
            keyConfigs(elementTypes, encoders, sortOrders)
        );
        try (
            SharedMinCompetitive channel = supplier.get();
            TopNOperator operator = new TopNOperator(
                blockFactory,
                nonBreakingBigArrays().breakerService().getBreaker("request"),
                3,
                elementTypes,
                encoders,
                sortOrders,
                pageSize,
                Long.MAX_VALUE,
                InputOrdering.NOT_SORTED,
                supplier
            )
        ) {
            // Heap not full yet (2 < K=3): nothing published.
            operator.addInput(bytesRefPage(blockFactory, "d", "e"));
            assertThat(channel.minCompetitiveValue(), nullValue());
            // Heap saturates at K=3; the bound is the worst (largest, for ASC) of the kept top-3.
            operator.addInput(bytesRefPage(blockFactory, "f"));
            assertThat(channel.minCompetitiveValue(), equalTo(new BytesRef("f")));
            // A repeated read with no new offer returns an equal-but-independent view (generation cache).
            BytesRef first = channel.minCompetitiveValue();
            BytesRef second = channel.minCompetitiveValue();
            assertThat(second, equalTo(first));
            assertNotSame(first, second);
            // Smaller values evict the largest kept row and tighten the bound.
            operator.addInput(bytesRefPage(blockFactory, "a"));
            assertThat(channel.minCompetitiveValue(), equalTo(new BytesRef("e")));
            operator.addInput(bytesRefPage(blockFactory, "b"));
            assertThat(channel.minCompetitiveValue(), equalTo(new BytesRef("d")));
            // A non-competitive page leaves the bound unchanged.
            operator.addInput(bytesRefPage(blockFactory, "z"));
            assertThat(channel.minCompetitiveValue(), equalTo(new BytesRef("d")));
            assertFalse(channel.noFurtherCandidates());
        }
    }

    /**
     * Under {@code NULLS FIRST} nulls are the most competitive rows. Once the top-K is saturated with
     * nulls no later non-null row can compete, so the operator signals readers to stop entirely.
     */
    public void testBytesRefNullsFirstMarksNoFurtherCandidates() {
        BlockFactory blockFactory = driverContext().blockFactory();
        List<ElementType> elementTypes = List.of(BYTES_REF);
        List<TopNEncoder> encoders = List.of(UTF8);
        List<TopNOperator.SortOrder> sortOrders = List.of(new TopNOperator.SortOrder(0, true, true)); // ASC NULLS FIRST
        SharedMinCompetitive.Supplier supplier = new SharedMinCompetitive.Supplier(
            blockFactory.breaker(),
            keyConfigs(elementTypes, encoders, sortOrders)
        );
        try (
            SharedMinCompetitive channel = supplier.get();
            TopNOperator operator = new TopNOperator(
                blockFactory,
                nonBreakingBigArrays().breakerService().getBreaker("request"),
                3,
                elementTypes,
                encoders,
                sortOrders,
                pageSize,
                Long.MAX_VALUE,
                InputOrdering.NOT_SORTED,
                supplier
            )
        ) {
            // Two nulls: heap not yet full of nulls, no early termination.
            operator.addInput(bytesRefPage(blockFactory, null, null));
            assertFalse(channel.noFurtherCandidates());
            // A third null saturates the K=3 heap with nulls; the trailing non-null cannot compete.
            operator.addInput(bytesRefPage(blockFactory, null, "x"));
            assertTrue(channel.noFurtherCandidates());
        }
    }

    /**
     * Under {@code NULLS LAST} nulls are the least competitive rows, so a null-saturated or
     * null-containing input must never trigger early termination: a later non-null row can still win.
     */
    public void testBytesRefNullsLastDoesNotMarkNoFurtherCandidates() {
        BlockFactory blockFactory = driverContext().blockFactory();
        List<ElementType> elementTypes = List.of(BYTES_REF);
        List<TopNEncoder> encoders = List.of(UTF8);
        List<TopNOperator.SortOrder> sortOrders = List.of(new TopNOperator.SortOrder(0, true, false)); // ASC NULLS LAST
        SharedMinCompetitive.Supplier supplier = new SharedMinCompetitive.Supplier(
            blockFactory.breaker(),
            keyConfigs(elementTypes, encoders, sortOrders)
        );
        try (
            SharedMinCompetitive channel = supplier.get();
            TopNOperator operator = new TopNOperator(
                blockFactory,
                nonBreakingBigArrays().breakerService().getBreaker("request"),
                3,
                elementTypes,
                encoders,
                sortOrders,
                pageSize,
                Long.MAX_VALUE,
                InputOrdering.NOT_SORTED,
                supplier
            )
        ) {
            operator.addInput(bytesRefPage(blockFactory, "a", "b", "c"));
            operator.addInput(bytesRefPage(blockFactory, null, null, null));
            assertFalse(channel.noFurtherCandidates());
            assertThat(channel.minCompetitiveValue(), equalTo(new BytesRef("c")));
        }
    }

    private static Page bytesRefPage(BlockFactory blockFactory, String... values) {
        try (BytesRefBlock.Builder builder = blockFactory.newBytesRefBlockBuilder(values.length)) {
            for (String value : values) {
                if (value == null) {
                    builder.appendNull();
                } else {
                    builder.appendBytesRef(new BytesRef(value));
                }
            }
            return new Page(builder.build());
        }
    }

    public void testIPSortingSingleValue() throws UnknownHostException {
        List<String> ips = List.of("123.4.245.23", "104.244.253.29", "1.198.3.93", "32.183.93.40", "104.30.244.2", "104.244.4.1");
        try (Block.Builder builder = BYTES_REF.newBlockBuilder(ips.size(), driverContext().blockFactory())) {
            boolean asc = randomBoolean();

            for (String ip : ips) {
                append(builder, new BytesRef(InetAddressPoint.encode(InetAddress.getByName(ip))));
            }

            DriverContext driverContext = driverContext();
            List<List<Object>> actual = new ArrayList<>();
            try (
                Driver driver = TestDriverFactory.create(
                    driverContext,
                    new CannedSourceOperator(List.of(new Page(builder.build())).iterator()),
                    List.of(
                        new TopNOperator(
                            driverContext.blockFactory(),
                            nonBreakingBigArrays().breakerService().getBreaker("request"),
                            ips.size(),
                            List.of(BYTES_REF),
                            List.of(TopNEncoder.IP),
                            List.of(new TopNOperator.SortOrder(0, asc, randomBoolean())),
                            pageSize,
                            randomJumboPageBytes(),
                            InputOrdering.NOT_SORTED,
                            null
                        )
                    ),
                    new PageConsumerOperator(p -> readInto(actual, p))
                )
            ) {
                new TestDriverRunner().run(driver);
            }

            assertThat(actual.size(), equalTo(1));
            List<String> actualDecodedIps = actual.get(0)
                .stream()
                .map(row -> InetAddressPoint.decode(BytesRef.deepCopyOf((BytesRef) row).bytes))
                .map(NetworkAddress::format)
                .collect(Collectors.toCollection(ArrayList::new));
            assertThat(
                actualDecodedIps,
                equalTo(
                    asc
                        ? List.of("1.198.3.93", "32.183.93.40", "104.30.244.2", "104.244.4.1", "104.244.253.29", "123.4.245.23")
                        : List.of("123.4.245.23", "104.244.253.29", "104.244.4.1", "104.30.244.2", "32.183.93.40", "1.198.3.93")
                )
            );
        }
    }

    public void testIPSortingUnorderedMultiValues() throws UnknownHostException {
        List<List<String>> ips = new ArrayList<>();
        ips.add(List.of("123.4.245.23", "123.4.245.23"));
        ips.add(null);
        ips.add(List.of("104.30.244.2", "127.0.0.1"));
        ips.add(null);
        ips.add(List.of("1.198.3.93", "255.123.123.0", "2.3.4.5"));
        ips.add(List.of("1.1.1.0", "32.183.93.40"));
        ips.add(List.of("124.255.255.255", "104.30.244.2"));
        ips.add(List.of("104.244.4.1"));

        boolean asc = randomBoolean();
        List<List<String>> expectedDecodedIps = new ArrayList<>();
        if (asc) {
            expectedDecodedIps.add(List.of("1.1.1.0", "32.183.93.40"));
            expectedDecodedIps.add(List.of("1.198.3.93", "255.123.123.0", "2.3.4.5"));
            expectedDecodedIps.add(List.of("104.30.244.2", "127.0.0.1"));
            expectedDecodedIps.add(List.of("124.255.255.255", "104.30.244.2"));
            expectedDecodedIps.add(List.of("104.244.4.1"));
            expectedDecodedIps.add(List.of("123.4.245.23", "123.4.245.23"));
        } else {
            expectedDecodedIps.add(List.of("1.198.3.93", "255.123.123.0", "2.3.4.5"));
            expectedDecodedIps.add(List.of("104.30.244.2", "127.0.0.1"));
            expectedDecodedIps.add(List.of("124.255.255.255", "104.30.244.2"));
            expectedDecodedIps.add(List.of("123.4.245.23", "123.4.245.23"));
            expectedDecodedIps.add(List.of("104.244.4.1"));
            expectedDecodedIps.add(List.of("1.1.1.0", "32.183.93.40"));
        }

        assertIPSortingOnMultiValues(ips, asc, Block.MvOrdering.UNORDERED, expectedDecodedIps);
    }

    public void testIPSortingOrderedMultiValues() throws UnknownHostException {
        List<List<String>> ips = new ArrayList<>();
        ips.add(List.of("123.4.245.23", "123.4.245.24"));
        ips.add(null);
        ips.add(List.of("104.30.244.2", "127.0.0.1"));
        ips.add(null);
        ips.add(List.of("1.198.3.93", "2.3.4.5", "255.123.123.0"));
        ips.add(List.of("1.1.1.0", "32.183.93.40"));
        ips.add(List.of("104.30.244.2", "124.255.255.255"));
        ips.add(List.of("104.244.4.1"));

        boolean asc = randomBoolean();
        List<List<String>> expectedDecodedIps = new ArrayList<>();
        if (asc) {
            expectedDecodedIps.add(List.of("1.1.1.0", "32.183.93.40"));
            expectedDecodedIps.add(List.of("1.198.3.93", "2.3.4.5", "255.123.123.0"));
            expectedDecodedIps.add(List.of("104.30.244.2", "127.0.0.1"));
            expectedDecodedIps.add(List.of("104.30.244.2", "124.255.255.255"));
            expectedDecodedIps.add(List.of("104.244.4.1"));
            expectedDecodedIps.add(List.of("123.4.245.23", "123.4.245.24"));
        } else {
            expectedDecodedIps.add(List.of("1.198.3.93", "2.3.4.5", "255.123.123.0"));
            expectedDecodedIps.add(List.of("104.30.244.2", "127.0.0.1"));
            expectedDecodedIps.add(List.of("104.30.244.2", "124.255.255.255"));
            expectedDecodedIps.add(List.of("123.4.245.23", "123.4.245.24"));
            expectedDecodedIps.add(List.of("104.244.4.1"));
            expectedDecodedIps.add(List.of("1.1.1.0", "32.183.93.40"));
        }

        assertIPSortingOnMultiValues(ips, asc, Block.MvOrdering.DEDUPLICATED_AND_SORTED_ASCENDING, expectedDecodedIps);
    }

    private void assertIPSortingOnMultiValues(
        List<List<String>> ips,
        boolean asc,
        Block.MvOrdering blockOrdering,
        List<List<String>> expectedDecodedIps
    ) throws UnknownHostException {
        try (Block.Builder builder = BYTES_REF.newBlockBuilder(ips.size(), driverContext().blockFactory())) {
            builder.mvOrdering(blockOrdering);
            boolean nullsFirst = randomBoolean();

            for (List<String> mvIp : ips) {
                if (mvIp == null) {
                    builder.appendNull();
                } else {
                    builder.beginPositionEntry();
                    for (String ip : mvIp) {
                        append(builder, new BytesRef(InetAddressPoint.encode(InetAddress.getByName(ip))));
                    }
                    builder.endPositionEntry();
                }
            }

            List<List<Object>> actual = new ArrayList<>();
            DriverContext driverContext = driverContext();
            try (
                Driver driver = TestDriverFactory.create(
                    driverContext,
                    new CannedSourceOperator(List.of(new Page(builder.build())).iterator()),
                    List.of(
                        new TopNOperator(
                            driverContext.blockFactory(),
                            nonBreakingBigArrays().breakerService().getBreaker("request"),
                            ips.size(),
                            List.of(BYTES_REF),
                            List.of(TopNEncoder.IP),
                            List.of(new TopNOperator.SortOrder(0, asc, nullsFirst)),
                            pageSize,
                            randomJumboPageBytes(),
                            InputOrdering.NOT_SORTED,
                            null
                        )
                    ),
                    new PageConsumerOperator(p -> readInto(actual, p))
                )
            ) {
                new TestDriverRunner().run(driver);
            }

            assertThat(actual.size(), equalTo(1));
            List<List<String>> actualDecodedIps = actual.get(0).stream().map(row -> {
                if (row == null) {
                    return null;
                } else if (row instanceof List<?> list) {
                    return list.stream()
                        .map(v -> InetAddressPoint.decode(BytesRef.deepCopyOf((BytesRef) v).bytes))
                        .map(NetworkAddress::format)
                        .collect(Collectors.toCollection(ArrayList::new));
                } else {
                    return List.of(NetworkAddress.format(InetAddressPoint.decode(BytesRef.deepCopyOf((BytesRef) row).bytes)));
                }
            }).collect(Collectors.toCollection(ArrayList::new));

            if (nullsFirst) {
                expectedDecodedIps.add(0, null);
                expectedDecodedIps.add(0, null);
            } else {
                expectedDecodedIps.add(null);
                expectedDecodedIps.add(null);
            }

            assertThat(actualDecodedIps, equalTo(expectedDecodedIps));
        }
    }

    /**
     * This test checks that the separator character \0 is handled properly when the compared BytesRefs have such a character in them.
     * This compares one row made of a text [abNULc] and an int 100 with a second row made of text [ab] and an int 100.
     *
     * This is the equivalent query:
     * from test
     * | sort text asc [random nulls first/last], integer [random asc/desc] [random nulls first/last]
     * | limit 2
     *
     * with test data as:
     * text   | integer
     * ----------------
     * abNULc | 100
     * ab     | 100
     *
     * [abNULc] should always be greater than [ab] (because of their length - when one string is the prefix of the other, the longer string
     * is greater).
     * If this NUL byte in [abNULc] would be somehow considered the separator, then the comparison would be [ab] vs [ab] and then
     * [NULc100] vs [100] which results in [NULc100] less than [100] (the opposite of [abNULc] greater than [ab])
     */
    public void testZeroByte() {
        String text1 = new String(new char[] { 'a', 'b', '\0', 'c' });
        String text2 = new String(new char[] { 'a', 'b' });

        List<Block> blocks = new ArrayList<>(2);
        try (
            Block.Builder builderText = BYTES_REF.newBlockBuilder(2, driverContext().blockFactory());
            Block.Builder builderInt = INT.newBlockBuilder(2, driverContext().blockFactory())
        ) {
            append(builderText, new BytesRef(text1));
            append(builderText, new BytesRef(text2));
            append(builderInt, 100);
            append(builderInt, 100);

            blocks.add(builderText.build());
            blocks.add(builderInt.build());
        }

        List<List<Object>> actual = new ArrayList<>();
        DriverContext driverContext = driverContext();
        try (
            Driver driver = TestDriverFactory.create(
                driverContext,
                new CannedSourceOperator(List.of(new Page(blocks.toArray(Block[]::new))).iterator()),
                List.of(
                    new TopNOperator(
                        driverContext.blockFactory(),
                        nonBreakingBigArrays().breakerService().getBreaker("request"),
                        2,
                        List.of(BYTES_REF, INT),
                        List.of(TopNEncoder.UTF8, DEFAULT_UNSORTABLE),
                        List.of(
                            new TopNOperator.SortOrder(0, true, randomBoolean()),
                            new TopNOperator.SortOrder(1, randomBoolean(), randomBoolean())
                        ),
                        pageSize,
                        randomJumboPageBytes(),
                        InputOrdering.NOT_SORTED,
                        null
                    )
                ),
                new PageConsumerOperator(p -> readInto(actual, p))
            )
        ) {
            new TestDriverRunner().run(driver);
        }

        assertThat(actual.size(), equalTo(2));
        assertThat(actual.get(0).size(), equalTo(2));
        assertThat(((BytesRef) actual.get(0).get(0)).utf8ToString(), equalTo(text2));
        assertThat(((BytesRef) actual.get(0).get(1)).utf8ToString(), equalTo(text1));
        assertThat(actual.get(1).size(), equalTo(2));
        assertThat((Integer) actual.get(1).get(0), equalTo(100));
        assertThat((Integer) actual.get(1).get(1), equalTo(100));
    }

    public void testErrorBeforeFullyDraining() {
        int maxPageSize = between(1, 100);
        int topCount = maxPageSize * 4;
        int docCount = topCount * 10;
        List<List<Object>> actual = new ArrayList<>();
        DriverContext driverContext = driverContext();
        try (
            Driver driver = TestDriverFactory.create(
                driverContext,
                new SequenceLongBlockSourceOperator(driverContext.blockFactory(), LongStream.range(0, docCount)),
                List.of(
                    new TopNOperator(
                        driverContext.blockFactory(),
                        nonBreakingBigArrays().breakerService().getBreaker("request"),
                        topCount,
                        List.of(LONG),
                        List.of(DEFAULT_UNSORTABLE),
                        List.of(new TopNOperator.SortOrder(0, true, randomBoolean())),
                        maxPageSize,
                        Long.MAX_VALUE,
                        InputOrdering.NOT_SORTED,
                        null
                    )
                ),
                new PageConsumerOperator(p -> {
                    assertThat(p.getPositionCount(), equalTo(maxPageSize));
                    if (actual.isEmpty()) {
                        readInto(actual, p);
                    } else {
                        p.releaseBlocks();
                        throw new RuntimeException("boo");
                    }
                })
            )
        ) {
            Exception e = expectThrows(RuntimeException.class, () -> new TestDriverRunner().run(driver));
            assertThat(e.getMessage(), equalTo("boo"));
        }

        ListMatcher values = matchesList();
        for (int i = 0; i < maxPageSize; i++) {
            values = values.item((long) i);
        }
        assertMap(actual, matchesList().item(values));
    }

    public void testCloseWithoutCompleting() {
        CircuitBreaker breaker = new LimitedBreaker(CircuitBreaker.REQUEST, ByteSizeValue.ofGb(1));
        try (
            TopNOperator op = new TopNOperator(
                driverContext().blockFactory(),
                breaker,
                2,
                List.of(INT),
                List.of(DEFAULT_UNSORTABLE),
                List.of(new TopNOperator.SortOrder(0, randomBoolean(), randomBoolean())),
                pageSize,
                randomJumboPageBytes(),
                InputOrdering.NOT_SORTED,
                null
            )
        ) {
            op.addInput(new Page(blockFactory().newIntArrayVector(new int[] { 1 }, 1).asBlock()));
        }
    }

    public void testRowResizes() {
        int columns = 1000;
        int rows = 1000;
        CountingCircuitBreaker breaker = new CountingCircuitBreaker(new LimitedBreaker(CircuitBreaker.REQUEST, ByteSizeValue.ofGb(1)));
        List<ElementType> types = Collections.nCopies(columns, INT);
        List<TopNEncoder> encoders = Collections.nCopies(columns, DEFAULT_UNSORTABLE);
        boolean asc = randomBoolean();
        try (
            TopNOperator op = new TopNOperator(
                driverContext().blockFactory(),
                breaker,
                10,
                types,
                encoders,
                List.of(new TopNOperator.SortOrder(0, asc, randomBoolean())),
                pageSize,
                randomJumboPageBytes(),
                InputOrdering.NOT_SORTED,
                null
            )
        ) {
            int[] blockValues = IntStream.range(0, rows).toArray();
            Block block = blockFactory().newIntArrayVector(blockValues, rows).asBlock();
            Block[] blocks = new Block[1000];
            for (int i = 0; i < 1000; i++) {
                blocks[i] = block;
                block.incRef();
            }
            block.decRef();
            op.addInput(new Page(blocks));

            // 94 are from the objects
            // 1 is for the min-heap itself
            // -1 IF we're sorting ascending. We encode one less value.
            assertThat(breaker.getMemoryRequestCount(), equalTo(asc ? 94L : 95L));
        }
    }

    @SuppressWarnings({ "unchecked", "rawtypes" })
    protected static void readAsRows(List<List<List<Object>>> values, Page page) {
        if (page.getBlockCount() == 0) {
            fail("No blocks returned!");
        }
        int start = values.size();
        for (int r = 0; r < page.getPositionCount(); r++) {
            values.add(new ArrayList<>());
        }

        for (int b = 0; b < page.getBlockCount(); b++) {
            for (int r = 0; r < page.getBlock(b).getPositionCount(); r++) {
                Object value = toJavaObject(page.getBlock(b), r);
                List<List<Object>> v = values.get(start + r);
                if (value instanceof List l) {
                    v.add(l);
                } else {
                    List<Object> valueAsList = new ArrayList<>(1); // list of null is also possible
                    valueAsList.add(value);
                    v.add(valueAsList);
                }
            }
        }
    }

    protected static List<List<Object>> readAsRowsSingleValue(Page page) {
        assertThat(page.getBlockCount(), greaterThan(0));
        return IntStream.range(0, page.getPositionCount())
            .mapToObj(position -> IntStream.range(0, page.getBlockCount()).mapToObj(i -> toJavaObject(page.getBlock(i), position)).toList())
            .toList();
    }

    public void testSplitOnSize() {
        int topCount = 50;
        // When building blocks, we over-allocate to minimize resizing and copying. With
        // paged structures like BytesRefBlock, this can result in multiple pages. To avoid
        // over-emitting in this test, require the jumbo page to be at least two pages.
        long jumboPageBytes = Math.max(randomJumboPageBytes(), PageCacheRecycler.PAGE_SIZE_IN_BYTES * 2);
        int byteLength = Math.max(10, Math.toIntExact(jumboPageBytes / 10));
        logger.info("byteLength {}", byteLength);
        int inputPageRows = 10;
        int inputPageCount = 10;
        int blockOverhead = 1000;
        BlockFactory factory = blockFactory();
        long minPageSize = jumboPageBytes;
        long maxPageSize = jumboPageBytes + byteLength + blockOverhead;
        if (byteLength < 100) {
            /*
             * With very small bytes we might break too early. That's ok. Small
             * ones are rare and if we have them then a few early-breaks is fine.
             */
            minPageSize -= 20;
        }
        if (byteLength < PageCacheRecycler.PAGE_SIZE_IN_BYTES) {
            /*
             * In this range fall into a hole where we switch to BigArrayVectors.
             * Under it we grow a more controlled amount. Over it our byteLength
             * is big enough that it covers the
             */
            maxPageSize += PageCacheRecycler.PAGE_SIZE_IN_BYTES;
        }
        int[] gk = groupKeys();
        if (gk.length > 0) {
            /*
             * Grouped TopN initializes builders sized to total rows remaining,
             * not maxPageSize. That inflates estimatedBytes() above jumboPageBytes
             * before any data is written, so the first row always triggers an
             * early break. A single-row page holds at minimum byteLength bytes.
             */
            minPageSize = Math.min(minPageSize, byteLength);
        }
        int expectedTotal = gk.length > 0 ? inputPageRows * inputPageCount : topCount;
        try (
            Operator op = createTopNOperatorFactory(
                topCount,
                List.of(BYTES_REF),
                List.of(UTF8),
                List.of(new TopNOperator.SortOrder(0, randomBoolean(), randomBoolean())),
                gk,
                Integer.MAX_VALUE,
                jumboPageBytes,
                InputOrdering.NOT_SORTED,
                null
            ).get(driverContext())
        ) {
            for (int p = 0; p < inputPageCount; p++) {
                try (BytesRefBlock.Builder bytes = factory.newBytesRefBlockBuilder(inputPageRows)) {
                    for (int r = 0; r < inputPageRows; r++) {
                        bytes.appendBytesRef(new BytesRef(randomAlphanumericOfLength(byteLength)));
                    }
                    op.addInput(new Page(bytes.build()));
                }
            }
            op.finish();
            int totalPositions = 0;
            while (op.isFinished() == false) {
                try (Page out = op.getOutput()) {
                    totalPositions += out.getPositionCount();
                    if (totalPositions < expectedTotal) {
                        // We can over-allocate to one page for BytesRefArray that requires less than one page.
                        // So don't check the min page size if jumboPageBytes is less than a page.
                        if (minPageSize >= PageCacheRecycler.PAGE_SIZE_IN_BYTES) {
                            assertThat(out.ramBytesUsedByBlocks(), greaterThanOrEqualTo(minPageSize));
                        }
                    }
                    assertThat(out.ramBytesUsedByBlocks(), lessThanOrEqualTo(maxPageSize));
                }
            }
            assertThat(totalPositions, equalTo(expectedTotal));
        }
    }

    /**
     * Because the ordering algorithm used here (mainly vanilla Java sorting with streams and Comparators) uses
     * compareTo which also considers equality, multiple rows can be considered equal between each others
     * and the order in which these rows end up in the final result can differ from the algorithm used by TopNOperator (which uses
     * PriorityQueue.lessThan method that has no concept of "equality").
     *
     * As a consequence, this method does on-the-spot min/max "reduction" of MV values, so that rows are compared based on these
     * values and not the actual content of a MV value. It is not the ideal scenario (comparing all values of all rows in the result),
     * but it's as close as possible to a very general and fully randomized unit test for TopNOperator with multi-values support.
     */
    @SuppressWarnings({ "unchecked", "rawtypes" })
    protected List<List<Object>> extractAndReduceSortedValues(List<List<List<Object>>> rows, Set<TopNOperator.SortOrder> orders) {
        List<List<Object>> result = new ArrayList<>(rows.size());

        for (List<List<Object>> row : rows) {
            List<Object> resultRow = new ArrayList<>(orders.size());
            for (TopNOperator.SortOrder order : orders) {
                resultRow.add(reduceKey(row.get(order.channel()), order.asc()));
            }
            result.add(resultRow);
        }
        return result;
    }

    static Object reduceKey(List<Object> values, boolean asc) {
        if (values.size() == 1) {
            return values.getFirst();
        }
        return minMax(values, asc);
    }

    @SuppressWarnings({ "rawtypes", "unchecked", "OptionalGetWithoutIsPresent" })
    static Object minMax(List<Object> values, boolean asc) {
        return asc
            ? values.stream().map(element -> (Comparable) element).min(naturalOrder()).get()
            : values.stream().map(element -> (Comparable) element).max(naturalOrder()).get();
    }

    protected class NaiveTopNComparator implements Comparator<List<List<Object>>> {
        private final List<TopNOperator.SortOrder> orders;

        NaiveTopNComparator(List<TopNOperator.SortOrder> orders) {
            this.orders = orders;
        }

        @Override
        public int compare(List<List<Object>> row1, List<List<Object>> row2) {
            for (TopNOperator.SortOrder order : orders) {
                int cmp = comparePositions(order.asc(), order.nullsFirst(), row1.get(order.channel()), row2.get(order.channel()));
                if (cmp != 0) {
                    return cmp;
                }
            }
            return 0;
        }

        @SuppressWarnings({ "unchecked", "rawtypes" })
        private int comparePositions(boolean asc, boolean nullsFirst, List<Object> value1, List<Object> value2) {
            boolean firstIsNull = value1.size() == 1 && value1.get(0) == null;
            boolean secondIsNull = value2.size() == 1 && value2.get(0) == null;

            if (firstIsNull || secondIsNull) {
                return Boolean.compare(firstIsNull, secondIsNull) * (nullsFirst ? -1 : 1);
            }
            Comparable minMax1 = (Comparable) minMax(value1, asc);
            Comparable minMax2 = (Comparable) minMax(value2, asc);
            return (asc ? 1 : -1) * minMax1.compareTo(minMax2);
        }
    }

    static Version randomVersion() {
        return new Version(randomFrom(VERSIONS));
    }

    protected static class RandomMultiValueBlocksResult {
        final List<List<List<Object>>> expectedValues;
        final List<Block> blocks;
        final boolean[] validSortKeys;
        final List<ElementType> elementTypes;
        final List<TopNEncoder> encoders;

        RandomMultiValueBlocksResult(
            List<List<List<Object>>> expectedValues,
            List<Block> blocks,
            boolean[] validSortKeys,
            List<ElementType> elementTypes,
            List<TopNEncoder> encoders
        ) {
            this.expectedValues = expectedValues;
            this.blocks = blocks;
            this.validSortKeys = validSortKeys;
            this.elementTypes = elementTypes;
            this.encoders = encoders;
        }
    }

    protected RandomMultiValueBlocksResult generateRandomMultiValueBlocks(int rows, int blocksCount, DriverContext driverContext) {
        List<List<List<Object>>> expectedValues = new ArrayList<>(rows);
        List<Block> blocks = new ArrayList<>(blocksCount);
        boolean[] validSortKeys = new boolean[blocksCount];
        List<ElementType> elementTypes = new ArrayList<>(blocksCount);
        List<TopNEncoder> encoders = new ArrayList<>(blocksCount);

        for (int i = 0; i < rows; i++) {
            expectedValues.add(new ArrayList<>(blocksCount));
        }

        for (int type = 0; type < blocksCount; type++) {
            ElementType e = randomValueOtherThanMany(
                t -> t == ElementType.UNKNOWN
                    || t == ElementType.DOC
                    || t == COMPOSITE
                    || t == AGGREGATE_METRIC_DOUBLE
                    || t == EXPONENTIAL_HISTOGRAM
                    || t == TDIGEST,
                () -> randomFrom(ElementType.values())
            );
            elementTypes.add(e);
            validSortKeys[type] = e != LONG_RANGE && e != DOUBLE_RANGE;
            try (Block.Builder builder = e.newBlockBuilder(rows, driverContext.blockFactory())) {
                List<Object> previousValue = null;
                Function<ElementType, Object> randomValueSupplier = (blockType) -> randomValue(blockType);
                if (e == BYTES_REF) {
                    if (rarely()) {
                        randomValueSupplier = switch (randomInt(2)) {
                            case 0 -> {
                                encoders.add(TopNEncoder.IP);
                                yield (blockType) -> new BytesRef(InetAddressPoint.encode(randomIp(randomBoolean())));
                            }
                            case 1 -> {
                                encoders.add(TopNEncoder.VERSION);
                                yield (blockType) -> randomVersion().toBytesRef();
                            }
                            case 2 -> {
                                encoders.add(DEFAULT_UNSORTABLE);
                                validSortKeys[type] = false;
                                yield (blockType) -> randomPointAsWKB();
                            }
                            default -> throw new UnsupportedOperationException();
                        };
                    } else {
                        encoders.add(UTF8);
                    }
                } else {
                    encoders.add(DEFAULT_SORTABLE);
                }

                for (int i = 0; i < rows; i++) {
                    List<Object> values = new ArrayList<>();
                    if (rarely() && previousValue != null) {
                        values = previousValue;
                    } else {
                        if (e != ElementType.NULL && randomBoolean()) {
                            int mvCount = randomIntBetween(5, 10);
                            for (int j = 0; j < mvCount; j++) {
                                Object value = randomValueSupplier.apply(e);
                                values.add(value);
                            }
                        } else {
                            Object value = randomValueSupplier.apply(e);
                            values.add(value);
                        }

                        if (usually() && randomBoolean()) {
                            previousValue = values;
                        }
                    }

                    if (values.size() == 1) {
                        append(builder, values.get(0));
                    } else {
                        builder.beginPositionEntry();
                        for (Object o : values) {
                            append(builder, o);
                        }
                        builder.endPositionEntry();
                    }

                    expectedValues.get(i).add(values);
                }
                blocks.add(builder.build());
            }
        }

        return new RandomMultiValueBlocksResult(expectedValues, blocks, validSortKeys, elementTypes, encoders);
    }

    protected Set<TopNOperator.SortOrder> generateSortOrders(
        int sortingByColumns,
        int blocksCount,
        boolean[] validSortKeys,
        java.util.function.Predicate<Integer> excludeColumn
    ) {
        Set<TopNOperator.SortOrder> uniqueOrders = new LinkedHashSet<>(sortingByColumns);
        for (int i = 0; i < sortingByColumns; i++) {
            int column = randomValueOtherThanMany(
                c -> false == validSortKeys[c] || excludeColumn.test(c),
                () -> randomIntBetween(0, blocksCount - 1)
            );
            uniqueOrders.add(new TopNOperator.SortOrder(column, randomBoolean(), randomBoolean()));
        }
        return uniqueOrders;
    }

    protected static class RandomBlocksResult {
        final List<List<Object>> expectedValues;
        final List<Block> blocks;
        final boolean[] validSortKeys;
        final List<ElementType> elementTypes;
        final List<TopNEncoder> encoders;

        RandomBlocksResult(
            List<List<Object>> expectedValues,
            List<Block> blocks,
            boolean[] validSortKeys,
            List<ElementType> elementTypes,
            List<TopNEncoder> encoders
        ) {
            this.expectedValues = expectedValues;
            this.blocks = blocks;
            this.validSortKeys = validSortKeys;
            this.elementTypes = elementTypes;
            this.encoders = encoders;
        }
    }

    protected RandomBlocksResult generateRandomSingleValueBlocks(int rows, int blocksCount, DriverContext driverContext) {
        List<List<Object>> expectedValues = new ArrayList<>(rows);
        List<Block> blocks = new ArrayList<>(blocksCount);
        boolean[] validSortKeys = new boolean[blocksCount];
        List<ElementType> elementTypes = new ArrayList<>(blocksCount);
        List<TopNEncoder> encoders = new ArrayList<>(blocksCount);

        for (int i = 0; i < rows; i++) {
            expectedValues.add(new ArrayList<>(blocksCount));
        }

        for (int type = 0; type < blocksCount; type++) {
            ElementType e = randomValueOtherThanMany(
                t -> t == ElementType.UNKNOWN
                    || t == ElementType.DOC
                    || t == COMPOSITE
                    || t == AGGREGATE_METRIC_DOUBLE
                    || t == EXPONENTIAL_HISTOGRAM
                    || t == TDIGEST,
                () -> randomFrom(ElementType.values())
            );
            elementTypes.add(e);
            validSortKeys[type] = e != LONG_RANGE && e != DOUBLE_RANGE;
            try (Block.Builder builder = e.newBlockBuilder(rows, driverContext.blockFactory())) {
                Function<ElementType, Object> randomValueSupplier = (blockType) -> randomValue(blockType);
                if (e == BYTES_REF) {
                    if (rarely()) {
                        randomValueSupplier = switch (randomInt(2)) {
                            case 0 -> {
                                encoders.add(TopNEncoder.IP);
                                yield (blockType) -> new BytesRef(InetAddressPoint.encode(randomIp(randomBoolean())));
                            }
                            case 1 -> {
                                encoders.add(TopNEncoder.VERSION);
                                yield (blockType) -> randomVersion().toBytesRef();
                            }
                            case 2 -> {
                                encoders.add(DEFAULT_UNSORTABLE);
                                validSortKeys[type] = false;
                                yield (blockType) -> randomPointAsWKB();
                            }
                            default -> throw new UnsupportedOperationException();
                        };
                    } else {
                        encoders.add(UTF8);
                    }
                } else {
                    encoders.add(DEFAULT_SORTABLE);
                }

                for (int i = 0; i < rows; i++) {
                    Object value = randomValueSupplier.apply(e);
                    append(builder, value);
                    expectedValues.get(i).add(value);
                }
                blocks.add(builder.build());
            }
        }

        return new RandomBlocksResult(expectedValues, blocks, validSortKeys, elementTypes, encoders);
    }

    /**
     * Like {@link #testSplitOnSize} for detached documents, with rows from many origins, so the origin dictionaries
     * dominate the size of each output page. No page goes past {@code jumboPageBytes} by more than one row.
     */
    public void testSplitOnSizeWithDetachedDocs() {
        DriverContext driverContext = driverContext();
        BlockFactory blockFactory = driverContext.blockFactory();
        var layout = ChannelLayout.forDataColumns(2, groupKeys());
        int inputPageRows = 20;
        int inputPageCount = 10;
        int rowCount = inputPageRows * inputPageCount;
        List<DocOrigin> origins = RandomBlock.randomDocOrigins(rowCount);
        long jumboPageBytes = ByteSizeValue.ofKb(between(16, 64)).getBytes();
        long maxOriginBytes = origins.stream().mapToLong(DocOrigin::ramBytesUsed).max().orElseThrow();
        // a page stops at the first row past the limit, which brings its origin and some block overhead
        long maxPageSize = jumboPageBytes + maxOriginBytes + 1000;
        DetachedDocColumns columns = DetachedDocColumns.of(layout);
        try (
            Operator op = createTopNOperatorFactory(
                rowCount,
                columns.elementTypes(),
                columns.encoders(),
                List.of(new TopNOperator.SortOrder(layout.dataChannel(0), randomBoolean(), randomBoolean())),
                groupKeys(),
                Integer.MAX_VALUE,
                jumboPageBytes,
                InputOrdering.NOT_SORTED,
                null
            ).get(driverContext)
        ) {
            for (int p = 0; p < inputPageCount; p++) {
                List<DocOrigin> pageOrigins = origins.subList(p * inputPageRows, (p + 1) * inputPageRows);
                try (
                    LongBlock.Builder keyColumn = blockFactory.newLongBlockBuilder(inputPageRows);
                    DocBlock.Builder docColumn = DocBlock.newBlockBuilder(blockFactory, inputPageRows)
                ) {
                    for (int r = 0; r < inputPageRows; r++) {
                        keyColumn.appendLong(randomLong());
                        // every row has an origin of its own, so the dictionaries are most of each output page
                        docColumn.appendShard(r).appendSegment(between(0, 3)).appendDoc(between(0, 1000));
                    }
                    DocVector.Config config = DocVector.config().origins(DocOrigins.of(pageOrigins)).mayContainDuplicates();
                    op.addInput(new Page(layout.buildPageBlocks(inputPageRows, blockFactory, keyColumn.build(), docColumn.build(config))));
                }
            }
            op.finish();
            int totalPositions = 0;
            while (op.isFinished() == false) {
                try (Page out = op.getOutput()) {
                    totalPositions += out.getPositionCount();
                    assertThat(out.ramBytesUsedByBlocks(), lessThanOrEqualTo(maxPageSize));
                }
            }
            assertThat(totalPositions, equalTo(rowCount));
        }
    }

    /**
     * Documents that left their nodes keep their origins through the TopN, though each page numbers its origins in its own
     * way. Each output page only names the origins its own rows reference.
     */
    public void testDetachedDocsFromManyOrigins() {
        DriverContext driverContext = driverContext();
        BlockFactory blockFactory = driverContext.blockFactory();
        var layout = ChannelLayout.forDataColumns(2, groupKeys());
        List<DocOrigin> origins = RandomBlock.randomDocOrigins(4);
        // distinct keys, so the winners don't depend on how ties break
        List<Long> keys = new ArrayList<>();
        for (long k = 0; k < 400; k++) {
            keys.add(k);
        }
        Collections.shuffle(keys, random());
        List<Tuple<Long, BlockUtils.DetachedDoc>> rows = new ArrayList<>();
        List<Page> pages = new ArrayList<>();
        int next = 0;
        while (next < keys.size()) {
            int positions = Math.min(between(1, 50), keys.size() - next);
            List<DocOrigin> pageOrigins = new ArrayList<>(randomSubsetOf(between(1, origins.size()), origins));
            Collections.shuffle(pageOrigins, random());
            try (
                LongBlock.Builder keyColumn = blockFactory.newLongBlockBuilder(positions);
                DocBlock.Builder docColumn = DocBlock.newBlockBuilder(blockFactory, positions)
            ) {
                for (int p = 0; p < positions; p++) {
                    long key = keys.get(next++);
                    int ordinal = between(0, pageOrigins.size() - 1);
                    int segment = between(0, 3);
                    int doc = between(0, 1000);
                    keyColumn.appendLong(key);
                    docColumn.appendShard(ordinal).appendSegment(segment).appendDoc(doc);
                    rows.add(tuple(key, new BlockUtils.DetachedDoc(pageOrigins.get(ordinal), segment, doc)));
                }
                DocVector.Config config = DocVector.config().origins(DocOrigins.of(pageOrigins)).mayContainDuplicates();
                pages.add(new Page(layout.buildPageBlocks(positions, blockFactory, keyColumn.build(), docColumn.build(config))));
            }
        }
        int topCount = between(1, rows.size());

        List<Tuple<Long, BlockUtils.DetachedDoc>> actual = new ArrayList<>();
        DetachedDocColumns columns = DetachedDocColumns.of(layout);
        try (
            Driver driver = TestDriverFactory.create(
                driverContext,
                new CannedSourceOperator(pages.iterator()),
                List.of(
                    createTopNOperatorFactory(
                        topCount,
                        columns.elementTypes(),
                        columns.encoders(),
                        List.of(new TopNOperator.SortOrder(layout.dataChannel(0), true, false)),
                        groupKeys(),
                        randomPageSize(),
                        randomJumboPageBytes(),
                        InputOrdering.NOT_SORTED,
                        null
                    ).get(driverContext)
                ),
                new PageConsumerOperator(page -> {
                    try {
                        LongBlock keyColumn = page.getBlock(layout.dataChannel(0));
                        DocBlock docColumn = page.getBlock(layout.dataChannel(1));
                        Set<DocOrigin> referenced = new HashSet<>();
                        for (int p = 0; p < page.getPositionCount(); p++) {
                            BlockUtils.DetachedDoc doc = (BlockUtils.DetachedDoc) toJavaObject(docColumn, p);
                            referenced.add(doc.origin());
                            actual.add(tuple(keyColumn.getLong(p), doc));
                        }
                        assertThat(
                            "the page names only its own origins",
                            docColumn.asVector().origins().size(),
                            equalTo(referenced.size())
                        );
                    } finally {
                        page.releaseBlocks();
                    }
                })
            )
        ) {
            new TestDriverRunner().run(driver);
        }

        rows.sort(Comparator.comparing(Tuple::v1));
        actual.sort(Comparator.comparing(Tuple::v1));
        assertThat(actual, equalTo(rows.subList(0, topCount)));
    }

    /**
     * The columns of the detached document tests: the group keys of the layout, a sortable {@code long} key in the
     * first data channel and detached documents in the second.
     */
    private record DetachedDocColumns(List<ElementType> elementTypes, List<TopNEncoder> encoders) {
        static DetachedDocColumns of(ChannelLayout layout) {
            List<ElementType> elementTypes = new ArrayList<>();
            List<TopNEncoder> encoders = new ArrayList<>();
            for (int ch = 0; ch < layout.totalChannels(); ch++) {
                if (layout.groupKeySet().contains(ch)) {
                    elementTypes.add(INT);
                    encoders.add(DEFAULT_UNSORTABLE);
                } else if (ch == layout.dataChannel(0)) {
                    elementTypes.add(LONG);
                    encoders.add(DEFAULT_SORTABLE);
                } else {
                    elementTypes.add(ElementType.DOC);
                    encoders.add(DocVectorEncoder.detached());
                }
            }
            return new DetachedDocColumns(elementTypes, encoders);
        }
    }

    /**
     * Maps group key channels and data channels for tests that need to add constant-value
     * group key columns alongside their data columns. When {@code groupKeys} is empty, the
     * layout is an identity mapping (data channel i == channel i).
     */
    protected record ChannelLayout(int[] groupKeys, Set<Integer> groupKeySet, int[] dataChannels, int totalChannels) {

        static ChannelLayout forDataColumns(int dataColumnCount, int[] groupKeys) {
            int totalChannels = dataColumnCount + groupKeys.length;
            Set<Integer> groupKeySet = IntStream.of(groupKeys).boxed().collect(Collectors.toSet());
            int[] dataChannels = IntStream.range(0, totalChannels).filter(ch -> groupKeySet.contains(ch) == false).toArray();
            return new ChannelLayout(groupKeys, groupKeySet, dataChannels, totalChannels);
        }

        /** Returns the actual channel index for the given data column index. */
        int dataChannel(int dataIndex) {
            return dataChannels[dataIndex];
        }

        /**
         * Builds a {@code Block[]} with constant-0 INT blocks at the group key channels
         * and the supplied data blocks placed at the corresponding data channels.
         */
        Block[] buildPageBlocks(int positions, BlockFactory blockFactory, Block... dataBlocks) {
            Block[] blockArray = new Block[totalChannels];
            for (int g : groupKeys) {
                try (Block.Builder groupCol = INT.newBlockBuilder(positions, blockFactory)) {
                    for (int j = 0; j < positions; j++) {
                        append(groupCol, 0);
                    }
                    blockArray[g] = groupCol.build();
                }
            }
            for (int d = 0; d < dataBlocks.length; d++) {
                blockArray[dataChannels[d]] = dataBlocks[d];
            }
            return blockArray;
        }

        /** Extracts only the data-channel columns from column-oriented results. */
        List<List<Object>> extractDataColumns(List<List<Object>> actual) {
            if (groupKeys.length == 0 || actual.isEmpty()) {
                return actual;
            }
            return IntStream.of(dataChannels).mapToObj(actual::get).toList();
        }

        /** Inserts group key entries into pre-built lists at the correct positions. */
        <T> void insertGroupKeyEntries(List<T> list, T value) {
            int[] sortedGk = IntStream.of(groupKeys).sorted().toArray();
            for (int g : sortedGk) {
                list.add(g, value);
            }
        }
    }

    public void testRamBytesUsed() {
        int topCount = 10_000;
        long underCount = groupKeys().length > 0 ? 1000 : 250;
        DriverContext context = driverContext();
        int numColumns = 1 + groupKeys().length;
        List<ElementType> elementTypes = Collections.nCopies(numColumns, LONG);
        List<TopNEncoder> encoders = Collections.nCopies(numColumns, DEFAULT_UNSORTABLE);
        try (
            Operator op = createTopNOperatorFactory(
                topCount,
                elementTypes,
                encoders,
                List.of(new TopNOperator.SortOrder(0, true, false)),
                groupKeys(),
                pageSize,
                Long.MAX_VALUE,
                TopNOperator.InputOrdering.NOT_SORTED,
                null
            ).get(context)
        ) {
            Accountable accountable = (Accountable) op;
            long actualEmpty = RamUsageTester.ramUsed(op, RAM_USAGE_ACCUMULATOR);
            assertThat(accountable.ramBytesUsed(), both(greaterThan(actualEmpty - underCount)).and(lessThan(actualEmpty)));
            for (Page p : CannedSourceOperator.collectPages(simpleInput(context.blockFactory(), topCount))) {
                op.addInput(p);
            }
            long actualFull = RamUsageTester.ramUsed(op, RAM_USAGE_ACCUMULATOR);
            assertThat(accountable.ramBytesUsed(), both(greaterThan(actualFull - underCount)).and(lessThan(actualFull)));
        }
    }

    public void testShardContextManagement_limitEqualToCount_noShardContextIsReleased() {
        assumeTrue("only applies to ungrouped TopN", groupKeys().length == 0);
        topNShardContextManagementAux(4, Stream.generate(() -> true).limit(4).toList());
    }

    public void testShardContextManagement_notAllShardsPassTopN_shardsAreReleased() {
        assumeTrue("only applies to ungrouped TopN", groupKeys().length == 0);
        topNShardContextManagementAux(2, List.of(true, false, false, true));
    }

    private void topNShardContextManagementAux(int limit, List<Boolean> expectedOpenAfterTopN) {
        List<Tuple<BlockUtils.Doc, Long>> values = Arrays.asList(
            tuple(new BlockUtils.Doc(0, 10, 100), 1L),
            tuple(new BlockUtils.Doc(1, 20, 200), 2L),
            tuple(new BlockUtils.Doc(2, 30, 300), null),
            tuple(new BlockUtils.Doc(3, 40, 400), -3L)
        );

        List<RefCounted> refCountedList = Stream.<RefCounted>generate(() -> new SimpleRefCounted()).limit(4).toList();
        var shardRefCounters = new IndexedByShardIdFromList<>(refCountedList);
        var pages = topNMultipleColumns(driverContext(), new TupleDocLongBlockSourceOperator(driverContext().blockFactory(), values) {
            @Override
            protected Block.Builder firstElementBlockBuilder(int length) {
                return DocBlock.newBlockBuilder(blockFactory, length).shardRefCounters(shardRefCounters);
            }
        },
            limit,
            List.of(new DocVectorEncoder(shardRefCounters), DEFAULT_UNSORTABLE),
            List.of(new TopNOperator.SortOrder(1, true, false)),
            groupKeys()
        );
        refCountedList.forEach(RefCounted::decRef);

        assertThat(refCountedList.stream().map(RefCounted::hasReferences).toList(), equalTo(expectedOpenAfterTopN));

        var expectedValues = values.stream()
            .sorted(Comparator.comparingLong(t -> t.v2() == null ? Long.MAX_VALUE : t.v2()))
            .limit(limit)
            .toList();
        assertThat(
            pageToTuples((b, i) -> (BlockUtils.Doc) BlockUtils.toJavaObject(b, i), (b, i) -> ((LongBlock) b).getLong(i), pages),
            equalTo(expectedValues)
        );
        Releasables.close(pages);

        for (var rc : refCountedList) {
            assertFalse(rc.hasReferences());
        }
    }

    public void testRandomMultiValuesTopNWithMinCompetitive() {
        assumeTrue("only applies to ungrouped TopN", groupKeys().length == 0);
        DriverContext driverContext = driverContext();
        int pageCount = between(1, 100);
        int rowsPerPage = between(50, 100);
        int topCount = between(1, rowsPerPage * pageCount);
        int blocksCount = between(20, 30);
        int sortingByColumns = between(1, 10);

        Set<TopNOperator.SortOrder> uniqueOrders = new LinkedHashSet<>(sortingByColumns);
        List<List<List<Object>>> expectedValues = new ArrayList<>(rowsPerPage * pageCount);
        List<Supplier<Object>> randomValueSuppliers = new ArrayList<>(blocksCount);
        boolean[] validSortKeys = new boolean[blocksCount];
        List<ElementType> elementTypes = new ArrayList<>(blocksCount);
        List<TopNEncoder> encoders = new ArrayList<>(blocksCount);

        for (int type = 0; type < blocksCount; type++) {
            ElementType e = randomValueOtherThanMany(
                t -> t == ElementType.UNKNOWN
                    || t == ElementType.DOC
                    || t == ElementType.COMPOSITE
                    || t == ElementType.AGGREGATE_METRIC_DOUBLE
                    || t == ElementType.EXPONENTIAL_HISTOGRAM
                    || t == ElementType.TDIGEST
                    || t == ElementType.LONG_RANGE
                    || t == ElementType.DOUBLE_RANGE,
                () -> randomFrom(ElementType.values())
            );
            elementTypes.add(e);
            validSortKeys[type] = e != LONG_RANGE && e != DOUBLE_RANGE;
            Supplier<Object> randomValueSupplier = () -> randomValue(e);
            if (e == ElementType.BYTES_REF) {
                if (rarely()) {
                    randomValueSupplier = switch (randomInt(2)) {
                        case 0 -> {
                            // Simulate ips
                            encoders.add(TopNEncoder.IP);
                            yield () -> new BytesRef(InetAddressPoint.encode(randomIp(randomBoolean())));
                        }
                        case 1 -> {
                            // Simulate version fields
                            encoders.add(TopNEncoder.VERSION);
                            yield () -> randomVersion().toBytesRef();
                        }
                        case 2 -> {
                            // Simulate geo_shape and geo_point
                            encoders.add(TopNEncoder.DEFAULT_UNSORTABLE);
                            validSortKeys[type] = false;
                            yield TopNEncoderTests::randomPointAsWKB;
                        }
                        default -> throw new UnsupportedOperationException();
                    };
                } else {
                    encoders.add(TopNEncoder.UTF8);
                }
            } else {
                encoders.add(TopNEncoder.DEFAULT_SORTABLE);
            }
            randomValueSuppliers.add(randomValueSupplier);
        }

        for (int i = 0; i < sortingByColumns; i++) {
            int column = randomValueOtherThanMany(c -> false == validSortKeys[c], () -> randomIntBetween(0, blocksCount - 1));
            uniqueOrders.add(new TopNOperator.SortOrder(column, randomBoolean(), randomBoolean()));
        }
        List<TopNOperator.SortOrder> sortOrders = uniqueOrders.stream().toList();
        NaiveTopNComparator comparator = new NaiveTopNComparator(sortOrders);
        SharedMinCompetitive.Supplier minCompetitiveSupplier = randomBoolean()
            ? new SharedMinCompetitive.Supplier(blockFactory().breaker(), keyConfigs(elementTypes, encoders, sortOrders))
            : null;
        SharedMinCompetitive minCompetitive = minCompetitiveSupplier == null ? null : minCompetitiveSupplier.get();

        try (
            TopNOperator operator = new TopNOperator(
                driverContext.blockFactory(),
                nonBreakingBigArrays().breakerService().getBreaker("request"),
                topCount,
                elementTypes,
                encoders,
                sortOrders,
                rowsPerPage,
                Long.MAX_VALUE,
                TopNOperator.InputOrdering.NOT_SORTED,
                minCompetitiveSupplier
            )
        ) {
            for (int p = 0; p < pageCount; p++) {
                assertThat(operator.needsInput(), equalTo(true));
                assertThat(operator.isFinished(), equalTo(false));
                assertThat(operator.getOutput(), nullValue());

                for (int r = 0; r < rowsPerPage; r++) {
                    expectedValues.add(new ArrayList<>(blocksCount));
                }
                Block[] blocks = new Block[blocksCount];
                for (int b = 0; b < blocksCount; b++) {
                    ElementType elementType = elementTypes.get(b);
                    try (Block.Builder builder = elementType.newBlockBuilder(rowsPerPage, driverContext().blockFactory())) {
                        List<Object> previousValue = null;
                        for (int r = 0; r < rowsPerPage; r++) {
                            List<Object> values = new ArrayList<>();
                            if (rarely() && previousValue != null) {
                                values = previousValue;
                            } else {
                                if (elementType != ElementType.NULL && randomBoolean()) {
                                    int mvCount = randomIntBetween(5, 10);
                                    for (int j = 0; j < mvCount; j++) {
                                        values.add(randomValueSuppliers.get(b).get());
                                    }
                                } else {
                                    values.add(randomValueSuppliers.get(b).get());
                                }
                                if (usually() && randomBoolean()) {
                                    previousValue = values;
                                }
                            }
                            if (values.size() == 1) {
                                append(builder, values.get(0));
                            } else {
                                builder.beginPositionEntry();
                                for (Object o : values) {
                                    append(builder, o);
                                }
                                builder.endPositionEntry();
                            }
                            expectedValues.get(p * rowsPerPage + r).add(values);
                        }
                        blocks[b] = builder.build();
                    }
                }
                operator.addInput(new Page(blocks));

                if (minCompetitive != null) {
                    if ((p + 1) * rowsPerPage < topCount) {
                        assertThat(minCompetitive.get(blockFactory()), nullValue());
                    } else {
                        List<List<Object>> minCompetitiveRow = expectedValues.stream()
                            .sorted(comparator)
                            .skip(topCount - 1)
                            .findFirst()
                            .get();
                        try (Page min = minCompetitive.get(blockFactory())) {
                            assertThat(min.getBlockCount(), equalTo(sortOrders.size()));
                            for (int s = 0; s < min.getBlockCount(); s++) {
                                logger.info("checking key {}", s);
                                TopNOperator.SortOrder sort = sortOrders.get(s);
                                Object actual = BlockUtils.toJavaObject(min.getBlock(s), 0);
                                Object expected = reduceKey(minCompetitiveRow.get(sort.channel()), sort.asc());
                                assertThat(actual, equalTo(expected));
                            }
                        }
                    }
                }
            }
            operator.finish();
            assertThat(operator.needsInput(), equalTo(false));
            assertThat(operator.isFinished(), equalTo(false));

            List<List<List<Object>>> actualValues = new ArrayList<>();
            while (operator.isFinished() == false) {
                try (Page p = operator.getOutput()) {
                    readAsRows(actualValues, p);
                    assertThat(operator.needsInput(), equalTo(false));
                }
            }

            List<List<List<Object>>> topNExpectedValues = expectedValues.stream().sorted(comparator).limit(topCount).toList();
            List<List<Object>> actualReducedValues = extractAndReduceSortedValues(actualValues, uniqueOrders);
            List<List<Object>> expectedReducedValues = extractAndReduceSortedValues(topNExpectedValues, uniqueOrders);

            assertMap(actualReducedValues, matchesList(expectedReducedValues));
        } finally {
            Releasables.close(minCompetitive);
        }
    }

    public void testStatus() {
        BlockFactory blockFactory = driverContext().blockFactory();
        try (Operator op = simple(SimpleOptions.DEFAULT).get(driverContext())) {
            Operator.Status status = op.status();
            assertThat(status, instanceOf(TopNOperatorStatus.class));
            TopNOperatorStatus topNStatus = (TopNOperatorStatus) status;
            assertThat(topNStatus.occupiedRows(), equalTo(0));
            assertThat(topNStatus.ramBytesUsed(), greaterThan(0L));
            assertThat(topNStatus.pagesReceived(), equalTo(0));
            assertThat(topNStatus.pagesEmitted(), equalTo(0));
            assertThat(topNStatus.rowsReceived(), equalTo(0L));
            assertThat(topNStatus.rowsEmitted(), equalTo(0L));

            Page p = new Page(blockFactory.newConstantLongBlockWith(1, 10));
            op.addInput(p);
            status = op.status();
            topNStatus = (TopNOperatorStatus) status;
            assertThat(topNStatus.receiveNanos(), greaterThan(0L));
            assertThat(topNStatus.emitNanos(), equalTo(0L));
            assertThat(topNStatus.occupiedRows(), equalTo(4));
            assertThat(topNStatus.ramBytesUsed(), greaterThan(0L));
            assertThat(topNStatus.pagesReceived(), equalTo(1));
            assertThat(topNStatus.pagesEmitted(), equalTo(0));
            assertThat(topNStatus.rowsReceived(), equalTo(10L));
            assertThat(topNStatus.rowsEmitted(), equalTo(0L));
        }
    }

    /**
     * Two drivers share a {@link SharedGlobalTopK}. The global competitive bound must be published
     * once the combined row count across both drivers reaches LIMIT — earlier than either driver
     * alone would reach it.
     *
     * <p>Scenario: LIMIT=3, DESC NULLS LAST sort (keep 3 largest longs). Driver 1 contributes
     * 2 rows; driver 2 contributes 1 row. After driver 1 alone the global heap holds 2 &lt; 3
     * rows and no bound is published. After driver 2 adds its single row the global heap is
     * full and the bound is published.
     */
    public void testGlobalTopKMergePublishesWhenCombinedRowsReachLimit() {
        int limit = 3;
        List<ElementType> elementTypes = List.of(LONG);
        List<TopNEncoder> encoders = List.of(DEFAULT_SORTABLE);
        List<TopNOperator.SortOrder> sortOrders = List.of(new TopNOperator.SortOrder(0, false, false)); // DESC NULLS LAST

        CircuitBreaker breaker = nonBreakingBigArrays().breakerService().getBreaker("request");
        BlockFactory blockFactory = blockFactory();

        SharedMinCompetitive.Supplier minCompSupplier = new SharedMinCompetitive.Supplier(
            breaker,
            keyConfigs(elementTypes, encoders, sortOrders)
        );
        SharedGlobalTopK.Supplier globalTopKSupplier = new SharedGlobalTopK.Supplier(breaker, limit, minCompSupplier);
        // batchPages=1: flush at every page boundary. maxPendingKeys=1000: no mid-page cap.
        TopNOperator.GlobalTopKMergeConfig mergeConfig = new TopNOperator.GlobalTopKMergeConfig(globalTopKSupplier, 1, 1000);
        TopNOperator.TopNOperatorFactory factory = new TopNOperator.TopNOperatorFactory(
            limit,
            elementTypes,
            encoders,
            sortOrders,
            pageSize,
            Long.MAX_VALUE,
            InputOrdering.NOT_SORTED,
            minCompSupplier,
            mergeConfig,
            null
        );

        // Both drivers must be open simultaneously so they share the same SharedGlobalTopK instance.
        // When the last reference to SharedGlobalTopK is closed the heap is destroyed, so sequential
        // lifetime (driver1 closed before driver2 opens) would give driver2 an empty heap.
        try (
            SharedMinCompetitive minComp = minCompSupplier.get();
            TopNOperator driver1 = factory.get(driverContext());
            TopNOperator driver2 = factory.get(driverContext())
        ) {
            // Driver 1 feeds 2 rows — combined count is 2 < 3 = LIMIT, no bound yet.
            driver1.addInput(longPage(blockFactory, 100L, 200L));
            assertNull("global heap below LIMIT; no bound published yet", minComp.rawBound());

            // Driver 2 feeds 1 row — combined = 3 = LIMIT, bound must now be published.
            driver2.addInput(longPage(blockFactory, 300L));
            assertNotNull("global heap reached LIMIT after combined rows; bound must be published", minComp.rawBound());
        }
    }

    /**
     * When {@code maxPendingKeys=1} the driver flushes its pending sort-key list to the global
     * heap after every single row that enters the local queue, without waiting for the next
     * {@code batchPages} boundary.
     *
     * <p>Scenario: LIMIT=3, DESC NULLS LAST sort, {@code batchPages=10000} (never fires for this
     * test), {@code maxPendingKeys=1}. A single page carries rows [400, 300, 200, 100]. The first
     * three each trigger an immediate mid-page flush; the global heap reaches capacity after the
     * third row and publishes the bound. The fourth row (100) is dominated by the current local
     * worst (200) and does not enter the local queue. After the operator finishes, the output must
     * be [400, 300, 200] in descending order.
     */
    public void testGlobalTopKMergeMidPageFlush() {
        int limit = 3;
        List<ElementType> elementTypes = List.of(LONG);
        List<TopNEncoder> encoders = List.of(DEFAULT_SORTABLE);
        List<TopNOperator.SortOrder> sortOrders = List.of(new TopNOperator.SortOrder(0, false, false)); // DESC NULLS LAST

        CircuitBreaker breaker = nonBreakingBigArrays().breakerService().getBreaker("request");
        BlockFactory blockFactory = blockFactory();

        SharedMinCompetitive.Supplier minCompSupplier = new SharedMinCompetitive.Supplier(
            breaker,
            keyConfigs(elementTypes, encoders, sortOrders)
        );
        SharedGlobalTopK.Supplier globalTopKSupplier = new SharedGlobalTopK.Supplier(breaker, limit, minCompSupplier);
        // batchPages=10000: page-boundary flush won't fire. maxPendingKeys=1: mid-page flush on every row.
        TopNOperator.GlobalTopKMergeConfig mergeConfig = new TopNOperator.GlobalTopKMergeConfig(globalTopKSupplier, 10000, 1);

        try (SharedMinCompetitive minComp = minCompSupplier.get()) {
            List<Long> results;
            try (
                TopNOperator driver = new TopNOperator.TopNOperatorFactory(
                    limit,
                    elementTypes,
                    encoders,
                    sortOrders,
                    pageSize,
                    Long.MAX_VALUE,
                    InputOrdering.NOT_SORTED,
                    minCompSupplier,
                    mergeConfig,
                    null
                ).get(driverContext())
            ) {
                // A single page: rows 400, 300, 200 each trigger an immediate mid-page flush.
                // After row 200 (the 3rd) the global heap is full and the bound is published.
                // Row 100 is below the local worst-kept (200) so it never enters the queue.
                driver.addInput(longPage(blockFactory, 400L, 300L, 200L, 100L));
                assertNotNull("bound published mid-page by maxPendingKeys=1 flush", minComp.rawBound());

                driver.finish();
                results = collectLongResults(driver);
            }
            assertThat(results, equalTo(List.of(400L, 300L, 200L)));
        }
    }

    /** Creates a single-block {@link Page} containing the given {@code long} values. */
    private static Page longPage(BlockFactory blockFactory, long... values) {
        try (LongBlock.Builder builder = blockFactory.newLongBlockBuilder(values.length)) {
            for (long value : values) {
                builder.appendLong(value);
            }
            return new Page(builder.build());
        }
    }

    /** Drains a finished {@link TopNOperator}'s output into a flat list of {@code long} values. */
    private static List<Long> collectLongResults(TopNOperator op) {
        List<Long> result = new ArrayList<>();
        Page p;
        while ((p = op.getOutput()) != null) {
            LongBlock block = p.getBlock(0);
            for (int i = 0; i < p.getPositionCount(); i++) {
                result.add(block.getLong(i));
            }
            p.releaseBlocks();
        }
        return result;
    }

    /**
     * Verifies that {@link TopNOperator#finish()} force-flushes pending global merge keys even
     * before {@code batchPages} fires, and that strictly worse local rows are dropped while ties
     * are preserved.
     */
    public void testEmitPruningAndForceFlushOnFinish() {
        int limit = 3;
        List<ElementType> elementTypes = List.of(LONG);
        List<TopNEncoder> encoders = List.of(DEFAULT_SORTABLE);
        List<TopNOperator.SortOrder> sortOrders = List.of(new TopNOperator.SortOrder(0, false, false)); // DESC NULLS LAST

        CircuitBreaker breaker = nonBreakingBigArrays().breakerService().getBreaker("request");
        BlockFactory blockFactory = blockFactory();

        SharedMinCompetitive.Supplier minCompSupplier = new SharedMinCompetitive.Supplier(
            breaker,
            keyConfigs(elementTypes, encoders, sortOrders)
        );
        SharedGlobalTopK.Supplier globalTopKSupplier = new SharedGlobalTopK.Supplier(breaker, limit, minCompSupplier);
        TopNOperator.GlobalTopKMergeConfig mergeConfig = new TopNOperator.GlobalTopKMergeConfig(globalTopKSupplier, 10_000, 10_000);
        TopNOperator.TopNOperatorFactory factory = new TopNOperator.TopNOperatorFactory(
            limit,
            elementTypes,
            encoders,
            sortOrders,
            pageSize,
            Long.MAX_VALUE,
            InputOrdering.NOT_SORTED,
            minCompSupplier,
            mergeConfig,
            null
        );

        try (
            SharedMinCompetitive minComp = minCompSupplier.get();
            TopNOperator driver1 = factory.get(driverContext());
            TopNOperator driver2 = factory.get(driverContext());
            TopNOperator driver3 = factory.get(driverContext());
            TopNOperator driver4 = factory.get(driverContext())
        ) {
            driver1.addInput(longPage(blockFactory, 500L, 400L, 300L));
            assertNull("pending keys not yet flushed before finish()", minComp.rawBound());
            driver1.finish();
            assertNotNull("finish() must force-flush pending global keys", minComp.rawBound());
            assertThat(collectLongResults(driver1), equalTo(List.of(500L, 400L, 300L)));

            // Force-flushing driver2 tightens the global top-3 from [500,400,300] to [500,400,350].
            driver2.addInput(longPage(blockFactory, 350L, 300L, 200L));
            driver2.finish();
            assertThat(collectLongResults(driver2), equalTo(List.of(350L)));

            // Ties at the global bound (350) must be kept; strictly worse rows dropped.
            driver3.addInput(longPage(blockFactory, 350L, 100L, 50L));
            driver3.finish();
            assertThat(collectLongResults(driver3), equalTo(List.of(350L)));

            // All rows dominated: operator finishes immediately with no output.
            driver4.addInput(longPage(blockFactory, 10L, 5L, 1L));
            driver4.finish();
            assertTrue(driver4.isFinished());
            assertNull(driver4.getOutput());
        }
    }

    /**
     * {@link SharedMinCompetitive} holds the full encoded multi-key sort key, so pruning keeps a
     * tied leading key with a better or equal secondary key and drops a tied leading key whose
     * secondary key is strictly worse.
     */
    public void testEmitPruningMultiKeySafety() {
        int limit = 2;
        List<ElementType> elementTypes = List.of(LONG, LONG);
        List<TopNEncoder> encoders = List.of(DEFAULT_SORTABLE, DEFAULT_SORTABLE);
        List<TopNOperator.SortOrder> sortOrders = List.of(
            new TopNOperator.SortOrder(0, true, false), // a ASC NULLS LAST
            new TopNOperator.SortOrder(1, false, false) // b DESC NULLS LAST
        );

        CircuitBreaker breaker = nonBreakingBigArrays().breakerService().getBreaker("request");
        BlockFactory blockFactory = blockFactory();

        SharedMinCompetitive.Supplier minCompSupplier = new SharedMinCompetitive.Supplier(
            breaker,
            keyConfigs(elementTypes, encoders, sortOrders)
        );
        SharedGlobalTopK.Supplier globalTopKSupplier = new SharedGlobalTopK.Supplier(breaker, limit, minCompSupplier);
        TopNOperator.GlobalTopKMergeConfig mergeConfig = new TopNOperator.GlobalTopKMergeConfig(globalTopKSupplier, 10_000, 10_000);
        TopNOperator.TopNOperatorFactory factory = new TopNOperator.TopNOperatorFactory(
            limit,
            elementTypes,
            encoders,
            sortOrders,
            pageSize,
            Long.MAX_VALUE,
            InputOrdering.NOT_SORTED,
            minCompSupplier,
            mergeConfig,
            null
        );

        try (
            SharedMinCompetitive minComp = minCompSupplier.get();
            TopNOperator driver1 = factory.get(driverContext());
            TopNOperator driver2 = factory.get(driverContext());
            TopNOperator driver3 = factory.get(driverContext())
        ) {
            // Bound becomes (1, 50)
            driver1.addInput(longPairPage(blockFactory, new long[] { 1L, 1L }, new long[] { 100L, 50L }));
            driver1.finish();
            assertNotNull(minComp.rawBound());

            // (1, 60) beats (1, 50), (1, 50) ties, (1, 10) loses on secondary key, (2, 999) loses on leading key.
            // Adding driver2's keys tightens global top-2 to [(1, 100), (1, 60)], so only (1, 60) survives.
            driver2.addInput(longPairPage(blockFactory, new long[] { 1L, 1L, 1L, 2L }, new long[] { 60L, 50L, 10L, 999L }));
            driver2.finish();
            assertThat(collectLongPairResults(driver2), equalTo(List.of(tuple(1L, 60L))));

            // Tied leading key with equal (1, 60) survives; strictly worse secondary (1, 50) is dropped.
            driver3.addInput(longPairPage(blockFactory, new long[] { 1L, 1L }, new long[] { 60L, 50L }));
            driver3.finish();
            assertThat(collectLongPairResults(driver3), equalTo(List.of(tuple(1L, 60L))));
        }
    }

    /**
     * Verifies {@code BYTES_REF} pruning as well as {@code NULLS FIRST} and {@code NULLS LAST}
     * ordering semantics.
     */
    public void testEmitPruningBytesRefAndNulls() {
        BlockFactory blockFactory = blockFactory();
        CircuitBreaker breaker = nonBreakingBigArrays().breakerService().getBreaker("request");

        // Case 1: BYTES_REF ASC NULLS LAST
        {
            List<ElementType> elementTypes = List.of(BYTES_REF);
            List<TopNEncoder> encoders = List.of(UTF8);
            List<TopNOperator.SortOrder> sortOrders = List.of(new TopNOperator.SortOrder(0, true, false));
            SharedMinCompetitive.Supplier minCompSupplier = new SharedMinCompetitive.Supplier(
                breaker,
                keyConfigs(elementTypes, encoders, sortOrders)
            );
            SharedGlobalTopK.Supplier globalTopKSupplier = new SharedGlobalTopK.Supplier(breaker, 2, minCompSupplier);
            TopNOperator.TopNOperatorFactory factory = new TopNOperator.TopNOperatorFactory(
                2,
                elementTypes,
                encoders,
                sortOrders,
                pageSize,
                Long.MAX_VALUE,
                InputOrdering.NOT_SORTED,
                minCompSupplier,
                new TopNOperator.GlobalTopKMergeConfig(globalTopKSupplier, 10_000, 10_000),
                null
            );

            try (
                SharedMinCompetitive minComp = minCompSupplier.get();
                TopNOperator driver1 = factory.get(driverContext());
                TopNOperator driver2 = factory.get(driverContext());
                TopNOperator driver3 = factory.get(driverContext())
            ) {
                driver1.addInput(bytesRefPage(blockFactory, "apple", "banana"));
                driver1.finish();
                assertNotNull(minComp.rawBound());

                // Force-flush moves global top-2 to ["apple", "apricot"].
                driver2.addInput(bytesRefPage(blockFactory, "apricot", "banana", "cherry"));
                driver2.finish();
                assertThat(collectStringResults(driver2), equalTo(List.of("apricot")));

                // Tie at "apricot" is preserved; "banana" and null (NULLS LAST) are dropped.
                driver3.addInput(bytesRefPage(blockFactory, "apricot", "banana", null));
                driver3.finish();
                assertThat(collectStringResults(driver3), equalTo(List.of("apricot")));
            }
        }

        // Case 2: BYTES_REF ASC NULLS FIRST — null-saturated bound keeps nulls and drops non-nulls.
        {
            List<ElementType> elementTypes = List.of(BYTES_REF);
            List<TopNEncoder> encoders = List.of(UTF8);
            List<TopNOperator.SortOrder> sortOrders = List.of(new TopNOperator.SortOrder(0, true, true));
            SharedMinCompetitive.Supplier minCompSupplier = new SharedMinCompetitive.Supplier(
                breaker,
                keyConfigs(elementTypes, encoders, sortOrders)
            );
            SharedGlobalTopK.Supplier globalTopKSupplier = new SharedGlobalTopK.Supplier(breaker, 2, minCompSupplier);
            TopNOperator.TopNOperatorFactory factory = new TopNOperator.TopNOperatorFactory(
                2,
                elementTypes,
                encoders,
                sortOrders,
                pageSize,
                Long.MAX_VALUE,
                InputOrdering.NOT_SORTED,
                minCompSupplier,
                new TopNOperator.GlobalTopKMergeConfig(globalTopKSupplier, 10_000, 10_000),
                null
            );

            try (
                SharedMinCompetitive minComp = minCompSupplier.get();
                TopNOperator driver1 = factory.get(driverContext());
                TopNOperator driver2 = factory.get(driverContext())
            ) {
                driver1.addInput(bytesRefPage(blockFactory, null, null));
                driver1.finish();
                assertTrue(minComp.noFurtherCandidates());

                driver2.addInput(bytesRefPage(blockFactory, null, "a"));
                driver2.finish();
                assertThat(collectStringResults(driver2), equalTo(Collections.singletonList(null)));
            }
        }
    }

    /**
     * Verifies {@code DOUBLE} pruning preserves {@code -0.0} vs {@code +0.0} and {@code NaN}
     * ordering consistent with {@link org.apache.lucene.util.NumericUtils#doubleToSortableLong}.
     */
    public void testEmitPruningDoubleNegativeZeroAndNaN() {
        BlockFactory blockFactory = blockFactory();
        CircuitBreaker breaker = nonBreakingBigArrays().breakerService().getBreaker("request");

        // ASC NULLS LAST: -0.0 < +0.0 < NaN
        {
            List<ElementType> elementTypes = List.of(DOUBLE);
            List<TopNEncoder> encoders = List.of(DEFAULT_SORTABLE);
            List<TopNOperator.SortOrder> sortOrders = List.of(new TopNOperator.SortOrder(0, true, false));
            SharedMinCompetitive.Supplier minCompSupplier = new SharedMinCompetitive.Supplier(
                breaker,
                keyConfigs(elementTypes, encoders, sortOrders)
            );
            SharedGlobalTopK.Supplier globalTopKSupplier = new SharedGlobalTopK.Supplier(breaker, 2, minCompSupplier);
            TopNOperator.TopNOperatorFactory factory = new TopNOperator.TopNOperatorFactory(
                2,
                elementTypes,
                encoders,
                sortOrders,
                pageSize,
                Long.MAX_VALUE,
                InputOrdering.NOT_SORTED,
                minCompSupplier,
                new TopNOperator.GlobalTopKMergeConfig(globalTopKSupplier, 10_000, 10_000),
                null
            );

            try (
                SharedMinCompetitive minComp = minCompSupplier.get();
                TopNOperator driver1 = factory.get(driverContext());
                TopNOperator driver2 = factory.get(driverContext())
            ) {
                driver1.addInput(doublePage(blockFactory, -0.0d, -0.0d));
                driver1.finish();
                assertNotNull(minComp.rawBound());

                driver2.addInput(doublePage(blockFactory, -0.0d, +0.0d, Double.NaN));
                driver2.finish();
                List<Double> surviving = collectDoubleResults(driver2);
                assertThat(surviving.size(), equalTo(1));
                assertThat(Double.doubleToRawLongBits(surviving.getFirst()), equalTo(Double.doubleToRawLongBits(-0.0d)));
            }
        }

        // DESC NULLS LAST: NaN > 1.0 > -0.0
        {
            List<ElementType> elementTypes = List.of(DOUBLE);
            List<TopNEncoder> encoders = List.of(DEFAULT_SORTABLE);
            List<TopNOperator.SortOrder> sortOrders = List.of(new TopNOperator.SortOrder(0, false, false));
            SharedMinCompetitive.Supplier minCompSupplier = new SharedMinCompetitive.Supplier(
                breaker,
                keyConfigs(elementTypes, encoders, sortOrders)
            );
            SharedGlobalTopK.Supplier globalTopKSupplier = new SharedGlobalTopK.Supplier(breaker, 2, minCompSupplier);
            TopNOperator.TopNOperatorFactory factory = new TopNOperator.TopNOperatorFactory(
                2,
                elementTypes,
                encoders,
                sortOrders,
                pageSize,
                Long.MAX_VALUE,
                InputOrdering.NOT_SORTED,
                minCompSupplier,
                new TopNOperator.GlobalTopKMergeConfig(globalTopKSupplier, 10_000, 10_000),
                null
            );

            try (
                SharedMinCompetitive minComp = minCompSupplier.get();
                TopNOperator driver1 = factory.get(driverContext());
                TopNOperator driver2 = factory.get(driverContext())
            ) {
                driver1.addInput(doublePage(blockFactory, Double.NaN, 1.0d));
                driver1.finish();
                assertNotNull(minComp.rawBound());

                // Force-flush places two NaNs in global top-2; 1.0 and -0.0 are dropped.
                driver2.addInput(doublePage(blockFactory, Double.NaN, 1.0d, -0.0d));
                driver2.finish();
                List<Double> surviving = collectDoubleResults(driver2);
                assertThat(surviving.size(), equalTo(1));
                assertTrue(Double.isNaN(surviving.getFirst()));
            }
        }
    }

    /**
     * Verifies direct (no {@link SharedGlobalTopK}) pruning for {@code LIMIT 1} and mid-emission
     * pruning between pages when a sibling driver tightens {@link SharedMinCompetitive}.
     */
    public void testEmitPruningDirectAndBetweenPages() {
        BlockFactory blockFactory = blockFactory();
        CircuitBreaker breaker = nonBreakingBigArrays().breakerService().getBreaker("request");
        List<ElementType> elementTypes = List.of(LONG);
        List<TopNEncoder> encoders = List.of(DEFAULT_SORTABLE);
        List<TopNOperator.SortOrder> sortOrders = List.of(new TopNOperator.SortOrder(0, false, false)); // DESC NULLS LAST

        // Direct LIMIT 1 (no SharedGlobalTopK).
        {
            SharedMinCompetitive.Supplier minCompSupplier = new SharedMinCompetitive.Supplier(
                breaker,
                keyConfigs(elementTypes, encoders, sortOrders)
            );
            TopNOperator.TopNOperatorFactory factory = new TopNOperator.TopNOperatorFactory(
                1,
                elementTypes,
                encoders,
                sortOrders,
                pageSize,
                Long.MAX_VALUE,
                InputOrdering.NOT_SORTED,
                minCompSupplier
            );
            try (
                SharedMinCompetitive minComp = minCompSupplier.get();
                TopNOperator driver1 = factory.get(driverContext());
                TopNOperator driver2 = factory.get(driverContext())
            ) {
                driver1.addInput(longPage(blockFactory, 50L));
                driver2.addInput(longPage(blockFactory, 10L));
                driver1.finish();
                driver2.finish();
                assertThat(collectLongResults(driver1), equalTo(List.of(50L)));
                assertTrue(driver2.isFinished());
                assertNull(driver2.getOutput());
            }
        }

        // Between-page tightening with maxPageRows = 2, LIMIT = 4.
        {
            SharedMinCompetitive.Supplier minCompSupplier = new SharedMinCompetitive.Supplier(
                breaker,
                keyConfigs(elementTypes, encoders, sortOrders)
            );
            TopNOperator.TopNOperatorFactory factory = new TopNOperator.TopNOperatorFactory(
                4,
                elementTypes,
                encoders,
                sortOrders,
                2,
                Long.MAX_VALUE,
                InputOrdering.NOT_SORTED,
                minCompSupplier
            );
            try (
                SharedMinCompetitive minComp = minCompSupplier.get();
                TopNOperator driver1 = factory.get(driverContext());
                TopNOperator driver2 = factory.get(driverContext())
            ) {
                driver1.addInput(longPage(blockFactory, 100L, 90L, 80L, 70L));
                driver1.finish();

                // Pull first page [100, 90].
                Page firstPage = driver1.getOutput();
                assertNotNull(firstPage);
                try {
                    assertThat(firstPage.getPositionCount(), equalTo(2));
                    assertThat(((LongBlock) firstPage.getBlock(0)).getLong(0), equalTo(100L));
                    assertThat(((LongBlock) firstPage.getBlock(0)).getLong(1), equalTo(90L));
                } finally {
                    firstPage.releaseBlocks();
                }

                // Sibling tightens bound to 95 before page 2 is pulled; [80, 70] are dropped.
                driver2.addInput(longPage(blockFactory, 200L, 190L, 180L, 95L));
                assertNull(driver1.getOutput());
                assertTrue(driver1.isFinished());
            }
        }
    }

    private static Page longPairPage(BlockFactory blockFactory, long[] first, long[] second) {
        try (
            LongBlock.Builder b0 = blockFactory.newLongBlockBuilder(first.length);
            LongBlock.Builder b1 = blockFactory.newLongBlockBuilder(second.length)
        ) {
            for (int i = 0; i < first.length; i++) {
                b0.appendLong(first[i]);
                b1.appendLong(second[i]);
            }
            return new Page(b0.build(), b1.build());
        }
    }

    private static List<Tuple<Long, Long>> collectLongPairResults(TopNOperator op) {
        List<Tuple<Long, Long>> result = new ArrayList<>();
        Page p;
        while ((p = op.getOutput()) != null) {
            LongBlock b0 = p.getBlock(0);
            LongBlock b1 = p.getBlock(1);
            for (int i = 0; i < p.getPositionCount(); i++) {
                result.add(tuple(b0.getLong(i), b1.getLong(i)));
            }
            p.releaseBlocks();
        }
        return result;
    }

    private static List<String> collectStringResults(TopNOperator op) {
        List<String> result = new ArrayList<>();
        BytesRef scratch = new BytesRef();
        Page p;
        while ((p = op.getOutput()) != null) {
            BytesRefBlock block = p.getBlock(0);
            for (int i = 0; i < p.getPositionCount(); i++) {
                if (block.isNull(i)) {
                    result.add(null);
                } else {
                    block.getBytesRef(i, scratch);
                    result.add(scratch.utf8ToString());
                }
            }
            p.releaseBlocks();
        }
        return result;
    }

    private static Page doublePage(BlockFactory blockFactory, double... values) {
        try (DoubleBlock.Builder builder = blockFactory.newDoubleBlockBuilder(values.length)) {
            for (double value : values) {
                builder.appendDouble(value);
            }
            return new Page(builder.build());
        }
    }

    private static List<Double> collectDoubleResults(TopNOperator op) {
        List<Double> result = new ArrayList<>();
        Page p;
        while ((p = op.getOutput()) != null) {
            DoubleBlock block = p.getBlock(0);
            for (int i = 0; i < p.getPositionCount(); i++) {
                result.add(block.getDouble(i));
            }
            p.releaseBlocks();
        }
        return result;
    }

    private long randomJumboPageBytes() {
        return rarely() ? between(1, 100) : ByteSizeValue.ofKb(between(1, 1000)).getBytes();
    }

    /**
     * Guardrail: on strictly improving monotonic input (DESC over an ascending stream), each driver
     * must pass at most {@code topCount} surviving uncontributed keys per merge to
     * {@link SharedGlobalTopK#mergeKeys}, never O(rows).
     */
    public void testGlobalMergeKeyVolumeIsBoundedByTopCount() {
        int topCount = 10;
        int pagesPerDriver = 200;
        int rowsPerPage = 1000;
        List<ElementType> elementTypes = List.of(LONG);
        List<TopNEncoder> encoders = List.of(DEFAULT_SORTABLE);
        List<TopNOperator.SortOrder> sortOrders = List.of(new TopNOperator.SortOrder(0, false, false));

        for (int batchPages : new int[] { 1, 5 }) {
            CircuitBreaker breaker = nonBreakingBigArrays().breakerService().getBreaker("request");
            BlockFactory blockFactory = blockFactory();
            SharedMinCompetitive.Supplier minCompSupplier = new SharedMinCompetitive.Supplier(
                breaker,
                keyConfigs(elementTypes, encoders, sortOrders)
            );
            SharedGlobalTopK.Supplier globalSupplier = new SharedGlobalTopK.Supplier(breaker, topCount, minCompSupplier);
            TopNOperator.GlobalTopKMergeConfig mergeConfig = new TopNOperator.GlobalTopKMergeConfig(globalSupplier, batchPages, 20_000);
            TopNOperator.TopNOperatorFactory factory = new TopNOperator.TopNOperatorFactory(
                topCount,
                elementTypes,
                encoders,
                sortOrders,
                pageSize,
                Long.MAX_VALUE,
                InputOrdering.NOT_SORTED,
                minCompSupplier,
                mergeConfig,
                null
            );

            try (
                SharedMinCompetitive minComp = minCompSupplier.get();
                SharedGlobalTopK globalTopK = globalSupplier.get();
                TopNOperator d1 = factory.get(driverContext());
                TopNOperator d2 = factory.get(driverContext())
            ) {
                long seq = 0;
                for (int p = 0; p < pagesPerDriver; p++) {
                    d1.addInput(ascendingPage(blockFactory, seq, rowsPerPage));
                    seq += rowsPerPage;
                    d2.addInput(ascendingPage(blockFactory, seq, rowsPerPage));
                    seq += rowsPerPage;
                }
                d1.finish();
                d2.finish();
                long maxAllowed = 2L * pagesPerDriver * topCount;
                assertTrue(
                    "batchPages=" + batchPages + " mergedKeyCount=" + globalTopK.mergedKeyCount() + " must be <= " + maxAllowed,
                    globalTopK.mergedKeyCount() <= maxAllowed
                );
                assertNotNull(minComp.rawBound());
                // Drain outputs to avoid leaking rows.
                collectLongResults(d1);
                collectLongResults(d2);
            }
        }
    }

    /**
     * Guardrail: lock wait and merge time in {@code maybeMergeGlobalTopK()} must be attributed to
     * {@code receiveNanos}, and the final flush in {@code finish()} must be attributed to
     * {@code emitNanos}.
     */
    public void testGlobalMergeTimeAttributedToReceiveAndEmitNanos() throws Exception {
        int limit = 3;
        List<ElementType> elementTypes = List.of(LONG);
        List<TopNEncoder> encoders = List.of(DEFAULT_SORTABLE);
        List<TopNOperator.SortOrder> sortOrders = List.of(new TopNOperator.SortOrder(0, false, false));

        CircuitBreaker breaker = nonBreakingBigArrays().breakerService().getBreaker("request");
        BlockFactory blockFactory = blockFactory();
        SharedMinCompetitive.Supplier minCompSupplier = new SharedMinCompetitive.Supplier(
            breaker,
            keyConfigs(elementTypes, encoders, sortOrders)
        );
        SharedGlobalTopK.Supplier globalSupplier = new SharedGlobalTopK.Supplier(breaker, limit, minCompSupplier);

        // 1. batchPages=1: merge runs during addInput -> time must appear in receiveNanos.
        TopNOperator.GlobalTopKMergeConfig perPageConfig = new TopNOperator.GlobalTopKMergeConfig(globalSupplier, 1, 20_000);
        try (
            SharedGlobalTopK globalTopK = globalSupplier.get();
            TopNOperator op = new TopNOperator.TopNOperatorFactory(
                limit,
                elementTypes,
                encoders,
                sortOrders,
                pageSize,
                Long.MAX_VALUE,
                InputOrdering.NOT_SORTED,
                minCompSupplier,
                perPageConfig,
                null
            ).get(driverContext())
        ) {
            Page page = longPage(blockFactory, 1L, 2L, 3L);
            holdLockAndRun(globalTopK.lockForTesting(), 120L, () -> op.addInput(page));
            TopNOperatorStatus status = (TopNOperatorStatus) op.status();
            assertTrue(
                "receiveNanos must include globalTopK merge lock wait (>=100ms), got " + status.receiveNanos(),
                status.receiveNanos() >= 100_000_000L
            );
            op.finish();
            collectLongResults(op);
        }

        // 2. batchPages=10: merge is deferred to finish() -> time must appear in emitNanos.
        TopNOperator.GlobalTopKMergeConfig deferredConfig = new TopNOperator.GlobalTopKMergeConfig(globalSupplier, 10, 20_000);
        try (
            SharedGlobalTopK globalTopK = globalSupplier.get();
            TopNOperator op = new TopNOperator.TopNOperatorFactory(
                limit,
                elementTypes,
                encoders,
                sortOrders,
                pageSize,
                Long.MAX_VALUE,
                InputOrdering.NOT_SORTED,
                minCompSupplier,
                deferredConfig,
                null
            ).get(driverContext())
        ) {
            op.addInput(longPage(blockFactory, 10L, 20L, 30L));
            holdLockAndRun(globalTopK.lockForTesting(), 120L, op::finish);
            TopNOperatorStatus status = (TopNOperatorStatus) op.status();
            assertTrue(
                "emitNanos must include finish() globalTopK flush lock wait (>=100ms), got " + status.emitNanos(),
                status.emitNanos() >= 100_000_000L
            );
            collectLongResults(op);
        }
    }

    private static void holdLockAndRun(Object lock, long holdMillis, Runnable action) throws Exception {
        Thread main = Thread.currentThread();
        CountDownLatch locked = new CountDownLatch(1);
        AtomicBoolean observedBlocked = new AtomicBoolean();
        AtomicBoolean actionDone = new AtomicBoolean();
        Thread holder = new Thread(() -> {
            synchronized (lock) {
                locked.countDown();
                long waitDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                while (actionDone.get() == false && System.nanoTime() < waitDeadline) {
                    if (main.getState() == Thread.State.BLOCKED) {
                        observedBlocked.set(true);
                        try {
                            Thread.sleep(holdMillis);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                        break;
                    }
                    Thread.onSpinWait();
                }
            }
        }, "global-topk-lock-holder");
        holder.start();
        try {
            assertTrue("lock holder did not acquire lock", locked.await(5, TimeUnit.SECONDS));
            action.run();
        } finally {
            actionDone.set(true);
            holder.join(5_000);
        }
        assertTrue("action did not block on globalTopK lock", observedBlocked.get());
    }

    private static Page ascendingPage(BlockFactory blockFactory, long start, int count) {
        try (LongBlock.Builder builder = blockFactory.newLongBlockBuilder(count)) {
            for (int i = 0; i < count; i++) {
                builder.appendLong(start + i);
            }
            return new Page(builder.build());
        }
    }
}
