/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.aggregation;

import org.apache.lucene.document.InetAddressPoint;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BitArray;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.compute.ConstantBooleanExpressionEvaluator;
import org.elasticsearch.compute.aggregation.blockhash.BlockHash;
import org.elasticsearch.compute.aggregation.blockhash.BlockHashWrapper;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BlockTypeRandomizer;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.FloatBlock;
import org.elasticsearch.compute.data.IntArrayBlock;
import org.elasticsearch.compute.data.IntBigArrayBlock;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.LongVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.AddGarbageRowsSourceOperator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.ForkingOperatorTestCase;
import org.elasticsearch.compute.operator.HashAggregationOperator;
import org.elasticsearch.compute.operator.HashAggregationOperatorTests;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.compute.operator.PositionMergingSourceOperator;
import org.elasticsearch.compute.operator.SourceOperator;
import org.elasticsearch.compute.test.BlockTestUtils;
import org.elasticsearch.compute.test.CannedSourceOperator;
import org.elasticsearch.compute.test.NullInsertingSourceOperator;
import org.elasticsearch.compute.test.TestBlockFactory;
import org.elasticsearch.compute.test.TestDriverRunner;
import org.elasticsearch.compute.test.spill.MemorySpillStore;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasables;
import org.hamcrest.Matcher;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.SortedSet;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.DoubleStream;
import java.util.stream.IntStream;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import static java.util.stream.IntStream.range;
import static org.elasticsearch.compute.test.BlockTestUtils.append;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasItems;
import static org.hamcrest.Matchers.hasSize;

/**
 * Shared tests for testing grouped aggregations.
 */
public abstract class GroupingAggregatorFunctionTestCase extends ForkingOperatorTestCase {
    protected abstract AggregatorFunctionSupplier aggregatorFunction();

    protected final int aggregatorIntermediateBlockCount() {
        try (var agg = aggregatorFunction().groupingAggregator(driverContext(), List.of())) {
            return agg.intermediateBlockCount();
        }
    }

    protected abstract String expectedDescriptionOfAggregator();

    protected abstract void assertSimpleGroup(List<Page> input, Block result, int position, Long group);

    /**
     * Special formats in which the aggregator expects its data.
     */
    protected enum DataFormat {
        IP
    }

    /**
     * Returns the datatype this aggregator accepts. If null, all datatypes are accepted.
     * <p>
     *     Used to generate correct input for aggregators that require specific types.
     *     For example, IP aggregators require BytesRefs with a fixed size.
     * </p>
     */
    @Nullable
    protected DataFormat acceptedDataFormat() {
        return null;
    };

    @Override
    protected final Operator.OperatorFactory simpleWithMode(SimpleOptions options, AggregatorMode mode) {
        return simpleWithMode(options, mode, Function.identity());
    }

    protected List<Integer> channels(AggregatorMode mode) {
        return mode.isInputPartial()
            ? range(1, 1 + aggregatorIntermediateBlockCount()).boxed().toList()
            : range(1, inputCount() + 1).boxed().toList();
    }

    protected int inputCount() {
        return 1;
    }

    private Operator.OperatorFactory simpleWithMode(
        SimpleOptions options,
        AggregatorMode mode,
        Function<AggregatorFunctionSupplier, AggregatorFunctionSupplier> wrap
    ) {
        int emitChunkSize = between(100, 200);

        AggregatorFunctionSupplier supplier = wrap.apply(aggregatorFunction());
        if (randomBoolean()) {
            supplier = chunkGroups(emitChunkSize, supplier);
        }

        if (options.requiresDeterministicFactory()) {
            return HashAggregationOperatorTests.randomBuilder()
                .groups(List.of(new BlockHash.GroupSpec(0, ElementType.LONG)))
                .mode(mode)
                .aggregators(List.of(supplier.groupingAggregatorFactory(mode, channels(mode))))
                .build();
        } else {

            return new RandomizingHashAggregationOperatorFactory(
                new HashAggregationOperator.Builder().groups(List.of(new BlockHash.GroupSpec(0, ElementType.LONG)))
                    .mode(mode)
                    .aggregators(List.of(supplier.groupingAggregatorFactory(mode, channels(mode))))
                    .partialEmit(between(1, 1000), randomDoubleBetween(0.1, 1.0, true))
                    .maxPageSize(randomPageSize())
                    .aggregationBatchSize(randomPageSize())
            );
        }
    }

    @Override
    protected boolean supportsFreeze() {
        // every grouping function runs the freeze variants; the ineligible ones skip themselves
        return true;
    }

    @Override
    protected final Matcher<String> expectedDescriptionOfSimple() {
        return equalTo("HashAggregationOperator[mode = <not-needed>, aggs = " + expectedDescriptionOfAggregator() + "]");
    }

    @Override
    protected final Matcher<String> expectedToStringOfSimple() {
        String hash = "blockHash=LongBlockHash{channel=0, entries=0, seenNull=false}";
        return equalTo(
            "HashAggregationOperator["
                + hash
                + ", aggregators=[GroupingAggregator[aggregatorFunction="
                + expectedToStringOfSimpleAggregator()
                + ", mode=SINGLE]]]"
        );
    }

    protected String expectedToStringOfSimpleAggregator() {
        String type = getClass().getSimpleName().replace("Tests", "");
        return type + "[channels=" + IntStream.range(1, inputCount() + 1).boxed().toList() + "]";
    }

    private SeenGroups seenGroups(List<Page> input) {
        boolean seenNullGroup = false;
        SortedSet<Long> seenGroups = new TreeSet<>();
        for (Page in : input) {
            Block groups = in.getBlock(0);
            for (int p = 0; p < in.getPositionCount(); p++) {
                if (groups.isNull(p)) {
                    seenNullGroup = true;
                    continue;
                }
                int start = groups.getFirstValueIndex(p);
                int end = start + groups.getValueCount(p);
                for (int g = start; g < end; g++) {
                    seenGroups.add(((LongBlock) groups).getLong(g));
                }
            }
        }
        return new SeenGroups(seenGroups, seenNullGroup);
    }

    private record SeenGroups(SortedSet<Long> nonNull, boolean seenNull) {}

    protected long randomGroupId(int pageSize) {
        int maxGroupId = pageSize < 10 && randomBoolean() ? 4 : 100;
        return randomIntBetween(0, maxGroupId);
    }

    @Override
    protected final void assertSimpleOutput(List<Page> input, List<Page> results) {
        assertSimpleOutput(input, results, true);
    }

    private void assertSimpleOutput(List<Page> input, List<Page> results, boolean expectExactGroups) {
        SeenGroups seenGroups = seenGroups(input);

        for (Page page : results) {
            assertThat(page.getBlockCount(), equalTo(2));
        }

        boolean actualSeenNull = false;
        List<Long> actualGroups = new ArrayList<>();
        for (Page page : results) {
            LongBlock groups = page.getBlock(0);
            for (int p = 0; p < groups.getPositionCount(); p++) {
                if (groups.isNull(p)) {
                    actualSeenNull = true;
                } else {
                    actualGroups.add(groups.getLong(p));
                }
            }
        }
        Collections.sort(actualGroups);
        if (expectExactGroups) {
            assertThat(actualSeenNull, equalTo(seenGroups.seenNull));
            assertThat(actualGroups, equalTo(seenGroups.nonNull.stream().toList()));
        } else {
            // Sometimes we might get *more* groups than we were bargaining for. That's ok.
            if (seenGroups.seenNull) {
                assertThat(actualSeenNull, equalTo(true));
            }
            assertThat(actualGroups, hasItems(seenGroups.nonNull.toArray(Long[]::new)));
        }

        for (Page page : results) {
            LongBlock groups = page.getBlock(0);
            Block result = page.getBlock(1);
            for (int p = 0; p < page.getPositionCount(); p++) {
                final Long group;
                if (groups.isNull(p)) {
                    group = null;
                } else {
                    group = groups.getLong(p);
                }
                assertSimpleGroup(input, result, p, group);
            }
        }
    }

    public final void testNullGroupsAndValues() {
        var runner = new TestDriverRunner().builder(driverContext()).collectDeepCopy().insertNulls();
        int end = between(50, 60);
        runner.input(simpleInput(runner.blockFactory(), end));
        List<Page> results = runner.run(simple());
        assertSimpleOutput(runner.deepCopy(), results);
    }

    public final void testMixedMultivaluedNullGroupsAndValues() {
        assumeTrue("Multivalues support is required for the tested type", supportsMultiValues());
        var runner = new TestDriverRunner().builder(driverContext()).collectDeepCopy();
        int end = between(50, 60);
        runner.input(
            nullGroups(
                nullValues(mergeAll(simpleInput(runner.blockFactory(), end), runner.blockFactory()), runner.blockFactory()),
                runner.blockFactory()
            )
        );
        List<Page> results = runner.run(simple());
        assertSimpleOutput(runner.deepCopy(), results);
    }

    public final void testNullGroups() {
        var runner = new TestDriverRunner().builder(driverContext()).collectDeepCopy();
        int end = between(50, 60);
        runner.input(nullGroups(simpleInput(runner.blockFactory(), end), runner.blockFactory()));
        List<Page> results = runner.run(simple());
        assertSimpleOutput(runner.deepCopy(), results);
    }

    public void testAllKeyNulls() {
        var runner = new TestDriverRunner().builder(driverContext()).collectDeepCopy();
        List<Page> input = new ArrayList<>();
        for (Page p : CannedSourceOperator.collectPages(simpleInput(runner.blockFactory(), between(11, 20)))) {
            if (randomBoolean()) {
                input.add(p);
            } else {
                Block[] blocks = new Block[p.getBlockCount()];
                blocks[0] = runner.blockFactory().newConstantNullBlock(p.getPositionCount());
                for (int i = 1; i < blocks.length; i++) {
                    blocks[i] = p.getBlock(i);
                }
                p.getBlock(0).close();
                input.add(new Page(blocks));
            }
        }
        runner.input(input);
        assertSimpleOutput(runner.deepCopy(), runner.run(simple()));
    }

    private SourceOperator nullGroups(SourceOperator source, BlockFactory blockFactory) {
        return new NullInsertingSourceOperator(source, blockFactory) {
            @Override
            protected void appendNull(ElementType elementType, Block.Builder builder, int blockId) {
                if (blockId == 0) {
                    super.appendNull(elementType, builder, blockId);
                } else {
                    // Append a small random value to make sure we don't overflow on things like sums
                    appendNullGroupValue(elementType, builder, blockId);
                }
            }
        };
    }

    /**
     * Appends a value for the given element type and block when inserting rows with null group keys.
     * Override this to customize the values appended for aggregators that require specific
     * multi-valued formats (e.g., dense vectors which need multi-valued float positions).
     */
    protected void appendNullGroupValue(ElementType elementType, Block.Builder builder, int blockId) {
        append(builder, switch (elementType) {
            case BOOLEAN -> randomBoolean();
            case BYTES_REF -> {
                if (acceptedDataFormat() == DataFormat.IP) {
                    yield new BytesRef(InetAddressPoint.encode(randomIp(randomBoolean())));
                }
                yield new BytesRef(randomAlphaOfLength(3));
            }
            case FLOAT -> randomFloat();
            case DOUBLE -> randomDouble();
            case INT -> 1;
            case LONG -> 1L;
            case EXPONENTIAL_HISTOGRAM -> BlockTestUtils.randomExponentialHistogram();
            case TDIGEST -> BlockTestUtils.randomTDigest();
            default -> throw new UnsupportedOperationException();
        });
    }

    public final void testNullValues() {
        var runner = new TestDriverRunner().builder(driverContext()).collectDeepCopy();
        int end = between(50, 60);
        runner.input(nullValues(simpleInput(runner.blockFactory(), end), runner.blockFactory()));
        List<Page> results = runner.run(simple());
        assertSimpleOutput(runner.deepCopy(), results);
    }

    public final void testNullValuesInitialIntermediateFinal() {
        var runner = new TestDriverRunner().builder(driverContext()).collectDeepCopy();
        int end = between(50, 60);
        runner.input(nullValues(simpleInput(runner.blockFactory(), end), runner.blockFactory()));
        List<Page> results = runner.run(
            simpleWithMode(AggregatorMode.INITIAL),
            simpleWithMode(AggregatorMode.INTERMEDIATE),
            simpleWithMode(AggregatorMode.FINAL)
        );
        assertSimpleOutput(runner.deepCopy(), results);
    }

    /**
     * Forces output chunking through the whole {@code INITIAL -> INTERMEDIATE -> FINAL} pipeline by pinning
     * {@code maxPageSize == 1}, so each stage's {@code evaluate()} is invoked once per single-group slice rather than
     * once over all groups. This guards every aggregator against evaluators that assume a single evaluate call covering
     * all groups and against page-local key building that only works for the full, in-order selection.
     */
    public final void testChunkedEvaluationAcrossModes() {
        var runner = new TestDriverRunner().builder(driverContext()).collectDeepCopy();
        int end = between(50, 60);
        runner.input(simpleInput(runner.blockFactory(), end));
        List<Page> results = runner.run(
            chunkedFactory(AggregatorMode.INITIAL),
            chunkedFactory(AggregatorMode.INTERMEDIATE),
            chunkedFactory(AggregatorMode.FINAL)
        );
        assertSimpleOutput(runner.deepCopy(), results);
    }

    private Operator.OperatorFactory chunkedFactory(AggregatorMode mode) {
        return HashAggregationOperatorTests.randomBuilder()
            .groups(List.of(new BlockHash.GroupSpec(0, ElementType.LONG)))
            .mode(mode)
            .aggregators(List.of(aggregatorFunction().groupingAggregatorFactory(mode, channels(mode))))
            .maxPageSize(1)
            .build();
    }

    /**
     * Runs the aggregation the way {@code SPARKLINE} companions and aggregations pushed through {@code UnionAll} run: wrapped in
     * {@link ToPartialGroupingAggregatorFunction} through {@code INITIAL -> FINAL}, then in
     * {@link FromPartialGroupingAggregatorFunction} through {@code INITIAL -> FINAL}. Each stage emits one group per page,
     * so the wrappers evaluate many slices of the delegate's prepared state and must release it.
     */
    public final void testToPartialFromPartial() {
        var runner = new TestDriverRunner().builder(driverContext()).collectDeepCopy();
        int end = between(50, 60);
        runner.input(simpleInput(runner.blockFactory(), end));
        List<Page> results = runner.run(
            partialFactory(AggregatorMode.INITIAL, true),
            partialFactory(AggregatorMode.FINAL, true),
            partialFactory(AggregatorMode.INITIAL, false),
            partialFactory(AggregatorMode.FINAL, false)
        );
        assertSimpleOutput(runner.deepCopy(), results);
    }

    /**
     * The chain of {@link #testToPartialFromPartial} under a query budget its first page crosses. The two {@code FINAL}
     * stages consume intermediate pages, so where the function may freeze each of them freezes before its first page,
     * sends every row to a run and replays the runs through its wrapper's intermediate input, which evaluates and
     * releases the delegate's prepared state for every replayed partition. A function that may not freeze leaves the
     * stages resident and the store untouched. The result is the one of the run that fits either way.
     */
    public final void testToPartialFromPartialWithSpilling() throws Exception {
        MemorySpillStore store = new MemorySpillStore(
            MemorySpillStore.Completion.INLINE,
            null,
            Long.MAX_VALUE,
            "test.spill",
            new Random(randomLong())
        );
        try {
            DriverContext driverContext = spillingDriverContext(ByteSizeValue.ofBytes(1), 0, store, EsExecutors.DIRECT_EXECUTOR_SERVICE);
            boolean eligible;
            try (
                GroupingAggregatorFunction function = aggregatorFunction().groupingAggregator(
                    driverContext,
                    channels(AggregatorMode.SINGLE)
                )
            ) {
                eligible = function.freezeEligible();
            }
            var runner = new TestDriverRunner().builder(driverContext).collectDeepCopy();
            int end = between(50, 60);
            runner.input(simpleInput(runner.blockFactory(), end));
            List<Page> results = runner.run(
                partialFactory(AggregatorMode.INITIAL, true),
                partialFactory(AggregatorMode.FINAL, true),
                partialFactory(AggregatorMode.INITIAL, false),
                partialFactory(AggregatorMode.FINAL, false)
            );
            assertSimpleOutput(runner.deepCopy(), results);
            List<HashAggregationOperator.FreezeStatus> freezes = new ArrayList<>();
            for (Operator.Status status : runner.statuses()) {
                if (status instanceof HashAggregationOperator.Status hashStatus) {
                    for (Operator.Status.ExtraStatus extra : hashStatus.extraFields()) {
                        if (extra instanceof HashAggregationOperator.FreezeStatus freeze) {
                            freezes.add(freeze);
                        }
                    }
                }
            }
            if (eligible) {
                assertThat("both final stages froze: " + runner.statuses(), freezes, hasSize(2));
                for (HashAggregationOperator.FreezeStatus freeze : freezes) {
                    assertThat("froze before its first page", freeze.groupsFrozen(), equalTo(0L));
                    assertThat("every row went to a run", freeze.rowsSpilled(), greaterThan(0L));
                    assertThat(freeze.spill().spillRuns(), greaterThan(0));
                }
            } else {
                assertThat("no stage froze: " + runner.statuses(), freezes, hasSize(0));
                assertThat("nothing reached the store", store.operationsAccepted(), equalTo(0));
            }
        } finally {
            closeSpillingScopes();
            PlainActionFuture<Void> shutdown = new PlainActionFuture<>();
            store.shutdown(shutdown);
            shutdown.get(30, TimeUnit.SECONDS);
        }
    }

    private Operator.OperatorFactory partialFactory(AggregatorMode mode, boolean toPartial) {
        List<Integer> rawChannels = channels(AggregatorMode.SINGLE);
        List<Integer> intermediateChannels = range(0, aggregatorIntermediateBlockCount()).boxed().toList();
        GroupingAggregator.Factory factory = new GroupingAggregator.Factory() {
            @Override
            public GroupingAggregator apply(DriverContext driverContext) {
                if (toPartial) {
                    List<Integer> delegateChannels = mode.isInputPartial() ? intermediateChannels : rawChannels;
                    GroupingAggregatorFunction delegate = aggregatorFunction().groupingAggregator(driverContext, delegateChannels);
                    return new GroupingAggregator(new ToPartialGroupingAggregatorFunction(delegate, List.of(1)), mode);
                }
                GroupingAggregatorFunction delegate = aggregatorFunction().groupingAggregator(driverContext, intermediateChannels);
                return new GroupingAggregator(new FromPartialGroupingAggregatorFunction(delegate, 1), mode);
            }

            @Override
            public boolean freezeEligible() {
                // what the factories of TO_PARTIAL and FROM_PARTIAL answer: the wrapped function's
                return aggregatorFunction().groupingFreezeEligible();
            }

            @Override
            public String describe() {
                return (toPartial ? "to_partial(" : "from_partial(") + aggregatorFunction().describe() + ")";
            }
        };
        return HashAggregationOperatorTests.randomBuilder()
            .groups(List.of(new BlockHash.GroupSpec(0, ElementType.LONG)))
            .mode(mode)
            .aggregators(List.of(factory))
            .maxPageSize(1)
            .build();
    }

    private SourceOperator nullValues(SourceOperator source, BlockFactory blockFactory) {
        return new NullInsertingSourceOperator(source, blockFactory) {
            @Override
            protected void appendNull(ElementType elementType, Block.Builder builder, int blockId) {
                if (blockId == 0) {
                    ((LongBlock.Builder) builder).appendLong(between(0, 4));
                } else {
                    super.appendNull(elementType, builder, blockId);
                }
            }
        };
    }

    protected boolean supportsMultiValues() {
        return true;
    }

    public final void testMultivalued() {
        assumeTrue("Multivalues support is required for the tested type", supportsMultiValues());
        var runner = new TestDriverRunner().builder(driverContext()).collectDeepCopy();
        int end = between(1_000, 100_000);
        runner.input(mergeValues(simpleInput(runner.blockFactory(), end), runner.blockFactory()));
        assertSimpleOutput(runner.deepCopy(), runner.run(simple()));
    }

    public final void testMulitvaluedNullGroupsAndValues() {
        assumeTrue("Multivalues support is required for the tested type", supportsMultiValues());
        var runner = new TestDriverRunner().builder(driverContext()).collectDeepCopy().insertNulls();
        int end = between(50, 60);
        runner.input(mergeValues(simpleInput(runner.blockFactory(), end), runner.blockFactory()));
        assertSimpleOutput(runner.deepCopy(), runner.run(simple()));
    }

    public final void testMulitvaluedNullGroup() {
        assumeTrue("Multivalues support is required for the tested type", supportsMultiValues());
        var runner = new TestDriverRunner().builder(driverContext()).collectDeepCopy();
        int end = between(1, 2);  // TODO revert
        runner.input(nullGroups(mergeValues(simpleInput(runner.blockFactory(), end), runner.blockFactory()), runner.blockFactory()));
        assertSimpleOutput(runner.deepCopy(), runner.run(simple()));
    }

    public final void testMulitvaluedNullValues() {
        assumeTrue("Multivalues support is required for the tested type", supportsMultiValues());
        var runner = new TestDriverRunner().builder(driverContext()).collectDeepCopy();
        int end = between(50, 60);
        runner.input(nullValues(mergeValues(simpleInput(runner.blockFactory(), end), runner.blockFactory()), runner.blockFactory()));
        assertSimpleOutput(runner.deepCopy(), runner.run(simple()));
    }

    public final void testNullOnly() {
        DriverContext driverContext = driverContext();
        assertNullOnly(List.of(simple().get(driverContext)), driverContext);
    }

    public final void testNullOnlyInputInitialFinal() {
        DriverContext driverContext = driverContext();
        assertNullOnly(
            List.of(simpleWithMode(AggregatorMode.INITIAL).get(driverContext), simpleWithMode(AggregatorMode.FINAL).get(driverContext)),
            driverContext
        );
    }

    public final void testNullOnlyInputInitialIntermediateFinal() {
        DriverContext driverContext = driverContext();
        assertNullOnly(
            List.of(
                simpleWithMode(AggregatorMode.INITIAL).get(driverContext),
                simpleWithMode(AggregatorMode.INTERMEDIATE).get(driverContext),
                simpleWithMode(AggregatorMode.FINAL).get(driverContext)
            ),
            driverContext
        );
    }

    public final void testEmptyInput() {
        DriverContext driverContext = driverContext();
        List<Page> results = new TestDriverRunner().builder(driverContext).input(List.<Page>of()).run(simple());

        assertThat(results, hasSize(0));
    }

    /**
     * A planned aggregation asks the factories, before any function exists, whether it may freeze and whether it
     * partitions: the factory of every stage must answer as the function it builds does.
     */
    public final void testFactoryAnswersAsItsFunction() {
        AggregatorFunctionSupplier supplier = aggregatorFunction();
        DriverContext driverContext = driverContext();
        for (AggregatorMode mode : AggregatorMode.values()) {
            GroupingAggregator.Factory factory = supplier.groupingAggregatorFactory(mode, channels(mode));
            try (GroupingAggregator aggregator = factory.apply(driverContext)) {
                GroupingAggregatorFunction function = aggregator.aggregatorFunction();
                assertThat(mode + " freezes", factory.freezeEligible(), equalTo(function.freezeEligible()));
                assertThat(mode + " partitions", factory.supportsPartitioning(), equalTo(function.supportPartitioning(mode)));
            }
        }
    }

    public final void testAllFiltered() {
        Operator.OperatorFactory factory = simpleWithMode(
            SimpleOptions.DEFAULT,
            AggregatorMode.SINGLE,
            agg -> new FilteredAggregatorFunctionSupplier(agg, ConstantBooleanExpressionEvaluator.factory(false))
        );
        var runner = new TestDriverRunner().builder(driverContext());
        runner.input(simpleInput(runner.blockFactory(), 10));
        List<Page> results = runner.run(factory);
        for (Page page : results) {
            assertOutputFromAllFiltered(page.getBlock(1));
        }
    }

    public final void testNoneFiltered() {
        Operator.OperatorFactory factory = simpleWithMode(
            SimpleOptions.DEFAULT,
            AggregatorMode.SINGLE,
            agg -> new FilteredAggregatorFunctionSupplier(agg, ConstantBooleanExpressionEvaluator.factory(true))
        );
        var runner = new TestDriverRunner().builder(driverContext()).collectDeepCopy();
        runner.input(simpleInput(runner.blockFactory(), 10));
        List<Page> results = runner.run(factory);
        assertSimpleOutput(runner.deepCopy(), results);
    }

    public void testSomeFiltered() {
        var runner = new TestDriverRunner().builder(driverContext());
        Operator.OperatorFactory factory = simpleWithMode(
            SimpleOptions.DEFAULT,
            AggregatorMode.SINGLE,
            agg -> new FilteredAggregatorFunctionSupplier(agg, AddGarbageRowsSourceOperator.filterFactory())
        );
        // Build the test data
        List<Page> input = CannedSourceOperator.collectPages(simpleInput(runner.blockFactory(), 10));
        List<Page> origInput = BlockTestUtils.deepCopyOf(input, TestBlockFactory.getNonBreakingInstance());
        // Sprinkle garbage into it
        input = CannedSourceOperator.collectPages(new AddGarbageRowsSourceOperator(new CannedSourceOperator(input.iterator())));
        // Feed it to the aggregator
        List<Page> results = runner.input(input).run(factory);
        // Check the results
        assertSimpleOutput(origInput, results, false);
    }

    /**
     * Asserts that the output from an empty input is a {@link Block} containing
     * only {@code null}. Override for {@code count} style aggregations that
     * return other sorts of results.
     */
    protected void assertOutputFromAllFiltered(Block b) {
        assertThat(b.areAllValuesNull(), equalTo(true));
        assertThat(b.isNull(0), equalTo(true));
        assertThat(b.getValueCount(0), equalTo(0));
    }

    /**
     * Run the aggregation passing only null values.
     */
    private void assertNullOnly(List<Operator> operators, DriverContext driverContext) {
        var runner = new TestDriverRunner().builder(driverContext);
        try (var groupBuilder = runner.blockFactory().newLongBlockBuilder(1)) {
            if (randomBoolean()) {
                groupBuilder.appendLong(1);
            } else {
                groupBuilder.appendNull();
            }
            Block[] blocks = new Block[1 + inputCount()];
            blocks[0] = groupBuilder.build();
            for (int i = 1; i < blocks.length; i++) {
                blocks[i] = runner.blockFactory().newConstantNullBlock(1);
            }
            runner.input(blocks);
            List<Page> results = runner.run(operators);

            assertThat(results, hasSize(1));
            Block resultBlock = results.get(0).getBlock(1);
            assertOutputFromNullOnly(resultBlock, 0);
        }
    }

    public final void testNullSome() {
        DriverContext driverContext = driverContext();
        assertNullSome(driverContext, List.of(simple().get(driverContext)));
    }

    public final void testNullSomeInitialFinal() {
        DriverContext driverContext = driverContext();
        assertNullSome(
            driverContext,
            List.of(simpleWithMode(AggregatorMode.INITIAL).get(driverContext), simpleWithMode(AggregatorMode.FINAL).get(driverContext))
        );
    }

    public final void testNullSomeInitialIntermediateFinal() {
        DriverContext driverContext = driverContext();
        assertNullSome(
            driverContext,
            List.of(
                simpleWithMode(AggregatorMode.INITIAL).get(driverContext),
                simpleWithMode(AggregatorMode.INTERMEDIATE).get(driverContext),
                simpleWithMode(AggregatorMode.FINAL).get(driverContext)
            )
        );
    }

    /**
     * Run the agg on some data where one group is always null.
     */
    private void assertNullSome(DriverContext driverContext, List<Operator> operators) {
        List<Page> inputData = CannedSourceOperator.collectPages(simpleInput(driverContext.blockFactory(), 1000));
        SeenGroups seenGroups = seenGroups(inputData);

        long nullGroup = randomFrom(seenGroups.nonNull);
        List<Page> source = new ArrayList<>(inputData.size());
        for (Page page : inputData) {
            LongVector groups = page.<LongBlock>getBlock(0).asVector();
            Block[] values = new Block[inputCount()];
            Block.Builder[] copiedValues = new Block.Builder[inputCount()];
            for (int b = 0; b < values.length; b++) {
                values[b] = page.getBlock(1 + b);
                copiedValues[b] = values[b].elementType().newBlockBuilder(page.getPositionCount(), driverContext.blockFactory());
            }
            for (int p = 0; p < page.getPositionCount(); p++) {
                if (groups.getLong(p) == nullGroup) {
                    for (int b = 0; b < values.length; b++) {
                        copiedValues[b].appendNull();
                    }
                } else {
                    for (int b = 0; b < values.length; b++) {
                        copiedValues[b].copyFrom(values[b], p, p + 1);
                    }
                }
            }
            Releasables.closeWhileHandlingException(values);
            source.add(new Page(groups.asBlock()).appendBlocks(Block.Builder.buildAll(copiedValues)));
        }

        List<Page> results = new TestDriverRunner().builder(driverContext).input(source).run(operators);

        boolean foundNullPosition = false;
        for (Page page : results) {
            LongVector groups = page.<LongBlock>getBlock(0).asVector();
            Block resultBlock = page.getBlock(1);
            for (int p = 0; p < groups.getPositionCount(); p++) {
                if (groups.getLong(p) == nullGroup) {
                    foundNullPosition = true;
                    assertOutputFromNullOnly(resultBlock, p);
                }
            }
        }
        assertTrue("didn't find the null position. bad position range?", foundNullPosition);
    }

    /**
     * Asserts that the output from a group that contains only null values is
     * a {@link Block} containing only {@code null}. Override for
     * {@code count} style aggregations that return other sorts of results.
     */
    protected void assertOutputFromNullOnly(Block b, int position) {
        assertThat(b.isNull(position), equalTo(true));
        assertThat(b.getValueCount(position), equalTo(0));
    }

    private SourceOperator mergeValues(SourceOperator orig, BlockFactory blockFactory) {
        return merge(orig, blockFactory, blockIndex -> blockIndex != 0);
    }

    private SourceOperator mergeAll(SourceOperator orig, BlockFactory blockFactory) {
        return merge(orig, blockFactory, blockIndex -> true);
    }

    private SourceOperator merge(SourceOperator orig, BlockFactory blockFactory, Predicate<Integer> shouldMergeBlockIndex) {
        return new PositionMergingSourceOperator(orig, blockFactory) {
            @Override
            protected Block merge(int blockIndex, Block block) {
                if (shouldMergeBlockIndex.test(blockIndex)) {
                    return super.merge(blockIndex, block);
                }
                Block.Builder builder = block.elementType().newBlockBuilder(block.getPositionCount() / 2, blockFactory);
                for (int p = 0; p + 1 < block.getPositionCount(); p += 2) {
                    builder.copyFrom(block, p, p + 1);
                }
                if (block.getPositionCount() % 2 == 1) {
                    builder.copyFrom(block, block.getPositionCount() - 1, block.getPositionCount());
                }
                return builder.build();
            }
        };
    }

    protected static IntStream matchingGroups(Page page, Long group) {
        LongBlock groupBlock = page.getBlock(0);
        return IntStream.range(0, page.getPositionCount()).flatMap(p -> {
            if (group == null) {
                if (groupBlock.isNull(p)) {
                    return IntStream.of(p);
                }
                return IntStream.of();
            }
            int groupStart = groupBlock.getFirstValueIndex(p);
            int groupEnd = groupStart + groupBlock.getValueCount(p);
            for (int i = groupStart; i < groupEnd; i++) {
                if (groupBlock.getLong(i) == group) {
                    return IntStream.of(p);
                }
            }
            return IntStream.of();
        });
    }

    protected static IntStream allValueOffsets(Page page, Long group) {
        Block valueBlock = page.getBlock(1);
        return matchingGroups(page, group).flatMap(p -> {
            if (valueBlock.isNull(p)) {
                return IntStream.of();
            }
            int start = valueBlock.getFirstValueIndex(p);
            int end = start + valueBlock.getValueCount(p);
            return IntStream.range(start, end);
        });
    }

    protected static Stream<BytesRef> allBytesRefs(Page page, Long group) {
        BytesRefBlock b = page.getBlock(1);
        return allValueOffsets(page, group).mapToObj(i -> b.getBytesRef(i, new BytesRef()));
    }

    protected static Stream<Boolean> allBooleans(Page page, Long group) {
        BooleanBlock b = page.getBlock(1);
        return allValueOffsets(page, group).mapToObj(i -> b.getBoolean(i));
    }

    protected static Stream<Float> allFloats(Page page, Long group) {
        FloatBlock b = page.getBlock(1);
        return allValueOffsets(page, group).mapToObj(b::getFloat);
    }

    protected static DoubleStream allDoubles(Page page, Long group) {
        DoubleBlock b = page.getBlock(1);
        return allValueOffsets(page, group).mapToDouble(i -> b.getDouble(i));
    }

    protected static IntStream allInts(Page page, Long group) {
        IntBlock b = page.getBlock(1);
        return allValueOffsets(page, group).map(i -> b.getInt(i));
    }

    protected static LongStream allLongs(Page page, Long group) {
        LongBlock b = page.getBlock(1);
        return allValueOffsets(page, group).mapToLong(i -> b.getLong(i));
    }

    protected static List<float[]> allVectors(List<Page> input, Long group) {
        List<float[]> result = new ArrayList<>();
        for (Page page : input) {
            FloatBlock values = page.getBlock(1);
            matchingGroups(page, group).forEach(p -> {
                if (values.isNull(p)) {
                    return;
                }
                int valueCount = values.getValueCount(p);
                float[] vector = new float[valueCount];
                int start = values.getFirstValueIndex(p);
                for (int i = 0; i < valueCount; i++) {
                    vector[i] = values.getFloat(start + i);
                }
                result.add(vector);
            });
        }
        return result;
    }

    /**
     * Forcibly chunk groups on the way into the aggregator to make sure it can handle chunked
     * groups. This is needed because our chunking logic for groups doesn't bother chunking
     * in non-combinatorial explosion cases. We figure if the could fit into memory then the
     * groups should too. But for testing we'd sometimes like to force chunking just so we
     * run the aggregation with funny chunked inputs.
     */
    private AggregatorFunctionSupplier chunkGroups(int emitChunkSize, AggregatorFunctionSupplier supplier) {
        return new AggregatorFunctionSupplier() {
            @Override
            public List<IntermediateStateDesc> nonGroupingIntermediateStateDesc() {
                return supplier.nonGroupingIntermediateStateDesc();
            }

            @Override
            public List<IntermediateStateDesc> groupingIntermediateStateDesc() {
                return supplier.groupingIntermediateStateDesc();
            }

            @Override
            public boolean groupingFreezeEligible() {
                // as the function this wraps the supplier's in answers
                return supplier.groupingFreezeEligible();
            }

            @Override
            public AggregatorFunction aggregator(DriverContext driverContext, List<Integer> channels) {
                return supplier.aggregator(driverContext, channels);
            }

            @Override
            public GroupingAggregatorFunction groupingAggregator(DriverContext driverContext, List<Integer> channels) {
                return new GroupingAggregatorFunction() {
                    GroupingAggregatorFunction delegate = supplier.groupingAggregator(driverContext, channels);
                    BitArray seenGroupIds = new BitArray(0, nonBreakingBigArrays());

                    @Override
                    public AddInput prepareProcessRawInputPage(SeenGroupIds ignoredSeenGroupIds, Page page) {
                        final AddInput delegateAddInput = delegate.prepareProcessRawInputPage(bigArrays -> {
                            BitArray seen = new BitArray(0, bigArrays);
                            seen.or(seenGroupIds);
                            return seen;
                        }, page);
                        if (delegateAddInput == null) {
                            return null;
                        }
                        return new AddInput() {

                            private void addBlock(int positionOffset, IntBlock groupIds) {
                                for (int offset = 0; offset < groupIds.getPositionCount(); offset += emitChunkSize) {
                                    try (IntBlock.Builder builder = driverContext.blockFactory().newIntBlockBuilder(emitChunkSize)) {
                                        int endP = Math.min(groupIds.getPositionCount(), offset + emitChunkSize);
                                        for (int p = offset; p < endP; p++) {
                                            int start = groupIds.getFirstValueIndex(p);
                                            int count = groupIds.getValueCount(p);
                                            switch (count) {
                                                case 0 -> builder.appendNull();
                                                case 1 -> {
                                                    int group = groupIds.getInt(start);
                                                    seenGroupIds.set(group);
                                                    builder.appendInt(group);
                                                }
                                                default -> {
                                                    int end = start + count;
                                                    builder.beginPositionEntry();
                                                    for (int i = start; i < end; i++) {
                                                        int group = groupIds.getInt(i);
                                                        seenGroupIds.set(group);
                                                        builder.appendInt(group);
                                                    }
                                                    builder.endPositionEntry();
                                                }
                                            }
                                        }
                                        try (IntBlock chunked = builder.build()) {
                                            delegateAddInput.add(positionOffset + offset, chunked);
                                        }
                                    }
                                }
                            }

                            @Override
                            public void add(int positionOffset, IntArrayBlock groupIds) {
                                addBlock(positionOffset, groupIds);
                            }

                            @Override
                            public void add(int positionOffset, IntBigArrayBlock groupIds) {
                                addBlock(positionOffset, groupIds);
                            }

                            @Override
                            public void add(int positionOffset, IntVector groupIds) {
                                int[] chunk = new int[emitChunkSize];
                                for (int offset = 0; offset < groupIds.getPositionCount(); offset += emitChunkSize) {
                                    int count = 0;
                                    for (int i = offset; i < Math.min(groupIds.getPositionCount(), offset + emitChunkSize); i++) {
                                        int group = groupIds.getInt(i);
                                        seenGroupIds.set(group);
                                        chunk[count++] = group;
                                    }
                                    BlockFactory blockFactory = TestBlockFactory.getNonBreakingInstance(); // TODO: just for compile
                                    delegateAddInput.add(positionOffset + offset, blockFactory.newIntArrayVector(chunk, count));
                                }
                            }

                            @Override
                            public void close() {
                                delegateAddInput.close();
                            }
                        };
                    }

                    @Override
                    public void selectedMayContainUnseenGroups(SeenGroupIds seenGroupIds) {
                        delegate.selectedMayContainUnseenGroups(seenGroupIds);
                    }

                    @Override
                    public boolean freezeEligible() {
                        // the state is the delegate's, chunked input does not change what it holds per group
                        return delegate.freezeEligible();
                    }

                    @Override
                    public AddInput prepareProcessIntermediateInputPage(SeenGroupIds seenGroupIds, Page page) {
                        return delegate.prepareProcessIntermediateInputPage(seenGroupIds, page);
                    }

                    @Override
                    public void addIntermediateInput(int positionOffset, IntArrayBlock groupIds, Page page) {
                        addIntermediateInputInternal(positionOffset, groupIds, page);
                    }

                    @Override
                    public void addIntermediateInput(int positionOffset, IntBigArrayBlock groupIds, Page page) {
                        addIntermediateInputInternal(positionOffset, groupIds, page);
                    }

                    @Override
                    public void addIntermediateInput(int positionOffset, IntVector groupIds, Page page) {
                        addIntermediateInputInternal(positionOffset, groupIds.asBlock(), page);
                    }

                    public void addIntermediateInputInternal(int positionOffset, IntBlock groupIds, Page page) {
                        BlockFactory blockFactory = TestBlockFactory.getNonBreakingInstance();
                        int[] chunk = new int[emitChunkSize];
                        int chunkPosition = 0;
                        int offset = 0;
                        for (int position = 0; position < groupIds.getPositionCount(); position++) {
                            if (groupIds.isNull(position)) {
                                continue;
                            }
                            int firstValueIndex = groupIds.getFirstValueIndex(position);
                            int valueCount = groupIds.getValueCount(position);
                            assert valueCount == 1; // Multi-values make chunking more complex, and it's not a real case yet

                            int groupId = groupIds.getInt(firstValueIndex);
                            chunk[chunkPosition++] = groupId;
                            if (chunkPosition == emitChunkSize) {
                                delegate.addIntermediateInput(
                                    positionOffset + offset,
                                    blockFactory.newIntArrayVector(chunk, chunkPosition),
                                    page
                                );
                                chunkPosition = 0;
                                offset = position + 1;
                            }
                        }
                        if (chunkPosition > 0) {
                            delegate.addIntermediateInput(
                                positionOffset + offset,
                                blockFactory.newIntArrayVector(chunk, chunkPosition),
                                page
                            );
                        }
                    }

                    @Override
                    public PreparedForEvaluation prepareEvaluateIntermediate(IntVector selected, GroupingAggregatorEvaluationContext ctx) {
                        return delegate.prepareEvaluateIntermediate(selected, ctx);
                    }

                    @Override
                    public PreparedForEvaluation prepareEvaluateFinal(IntVector selected, GroupingAggregatorEvaluationContext ctx) {
                        return delegate.prepareEvaluateFinal(selected, ctx);
                    }

                    @Override
                    public int intermediateBlockCount() {
                        return delegate.intermediateBlockCount();
                    }

                    @Override
                    public void close() {
                        Releasables.close(delegate, seenGroupIds);
                    }

                    @Override
                    public String toString() {
                        return delegate.toString();
                    }
                };
            }

            @Override
            public String describe() {
                return supplier.describe();
            }
        };
    }

    /**
     * Custom {@link HashAggregationOperator.Factory} implementation that
     * randomizes the GroupIds block type passed to AddInput.
     * <p>
     *     This helps testing the different overloads of
     *     {@link org.elasticsearch.compute.aggregation.GroupingAggregatorFunction.AddInput#add}
     * </p>
     */
    private class RandomizingHashAggregationOperatorFactory extends HashAggregationOperator.Factory {
        RandomizingHashAggregationOperatorFactory(HashAggregationOperator.Builder builder) {
            super(builder);
        }

        @Override
        protected BlockHash wrapBlockHash(DriverContext driverContext, BlockHash hash) {
            final BlockFactory blockFactory = driverContext.blockFactory();
            return new BlockHashWrapper(blockFactory, hash) {
                @Override
                public void add(Page page, GroupingAggregatorFunction.AddInput addInput) {
                    blockHash.add(page, new GroupingAggregatorFunction.AddInput() {
                        @Override
                        public void add(int positionOffset, IntBlock groupIds) {
                            IntBlock newGroupIds = BlockTypeRandomizer.randomizeBlockType(groupIds);
                            addInput.add(positionOffset, newGroupIds);
                        }

                        @Override
                        public void add(int positionOffset, IntArrayBlock groupIds) {
                            add(positionOffset, (IntBlock) groupIds);
                        }

                        @Override
                        public void add(int positionOffset, IntBigArrayBlock groupIds) {
                            add(positionOffset, (IntBlock) groupIds);
                        }

                        @Override
                        public void add(int positionOffset, IntVector groupIds) {
                            if (groupIds.getPositionCount() > 0 && randomInt(2) == 0) {
                                addAsRuns(positionOffset, groupIds);
                            } else {
                                add(positionOffset, groupIds.asBlock());
                            }
                        }

                        /**
                         * Hand the same ids over the way a hash does when its keys come in runs, so that every aggregator
                         * is checked on {@code addRuns}: the ones that combine a run, and the default that expands it.
                         */
                        private void addAsRuns(int positionOffset, IntVector groupIds) {
                            final GroupRuns runs = new GroupRuns(blockFactory);
                            try {
                                int start = 0;
                                for (int p = 1; p <= groupIds.getPositionCount(); p++) {
                                    if (p == groupIds.getPositionCount() || groupIds.getInt(p) != groupIds.getInt(start)) {
                                        runs.appendRunEnd(p);
                                        runs.setGroupId(runs.runCount() - 1, groupIds.getInt(start));
                                        start = p;
                                    }
                                }
                                addInput.addRuns(positionOffset, runs);
                            } finally {
                                runs.release();
                            }
                        }

                        @Override
                        public void close() {
                            addInput.close();
                        }
                    });
                }

                @Override
                public int numKeys() {
                    return blockHash.numKeys();
                }
            };
        }
    }

}
