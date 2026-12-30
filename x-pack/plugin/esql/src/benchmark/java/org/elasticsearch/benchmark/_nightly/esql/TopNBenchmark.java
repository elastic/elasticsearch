/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.benchmark._nightly.esql;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.benchmark.ExtraParam;
import org.elasticsearch.benchmark.Utils;
import org.elasticsearch.benchmark.internal.BenchmarkLogging;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.compute.operator.topn.SharedGlobalTopK;
import org.elasticsearch.compute.operator.topn.SharedMinCompetitive;
import org.elasticsearch.compute.operator.topn.TopNEncoder;
import org.elasticsearch.compute.operator.topn.TopNOperator;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.indices.breaker.CircuitBreakerMetrics;
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.indices.breaker.HierarchyCircuitBreakerService;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OperationsPerInvocation;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;
import java.util.stream.Stream;

@Warmup(iterations = 5, time = 1, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 7, time = 1, timeUnit = TimeUnit.SECONDS)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@State(Scope.Thread)
@Fork(1)
public class TopNBenchmark {

    static {
        BenchmarkLogging.configure();
    }

    private static final BlockFactory blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE)
        .breaker(NoopCircuitBreaker.INSTANCE)
        .build();

    private static final int BLOCK_LENGTH = 4 * 1024;

    private static final String LONGS = "longs";
    private static final String INTS = "ints";
    private static final String DOUBLES = "doubles";
    private static final String BOOLEANS = "booleans";
    private static final String BYTES_REFS = "bytes_refs";

    private static final String ASC = "_asc";
    private static final String DESC = "_desc";

    private static final String AND = "_and_";

    static {
        // Smoke test all the expected values and force loading subclasses more like prod
        if (false == "true".equals(System.getProperty("skipSelfTest"))) {
            selfTest();
        }
    }

    static void selfTest() {
        for (String data : Utils.possibleValues(TopNBenchmark.class, "data")) {
            for (String topCount : Utils.possibleValues(TopNBenchmark.class, "topCount")) {
                for (String sortedInput : Utils.possibleValues(TopNBenchmark.class, "sortedInput")) {
                    run(data, Integer.parseInt(topCount), Boolean.parseBoolean(sortedInput));
                }
            }
        }
    }

    @Param({ LONGS + ASC, LONGS + DESC, INTS + ASC, LONGS + DESC + AND + BYTES_REFS + DESC })
    @ExtraParam(
        {
            DOUBLES + ASC,
            BOOLEANS + ASC,
            BYTES_REFS + ASC,
            LONGS + ASC + AND + LONGS + ASC,
            LONGS + ASC + AND + LONGS + DESC,
            LONGS + DESC + AND + LONGS + DESC,
            LONGS + ASC + AND + BYTES_REFS + ASC }
    )
    public String data;

    @Param({ "true", "false" })
    public boolean sortedInput;

    /*
        - 4096 is a fairly normal page size,
        - 10000 reflects using a LIMIT with smaller pages, which seems to be a more realistic
          benchmark than having a LIMIT 10 and receiving pages from the data nodes that
          contain 4096 documents
     */
    @Param({ "10", "4096", "10000" })
    @ExtraParam({ "1000" })
    public int topCount;

    private static Operator operator(String data, int topCount, boolean sortedInput) {
        String[] dataSpec = data.split(AND);
        List<ElementType> elementTypes = Arrays.stream(dataSpec).map(TopNBenchmark::elementType).toList();
        List<TopNEncoder> encoders = Arrays.stream(dataSpec).map(TopNBenchmark::encoder).toList();
        List<TopNOperator.SortOrder> sortOrders = IntStream.range(0, dataSpec.length).mapToObj(c -> sortOrder(c, dataSpec[c])).toList();
        CircuitBreakerService breakerService = new HierarchyCircuitBreakerService(
            CircuitBreakerMetrics.NOOP,
            Settings.EMPTY,
            List.of(),
            ClusterSettings.createBuiltInClusterSettings()
        );
        SharedMinCompetitive.Supplier minCompetitive = new SharedMinCompetitive.Supplier(
            blockFactory.breaker(),
            IntStream.range(0, encoders.size())
                .mapToObj(
                    i -> new SharedMinCompetitive.KeyConfig(
                        elementTypes.get(i),
                        encoders.get(i),
                        sortOrders.get(i).asc(),
                        sortOrders.get(i).nullsFirst()
                    )
                )
                .toList()
        );
        return new TopNOperator(
            blockFactory,
            breakerService.getBreaker(CircuitBreaker.REQUEST),
            topCount,
            elementTypes,
            encoders,
            sortOrders,
            8 * 1024,
            Long.MAX_VALUE,
            sortedInput ? TopNOperator.InputOrdering.SORTED : TopNOperator.InputOrdering.NOT_SORTED,
            minCompetitive // This is optional, but doesn't add much overhead either way
        );
    }

    private static ElementType elementType(String data) {
        return switch (data.replace(ASC, "").replace(DESC, "")) {
            case LONGS -> ElementType.LONG;
            case INTS -> ElementType.INT;
            case DOUBLES -> ElementType.DOUBLE;
            case BOOLEANS -> ElementType.BOOLEAN;
            case BYTES_REFS -> ElementType.BYTES_REF;
            default -> throw new IllegalArgumentException("unsupported data type [" + data + "]");
        };
    }

    private static TopNEncoder encoder(String data) {
        return switch (data.replace(ASC, "").replace(DESC, "")) {
            case LONGS, INTS, DOUBLES, BOOLEANS -> TopNEncoder.DEFAULT_SORTABLE;
            case BYTES_REFS -> TopNEncoder.UTF8;
            default -> throw new IllegalArgumentException("unsupported data type [" + data + "]");
        };
    }

    private static boolean ascDesc(String data) {
        if (data.endsWith(ASC)) {
            return true;
        } else if (data.endsWith(DESC)) {
            return false;
        } else {
            throw new IllegalArgumentException("data neither asc nor desc: " + data);
        }
    }

    private static TopNOperator.SortOrder sortOrder(int channel, String data) {
        return new TopNOperator.SortOrder(channel, ascDesc(data), false);
    }

    private static void checkExpected(int topCount, List<Page> pages) {
        if (topCount != pages.stream().mapToLong(Page::getPositionCount).sum()) {
            throw new AssertionError("expected [" + topCount + "] but got [" + pages.size() + "]");
        }
    }

    private static Page page(boolean sortedInput, String data) {
        String[] dataSpec = data.split(AND);
        return new Page(Arrays.stream(dataSpec).map(d -> block(sortedInput, d)).toArray(Block[]::new));
    }

    // This creates blocks with uniformly random distributed and sorted data
    private static Block block(boolean sortedInput, String data) {
        return switch (data.replace(ASC, "").replace(DESC, "")) {
            case LONGS -> {
                var builder = blockFactory.newLongBlockBuilder(BLOCK_LENGTH);
                maybeSort(sortedInput, data, new Random().longs(BLOCK_LENGTH, 0, Long.MAX_VALUE).boxed()).forEach(builder::appendLong);
                yield builder.build();
            }
            case INTS -> {
                var builder = blockFactory.newIntBlockBuilder(BLOCK_LENGTH);
                maybeSort(sortedInput, data, new Random().ints(BLOCK_LENGTH, 0, Integer.MAX_VALUE).boxed()).forEach(builder::appendInt);
                yield builder.build();
            }
            case DOUBLES -> {
                var builder = blockFactory.newDoubleBlockBuilder(BLOCK_LENGTH);
                maybeSort(sortedInput, data, new Random().doubles(BLOCK_LENGTH, 0, Double.MAX_VALUE).boxed()).forEach(
                    builder::appendDouble
                );
                yield builder.build();
            }
            case BOOLEANS -> {
                BooleanBlock.Builder builder = blockFactory.newBooleanBlockBuilder(BLOCK_LENGTH);
                maybeSort(sortedInput, data, new Random().ints(BLOCK_LENGTH, 0, 2).boxed()).forEach(i -> builder.appendBoolean(i == 1));
                yield builder.build();
            }
            case BYTES_REFS -> {
                BytesRefBlock.Builder builder = blockFactory.newBytesRefBlockBuilder(BLOCK_LENGTH);
                maybeSort(sortedInput, data, new Random().ints(BLOCK_LENGTH, 0, Integer.MAX_VALUE).boxed()).forEach(
                    i -> builder.appendBytesRef(new BytesRef(i.toString()))
                );
                yield builder.build();
            }
            default -> throw new UnsupportedOperationException("unsupported data [" + data + "]");
        };
    }

    private static <T extends Comparable<T>> List<T> maybeSort(boolean sortedInput, String data, Stream<T> randomValues) {
        List<T> values = new ArrayList<>();
        randomValues.forEachOrdered(values::add);
        if (sortedInput) {
            values.sort(Comparator.naturalOrder());
            return ascDesc(data) ? values : values.reversed();
        }
        return values;
    }

    @Benchmark
    @OperationsPerInvocation(1024 * BLOCK_LENGTH)
    public void run() {
        run(data, topCount, sortedInput);
    }

    @State(Scope.Benchmark)
    public static class SharedGlobalTopKParams {
        @Param({ "1", "16", "55" })
        public int threads;

        @Param({ "random", "monotonic" })
        public String pattern;
    }

    /** Tracks cross-driver {@link SharedGlobalTopK} contention across random and monotonic DESC streams. */
    @Benchmark
    public void runSharedGlobalTopK(SharedGlobalTopKParams params) {
        runSharedGlobalTopK(params.threads, params.pattern, 64);
    }

    static void runSharedGlobalTopK(int threads, String pattern, int pagesPerThread) {
        int limit = 100;
        List<ElementType> elementTypes = List.of(ElementType.LONG);
        List<TopNEncoder> encoders = List.of(TopNEncoder.DEFAULT_SORTABLE);
        List<TopNOperator.SortOrder> sortOrders = List.of(new TopNOperator.SortOrder(0, false, false));
        SharedMinCompetitive.Supplier minCompetitive = new SharedMinCompetitive.Supplier(
            blockFactory.breaker(),
            List.of(new SharedMinCompetitive.KeyConfig(ElementType.LONG, TopNEncoder.DEFAULT_SORTABLE, false, false))
        );
        SharedGlobalTopK.Supplier globalTopK = new SharedGlobalTopK.Supplier(blockFactory.breaker(), limit, minCompetitive);
        TopNOperator.GlobalTopKMergeConfig mergeConfig = new TopNOperator.GlobalTopKMergeConfig(globalTopK, 1, 20_000);
        TopNOperator.TopNOperatorFactory factory = new TopNOperator.TopNOperatorFactory(
            limit,
            elementTypes,
            encoders,
            sortOrders,
            8 * 1024,
            Long.MAX_VALUE,
            TopNOperator.InputOrdering.NOT_SORTED,
            minCompetitive,
            mergeConfig,
            null
        );
        boolean monotonic = "monotonic".equals(pattern);
        CountDownLatch start = new CountDownLatch(1);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        List<Thread> workers = new ArrayList<>(threads);
        try (SharedGlobalTopK ignored = globalTopK.get(); SharedMinCompetitive ignoredMc = minCompetitive.get()) {
            for (int t = 0; t < threads; t++) {
                final int threadId = t;
                Thread worker = new Thread(() -> {
                    DriverContext ctx = new DriverContext(BigArrays.NON_RECYCLING_INSTANCE, blockFactory, null);
                    try (TopNOperator op = factory.get(ctx)) {
                        start.await();
                        Random rng = new Random(threadId * 31L + 7L);
                        for (int p = 0; p < pagesPerThread; p++) {
                            var builder = blockFactory.newLongBlockBuilder(BLOCK_LENGTH);
                            long base = ((long) p * threads + threadId) * BLOCK_LENGTH;
                            for (int i = 0; i < BLOCK_LENGTH; i++) {
                                builder.appendLong(monotonic ? base + i : rng.nextLong(0, Long.MAX_VALUE));
                            }
                            op.addInput(new Page(builder.build()));
                        }
                        op.finish();
                        Page out;
                        while ((out = op.getOutput()) != null) {
                            out.releaseBlocks();
                        }
                    } catch (Throwable e) {
                        failure.compareAndSet(null, e);
                    }
                }, "topn-bench-" + t);
                worker.start();
                workers.add(worker);
            }
            start.countDown();
            for (Thread worker : workers) {
                try {
                    worker.join();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException(e);
                }
            }
        }
        if (failure.get() != null) {
            throw new RuntimeException(failure.get());
        }
    }

    private static void run(String data, int topCount, boolean sortedInput) {
        try (Operator operator = operator(data, topCount, sortedInput)) {
            Page page = page(sortedInput, data);
            for (int i = 0; i < 1024; i++) {
                operator.addInput(page.shallowCopy());
            }
            operator.finish();
            List<Page> results = new ArrayList<>();
            try {
                Page p;
                while ((p = operator.getOutput()) != null) {
                    results.add(p);
                }
                checkExpected(topCount, results);
            } finally {
                Releasables.close(results);
            }
        }
    }
}
