/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.benchmark.compute.operator;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.benchmark.internal.BenchmarkLogging;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.aggregation.AggregatorMode;
import org.elasticsearch.compute.aggregation.CountAggregatorFunction;
import org.elasticsearch.compute.aggregation.MinBytesRefAggregatorFunctionSupplier;
import org.elasticsearch.compute.aggregation.blockhash.BlockHash;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefVector;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.HashAggregationOperator;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.evaluator.EvalMapper;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.Replace;
import org.elasticsearch.xpack.esql.planner.Layout;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OperationsPerInvocation;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.TimeUnit;

/**
 * The compute half of ClickBench Q28, without the Lucene read: {@code EVAL k = REPLACE(referer, ...)} followed by
 * {@code STATS COUNT(referer), MIN(referer) BY k}, over synthetic URL-shaped referers with a skewed, large domain set
 * (so the group-by hash grows past its prefetch threshold) and adjacent-row locality.
 */
@Warmup(iterations = 3, time = 2)
@Measurement(iterations = 5, time = 2)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@State(Scope.Thread)
@Fork(1)
public class Q28PipelineBenchmark {
    static {
        BenchmarkLogging.configure();
    }

    private static final int BLOCK_LENGTH = 8 * 1024;
    private static final int PAGES = 256;
    private static final int DISTINCT_DOMAINS = 400_000;

    private static final BlockFactory blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE)
        .breaker(new NoopCircuitBreaker("none"))
        .build();
    private static final DriverContext driverContext = new DriverContext(BigArrays.NON_RECYCLING_INSTANCE, blockFactory, null);

    /** Probability that a row reuses the previous row's domain. */
    @Param({ "0.0", "0.5", "0.8" })
    public double locality;

    private ExpressionEvaluator evaluator;
    private final List<Page> pages = new ArrayList<>();

    @Setup
    public void setup() {
        Random random = new Random(42);
        String[] domains = new String[DISTINCT_DOMAINS];
        for (int i = 0; i < DISTINCT_DOMAINS; i++) {
            domains[i] = "example" + i + ".com";
        }
        String prevDomain = domains[0];
        String prevReferer = "";
        for (int p = 0; p < PAGES; p++) {
            try (BytesRefVector.Builder builder = blockFactory.newBytesRefVectorBuilder(BLOCK_LENGTH)) {
                for (int i = 0; i < BLOCK_LENGTH; i++) {
                    String referer;
                    if (random.nextDouble() < locality * 0.3 && prevReferer.isEmpty() == false) {
                        referer = prevReferer;
                    } else {
                        String domain = random.nextDouble() < locality
                            ? prevDomain
                            : domains[(int) (DISTINCT_DOMAINS * Math.pow(random.nextDouble(), 3))];
                        prevDomain = domain;
                        boolean www = random.nextInt(3) == 0;
                        String scheme = random.nextInt(10) == 0 ? "http://" : "https://";
                        referer = random.nextInt(20) == 0
                            ? scheme + (www ? "www." : "") + domain
                            : scheme + (www ? "www." : "") + domain + "/path/" + random.nextInt(1000) + "?q=" + random.nextInt(100);
                    }
                    prevReferer = referer;
                    builder.appendBytesRef(new BytesRef(referer));
                }
                pages.add(new Page(builder.build().asBlock()));
            }
        }
        FieldAttribute field = new FieldAttribute(
            Source.EMPTY,
            "referer",
            new EsField("referer", DataType.KEYWORD, Map.of(), true, EsField.TimeSeriesFieldType.NONE)
        );
        Layout.Builder lb = new Layout.Builder();
        lb.append(Arrays.asList(field));
        evaluator = EvalMapper.toEvaluator(
            FoldContext.small(),
            new Replace(
                Source.EMPTY,
                field,
                new Literal(Source.EMPTY, new BytesRef("^https?://(?:www\\.)?([^/]+)/.*$"), DataType.KEYWORD),
                new Literal(Source.EMPTY, new BytesRef("$1"), DataType.KEYWORD)
            ),
            lb.build()
        ).get(driverContext);
    }

    @TearDown
    public void tearDown() {
        evaluator.close();
        pages.forEach(Page::releaseBlocks);
    }

    @Benchmark
    @OperationsPerInvocation(PAGES * BLOCK_LENGTH)
    public void evalAndAggregate(Blackhole bh) {
        var op = new HashAggregationOperator.Builder().mode(AggregatorMode.SINGLE)
            .aggregators(
                List.of(
                    CountAggregatorFunction.supplier().groupingAggregatorFactory(AggregatorMode.SINGLE, List.of(0)),
                    new MinBytesRefAggregatorFunctionSupplier().groupingAggregatorFactory(AggregatorMode.SINGLE, List.of(0))
                )
            )
            .groups(List.of(new BlockHash.GroupSpec(1, ElementType.BYTES_REF)))
            .build()
            .get(driverContext);
        try {
            for (Page page : pages) {
                Block k = evaluator.eval(page);
                Page in = page.appendBlock(k);
                page.getBlock(0).incRef();
                op.addInput(in);
            }
            op.finish();
            Page out;
            while ((out = op.getOutput()) != null) {
                bh.consume(out.getPositionCount());
                out.releaseBlocks();
            }
        } finally {
            op.close();
        }
    }
}
