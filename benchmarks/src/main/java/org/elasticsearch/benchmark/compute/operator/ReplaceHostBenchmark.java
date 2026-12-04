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
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.operator.DriverContext;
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

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.TimeUnit;

/**
 * Isolates the {@code EVAL k = REPLACE(referer, "^https?://(?:www\\.)?([^/]+)/.*$", "$1")} step of ClickBench Q28 (the
 * ES|QL translation) from the rest of the query, over URL-shaped input rows.
 * <p>
 * Rows come from the file named by the {@code referers} system property (one value per line, e.g. the non-empty
 * {@code Referer} values of the rally clickbench {@code hits-1k.json}) or, if unset, from a small synthetic generator.
 * Pages are laid out either {@code ORDERED} (corpus order, repeated: close-by duplicates, as in a table sorted by
 * counter/date) or {@code SHUFFLED}. {@code IDIOM} exercises {@code ReplaceCaptureUntilDelimiter}; {@code ENGINE} is the
 * same query shape through the general regex engine, for comparison.
 */
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 7, time = 1)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@State(Scope.Thread)
@Fork(1)
public class ReplaceHostBenchmark {
    static {
        BenchmarkLogging.configure();
    }

    private static final int BLOCK_LENGTH = 8 * 1024;
    private static final int PAGES_PER_INVOCATION = 64;

    private static final BlockFactory blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE)
        .breaker(new NoopCircuitBreaker("none"))
        .build();
    private static final DriverContext driverContext = new DriverContext(BigArrays.NON_RECYCLING_INSTANCE, blockFactory, null);

    public enum Regex {
        /** Matches the {@code ReplaceCaptureUntilDelimiter} byte-scan idiom. */
        IDIOM("^https?://(?:www\\.)?([^/]+)/.*$"),
        /**
         * Exactly the same semantics (including a root URL such as {@code https://host/}, whose tail is empty), but the
         * non-capturing group around {@code .*} defeats idiom detection: measures the real regex engine.
         */
        ENGINE("^https?://(?:www\\.)?([^/]+)/(?:.*)$");

        final String regex;

        Regex(String regex) {
            this.regex = regex;
        }
    }

    public enum Order {
        ORDERED,
        SHUFFLED
    }

    @Param
    public Regex regex;

    @Param({ "ORDERED", "SHUFFLED" })
    public Order order;

    private ExpressionEvaluator evaluator;
    private Page[] pages;
    /** Rotates across invocations so every page is visited equally often even if the page count doesn't divide 64. */
    private int nextPage;
    private long totalBytes;

    @Setup
    public void setup() throws IOException {
        List<byte[]> corpus = loadCorpus();
        // Enough pages to cover the whole corpus (the last page wraps around to fill it), so that a large corpus is
        // sampled in full rather than truncated to its first page.
        int pageCount = Math.max(1, (corpus.size() + BLOCK_LENGTH - 1) / BLOCK_LENGTH);
        int totalRows = pageCount * BLOCK_LENGTH;
        List<byte[]> rows = new ArrayList<>(totalRows);
        for (int i = 0; i < totalRows; i++) {
            rows.add(corpus.get(i % corpus.size()));
        }
        if (order == Order.SHUFFLED) {
            Collections.shuffle(rows, new Random(42));
        }
        pages = new Page[pageCount];
        for (int p = 0; p < pageCount; p++) {
            try (BytesRefVector.Builder builder = blockFactory.newBytesRefVectorBuilder(BLOCK_LENGTH)) {
                for (byte[] r : rows.subList(p * BLOCK_LENGTH, (p + 1) * BLOCK_LENGTH)) {
                    builder.appendBytesRef(new BytesRef(r));
                    totalBytes += r.length;
                }
                pages[p] = new Page(builder.build().asBlock());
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
                new Literal(Source.EMPTY, new BytesRef(regex.regex), DataType.KEYWORD),
                new Literal(Source.EMPTY, new BytesRef("$1"), DataType.KEYWORD)
            ),
            lb.build()
        ).get(driverContext);
        System.err.printf(
            "pages=%d rows=%d avgLen=%.1f evaluator=%s%n",
            pageCount,
            totalRows,
            (double) totalBytes / totalRows,
            evaluator.toString()
        );
    }

    @TearDown
    public void tearDown() {
        evaluator.close();
        for (Page page : pages) {
            page.releaseBlocks();
        }
    }

    @Benchmark
    @OperationsPerInvocation(PAGES_PER_INVOCATION * BLOCK_LENGTH)
    public void eval(Blackhole bh) {
        for (int i = 0; i < PAGES_PER_INVOCATION; i++) {
            try (Block b = evaluator.eval(pages[nextPage++ % pages.length])) {
                bh.consume(b);
            }
        }
    }

    private static List<byte[]> loadCorpus() throws IOException {
        String path = System.getProperty("referers");
        List<byte[]> out = new ArrayList<>();
        if (path != null) {
            for (String line : Files.readAllLines(Path.of(path), StandardCharsets.UTF_8)) {
                if (line.isEmpty() == false) {
                    out.add(line.getBytes(StandardCharsets.UTF_8));
                }
            }
            return out;
        }
        Random r = new Random(1);
        String[] hosts = { "yandex.ru", "www.google.ru", "vk.com", "www.avito.ru", "tambov.irr.ru", "mail.ru" };
        for (int i = 0; i < 500; i++) {
            String host = hosts[r.nextInt(hosts.length)];
            String scheme = r.nextInt(4) == 0 ? "https" : "http";
            String tail = r.nextInt(30) == 0 ? "" : "/path/" + r.nextInt(100) + "?q=" + Long.toHexString(r.nextLong());
            out.add((scheme + "://" + host + tail).getBytes(StandardCharsets.UTF_8));
        }
        return out;
    }
}
