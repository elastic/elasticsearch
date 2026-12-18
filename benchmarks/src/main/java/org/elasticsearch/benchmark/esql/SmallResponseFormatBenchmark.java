/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.benchmark.esql;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.benchmark.esql.ResponseFormatBenchmark.ResponseStats;
import org.elasticsearch.common.recycler.Recycler;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.xpack.esql.action.ColumnInfoImpl;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Cost of a whole response that has a single page of few rows, like the result of most queries: what is measured is the
 * fixed cost of starting a response, such as building formatters and writing the schema, instead of the cost per value that
 * {@link ResponseFormatBenchmark} measures.
 * <p>
 * Results are per response. Run with {@code -prof gc} to compare the bytes allocated per response. Uses the schemas, formats
 * and pooled output pages of {@link ResponseFormatBenchmark}, see there for their description.
 */
@Fork(1)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@State(Scope.Thread)
public class SmallResponseFormatBenchmark {

    @Param({ "json", "csv", "arrow" })
    public String format;

    @Param({ "numeric", "mixed", "wide", "veryWide" })
    public String schema;

    /** Rows in the only page. */
    @Param({ "1", "100" })
    public int rows;

    private List<ColumnInfoImpl> columns;
    private List<Page> pages;
    private Recycler<BytesRef> outputRecycler;
    private final ResponseStats stats = new ResponseStats();

    @Setup
    public void setup() {
        columns = ResponseFormatBenchmark.columns(schema).stream().map(ResponseFormatBenchmark.Col::info).toList();
        pages = ResponseFormatBenchmark.pages(schema, rows, rows);
        outputRecycler = ResponseFormatBenchmark.recycler("pooled");
    }

    @TearDown
    public void tearDown() {
        pages.forEach(Page::releaseBlocks);
    }

    @Benchmark
    public void respond(Blackhole bh) throws IOException {
        stats.startResponse();
        ResponseFormatBenchmark.serialize(format, columns, pages, outputRecycler, stats);
        bh.consume(stats.totalBytes());
    }
}
