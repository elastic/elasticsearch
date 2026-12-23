/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.benchmark.esql;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesIndexResponse;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesResponse;
import org.elasticsearch.action.fieldcaps.IndexFieldCapabilities;
import org.elasticsearch.action.fieldcaps.IndexFieldCapabilitiesBuilder;
import org.elasticsearch.benchmark.internal.BenchmarkLogging;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.xpack.esql.index.IndexResolution;
import org.elasticsearch.xpack.esql.session.IndexResolver;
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
import org.openjdk.jmh.annotations.Warmup;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Merges the field caps of the indices a query reads into its columns, as the coordinator does for every query. A query with
 * {@code NESTED_EXPAND} or {@code NESTED_ANY} also asks for the fields of nested objects, which go to the children of their
 * collection. Run with {@code -prof gc} to compare the allocation of the two.
 */
@Fork(1)
@Warmup(iterations = 3, time = 2, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 5, time = 2, timeUnit = TimeUnit.SECONDS)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@State(Scope.Benchmark)
public class IndexResolverBenchmark {
    static {
        BenchmarkLogging.configure();
    }

    /**
     * <ul>
     *     <li>{@code wide}: one index of 10,000 ordinary fields and a collection of five fields.</li>
     *     <li>{@code shared}: 1,000 indices with one mapping of 100 ordinary fields and a collection of five fields.</li>
     *     <li>{@code distinct}: 1,000 indices, each with its own mapping of 100 ordinary fields and a collection of five fields.</li>
     * </ul>
     */
    @Param({ "wide", "shared", "distinct" })
    public String mappings;

    /** Whether the query asks for the fields of nested objects. Without it, field caps leaves them out. */
    @Param({ "false", "true" })
    public boolean nestedScope;

    private IndexResolver.FieldsInfo fieldsInfo;

    @Setup
    public void setup() {
        int indices = mappings.equals("wide") ? 1 : 1_000;
        int ordinary = mappings.equals("wide") ? 10_000 : 100;
        List<FieldCapabilitiesIndexResponse> responses = new ArrayList<>(indices);
        for (int i = 0; i < indices; i++) {
            String hash = mappings.equals("distinct") ? "mapping" + i : "mapping";
            Map<String, IndexFieldCapabilities> fields = fields(ordinary, nestedScope);
            responses.add(new FieldCapabilitiesIndexResponse("index" + i, hash, fields, true, IndexMode.STANDARD, 1, 0, 1L, 1L, null));
        }
        FieldCapabilitiesResponse caps = FieldCapabilitiesResponse.builder().withIndexResponses(responses).build();
        fieldsInfo = new IndexResolver.FieldsInfo(
            caps,
            TransportVersion.current(),
            false,
            false,
            false,
            false,
            false,
            false,
            true,
            null,
            nestedScope
        );
    }

    private static Map<String, IndexFieldCapabilities> fields(int ordinary, boolean nestedScope) {
        Map<String, IndexFieldCapabilities> fields = new HashMap<>();
        for (int f = 0; f < ordinary; f++) {
            add(fields, "field" + f, f % 2 == 0 ? "keyword" : "long");
        }
        add(fields, "items", "nested");
        if (nestedScope) {
            for (int c = 0; c < 5; c++) {
                add(fields, "items.child" + c, "keyword");
            }
        }
        return fields;
    }

    private static void add(Map<String, IndexFieldCapabilities> fields, String name, String type) {
        fields.put(name, new IndexFieldCapabilitiesBuilder(name, type).build());
    }

    @Benchmark
    public IndexResolution mergedMappings() {
        return IndexResolver.mergedMappings("*", false, fieldsInfo, false, IndexResolver.DO_NOT_GROUP);
    }
}
