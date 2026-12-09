/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.benchmark.index.codec.columnar;

import org.openjdk.jmh.annotations.Param;

import java.io.IOException;

/**
 * A {@code terms} query over a {@code PLAIN} column, with no plain skip index ({@code COLUMNAR_PLAIN}), with
 * separators ({@code COLUMNAR_PLAIN_BOUNDED}) and with the bounds of chunks ({@code COLUMNAR_PLAIN_ADAPTIVE}), over the
 * data shapes {@link ColumnarPlainStringRangeSlicingBenchmark} ranges over. Values in ascending term order are bisected
 * by rank, and with the skip index each term is confined to the chunks it can fall in. The other shapes are compared
 * value by value, except that with the bounds of chunks a chunk is read only when a term can fall in it.
 *
 * <p>Run with:
 * <pre>
 * ./gradlew :benchmarks:run --args="ColumnarPlainStringTermsSlicingBenchmark -p numDocs=1000000 \
 *     -rf json -rff columnar-plain-terms.json"
 * </pre>
 */
public class ColumnarPlainStringTermsSlicingBenchmark extends AbstractStringTermsSlicingBenchmark {

    @Param({ "COLUMNAR_PLAIN", "COLUMNAR_PLAIN_BOUNDED", "COLUMNAR_PLAIN_ADAPTIVE" })
    private StringFormat format;

    @Param(
        {
            "SORTED_POD_NAME",
            "SORTED_HOSTNAME",
            "DESCENDING_POD_NAME",
            "CLUSTERED_POD_NAME",
            "OUTLIERS_POD_NAME",
            "UUID_V7",
            "SHUFFLED_POD_NAME",
            "TRACE_ID" }
    )
    private StringData data;

    /**
     * Resolution costs one bisection per term against the dictionary's single sweep, so the two cross over
     * somewhere near {@code dictionarySize / log2(dictionarySize)}. The top of this range is there to reach
     * that point rather than because a query of this size is common.
     */
    @Param({ "1", "8", "64", "512", "4096" })
    private int queryTerms;

    @Param({ "PRESENT", "ABSENT" })
    private Probe probe;

    @Override
    StringData data() {
        return data;
    }

    @Override
    StringFormat format() {
        return format;
    }

    @Override
    int queryTerms() {
        return queryTerms;
    }

    @Override
    Probe probe() {
        return probe;
    }

    @Override
    void validateLayout(StringFormat.Column column) throws IOException {
        format.requirePlainLayout(column, numDocs, data.ordered());
    }
}
