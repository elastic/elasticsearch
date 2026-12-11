/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.benchmark.index.codec.columnar;

import org.elasticsearch.test.ESTestCase;

import java.io.IOException;

import static org.hamcrest.Matchers.greaterThan;

public class ColumnarPlainSkipBenchmarkTests extends ESTestCase {

    public void testUsageQueriesAnswerAlikeWithAndWithoutBounds() throws IOException {
        for (PlainSkipChunks chunks : PlainSkipChunks.values()) {
            for (String query : new String[] { "TERMS_64", "RANGE", "PREFIX" }) {
                final ColumnarPlainSkipUsageBenchmark with = usage(true, chunks, 50, query);
                final ColumnarPlainSkipUsageBenchmark without = usage(false, chunks, 50, query);
                try {
                    final String label = chunks + " " + query;
                    assertThat(label, with.column.skipIndexBytes(), greaterThan(without.column.skipIndexBytes()));
                    assertThat(label, with.count(), greaterThan(0L));
                    assertEquals(label, without.count(), with.count());
                    assertEquals(label, without.firstMatch(), with.firstMatch());
                    if (query.equals("TERMS_64") == false) {
                        assertEquals(
                            label,
                            ColumnarPlainSkipUsageBenchmark.GROUPS / 2 * ColumnarPlainSkipUsageBenchmark.GROUP_DOCS,
                            with.count()
                        );
                    }
                } finally {
                    with.tearDown();
                    without.tearDown();
                }
            }
        }
    }

    public void testEveryWriteArmWrites() throws IOException {
        for (ColumnarPlainSkipWriteBenchmark.Arm arm : ColumnarPlainSkipWriteBenchmark.Arm.values()) {
            for (ColumnarPlainSkipWriteBenchmark.Values values : ColumnarPlainSkipWriteBenchmark.Values.values()) {
                final ColumnarPlainSkipWriteBenchmark benchmark = new ColumnarPlainSkipWriteBenchmark();
                benchmark.arm = arm;
                benchmark.values = values;
                benchmark.chunks = randomFrom(PlainSkipChunks.values());
                benchmark.numDocs = 50_000;
                benchmark.setup();
                assertThat(arm + " " + values, benchmark.write(), greaterThan(0L));
            }
        }
    }

    private static ColumnarPlainSkipUsageBenchmark usage(boolean bounds, PlainSkipChunks chunks, int keptPercent, String query)
        throws IOException {
        final ColumnarPlainSkipUsageBenchmark benchmark = new ColumnarPlainSkipUsageBenchmark();
        benchmark.bounds = bounds;
        benchmark.chunks = chunks;
        benchmark.keptPercent = keptPercent;
        benchmark.query = query;
        benchmark.setup();
        return benchmark;
    }
}
