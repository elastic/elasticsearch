/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.benchmark.esql;

import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;

import java.util.concurrent.TimeUnit;

@OutputTimeUnit(TimeUnit.MILLISECONDS)
public class WideUnionAllAnalysisBenchmark extends ViewResolutionBenchmarkBase {

    @Param({ "1000", "10000", "50000" })
    public int fieldCount;

    @Param({ "wide_views", "wide_views_conflict", "wide_subqueries", "wide_subqueries_conflict" })
    public String scenario;

    @Override
    protected String getScenario() {
        return scenario;
    }

    @Override
    protected String getQueryFilter() {
        return "false";
    }

    @Override
    protected int getFieldCount() {
        return fieldCount;
    }
}
