/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.planner;

import org.elasticsearch.compute.operator.SourceOperator;
import org.elasticsearch.test.ESTestCase;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

/**
 * Tests the page size of a source that feeds a fetch of many fields.
 */
public class LocalExecutionPlannerPageSizeTests extends ESTestCase {
    /**
     * The adaptive size for a few narrow fields is large already, so the wide fetch rule leaves it alone.
     */
    public void testFewFieldsKeepAdaptiveSize() {
        int estimatedRowSize = 100;
        int pageSize = SourceOperator.TARGET_PAGE_SIZE / estimatedRowSize;
        assertThat(LocalExecutionPlanner.wideFetchPageSize(pageSize, 5, estimatedRowSize), equalTo(pageSize));
    }

    /**
     * The shape that motivated the rule: hundreds of fields make the adaptive size fall to its minimum of 32 rows.
     * The size becomes one row for each field.
     */
    public void testHundredsOfFieldsGetOneRowForEachField() {
        int fields = 385;
        int estimatedRowSize = 53_576;
        int pageSize = Math.max(SourceOperator.MIN_TARGET_PAGE_SIZE, SourceOperator.TARGET_PAGE_SIZE / estimatedRowSize);
        assertThat(pageSize, equalTo(SourceOperator.MIN_TARGET_PAGE_SIZE));
        assertThat(LocalExecutionPlanner.wideFetchPageSize(pageSize, fields, estimatedRowSize), equalTo(fields));
    }

    public void testRowCap() {
        int estimatedRowSize = 100;
        assertThat(
            LocalExecutionPlanner.wideFetchPageSize(SourceOperator.MIN_TARGET_PAGE_SIZE, 5_000, estimatedRowSize),
            equalTo(LocalExecutionPlanner.MAX_WIDE_FETCH_PAGE_ROWS)
        );
    }

    /**
     * A few huge estimated rows must not grow the page, whatever the number of fields.
     */
    public void testByteCap() {
        int estimatedRowSize = 8 * 1024 * 1024;
        int rows = LocalExecutionPlanner.MAX_WIDE_FETCH_PAGE_BYTES / estimatedRowSize;
        assertThat(
            LocalExecutionPlanner.wideFetchPageSize(SourceOperator.MIN_TARGET_PAGE_SIZE, 385, estimatedRowSize),
            equalTo(Math.max(SourceOperator.MIN_TARGET_PAGE_SIZE, rows))
        );
        int mediumRowSize = 200_000;
        assertThat(
            LocalExecutionPlanner.wideFetchPageSize(SourceOperator.MIN_TARGET_PAGE_SIZE, 385, mediumRowSize),
            equalTo(LocalExecutionPlanner.MAX_WIDE_FETCH_PAGE_BYTES / mediumRowSize)
        );
    }

    public void testNeverLowersPageSize() {
        int pageSize = between(SourceOperator.MIN_TARGET_PAGE_SIZE, 100_000);
        int size = LocalExecutionPlanner.wideFetchPageSize(pageSize, between(0, 5_000), between(1, 1_000_000));
        assertThat(size, greaterThanOrEqualTo(pageSize));
        assertThat(size, lessThanOrEqualTo(Math.max(pageSize, LocalExecutionPlanner.MAX_WIDE_FETCH_PAGE_ROWS)));
    }

    public void testNoFields() {
        assertThat(
            LocalExecutionPlanner.wideFetchPageSize(SourceOperator.MIN_TARGET_PAGE_SIZE, 0, 8),
            equalTo(SourceOperator.MIN_TARGET_PAGE_SIZE)
        );
    }
}
