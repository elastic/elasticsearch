/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.planner;

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.lucene.EmptyIndexedByShardId;
import org.elasticsearch.compute.operator.SourceOperator;
import org.elasticsearch.compute.test.TestBlockFactory;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.util.Holder;
import org.elasticsearch.xpack.esql.plan.physical.EsQueryExec;
import org.elasticsearch.xpack.esql.plan.physical.FieldExtractExec;
import org.elasticsearch.xpack.esql.plan.physical.LimitExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.aMapWithSize;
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

    private static EsQueryExec source(String index, int estimatedRowSize) {
        return new EsQueryExec(
            Source.EMPTY,
            index,
            IndexMode.STANDARD,
            List.of(),
            null,
            null,
            estimatedRowSize,
            List.of(new EsQueryExec.QueryBuilderAndTags(null, List.of()))
        );
    }

    private static FieldExtractExec extract(PhysicalPlan child, int fields) {
        List<Attribute> attributes = new ArrayList<>();
        for (int i = 0; i < fields; i++) {
            attributes.add(new ReferenceAttribute(Source.EMPTY, "f" + i, DataType.KEYWORD));
        }
        return new FieldExtractExec(Source.EMPTY, child, attributes, MappedFieldType.FieldExtractPreference.NONE);
    }

    private static LocalExecutionPlanner.LocalExecutionPlannerContext context(QueryPragmas pragmas, Map<EsQueryExec, Integer> counts) {
        return new LocalExecutionPlanner.LocalExecutionPlannerContext(
            "test",
            new ArrayList<>(),
            new Holder<>(LocalExecutionPlanner.DriverParallelism.SINGLE),
            pragmas,
            BigArrays.NON_RECYCLING_INSTANCE,
            TestBlockFactory.getNonBreakingInstance(),
            FoldContext.small(),
            PlannerSettings.DEFAULTS,
            false,
            Settings.EMPTY,
            EmptyIndexedByShardId.instance(),
            null,
            new Holder<>(),
            new Holder<>(),
            false,
            null,
            false,
            counts
        );
    }

    public void testFetchedFieldCountsOfOneSource() {
        EsQueryExec source = source("a", 100);
        PhysicalPlan plan = extract(extract(source, 10), 400);
        assertThat(LocalExecutionPlanner.fetchedFieldCounts(plan), equalTo(Map.of(source, 400)));
    }

    public void testSourceWithoutExtractHasNoCount() {
        EsQueryExec source = source("a", 100);
        assertThat(LocalExecutionPlanner.fetchedFieldCounts(new LimitExec(Source.EMPTY, source, null, null)), aMapWithSize(0));
    }

    /**
     * A source that no extract reads from keeps the old page size, whatever the other sources in the plan fetch.
     */
    public void testCountsAreNotSharedBetweenSources() {
        EsQueryExec wide = source("wide", 100);
        EsQueryExec other = source("other", 200);
        PhysicalPlan plan = extract(wide, 385);
        Map<EsQueryExec, Integer> counts = LocalExecutionPlanner.fetchedFieldCounts(plan);
        assertThat(counts, equalTo(Map.of(wide, 385)));
        var context = context(QueryPragmas.EMPTY, counts);
        int estimated = 53_576;
        assertThat(context.pageSize(wide, estimated), equalTo(385));
        assertThat(context.pageSize(other, estimated), equalTo(SourceOperator.MIN_TARGET_PAGE_SIZE));
    }

    public void testPagePragmaWins() {
        EsQueryExec source = source("a", 100);
        var pragmas = new QueryPragmas(Settings.builder().put(QueryPragmas.PAGE_SIZE.getKey(), 7).build());
        var context = context(pragmas, Map.of(source, 385));
        assertThat(context.pageSize(source, 53_576), equalTo(7));
    }

    /**
     * Only sources get the larger page. Other operators that ask for a page size keep the row estimate rule.
     */
    public void testOtherNodesKeepAdaptiveSize() {
        EsQueryExec source = source("a", 100);
        var context = context(QueryPragmas.EMPTY, Map.of(source, 385));
        PhysicalPlan limit = new LimitExec(Source.EMPTY, source, null, null);
        assertThat(context.pageSize(limit, 53_576), equalTo(SourceOperator.MIN_TARGET_PAGE_SIZE));
    }
}
