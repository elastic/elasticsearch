/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer;

import org.elasticsearch.index.IndexMode;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.common.Failures;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.datasources.spi.NestedFilter;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.DatasetNestedPredicate;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.DatasetNestedPredicates;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.plan.physical.EsQueryExec;
import org.elasticsearch.xpack.esql.plan.physical.EvalExec;
import org.elasticsearch.xpack.esql.plan.physical.ExternalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.FilterExec;
import org.elasticsearch.xpack.esql.plan.physical.HashJoinExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.ProjectExec;

import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.not;

/**
 * A dataset runs a {@code NESTED_ANY} only in its scan, so one left in a node above the scan fails the plan.
 */
public class PhysicalVerifierNestedAnyTests extends ESTestCase {
    private static final Source SRC = Source.EMPTY;
    private final Attribute ttl = new ReferenceAttribute(SRC, "answers.ttl", DataType.LONG);
    private final FieldAttribute salary = new FieldAttribute(
        SRC,
        "salary",
        new EsField("salary", DataType.INTEGER, Map.of(), false, EsField.TimeSeriesFieldType.NONE)
    );

    public void testFilterAboveTheScanFails() {
        PhysicalPlan plan = new FilterExec(SRC, scan(), predicate());

        assertThat(verify(plan).toString(), containsString("NESTED_ANY over [answers] cannot be pushed to the [parquet] source"));
    }

    public void testEvalAboveTheScanFails() {
        PhysicalPlan plan = new EvalExec(SRC, scan(), List.of(new Alias(SRC, "any", predicate())));

        assertThat(verify(plan).toString(), containsString("NESTED_ANY over [answers] cannot be pushed to the [parquet] source"));
    }

    public void testFilterSeparatedFromTheScanByAnotherNodeFails() {
        PhysicalPlan plan = new FilterExec(SRC, new ProjectExec(SRC, scan(), List.of(salary)), predicate());

        assertThat(verify(plan).toString(), containsString("NESTED_ANY over [answers] cannot be pushed to the [parquet] source"));
    }

    public void testEachLeftPredicateIsReportedByItsList() {
        PhysicalPlan plan = new FilterExec(
            SRC,
            new EvalExec(SRC, scan(), List.of(new Alias(SRC, "any", predicate("tags")))),
            predicate("answers")
        );

        String failures = verify(plan).toString();

        assertThat(failures, containsString("NESTED_ANY over [answers]"));
        assertThat(failures, containsString("NESTED_ANY over [tags]"));
    }

    public void testPredicateTheScanTookLeavesNothingToFail() {
        DatasetNestedPredicate predicate = predicate();
        PhysicalPlan plan = new ProjectExec(SRC, scan().withNestedFilters(List.of(NestedFilter.of(predicate, false))), List.of(salary));

        Failures failures = verify(plan);

        assertFalse(failures.toString(), failures.hasFailures());
    }

    public void testFilterAboveAJoinFails() {
        PhysicalPlan join = new HashJoinExec(SRC, scan(), scan(), List.of(), List.of(), List.of(), false);

        PhysicalPlan plan = new FilterExec(SRC, join, predicate());

        assertThat(verify(plan).toString(), containsString("NESTED_ANY over [answers] cannot be pushed to the [parquet] source"));
    }

    public void testEvalAboveAJoinFails() {
        PhysicalPlan join = new HashJoinExec(SRC, scan(), scan(), List.of(), List.of(), List.of(), false);

        PhysicalPlan plan = new EvalExec(SRC, join, List.of(new Alias(SRC, "any", predicate())));

        assertThat(verify(plan).toString(), containsString("NESTED_ANY over [answers] cannot be pushed to the [parquet] source"));
    }

    /** An index evaluates its own {@code NESTED_ANY}, in Lucene or from the children it reads. */
    public void testIndexPredicateOverAnIndexIsNotChecked() {
        PhysicalPlan plan = new FilterExec(
            SRC,
            new EsQueryExec(SRC, "idx", IndexMode.STANDARD, List.of(), null, null, null, List.of()),
            indexPredicate()
        );

        assertThat(verify(plan).toString(), not(containsString("cannot be pushed")));
    }

    private ExternalSourceExec scan() {
        return new ExternalSourceExec(SRC, "file:///test.parquet", "parquet", List.of(salary), Map.of(), Map.of(), null, null);
    }

    private NestedPredicate indexPredicate() {
        return new NestedPredicate(
            SRC,
            "answers",
            new Equals(SRC, ttl, new Literal(SRC, 60L, DataType.LONG)),
            List.of(ttl),
            List.of("ttl"),
            null,
            EsqlTestUtils.TEST_CFG
        );
    }

    private DatasetNestedPredicate predicate() {
        return predicate("answers");
    }

    private DatasetNestedPredicate predicate(String path) {
        return DatasetNestedPredicates.of(
            SRC,
            path,
            new Equals(SRC, ttl, new Literal(SRC, 60L, DataType.LONG)),
            List.of(ttl),
            List.of("ttl"),
            EsqlTestUtils.TEST_CFG
        );
    }

    private static Failures verify(PhysicalPlan plan) {
        return PhysicalVerifier.LOCAL_INSTANCE.verify(plan, plan.output());
    }
}
