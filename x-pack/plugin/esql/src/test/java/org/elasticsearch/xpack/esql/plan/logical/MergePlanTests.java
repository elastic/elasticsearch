/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.plan.logical;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedAttribute;
import org.elasticsearch.xpack.esql.core.type.DataType;

import java.util.List;

import static org.elasticsearch.xpack.esql.core.tree.Source.EMPTY;

/** When a {@link MergePlan} counts as resolved, which decides whether the analyzer re-derives its output from its branches. */
public class MergePlanTests extends ESTestCase {

    public void testResolvedWhenOutputCoversEveryBranchColumn() {
        List<LogicalPlan> branches = List.of(row("x", 1), row("x", 2));
        UnionAll union = new UnionAll(EMPTY, branches, branches.getFirst().output());
        assertTrue(union.expressionsResolved());
    }

    /**
     * A merge built while its branches were unresolved can carry an unresolved column, e.g. a PromQL {@code or} over a
     * metric whose type the analyzer resolves later. It must not count as a column, so that the analyzer re-derives the output
     * once the branches resolve rather than leave the unresolved column in place.
     */
    public void testUnresolvedOutputColumnLeavesMergeUnresolved() {
        List<LogicalPlan> branches = List.of(row("x", 1), row("x", 2));
        UnionAll union = new UnionAll(EMPTY, branches, List.of(new UnresolvedAttribute(EMPTY, "x")));
        assertFalse(union.expressionsResolved());
    }

    private static Row row(String name, int value) {
        return new Row(EMPTY, List.of(new Alias(EMPTY, name, new Literal(EMPTY, value, DataType.INTEGER))));
    }
}
