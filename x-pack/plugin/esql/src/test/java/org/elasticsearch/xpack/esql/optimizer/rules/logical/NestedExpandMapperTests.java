/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.logical;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.VersionMode;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.core.type.NestedContainerField;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.optimizer.AbstractLogicalPlanOptimizerTests;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;
import org.elasticsearch.xpack.esql.plan.physical.NestedExpandExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.planner.mapper.Mapper;
import org.elasticsearch.xpack.esql.session.Versioned;
import org.junit.Before;

import java.util.ArrayList;
import java.util.List;

import static org.elasticsearch.xpack.esql.analysis.AnalyzerNestedExpandTests.nestedAnalyzer;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;

/**
 * {@code NESTED_EXPAND} and {@code NESTED_ANY} that read the child documents through the row's {@code _doc} have to stay inside
 * the data-node fragment, so the mapper refuses them after a command that runs on the coordinator. One that reads a container
 * column does not need the documents, so the mapper accepts it anywhere.
 */
public class NestedExpandMapperTests extends AbstractLogicalPlanOptimizerTests {
    public NestedExpandMapperTests(VersionMode versionMode) {
        super(versionMode);
    }

    @Before
    public void requireCapability() {
        assumeTrue("NESTED_EXPAND is snapshot-only", EsqlCapabilities.Cap.NESTED_EXPAND.isEnabled());
    }

    public void testAnExpansionThatReadsAContainerMapsAfterTheCut() {
        PhysicalPlan physical = map(optimized("FROM ne | SORT id | LIMIT 5 | NESTED_EXPAND items | KEEP id, items.sku"));
        List<NestedExpandExec> expands = new ArrayList<>();
        physical.forEachDown(NestedExpandExec.class, expands::add);
        assertThat(expands, hasSize(1));
        assertThat(expands.getFirst().container(), is(notNullValue()));
    }

    public void testAnExpansionThatReadsDocsIsRefusedAfterTheCut() {
        LogicalPlan plan = optimized("FROM ne | SORT id | LIMIT 5 | NESTED_EXPAND items | KEEP id, items.sku").transformDown(
            NestedExpand.class,
            expand -> new NestedExpand(expand.source(), expand.child(), null, expand.path(), expand.expanded(), expand.paths())
        );
        VerificationException e = expectThrows(VerificationException.class, () -> map(plan));
        assertThat(e.getMessage(), containsString("NESTED_EXPAND must run on the data nodes, so it cannot follow ["));
    }

    public void testAPredicateThatReadsAContainerMapsAfterTheCut() {
        PhysicalPlan physical = map(optimized("FROM ne | SORT id | LIMIT 5 | WHERE NESTED_ANY(items.qty > 1) | KEEP id"));
        List<NestedPredicate> predicates = new ArrayList<>();
        physical.forEachDown(p -> p.forEachExpression(NestedPredicate.class, predicates::add));
        assertThat(predicates, hasSize(1));
        assertThat(predicates.getFirst().container(), is(notNullValue()));
    }

    public void testAPredicateThatReadsDocsIsRefusedAfterTheCut() {
        LogicalPlan plan = optimized("FROM ne | SORT id | LIMIT 5 | EVAL hit = NESTED_ANY(items.qty > 1) | KEEP id, hit").transformDown(
            Eval.class,
            eval -> (Eval) eval.transformExpressionsOnly(
                NestedPredicate.class,
                predicate -> new NestedPredicate(
                    predicate.source(),
                    predicate.path(),
                    predicate.body(),
                    predicate.inputs(),
                    predicate.relativePaths(),
                    null,
                    null,
                    predicate.configuration()
                )
            )
        );
        VerificationException e = expectThrows(VerificationException.class, () -> map(plan));
        assertThat(e.getMessage(), containsString("NESTED_ANY must run on the data nodes, so it cannot follow ["));
    }

    private LogicalPlan optimized(String query) {
        TransportVersion version = minimumVersion.supports(NestedContainerField.VERSION) ? minimumVersion : NestedContainerField.VERSION;
        return optimize(nestedAnalyzer(version).query(query));
    }

    private static PhysicalPlan map(LogicalPlan plan) {
        return new Mapper().map(new Versioned<>(plan, TransportVersion.current()));
    }
}
