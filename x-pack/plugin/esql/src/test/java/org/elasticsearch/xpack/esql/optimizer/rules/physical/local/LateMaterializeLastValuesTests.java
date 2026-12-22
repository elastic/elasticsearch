/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.physical.local;

import org.elasticsearch.compute.aggregation.AggregatorMode;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Last;
import org.elasticsearch.xpack.esql.expression.function.aggregate.LastDocId;
import org.elasticsearch.xpack.esql.optimizer.AbstractLocalPhysicalPlanOptimizerTests;
import org.elasticsearch.xpack.esql.plan.physical.AggregateExec;
import org.elasticsearch.xpack.esql.plan.physical.FieldExtractExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.session.Configuration;

import java.util.ArrayList;
import java.util.List;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.hasSize;

/**
 * Checks where {@link LateMaterializeLastValues} reads {@code LAST}'s fields after the data node aggregation, and
 * where it leaves the plan alone. The CSV tests check the results.
 */
public class LateMaterializeLastValuesTests extends AbstractLocalPhysicalPlanOptimizerTests {

    public LateMaterializeLastValuesTests(String name, Configuration config) {
        super(name, config);
    }

    public void testFieldsReadAfterTheAggregation() {
        PhysicalPlan plan = plannerOptimizer.plan("""
            FROM test
            | STATS a = LAST(first_name, hire_date), b = LAST(last_name, hire_date), c = COUNT(*) BY languages
            """);

        AggregateExec initial = initialAggregate(plan);
        assertThat("one LAST_DOC_ID serves both LASTs over hire_date", lastDocIds(initial), hasSize(1));
        assertThat(lasts(initial), empty());
        assertThat(extractedBelow(initial), empty());
        assertThat(extractedAbove(plan, initial), contains(List.of("first_name", "last_name")));
    }

    public void testOneDocumentPerSort() {
        PhysicalPlan plan = plannerOptimizer.plan("""
            FROM test
            | EVAL later = hire_date + 1 day
            | STATS a = LAST(first_name, hire_date), b = LAST(last_name, later) BY languages
            """);

        AggregateExec initial = initialAggregate(plan);
        assertThat(lastDocIds(initial), hasSize(2));
        assertThat(extractedAbove(plan, initial), containsInAnyOrder(List.of("first_name"), List.of("last_name")));
    }

    public void testSameFieldAcrossDifferentSorts() {
        PhysicalPlan plan = plannerOptimizer.plan("""
            FROM test
            | EVAL later = hire_date + 1 day
            | STATS a = LAST(first_name, hire_date), b = LAST(first_name, later) BY languages
            """);

        AggregateExec initial = initialAggregate(plan);
        assertThat(lastDocIds(initial), hasSize(2));
        assertThat(lasts(initial), empty());
        assertThat(extractedBelow(initial), empty());
        assertThat(extractedAbove(plan, initial), contains(List.of("first_name"), List.of("first_name")));
    }

    public void testIsNotNullChecksDoNotCountAsReads() {
        PhysicalPlan plan = plannerOptimizer.plan("""
            FROM test
            | EVAL seen = CASE(first_name IS NOT NULL, hire_date, null)
            | STATS a = LAST(first_name, seen) BY languages
            """);

        assertThat(lastDocIds(initialAggregate(plan)), hasSize(1));
    }

    /** A field read per row anyway gains nothing from being read again for the winners. */
    public void testNotAppliedWhenFieldIsReadPerRow() {
        for (String query : List.of("""
            FROM test
            | STATS a = LAST(first_name, hire_date), v = VALUES(first_name) BY languages
            """, """
            FROM test
            | EVAL l = LENGTH(first_name)
            | STATS a = LAST(first_name, hire_date), m = MAX(l) BY languages
            """)) {
            AggregateExec initial = initialAggregate(plannerOptimizer.plan(query));
            assertThat(query, lastDocIds(initial), empty());
            assertThat(query, lasts(initial), hasSize(1));
        }
    }

    public void testNotAppliedOutsideItsShape() {
        for (String query : List.of("""
            FROM test
            | STATS a = LAST(first_name, hire_date)
            """, """
            FROM test
            | STATS a = LAST(salary, hire_date) BY languages
            """, """
            FROM test
            | STATS a = LAST(first_name, hire_date) WHERE emp_no > 10 BY languages
            """)) {
            AggregateExec initial = initialAggregate(plannerOptimizer.plan(query));
            assertThat(query, lastDocIds(initial), empty());
        }
    }

    /**
     * The fields are read from the documents of the index the aggregation reads. A field a {@code LOOKUP JOIN} adds comes
     * from another index, even under the name of a field of the main index, so it can't be read from those documents.
     */
    public void testNotAppliedToFieldsFromALookupJoin() {
        PhysicalPlan plan = plannerOptimizer.plan("""
            FROM test
            | EVAL language_code = languages
            | LOOKUP JOIN languages_lookup ON language_code
            | STATS a = LAST(first_name, hire_date), b = LAST(language_name, hire_date) BY languages
            """);
        AggregateExec initial = initialAggregate(plan);
        assertThat(lastDocIds(initial), hasSize(1));
        assertThat(lasts(initial).stream().map(last -> ((Attribute) last.field()).name()).toList(), contains("language_name"));
        assertThat(extractedAbove(plan, initial), contains(List.of("first_name")));

        String shadowed = """
            FROM test
            | LOOKUP JOIN test_lookup ON emp_no
            | STATS a = LAST(last_name, hire_date) BY languages
            """;
        initial = initialAggregate(plannerOptimizer.plan(shadowed));
        assertThat(shadowed, lastDocIds(initial), empty());
        assertThat(shadowed, lasts(initial), hasSize(1));
    }

    private static AggregateExec initialAggregate(PhysicalPlan plan) {
        List<AggregateExec> initial = new ArrayList<>();
        plan.forEachDown(AggregateExec.class, agg -> {
            if (agg.getMode() == AggregatorMode.INITIAL) {
                initial.add(agg);
            }
        });
        assertThat(initial, hasSize(1));
        return initial.getFirst();
    }

    private static List<LastDocId> lastDocIds(AggregateExec aggregate) {
        return aggregate.aggregates().stream().map(Alias::unwrap).filter(LastDocId.class::isInstance).map(LastDocId.class::cast).toList();
    }

    private static List<Last> lasts(AggregateExec aggregate) {
        return aggregate.aggregates().stream().map(Alias::unwrap).filter(Last.class::isInstance).map(Last.class::cast).toList();
    }

    private static List<String> extractedBelow(AggregateExec aggregate) {
        List<String> names = new ArrayList<>();
        aggregate.child().forEachDown(FieldExtractExec.class, extract -> {
            for (Attribute attr : extract.attributesToExtract()) {
                if (attr.name().equals("first_name") || attr.name().equals("last_name")) {
                    names.add(attr.name());
                }
            }
        });
        return names;
    }

    /** The fields each extraction above {@code aggregate} reads, one list per extraction. */
    private static List<List<String>> extractedAbove(PhysicalPlan plan, AggregateExec aggregate) {
        List<List<String>> extracted = new ArrayList<>();
        plan.forEachDown(FieldExtractExec.class, extract -> {
            if (extract.anyMatch(node -> node == aggregate)) {
                extracted.add(extract.attributesToExtract().stream().map(Attribute::name).toList());
            }
        });
        return extracted;
    }
}
