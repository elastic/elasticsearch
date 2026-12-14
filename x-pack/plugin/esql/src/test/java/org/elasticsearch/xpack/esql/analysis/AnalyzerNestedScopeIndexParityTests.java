/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis;

import org.elasticsearch.index.IndexMode;
import org.elasticsearch.xpack.esql.TestAnalyzer;
import org.elasticsearch.xpack.esql.VersionMode;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.UnsupportedAttribute;
import org.elasticsearch.xpack.esql.core.type.NestedScopeField;
import org.elasticsearch.xpack.esql.index.IndexResolution;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;
import org.junit.Before;

import java.util.ArrayList;
import java.util.List;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.withDefaultLimitWarning;
import static org.elasticsearch.xpack.esql.analysis.AnalyzerNestedExpandTests.field;
import static org.elasticsearch.xpack.esql.analysis.AnalyzerNestedExpandTests.index;
import static org.elasticsearch.xpack.esql.analysis.AnalyzerNestedExpandTests.resolution;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.instanceOf;

/**
 * The analysis of queries that read only indices, where a nested scope meets a union or loses the command that asked for it.
 * Reading a dataset's list column adds rules next to the ones that hide an index's scope, and these cases pin that an index-only
 * query is analyzed exactly as before. They pin the plan as it is, not as it should be: several of these plans are wrong (a
 * scope left on a relation, which cannot be serialized, or a scope column that becomes a column of the union), and a fix of
 * those belongs to the index's nested support and has to update these expectations.
 * <ul>
 *     <li>{@code ne_ms} and {@code ne_ns}: nested {@code items} with {@code ts}, a {@code date} and a {@code date_nanos}.</li>
 *     <li>{@code ne_kw}, {@code ne_int} and {@code ne_bin}: nested {@code items} with {@code x}, a {@code keyword}, an
 *     {@code integer} and a {@code binary}, which ES|QL does not support.</li>
 * </ul>
 * The other indices are those of {@link AnalyzerNestedExpandTests}.
 */
public class AnalyzerNestedScopeIndexParityTests extends AnalyzerTestCase {
    private static final String TS = NestedScopeField.PREFIX + "items.ts";
    private static final String X = NestedScopeField.PREFIX + "items.x";

    public AnalyzerNestedScopeIndexParityTests(VersionMode versionMode) {
        super(versionMode);
    }

    @Before
    public void requireCapability() {
        assumeTrue("NESTED_EXPAND is snapshot-only", EsqlCapabilities.Cap.NESTED_EXPAND.isEnabled());
    }

    @Override
    protected List<String> filteredWarnings() {
        return withDefaultLimitWarning(super.filteredWarnings());
    }

    /** The only expansion was in a pruned branch, so nothing removes the scope the remaining index was resolved with. */
    public void testPrunedBranchKeepsTheScope() {
        LogicalPlan plan = indices().query("FROM ne, (FROM remote:missingIndex | NESTED_EXPAND items)");
        assertFalse(plan.anyMatch(NestedExpand.class::isInstance));
        assertThat(
            scope(plan),
            equalTo(
                List.of(
                    List.of(
                        "$$nested_scope.events",
                        "$$nested_scope.events.start",
                        "$$nested_scope.items",
                        "$$nested_scope.items.loc",
                        "$$nested_scope.items.parts",
                        "$$nested_scope.items.parts.pn",
                        "$$nested_scope.items.qty",
                        "$$nested_scope.items.sku"
                    )
                )
            )
        );
    }

    /** Without a nested command the scope stays on the relations, and the union casts its date child to the common type. */
    public void testNoNestedCommandKeepsTheScope() {
        LogicalPlan plan = indices().query("FROM ne_ms, (FROM ne_ns | WHERE true)");
        List<String> scope = List.of("$$nested_scope.items", TS);
        assertThat(scope(plan), equalTo(List.of(scope, scope)));
        assertThat(aliases(plan), contains(TS + " synthetic=false"));
    }

    /** The scope is removed from the relations, and the cast of the date child to the common type stays in its branch. */
    public void testDateChildIsCastAcrossBranches() {
        LogicalPlan plan = indices().query("FROM ne_ms, (FROM ne_ns | WHERE true), (FROM ne | NESTED_EXPAND items | KEEP id)");
        assertThat(scope(plan), equalTo(List.of(List.of(), List.of(), List.of())));
        assertThat(aliases(plan), contains(TS + " synthetic=false"));
        assertThat(names(plan.output()), hasItem(TS));
    }

    /** A child with no common type across branches is filled with null in each branch and is unsupported in the union. */
    public void testChildWithNoCommonTypeIsFilledWithNull() {
        for (String query : List.of(
            "FROM ne_kw, (FROM ne_int | WHERE true), (FROM ne | NESTED_EXPAND items | KEEP id)",
            "FROM ne_bin, (FROM ne_kw | WHERE true), (FROM ne | NESTED_EXPAND items | KEEP id)"
        )) {
            LogicalPlan plan = indices().query(query);
            assertThat(query, aliases(plan), contains(X + " synthetic=false", X + " synthetic=false"));
            Attribute x = plan.output().stream().filter(a -> a.name().equals(X)).findFirst().orElseThrow();
            assertThat(query, x, instanceOf(UnsupportedAttribute.class));
        }
    }

    /** An unsupported child that only one branch has is filled with null there, and is a column of the union. */
    public void testUnsupportedChildOfOneBranch() {
        LogicalPlan plan = indices().query("FROM ne_bin, (FROM ne | NESTED_EXPAND items | KEEP id)");
        assertThat(aliases(plan), contains(X + " synthetic=false"));
        assertThat(names(plan.output()), contains("id", X));
    }

    /** As a control: a bound expansion leaves no scope in any relation. */
    public void testExpansionRemovesTheScope() {
        for (String query : List.of(
            "FROM ne | NESTED_EXPAND items | KEEP id, items.sku",
            "FROM ne, (FROM ne | NESTED_EXPAND items | KEEP id, items.sku)"
        )) {
            LogicalPlan plan = indices().query(query);
            scope(plan).forEach(scope -> assertThat(query, scope, empty()));
            assertThat(query, aliases(plan), empty());
        }
    }

    private TestAnalyzer indices() {
        return AnalyzerNestedExpandTests.nestedAnalyzer(minimumVersionAtLeast(NestedExpand.VERSION))
            .addIndex("ne_ms", child("ne_ms", "ts", "date"))
            .addIndex("ne_ns", child("ne_ns", "ts", "date_nanos"))
            .addIndex("ne_kw", child("ne_kw", "x", "keyword"))
            .addIndex("ne_int", child("ne_int", "x", "integer"))
            .addIndex("ne_bin", child("ne_bin", "x", "binary"))
            .addRemoteMissingIndex();
    }

    private static IndexResolution child(String name, String child, String type) {
        return resolution(
            name,
            index(name, IndexMode.STANDARD, field("id", "keyword"), field("items", "nested"), field("items." + child, type))
        );
    }

    /** The scope names of each index relation, in plan order. */
    private static List<List<String>> scope(LogicalPlan plan) {
        List<List<String>> scope = new ArrayList<>();
        plan.forEachDown(
            EsRelation.class,
            relation -> scope.add(names(relation.output()).stream().filter(n -> n.startsWith(NestedScopeField.PREFIX)).toList())
        );
        return scope;
    }

    /** Each alias of a scope name that an {@code EVAL} of the plan computes, with whether it is synthetic. */
    private static List<String> aliases(LogicalPlan plan) {
        List<String> aliases = new ArrayList<>();
        plan.forEachDown(Eval.class, eval -> {
            for (Alias alias : eval.fields()) {
                if (alias.name().startsWith(NestedScopeField.PREFIX)) {
                    aliases.add(alias.name() + " synthetic=" + alias.synthetic());
                }
            }
        });
        return aliases;
    }

    private static List<String> names(List<Attribute> attributes) {
        return attributes.stream().map(Attribute::name).toList();
    }
}
