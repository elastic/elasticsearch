/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.logical;

import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Count;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Values;
import org.elasticsearch.xpack.esql.expression.function.scalar.conditional.Case;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToInteger;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvCount;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNotNull;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.join.StubRelation;

import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;

/**
 * Rewrites ungrouped {@code MV_COUNT(VALUES(x))} into a two-stage aggregation that deduplicates
 * {@code x} via {@code STATS BY x} instead of collecting all distinct values into a single array:
 * <pre>
 *     STATS u = MV_COUNT(VALUES(x))
 *     →
 *     Filter(key IS NOT NULL)
 *     | [Eval(key = x) if x is not an Attribute]
 *     | Aggregate(groupings=[key], aggs=[key])
 *     | Aggregate(groupings=[], aggs=[cnt = COUNT(key)])
 *     | Eval(u = CASE(cnt == 0L, null, TO_INTEGER(cnt)))
 *     | Project(...)
 * </pre>
 *
 * <p>Filtered {@code VALUES(x) WHERE c} is intentionally skipped so {@code PushDownAndCombineFilters}
 * cannot push {@code Filter(c)} below a pre-aggregate {@code Eval} and suppress warnings (such as
 * divide-by-zero on filtered-out rows) or alter nondeterministic evaluators.</p>
 *
 * <p>Must run after {@link ReplaceAggregateAggExpressionWithEval}, which splits
 * {@code STATS u = MV_COUNT(VALUES(x))} into {@code Project -> Eval -> Aggregate}.</p>
 *
 * <p>Preserves {@code INTEGER} output type (since {@link MvCount} returns {@code INTEGER} while
 * {@link Count} returns {@code LONG}), returns {@code null} on empty or all-null input, and keeps
 * the original {@link Project} attribute IDs, names, and types.</p>
 */
public final class RewriteUngroupedMvCountValues extends OptimizerRules.OptimizerRule<Project> {

    // DataType.DOUBLE is intentionally excluded: MultivalueDedupeDouble (used when grouping on
    // multivalue double blocks) compares values with `==` instead of Double.doubleToLongBits,
    // which collapses -0.0/+0.0 and does not deduplicate NaN, diverging from ValuesDoubleAggregator.
    private static final Set<DataType> ALLOWED_TYPES = EnumSet.of(
        DataType.INTEGER,
        DataType.LONG,
        DataType.UNSIGNED_LONG,
        DataType.DATETIME,
        DataType.DATE_NANOS,
        DataType.KEYWORD,
        DataType.IP,
        DataType.VERSION,
        DataType.BOOLEAN
    );

    public RewriteUngroupedMvCountValues() {
        super(OptimizerRules.TransformDirection.UP);
    }

    @Override
    protected LogicalPlan rule(Project project) {
        if (!(project.child() instanceof Eval eval) || !(eval.child() instanceof Aggregate agg)) {
            return project;
        }
        if (agg.getClass() != Aggregate.class || agg.groupings().isEmpty() == false || agg.aggregates().size() != 1) {
            return project;
        }
        // Skip INLINE STATS RHS aggregates: PropagateInlineEvals treats ReferenceAttribute groupings
        // above StubRelation as join keys and would hoist a synthetic Eval into the InlineJoin output.
        if (agg.child().anyMatch(StubRelation.class::isInstance)) {
            return project;
        }
        if (!(agg.aggregates().get(0) instanceof Alias valuesAlias)
            || !(valuesAlias.child() instanceof Values values)
            || values.hasWindow()
            || values.hasFilter()
            || (values.filter() != null && Literal.TRUE.equals(values.filter()) == false)) {
            return project;
        }
        if (ALLOWED_TYPES.contains(values.field().dataType()) == false) {
            return project;
        }

        Attribute valuesAttr = valuesAlias.toAttribute();
        if (project.projections().stream().anyMatch(p -> p.references().contains(valuesAttr))) {
            return project;
        }

        boolean hasUse = false;
        for (Alias alias : eval.fields()) {
            if (alias.toAttribute().equals(valuesAttr)) {
                return project;
            }
            if (alias.child().references().contains(valuesAttr)) {
                if (onlyUsedInMvCount(alias.child(), valuesAttr) == false) {
                    return project;
                }
                hasUse = true;
            }
        }
        if (hasUse == false) {
            return project;
        }

        Source source = agg.source();
        LogicalPlan innerChild = agg.child();

        Attribute keyAttr;
        if (values.field() instanceof Attribute attr) {
            keyAttr = attr;
        } else {
            Expression fieldExpr = values.field();
            Alias keyAlias = new Alias(
                fieldExpr.source(),
                TemporaryNameGenerator.temporaryName(fieldExpr, values, 0),
                fieldExpr,
                null,
                true
            );
            innerChild = new Eval(source, innerChild, List.of(keyAlias));
            keyAttr = keyAlias.toAttribute();
        }

        innerChild = new Filter(source, innerChild, new IsNotNull(source, keyAttr));
        LogicalPlan dedupAgg = new Aggregate(source, innerChild, List.of(keyAttr), List.of(keyAttr));

        Count countExpr = new Count(source, keyAttr);
        Alias countAlias = new Alias(source, TemporaryNameGenerator.temporaryName(keyAttr, countExpr, 1), countExpr, null, true);
        Attribute countAttr = countAlias.toAttribute();
        LogicalPlan countAgg = new Aggregate(source, dedupAgg, List.of(), List.of(countAlias));

        List<Alias> rewrittenFields = new ArrayList<>(eval.fields().size());
        for (Alias alias : eval.fields()) {
            if (alias.child().references().contains(valuesAttr)) {
                Expression rewrittenChild = alias.child().transformDown(MvCount.class, mvCount -> {
                    if (mvCount.field().equals(valuesAttr)) {
                        Source mvSource = mvCount.source();
                        return new Case(
                            mvSource,
                            new Equals(mvSource, countAttr, new Literal(mvSource, 0L, DataType.LONG)),
                            List.of(new Literal(mvSource, null, DataType.NULL), new ToInteger(mvSource, countAttr))
                        );
                    }
                    return mvCount;
                });
                rewrittenFields.add(alias.replaceChild(rewrittenChild));
            } else {
                rewrittenFields.add(alias);
            }
        }

        Eval rewrittenEval = new Eval(eval.source(), countAgg, rewrittenFields);
        return new Project(project.source(), rewrittenEval, project.projections());
    }

    private static boolean onlyUsedInMvCount(Expression expr, Attribute target) {
        if (expr instanceof MvCount mvCount && mvCount.field().equals(target)) {
            return true;
        }
        if (expr.equals(target)) {
            return false;
        }
        for (Expression child : expr.children()) {
            if (onlyUsedInMvCount(child, target) == false) {
                return false;
            }
        }
        return true;
    }
}
