/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical.join;

import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvIntersects;
import org.elasticsearch.xpack.esql.expression.predicate.Predicates;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.LucenePushdownPredicates;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.ExecutesOn.ExecuteLocation;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.UnaryPlan;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;

import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;

import static org.elasticsearch.compute.data.BlockUtils.toJavaObject;
import static org.elasticsearch.xpack.esql.core.type.DataType.BOOLEAN;
import static org.elasticsearch.xpack.esql.core.type.DataType.DOUBLE;
import static org.elasticsearch.xpack.esql.core.type.DataType.INTEGER;
import static org.elasticsearch.xpack.esql.core.type.DataType.IP;
import static org.elasticsearch.xpack.esql.core.type.DataType.KEYWORD;
import static org.elasticsearch.xpack.esql.core.type.DataType.LONG;
import static org.elasticsearch.xpack.esql.core.type.DataType.VERSION;

/**
 * Filters the left side of an {@code INNER JOIN} on a subquery to the rows whose key the subquery returned, once the subquery has run.
 * A selective subquery then lets the left side's index skip the rows that can't match, rather than read them all for the hash join
 * to drop. The hash join still runs, finds the matches and adds the subquery's columns: the filter only has to keep every row that
 * matches.
 * <p>
 * The filter is added only where the index answers it as a {@code terms} query, since evaluated row by row it costs more than the
 * lookup it saves. So the key must be a field of an index that the left side reads through nothing but {@link Filter}, {@link Eval}
 * and {@link Project}, which may rename it, and {@code STATS} grouped by it, and the subquery must return few enough distinct keys: as
 * many as an {@code IN} subquery keeps as a list of values (see {@link AbstractInSubqueryJoin#filterPathThreshold}). With several keys,
 * each such key gets a filter. A key cast to a type it shares with the subquery's key gets none.
 * <p>
 * Below a {@code STATS} grouped by the key, the filter drops only the rows of groups the join drops: a group whose key the subquery
 * returned keeps every row with that key among its values. Nothing else may sit between the join and the index: below a
 * {@code LIMIT}, for one, the filter would change which rows the {@code LIMIT} keeps.
 * <p>
 * The filter is {@link MvIntersects}, which keeps a row if any value of its key is in the list, and is answered as a plain
 * {@code terms} query. The join drops a row with a multivalued key and warns about it, so the warning still comes for a multivalued
 * key with a value in the list, but no longer for one without.
 */
final class InnerJoinKeyFilter {
    /**
     * Key types whose values the index answers as a {@code terms} query exactly as the join compares them. Not dates, which the shard
     * parses with the field's own format, one the coordinator can't see (see {@code AbstractInSubqueryJoin#indexedFilterSource}), nor
     * {@code text}, which {@link MvIntersects} would query by its tokens.
     */
    private static final Set<DataType> KEY_TYPES = EnumSet.of(KEYWORD, INTEGER, LONG, DOUBLE, IP, VERSION, BOOLEAN);

    private InnerJoinKeyFilter() {}

    /**
     * Filters {@code join}'s left side on the keys in {@code result}, the result of its subquery, or returns {@code join} as it is.
     */
    static HashJoin addTo(HashJoin join, LocalRelation result, SubPlanJoin.ResultContext context) {
        // A join kept on the coordinator reads a remote cluster or a linked project, which must not get the subquery's keys, or
        // may have data nodes too old to read the filter. A join placed anywhere still runs on the coordinator after a LIMIT or STATS:
        // after a LIMIT it gets no filter, and after a STATS only one below the STATS, which still runs on the data nodes.
        if (join.kind() != HashJoin.Kind.ESQL_INNER_JOIN || join.executesOn() != ExecuteLocation.ANY) {
            return join;
        }
        Target target = target(join.left(), join.leftFields());
        Page page = result.supplier().peek();
        if (target == null || page == null) {
            return join;
        }
        int threshold = AbstractInSubqueryJoin.filterPathThreshold(
            target.relation(),
            context.inSubqueryHashJoinThreshold(),
            context.maxIndexedValues()
        );
        List<Expression> conditions = new ArrayList<>();
        for (int k = 0; k < target.fields().size(); k++) {
            FieldAttribute field = target.fields().get(k);
            int channel = channel(result.output(), join.rightFields().get(k));
            if (field == null || channel < 0) {
                continue;
            }
            Block keys = page.getBlock(channel);
            if (keys.elementType() != PlannerUtils.toElementType(field.dataType())) {
                continue;
            }
            List<Object> values = distinctValues(keys, threshold, context.blockFactory());
            // No key at all also means no match, but a filter that matches nothing isn't answered by the index.
            if (values != null && values.isEmpty() == false) {
                conditions.add(new MvIntersects(join.source(), field, new Literal(join.source(), values, field.dataType())));
            }
        }
        if (conditions.isEmpty()) {
            return join;
        }
        LogicalPlan left = filterRelation(join.left(), target.relation(), Predicates.combineAnd(conditions));
        return join.replaceChildren(left, join.right());
    }

    /**
     * The index a join's left side reads, and the field of it that each left key holds, {@code null} for a key that holds anything
     * else.
     */
    private record Target(EsRelation relation, List<FieldAttribute> fields) {}

    /**
     * Follows {@code keys} down {@code plan} to the index it reads, or returns {@code null} if it reads anything else or reaches it
     * through anything but {@link Filter}, {@link Eval}, {@link Project} and {@link Aggregate}.
     */
    @Nullable
    private static Target target(LogicalPlan plan, List<Attribute> keys) {
        List<Attribute> current = new ArrayList<>(keys);
        while (plan instanceof EsRelation == false) {
            if (plan instanceof Eval eval) {
                current.replaceAll(key -> throughEval(eval, key));
            } else if (plan instanceof Project project) {
                current.replaceAll(key -> throughProject(project, key));
            } else if (plan.getClass() == Aggregate.class) {
                // Not its subclasses: time series aggregations group by the time series too, and sampled ones count sampled rows.
                Aggregate aggregate = (Aggregate) plan;
                current.replaceAll(key -> throughGroupings(aggregate, key));
            } else if (plan instanceof Filter == false) {
                return null;
            }
            plan = ((UnaryPlan) plan).child();
        }
        EsRelation relation = (EsRelation) plan;
        if (relation.indexMode() == IndexMode.LOOKUP || relation.hasRemoteIndices()) {
            return null;
        }
        List<FieldAttribute> fields = new ArrayList<>(current.size());
        for (Attribute key : current) {
            fields.add(key instanceof FieldAttribute field && pushable(field) && relation.outputSet().contains(field) ? field : null);
        }
        return new Target(relation, fields);
    }

    /**
     * The attribute {@code eval} copies to {@code key}, or {@code key} if it doesn't make it, or {@code null} if it computes it.
     */
    @Nullable
    private static Attribute throughEval(Eval eval, @Nullable Attribute key) {
        List<Alias> fields = eval.fields();
        // An alias may copy an earlier one of the same EVAL, so go from the last to the first.
        for (int f = fields.size() - 1; f >= 0 && key != null; f--) {
            Alias alias = fields.get(f);
            if (alias.id().equals(key.id())) {
                key = alias.child() instanceof Attribute copied ? copied : null;
            }
        }
        return key;
    }

    /**
     * The attribute {@code project} renames to {@code key} or keeps as {@code key}, or {@code null} if it computes it.
     */
    @Nullable
    private static Attribute throughProject(Project project, @Nullable Attribute key) {
        return throughNamedExpressions(project.projections(), key);
    }

    /**
     * The attribute that one of {@code outputs} renames to {@code key} or keeps as {@code key}, or {@code null} if it computes it or
     * none outputs it.
     */
    @Nullable
    private static Attribute throughNamedExpressions(List<? extends NamedExpression> outputs, @Nullable Attribute key) {
        if (key == null) {
            return null;
        }
        for (NamedExpression output : outputs) {
            if (output.id().equals(key.id())) {
                if (output instanceof Alias alias) {
                    return alias.child() instanceof Attribute renamed ? renamed : null;
                }
                return output instanceof Attribute kept ? kept : null;
            }
        }
        return null;
    }

    /**
     * The attribute {@code aggregate} groups by and outputs as {@code key}, or {@code null} if it groups by an expression or computes
     * {@code key}.
     */
    @Nullable
    private static Attribute throughGroupings(Aggregate aggregate, @Nullable Attribute key) {
        // The output may name a grouping differently: the optimizer turns BY k = field into BY field, output as field AS k.
        Attribute output = throughNamedExpressions(aggregate.aggregates(), key);
        if (output == null) {
            return null;
        }
        for (Expression grouping : aggregate.groupings()) {
            if (grouping instanceof NamedExpression named && named.id().equals(output.id())) {
                if (grouping instanceof Alias alias) {
                    return alias.child() instanceof Attribute grouped ? grouped : null;
                }
                return grouping instanceof Attribute grouped ? grouped : null;
            }
        }
        return null;
    }

    private static boolean pushable(FieldAttribute field) {
        return KEY_TYPES.contains(field.dataType()) && LucenePushdownPredicates.DEFAULT.isPushableFieldAttribute(field);
    }

    /**
     * The position of {@code attribute} in {@code output}, or {@code -1}.
     */
    private static int channel(List<Attribute> output, Attribute attribute) {
        for (int c = 0; c < output.size(); c++) {
            if (output.get(c).id().equals(attribute.id())) {
                return c;
            }
        }
        return -1;
    }

    /**
     * The distinct values of {@code keys}, without null, or {@code null} if there are more than {@code limit}. Each value of a
     * multivalued key counts, which the join drops anyway: the list only has to hold every key that matches.
     */
    @Nullable
    private static List<Object> distinctValues(Block keys, int limit, BlockFactory blockFactory) {
        Block[] distinct = AbstractInSubqueryJoin.dedupViaBlockHash(keys, blockFactory, limit);
        if (distinct == null) {
            return null;
        }
        try {
            Block values = distinct[0];
            List<Object> result = new ArrayList<>(values.getPositionCount());
            for (int p = 0; p < values.getPositionCount(); p++) {
                if (values.isNull(p) == false) {
                    result.add(toJavaObject(values, p));
                }
            }
            return result;
        } finally {
            Releasables.closeExpectNoException(distinct);
        }
    }

    /**
     * Applies {@code condition} to the rows of {@code relation}, which {@code plan} reads through {@link Filter}, {@link Eval},
     * {@link Project} and {@link Aggregate}: in the filter right above it, or in a new one.
     */
    private static LogicalPlan filterRelation(LogicalPlan plan, EsRelation relation, Expression condition) {
        if (plan == relation) {
            return new Filter(condition.source(), relation, condition);
        }
        if (plan instanceof Filter filter && filter.child() == relation) {
            return filter.with(Predicates.combineAnd(List.of(filter.condition(), condition)));
        }
        UnaryPlan unary = (UnaryPlan) plan;
        return unary.replaceChild(filterRelation(unary.child(), relation, condition));
    }
}
