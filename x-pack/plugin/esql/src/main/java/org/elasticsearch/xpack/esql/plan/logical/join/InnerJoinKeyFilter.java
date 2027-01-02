/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical.join;

import org.apache.lucene.sandbox.document.HalfFloatPoint;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvIntersects;
import org.elasticsearch.xpack.esql.expression.predicate.OptionalFilter;
import org.elasticsearch.xpack.esql.expression.predicate.Predicates;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.ReplaceSubqueryJoinWithHashJoin;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.LucenePushdownPredicates;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.ExecutesOn.ExecuteLocation;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;

import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;

import static org.elasticsearch.compute.data.BlockUtils.toJavaObject;
import static org.elasticsearch.xpack.esql.core.type.DataType.BOOLEAN;
import static org.elasticsearch.xpack.esql.core.type.DataType.DOUBLE;
import static org.elasticsearch.xpack.esql.core.type.DataType.INTEGER;
import static org.elasticsearch.xpack.esql.core.type.DataType.IP;
import static org.elasticsearch.xpack.esql.core.type.DataType.KEYWORD;
import static org.elasticsearch.xpack.esql.core.type.DataType.LONG;
import static org.elasticsearch.xpack.esql.core.type.DataType.VERSION;

/**
 * The {@link OptionalFilter}s an {@code INNER JOIN} on a subquery puts on its left side, {@code key == SubqueryValue(subquery key)}
 * for each key, and what replaces them once the subquery has run: the subquery's keys where the left side's index can answer them,
 * and nothing elsewhere. A selective subquery then lets the index skip the rows that can't match, rather than read them all for the
 * hash join to drop. The hash join still runs, finds the matches and adds the subquery's columns: the filter only has to keep every
 * row that matches, and must never fail the query.
 * <p>
 * The optimizer has already moved each filter as far down as a filter may go. One that sits right on an index,
 * on a field of it, becomes a filter on the keys, which the index answers as a {@code terms} query. Any other is dropped: evaluated
 * row by row, the list of keys costs more than the hash lookup it saves. The subquery must also return few enough distinct keys: as
 * many as an {@code IN} subquery keeps as a list of values (see {@link AbstractInSubqueryJoin#filterPathThreshold}), and no more
 * than the index accepts in a {@code terms} query. With several keys, each key gets a filter of its own.
 * <p>
 * The filter is {@link MvIntersects}, which keeps a row if any value of its key is in the list, and is answered as a plain
 * {@code terms} query. The join drops a row with a multivalued key and warns about it, so the warning still comes for a multivalued
 * key with a value in the list, but no longer for one without.
 */
public final class InnerJoinKeyFilter {
    /**
     * Key types whose values the index answers as a {@code terms} query exactly as the join compares them. Not dates, which the shard
     * parses with the field's own format, one the coordinator can't see (see {@code AbstractInSubqueryJoin#indexedFilterSource}), nor
     * {@code text}, which {@link MvIntersects} would query by its tokens.
     */
    static final Set<DataType> KEY_TYPES = EnumSet.of(KEYWORD, INTEGER, LONG, DOUBLE, IP, VERSION, BOOLEAN);

    private InnerJoinKeyFilter() {}

    /**
     * Puts an {@link OptionalFilter} on the left side of {@code join}, if it is an {@code INNER JOIN}, for each key that an index may
     * answer and that has none yet, or returns {@code join} as it is.
     */
    public static LogicalPlan addTo(SubqueryJoin join) {
        // With conditions in ON, the keys hold the columns of every comparison, >= too: filters must then come from the conditions.
        if (join.config().type() != JoinTypes.INNER || join.config().joinOnConditions() != null) {
            return join;
        }
        List<Attribute> leftKeys = join.config().leftFields();
        List<Attribute> subqueryKeys = join.config().rightFields();
        Source source = join.source();
        List<Expression> added = new ArrayList<>();
        for (int k = 0; k < leftKeys.size(); k++) {
            Attribute leftKey = leftKeys.get(k);
            Attribute subqueryKey = subqueryKeys.get(k);
            // A key the join casts is matched as a type the index doesn't store, the one the subquery's result then holds.
            if (KEY_TYPES.contains(leftKey.dataType())
                && ReplaceSubqueryJoinWithHashJoin.hashType(leftKey.dataType(), subqueryKey.dataType()) == null
                && OptionalFilter.anyIn(join.left(), filter -> filter.origin().equals(subqueryKey.id())) == false) {
                Equals condition = new Equals(source, leftKey, new SubqueryValue(source, subqueryKey));
                added.add(new OptionalFilter(source, condition, subqueryKey.id()));
            }
        }
        if (added.isEmpty()) {
            return join;
        }
        return join.replaceLeft(new Filter(source, join.left(), Predicates.combineAnd(added)));
    }

    /**
     * Replaces the {@link OptionalFilter}s of {@code join} in its left side by a filter on the keys in {@code result}, the result of its
     * subquery, or by nothing.
     *
     * @param context {@code null} when nothing decides by the result, as in tests that only plan the join: every one is dropped
     */
    static HashJoin bind(HashJoin join, LocalRelation result, @Nullable SubPlanJoin.ResultContext context) {
        Set<NameId> columns = new HashSet<>();
        for (Attribute column : result.output()) {
            columns.add(column.id());
        }
        // A join kept on the coordinator reads a remote cluster or a linked project, which must not get the subquery's keys, or
        // may have data nodes too old to read the filter.
        Page page = context == null || join.kind() != HashJoin.Kind.ESQL_INNER_JOIN || join.executesOn() != ExecuteLocation.ANY
            ? null
            : result.supplier().peek();
        Predicate<OptionalFilter> ofThisJoin = filter -> columns.contains(filter.origin());
        LogicalPlan left = join.left();
        if (page != null) {
            Map<DistinctValuesKey, List<Object>> distinctValues = new HashMap<>();
            left = left.transformUp(Filter.class, filter -> {
                if (filter.child() instanceof EsRelation relation && indexable(relation)) {
                    return OptionalFilter.replace(
                        filter,
                        ofThisJoin,
                        optional -> replacement(optional, relation, page, result.output(), context, distinctValues)
                    );
                }
                return filter;
            });
        }
        // Whatever is left doesn't sit right on an index.
        left = OptionalFilter.replace(left, ofThisJoin, optional -> null);
        return left == join.left() ? join : join.replaceChildren(left, join.right());
    }

    /**
     * The distinct keys of one column of the result, up to one number of them.
     */
    private record DistinctValuesKey(int channel, int threshold) {}

    private static boolean indexable(EsRelation relation) {
        return relation.indexMode() != IndexMode.LOOKUP && relation.hasRemoteIndices() == false;
    }

    /**
     * What replaces {@code filter}, which sits right on {@code relation}, once the subquery has returned {@code page}, or {@code null}
     * for nothing. Only {@code field == SubqueryValue} is replaced, by a filter on the keys: any other condition is dropped.
     */
    @Nullable
    private static Expression replacement(
        OptionalFilter filter,
        EsRelation relation,
        Page page,
        List<Attribute> resultOutput,
        SubPlanJoin.ResultContext context,
        Map<DistinctValuesKey, List<Object>> distinctValues
    ) {
        if (filter.condition() instanceof Equals equals
            && equals.left() instanceof FieldAttribute field
            && equals.right() instanceof SubqueryValue value) {
            return keysFilter(filter.source(), field, channel(resultOutput, value.column()), relation, page, context, distinctValues);
        }
        return null;
    }

    /**
     * The filter on the keys in {@code page} for {@code field}, of {@code relation}, or {@code null} if the index can't answer it or the
     * subquery returned too many keys.
     */
    @Nullable
    private static Expression keysFilter(
        Source source,
        FieldAttribute field,
        int channel,
        EsRelation relation,
        Page page,
        SubPlanJoin.ResultContext context,
        Map<DistinctValuesKey, List<Object>> distinctValues
    ) {
        if (channel < 0 || pushable(field) == false || relation.outputSet().contains(field) == false) {
            return null;
        }
        Block block = page.getBlock(channel);
        if (block.elementType() != PlannerUtils.toElementType(field.dataType())) {
            return null;
        }
        int maxIndexedValues = context.maxIndexedValues().applyAsInt(relation);
        int threshold = AbstractInSubqueryJoin.filterPathThreshold(relation, context.inSubqueryHashJoinThreshold(), r -> maxIndexedValues);
        // An IN uses a threshold someone set even above what the index accepts, but more keys would fail the query here.
        if (maxIndexedValues > 0) {
            threshold = Math.min(threshold, maxIndexedValues);
        }
        // Each index the filter landed on may accept a different number of values.
        DistinctValuesKey cacheKey = new DistinctValuesKey(channel, threshold);
        if (distinctValues.containsKey(cacheKey) == false) {
            distinctValues.put(cacheKey, distinctValues(block, threshold, context.blockFactory()));
        }
        List<Object> values = distinctValues.get(cacheKey);
        // No key at all also means no match, but a filter that matches nothing isn't answered by the index.
        if (values == null || values.isEmpty()) {
            return null;
        }
        if (field.dataType() == DOUBLE && values.stream().allMatch(value -> fitsHalfFloat((Double) value)) == false) {
            return null;
        }
        return new MvIntersects(source, field, new Literal(source, values, field.dataType()));
    }

    /**
     * Whether {@code value} is in the range of a {@code half_float}, the narrowest field read as {@code double}. The coordinator only
     * sees {@code double}, and the shard of a {@code half_float} or {@code float} field rejects a {@code terms} query with a value out
     * of its range, where a single {@code term} would match nothing.
     */
    private static boolean fitsHalfFloat(double value) {
        return Float.isFinite(HalfFloatPoint.sortableShortToHalfFloat(HalfFloatPoint.halfFloatToSortableShort((float) value)));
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
}
