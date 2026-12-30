/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical.join;

import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.NodeStringMapper;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.predicate.Predicates;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.function.Function;
import java.util.function.Predicate;

/**
 * Stands for "the left key is among the keys the subquery of this {@code INNER JOIN} returns", which are only known once the subquery
 * has run.
 * <p>
 * The optimizer puts it on the join's left side before it pushes filters down (see {@code AddSubqueryJoinKeys}), so the rules that
 * move a {@code WHERE} place it too, today's and future ones alike. Once the subquery has run, the join replaces it (see
 * {@link InnerJoinKeyFilter}): with the keys, if it landed right on an index that answers them as a {@code terms} query, and with
 * nothing otherwise. Evaluated row by row, the list costs more than the hash lookup it would save.
 * <p>
 * Dropping it never changes the result: it keeps every row the join keeps. So a rule may move it wherever a {@code WHERE} may go, and
 * also below a {@code STATS} grouped by the key, which a {@code WHERE} can't pass (see {@code PushDownAndCombineFilters}). It is never
 * evaluated, folded or serialized: whatever is left of it when a plan is mapped to a physical plan is dropped (see {@link #dropAll}).
 */
public final class SubqueryJoinKeys extends Expression {
    private final NameId subqueryKey;

    /**
     * @param key         the left key, or what it is computed from once the filter is pushed below the command that computes it
     * @param subqueryKey the id of the subquery's column the join matches the key with, which finds the column in the result
     */
    public SubqueryJoinKeys(Source source, Expression key, NameId subqueryKey) {
        super(source, List.of(key));
        this.subqueryKey = subqueryKey;
    }

    public Expression key() {
        return children().get(0);
    }

    public NameId subqueryKey() {
        return subqueryKey;
    }

    /**
     * Puts one on the left side of {@code join}, if it is an {@code INNER JOIN}, for each key that an index may answer and that has
     * none yet, or returns {@code join} as it is.
     */
    public static LogicalPlan addTo(SubqueryJoin join) {
        if (join.config().type() != JoinTypes.INNER) {
            return join;
        }
        List<Attribute> leftKeys = join.config().leftFields();
        List<Attribute> subqueryKeys = join.config().rightFields();
        List<Expression> added = new ArrayList<>();
        for (int k = 0; k < leftKeys.size(); k++) {
            Attribute leftKey = leftKeys.get(k);
            Attribute subqueryKey = subqueryKeys.get(k);
            if (InnerJoinKeyFilter.KEY_TYPES.contains(leftKey.dataType())
                && hashedAsStored(leftKey.dataType(), subqueryKey.dataType())
                && anyIn(join.left(), subqueryKey.id()) == false) {
                added.add(new SubqueryJoinKeys(join.source(), leftKey, subqueryKey.id()));
            }
        }
        if (added.isEmpty()) {
            return join;
        }
        return join.replaceLeft(new Filter(join.source(), join.left(), Predicates.combineAnd(added)));
    }

    /**
     * Whether the join matches the keys as the left side stores them. It casts numeric keys of different types to a common one,
     * which the subquery's result then holds, and which isn't the type the index stores.
     */
    private static boolean hashedAsStored(DataType left, DataType subquery) {
        return left.isNumeric() == false || subquery.isNumeric() == false || left.widenSmallNumeric() == subquery.widenSmallNumeric();
    }

    /**
     * Whether {@code plan} already holds one of these for {@code subqueryKey}, maybe pushed down from where it was put.
     */
    static boolean anyIn(LogicalPlan plan, NameId subqueryKey) {
        return plan.anyMatch(
            p -> p.expressions()
                .stream()
                .anyMatch(e -> e.anyMatch(x -> x instanceof SubqueryJoinKeys keys && keys.subqueryKey.equals(subqueryKey)))
        );
    }

    /**
     * Drops what is left of every {@link SubqueryJoinKeys} in {@code plan}, for a plan about to run.
     */
    public static LogicalPlan dropAll(LogicalPlan plan) {
        return replace(plan, keys -> true, keys -> Literal.TRUE);
    }

    /**
     * Replaces each {@link SubqueryJoinKeys} that {@code matches} accepts by what {@code replacement} gives for it, {@link Literal#TRUE}
     * for none. A filter whose conjuncts are all gone goes too.
     */
    static LogicalPlan replace(LogicalPlan plan, Predicate<SubqueryJoinKeys> matches, Function<SubqueryJoinKeys, Expression> replacement) {
        Predicate<Expression> isMatch = e -> e instanceof SubqueryJoinKeys keys && matches.test(keys);
        if (plan.anyMatch(p -> p.expressions().stream().anyMatch(e -> e.anyMatch(isMatch))) == false) {
            return plan;
        }
        // Put the replacements in first: a conjunct of a filter may become a filter of its own, which the second step keeps.
        LogicalPlan replaced = plan.transformUp(Filter.class, filter -> {
            List<Expression> conjuncts = Predicates.splitAnd(filter.condition());
            if (conjuncts.stream().noneMatch(isMatch)) {
                return filter;
            }
            List<Expression> kept = new ArrayList<>(conjuncts.size());
            for (Expression conjunct : conjuncts) {
                Expression next = isMatch.test(conjunct) ? replacement.apply((SubqueryJoinKeys) conjunct) : conjunct;
                if (next != null && Literal.TRUE.equals(next) == false) {
                    kept.add(next);
                }
            }
            return kept.isEmpty() ? filter.child() : filter.with(Predicates.combineAnd(kept));
        });
        // Anywhere else, as a filter that a rule copied into a command, it keeps every row the command keeps as TRUE.
        return replaced.transformExpressionsUp(SubqueryJoinKeys.class, keys -> matches.test(keys) ? Literal.TRUE : keys);
    }

    @Override
    public boolean foldable() {
        return false;
    }

    @Override
    public Nullability nullable() {
        return Nullability.FALSE;
    }

    @Override
    public DataType dataType() {
        return DataType.BOOLEAN;
    }

    @Override
    public Expression replaceChildren(List<Expression> newChildren) {
        return new SubqueryJoinKeys(source(), newChildren.get(0), subqueryKey);
    }

    @Override
    protected NodeInfo<SubqueryJoinKeys> info() {
        return NodeInfo.create(this, SubqueryJoinKeys::new, key(), subqueryKey);
    }

    @Override
    public void writeTo(StreamOutput out) {
        throw new UnsupportedOperationException("not serialized");
    }

    @Override
    public String getWriteableName() {
        throw new UnsupportedOperationException("not serialized");
    }

    @Override
    public void nodeString(StringBuilder sb, NodeStringFormat format, NodeStringMapper mapper) {
        sb.append("SUBQUERY_KEYS(");
        key().nodeString(sb, format, mapper);
        sb.append(")");
    }

    @Override
    public String toString() {
        return "SUBQUERY_KEYS(" + key() + ")";
    }

    @Override
    public int hashCode() {
        return Objects.hash(key(), subqueryKey);
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (obj == null || getClass() != obj.getClass()) {
            return false;
        }
        SubqueryJoinKeys other = (SubqueryJoinKeys) obj;
        return key().equals(other.key()) && subqueryKey.equals(other.subqueryKey);
    }
}
