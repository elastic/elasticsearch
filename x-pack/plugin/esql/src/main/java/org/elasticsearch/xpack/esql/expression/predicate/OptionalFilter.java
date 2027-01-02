/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.predicate;

import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.NodeStringMapper;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.function.Function;
import java.util.function.Predicate;

/**
 * A filter that can be dropped without changing the result: it only lets a command skip rows that a later one drops anyway, such as
 * the left rows an {@code INNER JOIN} finds no match for. So a rule may move it wherever a {@code WHERE} may go.
 * <p>
 * Its condition may hold what is only known later, such as the values a subquery returns (see {@code SubqueryValue}), so it is never
 * evaluated, folded or serialized. Whoever put it there finds it again by its {@link #origin} and replaces it once that is known (see
 * {@link #replace}): with a filter that keeps every row it keeps, or with nothing. Whatever is left of it when a plan is mapped to a
 * physical plan is dropped (see {@link #dropAll}).
 */
public final class OptionalFilter extends Expression {
    private final NameId origin;

    /**
     * @param origin tells whoever put it there that it is theirs: the rules may rewrite the condition, even into one that no longer says
     *               where it came from, such as {@code null} once the key it compares turns out to be {@code null}
     */
    public OptionalFilter(Source source, Expression condition, NameId origin) {
        super(source, List.of(condition));
        this.origin = origin;
    }

    public Expression condition() {
        return children().get(0);
    }

    public NameId origin() {
        return origin;
    }

    /**
     * Whether {@code plan} holds one that {@code matches} accepts, maybe pushed down from where it was put.
     */
    public static boolean anyIn(LogicalPlan plan, Predicate<OptionalFilter> matches) {
        return plan.anyMatch(
            p -> p.expressions().stream().anyMatch(e -> e.anyMatch(x -> x instanceof OptionalFilter filter && matches.test(filter)))
        );
    }

    /**
     * Drops what is left of every {@link OptionalFilter} in {@code plan}, for a plan about to run.
     */
    public static LogicalPlan dropAll(LogicalPlan plan) {
        return replace(plan, filter -> true, filter -> Literal.TRUE);
    }

    /**
     * Replaces each {@link OptionalFilter} that {@code matches} accepts by what {@code replacement} gives for it, {@link Literal#TRUE}
     * for none. A filter whose conjuncts are all gone goes too.
     */
    public static LogicalPlan replace(
        LogicalPlan plan,
        Predicate<OptionalFilter> matches,
        Function<OptionalFilter, Expression> replacement
    ) {
        if (anyIn(plan, matches) == false) {
            return plan;
        }
        Predicate<Expression> isMatch = e -> e instanceof OptionalFilter filter && matches.test(filter);
        // Put the replacements in first: a conjunct of a filter may become a filter of its own, which the second step keeps.
        LogicalPlan replaced = plan.transformUp(Filter.class, filter -> {
            List<Expression> conjuncts = Predicates.splitAnd(filter.condition());
            if (conjuncts.stream().noneMatch(isMatch)) {
                return filter;
            }
            List<Expression> kept = new ArrayList<>(conjuncts.size());
            for (Expression conjunct : conjuncts) {
                Expression next = isMatch.test(conjunct) ? replacement.apply((OptionalFilter) conjunct) : conjunct;
                if (next != null && Literal.TRUE.equals(next) == false) {
                    kept.add(next);
                }
            }
            return kept.isEmpty() ? filter.child() : filter.with(Predicates.combineAnd(kept));
        });
        // Anywhere else, as a filter that a rule copied into a command, it keeps every row the command keeps as TRUE.
        return replaced.transformExpressionsUp(OptionalFilter.class, filter -> matches.test(filter) ? Literal.TRUE : filter);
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
        return new OptionalFilter(source(), newChildren.get(0), origin);
    }

    @Override
    protected NodeInfo<OptionalFilter> info() {
        return NodeInfo.create(this, OptionalFilter::new, condition(), origin);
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
        sb.append("OPTIONAL(");
        condition().nodeString(sb, format, mapper);
        sb.append(")");
    }

    @Override
    public String toString() {
        return "OPTIONAL(" + condition() + ")";
    }

    @Override
    public int hashCode() {
        return Objects.hash(condition(), origin);
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (obj == null || getClass() != obj.getClass()) {
            return false;
        }
        OptionalFilter other = (OptionalFilter) obj;
        return condition().equals(other.condition()) && origin.equals(other.origin);
    }
}
