/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Not;

import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * The pushed form of {@code NESTED_ANY} over a Parquet list of structs: every conjunct keeps the rows whose
 * list holds an element satisfying the body, or the rows that hold none when negated. Rows are decided exactly, so no recheck follows.
 * A conjunct that comes as an {@link Alias} filters nothing: the reader emits its answer as a boolean column of that name instead.
 */
final class ParquetNestedFilter {
    record Conjunct(NestedPredicate predicate, boolean negated, String column) {}

    private static final Set<DataType> LEAF_TYPES = Set.of(
        DataType.INTEGER,
        DataType.LONG,
        DataType.DOUBLE,
        DataType.KEYWORD,
        DataType.BOOLEAN
    );

    private final List<Conjunct> conjuncts;

    ParquetNestedFilter(List<Expression> expressions) {
        this.conjuncts = expressions.stream().map(ParquetNestedFilter::conjunct).toList();
    }

    List<Conjunct> conjuncts() {
        return conjuncts;
    }

    List<String> columns() {
        return conjuncts.stream().map(Conjunct::column).filter(Objects::nonNull).toList();
    }

    static boolean isEvaluable(Expression expression) {
        NestedPredicate predicate = unwrap(expression);
        if (predicate == null || predicate.references().isEmpty() == false) {
            return false;
        }
        if (predicate.inputs().size() != predicate.relativePaths().size()) {
            return false;
        }
        for (Attribute input : predicate.inputs()) {
            if (LEAF_TYPES.contains(input.dataType()) == false) {
                return false;
            }
        }
        return true;
    }

    private static Conjunct conjunct(Expression expression) {
        NestedPredicate predicate = unwrap(expression);
        if (predicate == null) {
            throw new IllegalArgumentException("expected a NESTED_ANY, a NOT of one, or an alias of either, got [" + expression + "]");
        }
        if (expression instanceof Alias alias) {
            return new Conjunct(predicate, isNegated(alias.child()), alias.name());
        }
        return new Conjunct(predicate, expression instanceof Not, null);
    }

    private static boolean isNegated(Expression expression) {
        return expression instanceof Alias alias ? isNegated(alias.child()) : expression instanceof Not;
    }

    private static NestedPredicate unwrap(Expression expression) {
        if (expression instanceof Alias alias) {
            return unwrap(alias.child());
        }
        if (expression instanceof NestedPredicate predicate) {
            return predicate;
        }
        if (expression instanceof Not not && not.field() instanceof NestedPredicate predicate) {
            return predicate;
        }
        return null;
    }
}
