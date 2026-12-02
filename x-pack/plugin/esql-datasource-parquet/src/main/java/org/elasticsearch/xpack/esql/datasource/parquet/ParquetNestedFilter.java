/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Not;

import java.util.List;
import java.util.Set;

/**
 * PROTOTYPE, THROWAWAY. The pushed form of {@code NESTED_ANY} over a Parquet list of structs: every conjunct keeps the rows whose
 * list holds an element satisfying the body, or the rows that hold none when negated. Rows are decided exactly, so no recheck follows.
 */
final class ParquetNestedFilter {
    record Conjunct(NestedPredicate predicate, boolean negated) {}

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
        return new Conjunct(unwrap(expression), expression instanceof Not);
    }

    private static NestedPredicate unwrap(Expression expression) {
        if (expression instanceof NestedPredicate predicate) {
            return predicate;
        }
        if (expression instanceof Not not && not.field() instanceof NestedPredicate predicate) {
            return predicate;
        }
        return null;
    }
}
