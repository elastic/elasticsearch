/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.evaluator.EvalMapper;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicateEvaluator;
import org.elasticsearch.xpack.esql.expression.predicate.Predicates;
import org.elasticsearch.xpack.esql.planner.Layout;

import java.util.List;

/**
 * Decides which rows hold a list element that satisfies a {@link ParquetNestedFilter}, from the elements of a batch of rows that
 * the caller has read. It evaluates the conjuncts over all elements in one page and folds the answers per row as the nested predicate
 * does for an index. The caller owns the {@link DriverContext} and finishes it, so the warnings the conjuncts record are not lost.
 */
final class ParquetNestedMaskBuilder implements Releasable {
    private final ParquetNestedFilter filter;
    private final ExpressionEvaluator evaluator;

    ParquetNestedMaskBuilder(ParquetNestedFilter filter, DriverContext driverContext) {
        this.filter = filter;
        Expression condition = filter.conjuncts().isEmpty() ? Literal.TRUE : Predicates.combineAnd(filter.conjuncts());
        List<Attribute> attributes = filter.fields().stream().map(ParquetNestedFilter.Field::attribute).toList();
        Layout layout = new Layout.Builder().append(attributes).build();
        this.evaluator = EvalMapper.toEvaluator(FoldContext.small(), condition, layout).get(driverContext);
    }

    record Answers(boolean[] matched, boolean[] unknown) {
        boolean isTrue(int row) {
            return matched[row];
        }

        boolean isFalse(int row) {
            return matched[row] == false && unknown[row] == false;
        }

        boolean isNull(int row) {
            return matched[row] == false && unknown[row];
        }
    }

    /**
     * The rows to keep, out of the rows whose elements are given. The caller keeps the blocks.
     *
     * @param first the position of the first element of each row, then the number of elements; a row with no element, or no list,
     *              starts where the next one does. A null element of a list is not a child, so it takes no position
     * @param fields one block of the elements' values for each field of the filter, in its order
     */
    boolean[] mask(int[] first, Block[] fields) {
        Answers answers = answers(first, fields);
        boolean[] survivors = new boolean[first.length - 1];
        for (int row = 0; row < survivors.length; row++) {
            survivors[row] = filter.negated() ? answers.isFalse(row) : answers.isTrue(row);
        }
        return survivors;
    }

    /** What the elements of each row say, before any negation: true, false, or null when no element is true and one is unknown. */
    Answers answers(int[] first, Block[] fields) {
        if (first.length == 0 || first[0] != 0) {
            throw new IllegalArgumentException("the positions of the first elements must start at 0");
        }
        for (int i = 1; i < first.length; i++) {
            if (first[i] < first[i - 1]) {
                throw new IllegalArgumentException(
                    "the positions of the first elements must not decrease, [" + first[i] + "] follows [" + first[i - 1] + "]"
                );
            }
        }
        int rows = first.length - 1;
        int elements = first[rows];
        if (fields.length != filter.fields().size()) {
            throw new IllegalArgumentException("expected [" + filter.fields().size() + "] fields of elements, got [" + fields.length + "]");
        }
        for (int i = 0; i < fields.length; i++) {
            if (fields[i].getPositionCount() != elements) {
                throw new IllegalArgumentException(
                    "field ["
                        + filter.fields().get(i).path()
                        + "] has ["
                        + fields[i].getPositionCount()
                        + "] values for ["
                        + elements
                        + "] elements"
                );
            }
        }
        boolean[] matched = new boolean[rows];
        boolean[] unknown = new boolean[rows];
        if (elements > 0) {
            Block result = evaluator.eval(new Page(elements, fields));
            try {
                for (int row = 0; row < rows; row++) {
                    for (int element = first[row]; element < first[row + 1] && matched[row] == false; element++) {
                        NestedPredicateEvaluator.record(result, element, row, matched, unknown);
                    }
                }
            } finally {
                result.close();
            }
        }
        return new Answers(matched, unknown);
    }

    @Override
    public void close() {
        evaluator.close();
    }
}
