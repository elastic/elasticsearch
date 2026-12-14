/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.expression.predicate.Predicates;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * What the reader takes of a {@code NESTED_ANY} over a list of structs: the rows with an element that satisfies every conjunct, or the
 * rows with none when negated. The meaning of {@code NESTED_ANY} stays in the engine, so {@link #translate} says how much of the
 * predicate this filter covers, as the translation to a nested query does for an index.
 *
 * @param path the list, as a dotted path from the root of the file
 * @param fields the element fields the conjuncts read, each by its path inside the element
 * @param conjuncts the child conjuncts the reader evaluates, over the attributes of {@code fields}
 * @param negated whether the rows kept are those with no matching element, and no unknown one
 */
record ParquetNestedFilter(String path, List<Field> fields, List<Expression> conjuncts, boolean negated) {
    record Field(String path, Attribute attribute) {}

    /** How well a filter stands for the predicate it translates. */
    enum Pushability {
        /** The rows it keeps are exactly those the predicate keeps. */
        YES,
        /** It keeps every row the predicate keeps, and maybe more, so the predicate is still evaluated. */
        RECHECK,
        /** The reader cannot run any of the predicate. */
        NO
    }

    /** The filter is {@code null} when the pushability is {@link Pushability#NO}. */
    record Translation(Pushability pushability, ParquetNestedFilter filter) {
        private static final Translation NO = new Translation(Pushability.NO, null);
    }

    private static final Set<DataType> LEAF_TYPES = Set.of(
        DataType.INTEGER,
        DataType.LONG,
        DataType.DOUBLE,
        DataType.KEYWORD,
        DataType.BOOLEAN
    );

    /**
     * Takes the top-level conjuncts of the predicate that read only element fields of a supported type. Left out ones make the
     * translation a {@link Pushability#RECHECK}, and a negation is translated only when none is left out: negating a superset
     * would drop rows that match.
     */
    static Translation translate(NestedPredicate predicate, boolean negated) {
        List<Attribute> inputs = predicate.inputs();
        if (inputs.size() != predicate.relativePaths().size()) {
            return Translation.NO;
        }
        Set<NameId> readable = new HashSet<>();
        for (Attribute input : inputs) {
            if (LEAF_TYPES.contains(input.dataType())) {
                readable.add(input.id());
            }
        }
        List<Expression> conjuncts = Predicates.splitAnd(predicate.body()).stream().filter(c -> Literal.TRUE.equals(c) == false).toList();
        List<Expression> taken = new ArrayList<>();
        Set<NameId> read = new HashSet<>();
        for (Expression conjunct : conjuncts) {
            if (conjunct.references().stream().allMatch(attribute -> readable.contains(attribute.id()))) {
                taken.add(conjunct);
                conjunct.references().forEach(attribute -> read.add(attribute.id()));
            }
        }
        if (taken.isEmpty() && conjuncts.isEmpty() == false) {
            return Translation.NO;
        }
        boolean complete = taken.size() == conjuncts.size();
        if (negated && complete == false) {
            return Translation.NO;
        }
        List<Field> fields = new ArrayList<>();
        for (int i = 0; i < inputs.size(); i++) {
            if (read.contains(inputs.get(i).id())) {
                fields.add(new Field(predicate.relativePaths().get(i), inputs.get(i)));
            }
        }
        Pushability pushability = complete ? Pushability.YES : Pushability.RECHECK;
        return new Translation(pushability, new ParquetNestedFilter(predicate.path(), List.copyOf(fields), List.copyOf(taken), negated));
    }
}
