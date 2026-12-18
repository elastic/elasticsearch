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
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.datasources.pushdown.PushdownLiteralConversion;
import org.elasticsearch.xpack.esql.datasources.spi.FilterPushdownSupport.Pushability;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.DatasetNestedPredicate;
import org.elasticsearch.xpack.esql.expression.predicate.Predicates;
import org.elasticsearch.xpack.esql.planner.EsPhysicalOperationProviders;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * What the reader takes of a {@code NESTED_ANY} over a list of structs: the rows with an element that satisfies every conjunct, or the
 * rows with none when negated. The meaning of {@code NESTED_ANY} stays in the engine, so {@link #translate} says how much of the
 * predicate this filter covers, as the translation to a nested query does for an index.
 *
 * @param fields the element fields the conjuncts read
 * @param conjuncts the child conjuncts the reader takes, over the attributes of {@code fields}
 * @param negated whether the rows kept are those with no matching element, and no unknown one
 */
record ParquetNestedQuery(List<Attribute> fields, List<Expression> conjuncts, boolean negated) {

    /** The filter is {@code null} when the pushability is {@link Pushability#NO}. */
    record Translation(Pushability pushability, ParquetNestedQuery filter) {
        private static final Translation NO = new Translation(Pushability.NO, null);
    }

    private static final ParquetFilterPushdownSupport PUSHDOWN = new ParquetFilterPushdownSupport();

    /**
     * Takes the top-level conjuncts of the predicate that read only element fields and that pushdown of ordinary columns converts.
     * A conjunct that pushdown calls a recheck, or that is left out, makes the translation a {@link Pushability#RECHECK}, and a
     * negation is translated only when the translation is complete: negating a superset would drop rows that match. A negation
     * is final only when the predicate is never null, as {@code PushNestedPredicateToSource} does for an index, because the
     * reader cannot tell a row with no match from a row with an unknown one.
     */
    static Translation translate(DatasetNestedPredicate predicate, boolean negated) {
        List<Attribute> inputs = predicate.inputs();
        if (inputs.size() != predicate.relativePaths().size()) {
            return Translation.NO;
        }
        Set<NameId> readable = new HashSet<>();
        for (Attribute input : inputs) {
            if (EsPhysicalOperationProviders.findUnionTypes(input) == null) {
                readable.add(input.id());
            }
        }
        List<Expression> conjuncts = Predicates.splitAnd(predicate.body()).stream().filter(c -> Literal.TRUE.equals(c) == false).toList();
        List<Expression> taken = new ArrayList<>();
        Set<NameId> read = new HashSet<>();
        boolean exact = true;
        for (Expression conjunct : conjuncts) {
            if (conjunct.references().stream().allMatch(attribute -> readable.contains(attribute.id())) == false) {
                continue;
            }
            Expression rewritten = PushdownLiteralConversion.rewrite(conjunct);
            Pushability pushability = PUSHDOWN.canPush(rewritten);
            if (pushability == Pushability.NO) {
                continue;
            }
            exact &= pushability == Pushability.YES;
            taken.add(rewritten);
            conjunct.references().forEach(attribute -> read.add(attribute.id()));
        }
        if (taken.isEmpty() && conjuncts.isEmpty() == false) {
            return Translation.NO;
        }
        boolean complete = exact && taken.size() == conjuncts.size();
        if (negated && complete == false) {
            return Translation.NO;
        }
        List<Attribute> fields = new ArrayList<>();
        for (Attribute input : inputs) {
            if (read.contains(input.id())) {
                fields.add(input);
            }
        }
        boolean answered = complete && (negated == false || predicate.nullable() == Nullability.FALSE);
        Pushability pushability = answered ? Pushability.YES : Pushability.RECHECK;
        return new Translation(pushability, new ParquetNestedQuery(List.copyOf(fields), List.copyOf(taken), negated));
    }
}
