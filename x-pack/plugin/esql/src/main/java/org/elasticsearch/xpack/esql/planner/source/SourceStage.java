/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.planner.source;

import org.elasticsearch.compute.aggregation.AggregatorMode;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;

import java.util.List;

/**
 * Illustrative, not wired: see {@code README.md} in this package.
 * <p>
 * One step of a {@link SourcePlan}. A stage reads values by {@link Attribute} and produces values as {@link Attribute}s, so a value a
 * filter loaded or computed is the same value an aggregation later reads, and the plan above the source sees the same identities it
 * would see without the source doing the work. What a stage does to the set of docs in play is part of its contract, because that
 * decides where it can run and what it can share.
 */
public interface SourceStage {
    /** The values the stage reads: fields the source loads, or values another stage produces. */
    AttributeSet inputs();

    /** The values the stage produces, available to the stages that depend on it and to the output. */
    List<Attribute> outputs();

    /** What the stage does to the docs in play. */
    DocEffect docEffect();

    enum DocEffect {
        /** Keeps every doc in play: a load or a computed value. */
        KEEPS,
        /** Keeps a subset of the docs in play: a predicate. */
        NARROWS,
        /** Turns the docs in play into groups or a single row: a count or an aggregation. Nothing after it sees docs. */
        REDUCES
    }

    /** The docs the source's Lucene query selects. The root of every plan. */
    record Select(QueryBuilder query) implements SourceStage {
        @Override
        public AttributeSet inputs() {
            return AttributeSet.EMPTY;
        }

        @Override
        public List<Attribute> outputs() {
            return List.of();
        }

        @Override
        public DocEffect docEffect() {
            return DocEffect.NARROWS;
        }
    }

    /** Loads {@code field} for the docs in play, the way a field extraction would. */
    record Load(Attribute field) implements SourceStage {
        @Override
        public AttributeSet inputs() {
            return AttributeSet.EMPTY;
        }

        @Override
        public List<Attribute> outputs() {
            return List.of(field);
        }

        @Override
        public DocEffect docEffect() {
            return DocEffect.KEEPS;
        }
    }

    /** Keeps the docs for which {@code predicate} is true. The predicate can branch, see {@link SourcePredicate}. */
    record Filter(SourcePredicate predicate) implements SourceStage {
        @Override
        public AttributeSet inputs() {
            return predicate.expression().references();
        }

        @Override
        public List<Attribute> outputs() {
            return List.of();
        }

        @Override
        public DocEffect docEffect() {
            return DocEffect.NARROWS;
        }
    }

    /** Computes {@code column} for the docs in play with its ordinary evaluator. */
    record Compute(Alias column) implements SourceStage {
        @Override
        public AttributeSet inputs() {
            return column.child().references();
        }

        @Override
        public List<Attribute> outputs() {
            return List.of(column.toAttribute());
        }

        @Override
        public DocEffect docEffect() {
            return DocEffect.KEEPS;
        }
    }

    /**
     * Feeds the docs in play to the ordinary aggregators of {@code aggregates}, grouped by {@code groupings}. A count of the docs
     * in play is the aggregation with no grouping and a single {@code COUNT(*)}, which the compiler can run without loading a value.
     */
    record Aggregate(List<Expression> groupings, List<? extends NamedExpression> aggregates, AggregatorMode mode) implements SourceStage {
        @Override
        public AttributeSet inputs() {
            AttributeSet.Builder inputs = AttributeSet.builder();
            groupings.forEach(g -> inputs.addAll(g.references()));
            aggregates.forEach(a -> inputs.addAll(a.references()));
            return inputs.build();
        }

        @Override
        public List<Attribute> outputs() {
            return aggregates.stream().map(NamedExpression::toAttribute).toList();
        }

        @Override
        public DocEffect docEffect() {
            return DocEffect.REDUCES;
        }
    }
}
