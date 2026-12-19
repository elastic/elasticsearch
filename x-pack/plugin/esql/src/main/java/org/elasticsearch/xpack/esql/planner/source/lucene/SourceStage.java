/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.planner.source.lucene;

import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.planner.source.lucene.SourcePlan.Selection;

import java.util.List;

/**
 * Illustrative, not wired: see {@code README.md} in this package.
 * <p>
 * One per-batch step of a {@link SourcePlan}. A stage has two kinds of dependencies: the values it reads, by {@link Attribute}, and
 * the {@link Selection} of docs it runs on. A value is the same {@link Attribute} inside and outside the source, so a value a filter
 * loaded or computed is the one an aggregation later reads. Stateful reduction is not a stage: it is a {@link SourceOutput}.
 * <p>
 * How a stage runs, for every kind:
 * <ul>
 *     <li>a {@link Compute} or {@link Filter} runs once per window, on the docs of {@link #on()} still in play, and not at all in a
 *     window where none are;</li>
 *     <li>a {@link Compute} produces one position per doc it runs on, in doc order, which later stages read narrowed to their own
 *     docs;</li>
 *     <li>a {@link Load} is logical: it makes a field's values available, and the compiler decides when they are read;</li>
 *     <li>a {@link Filter} only narrows: the docs it produces are some of the docs it ran on, never others;</li>
 *     <li>a stage keeps no state from one window to the next, and has no effect but its result and the warnings its evaluator
 *     raises.</li>
 * </ul>
 */
public sealed interface SourceStage {
    /** The values the stage reads: fields the source loads, or values a {@link Compute} produces. */
    AttributeSet inputs();

    /** The values the stage produces. */
    List<Attribute> outputs();

    /** The docs the stage runs on. */
    Selection on();

    /**
     * Makes {@code field} available on the docs of {@code on}: a later stage or the output reads its values for their own docs, as a
     * field extraction would load them. The compiler decides when the read happens: up front, at the first stage that reads the
     * field, not at all where a Lucene leaf answers a branch without decoding it, or again for docs an earlier read skipped. Unlike a
     * computed value, a field can always be read again.
     */
    record Load(Attribute field, Selection on) implements SourceStage {
        @Override
        public AttributeSet inputs() {
            return AttributeSet.EMPTY;
        }

        @Override
        public List<Attribute> outputs() {
            return List.of(field);
        }
    }

    /** Computes {@code column} for the docs of {@code on} with its ordinary evaluator. */
    record Compute(Alias column, Selection on) implements SourceStage {
        @Override
        public AttributeSet inputs() {
            return column.child().references();
        }

        @Override
        public List<Attribute> outputs() {
            return List.of(column.toAttribute());
        }
    }

    /**
     * Keeps the docs of {@code on} for which {@code predicate} is true, as the new selection {@code produces}. A filter produces no
     * value: what depends on it is every stage that runs on {@code produces}, or on a selection narrowed from it.
     */
    record Filter(SourcePredicate predicate, Selection on, Selection produces) implements SourceStage {
        @Override
        public AttributeSet inputs() {
            return predicate.expression().references();
        }

        @Override
        public List<Attribute> outputs() {
            return List.of();
        }
    }
}
