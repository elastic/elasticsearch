/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.planner.source;

import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.xpack.esql.core.expression.Attribute;

import java.util.ArrayList;
import java.util.List;

/**
 * Illustrative, not wired: see {@code README.md} in this package.
 * <p>
 * The computation that runs inside a source. The unit it works with is a value on a selection of docs: every stage reads values on
 * one {@link Selection}, a filter narrows a selection into a new one, and the {@link SourceOutput} says which selection leaves the
 * source and how. The stages are the only source of truth: what the plan loads, what it computes and which stage depends on which
 * are derived from them, not kept beside them.
 * <p>
 * It describes a part of a physical plan, not a second physical plan: it reads and produces the same {@link Attribute}s as the plan
 * around it, and lives on the existing source node. It is built on the data node during local physical optimization, so it has no
 * wire format.
 *
 * @param query        the Lucene query that selects {@link Selection#ALL}, as {@code EsQueryExec} holds it today
 * @param stages       in an order the planner declared legal: a stage comes after the stages that produce the values and the
 *                     selection it reads. The compiler may reorder stages only where that stays true
 * @param output       what leaves the source
 * @param requirements what the plan above needs from the source
 */
public record SourcePlan(QueryBuilder query, List<SourceStage> stages, SourceOutput output, ExecutionRequirements requirements) {
    public SourcePlan {
        stages = List.copyOf(stages);
    }

    /**
     * A set of docs, named for planning. At runtime there is one selection per window that each filter narrows in place, so a
     * selection is a point in that sequence, not a separate set of docs. The branches of a predicate fork and rejoin selections
     * inside one {@link SourceStage.Filter}, where no other stage can see them.
     */
    public record Selection(int id) {
        /** The docs the source's Lucene query selects. */
        public static final Selection ALL = new Selection(0);
    }

    /** The stage that computes {@code value}, or {@code null} when the source loads it. */
    public SourceStage.Compute producer(Attribute value) {
        for (SourceStage stage : stages) {
            if (stage instanceof SourceStage.Compute compute && compute.column().toAttribute().semanticEquals(value)) {
                return compute;
            }
        }
        return null;
    }

    /** The fields the plan loads. */
    public List<Attribute> loaded() {
        List<Attribute> loaded = new ArrayList<>();
        for (SourceStage stage : stages) {
            if (stage instanceof SourceStage.Load load) {
                loaded.add(load.field());
            }
        }
        return loaded;
    }

    /** Whether every doc of {@code inner} is a doc of {@code outer}: {@code inner} is {@code outer} or a filter narrowed it from it. */
    public boolean within(Selection inner, Selection outer) {
        Selection at = inner;
        while (at.equals(outer) == false) {
            at = narrowedFrom(at);
            if (at == null) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether every computed value covers its consumers: each stage that reads it runs on a selection within the one it was
     * computed on. A loaded field the source can load again for docs it did not load it for; a computed value it cannot, so a plan
     * that breaks this rule is invalid, not just slower.
     */
    public boolean computedValuesCoverTheirConsumers() {
        for (SourceStage stage : stages) {
            for (Attribute input : stage.inputs()) {
                SourceStage.Compute producer = producer(input);
                if (producer != null && within(stage.on(), producer.on()) == false) {
                    return false;
                }
            }
        }
        return output.columns().stream().map(this::producer).allMatch(p -> p == null || within(output.on(), p.on()));
    }

    private Selection narrowedFrom(Selection selection) {
        for (SourceStage stage : stages) {
            if (stage instanceof SourceStage.Filter filter && filter.produces().equals(selection)) {
                return filter.on();
            }
        }
        return null;
    }
}
