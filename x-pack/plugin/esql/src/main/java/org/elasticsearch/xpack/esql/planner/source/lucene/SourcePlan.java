/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.planner.source.lucene;

import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.NameId;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Illustrative, not wired: see {@code README.md} in this package.
 * <p>
 * The computation that runs inside a source. The unit it works with is a value on a selection of docs: every stage reads values on
 * one {@link Selection}, a filter narrows a selection into a new one, and the {@link SourceOutput} says which selection leaves the
 * source and how. The stages are the only source of truth: what the plan loads, what it computes and which stage depends on which
 * are derived from them, not kept beside them.
 * <p>
 * A plan is immutable, and valid by construction: the constructor rejects a plan that breaks any rule below, so the compiler never
 * sees an invalid one.
 * <ul>
 *     <li>every stage runs on {@link Selection#ALL} or on a selection an earlier filter produced, and no selection is produced twice;</li>
 *     <li>every value is produced once, by a {@link SourceStage.Load} or a {@link SourceStage.Compute}, before any stage reads it;</li>
 *     <li>a computed value covers every stage and output that reads it: they run on a selection within the one it was computed on.
 *     A loaded field the source can load again for docs it did not load it for; a computed value it cannot;</li>
 *     <li>every column of the output is produced, and the output runs on a known selection.</li>
 * </ul>
 * <p>
 * A stage is known by its index in {@link #stages()}. The compiler carries that index into the runtime stage it builds, and the
 * profile reports against it, so what the profile shows maps back to the plan.
 * <p>
 * It describes a part of a physical plan, not a second physical plan: it reads and produces the same {@link Attribute}s as the plan
 * around it, and lives on the existing source node. It is built on the data node during local physical optimization, so it has no
 * wire format.
 *
 * @param query        the Lucene query that selects {@link Selection#ALL}, as {@code EsQueryExec} holds it today
 * @param stages       in an order the planner declared legal. The compiler may reorder stages only where the rules above still hold
 * @param output       what leaves the source
 * @param requirements what the plan above needs from the source
 */
public record SourcePlan(QueryBuilder query, List<SourceStage> stages, SourceOutput output, ExecutionRequirements requirements) {
    public SourcePlan {
        Objects.requireNonNull(query);
        stages = List.copyOf(stages);
        Objects.requireNonNull(output);
        Objects.requireNonNull(requirements);
        validate(stages, output);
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
            if (stage instanceof SourceStage.Compute compute && compute.column().id().equals(value.id())) {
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

    private static void validate(List<SourceStage> stages, SourceOutput output) {
        Map<Selection, Selection> narrowedFrom = new HashMap<>();
        Set<NameId> produced = new HashSet<>();
        Map<NameId, Selection> computedOn = new HashMap<>();
        for (SourceStage stage : stages) {
            check(known(narrowedFrom, stage.on()), stage, "runs on a selection no earlier filter produced");
            for (Attribute input : stage.inputs()) {
                check(produced.contains(input.id()), stage, "reads [" + input + "] before a stage produces it");
                check(covers(narrowedFrom, computedOn, input, stage.on()), stage, "reads [" + input + "] where it was not computed");
            }
            for (Attribute value : stage.outputs()) {
                check(produced.add(value.id()), stage, "produces [" + value + "] a second time");
            }
            switch (stage) {
                case SourceStage.Compute compute -> computedOn.put(compute.column().id(), compute.on());
                case SourceStage.Filter filter -> check(
                    filter.produces().equals(Selection.ALL) == false && narrowedFrom.put(filter.produces(), filter.on()) == null,
                    stage,
                    "produces a selection a second time"
                );
                case SourceStage.Load load -> {
                }
            }
        }
        check(known(narrowedFrom, output.on()), output, "runs on a selection no filter produced");
        for (Attribute column : output.columns()) {
            check(produced.contains(column.id()), output, "reads [" + column + "], which no stage produces");
            check(covers(narrowedFrom, computedOn, column, output.on()), output, "reads [" + column + "] where it was not computed");
        }
    }

    private static boolean known(Map<Selection, Selection> narrowedFrom, Selection selection) {
        return selection.equals(Selection.ALL) || narrowedFrom.containsKey(selection);
    }

    /** Whether {@code value} is loaded, or computed on a selection {@code on} is within. */
    private static boolean covers(
        Map<Selection, Selection> narrowedFrom,
        Map<NameId, Selection> computedOn,
        Attribute value,
        Selection on
    ) {
        Selection computed = computedOn.get(value.id());
        Selection at = on;
        while (computed != null && at.equals(computed) == false) {
            at = narrowedFrom.get(at);
            if (at == null) {
                return false;
            }
        }
        return true;
    }

    private static void check(boolean valid, Object what, String problem) {
        if (valid == false) {
            throw new IllegalArgumentException("[" + what + "] " + problem);
        }
    }
}
