/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.session;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.expression.function.fulltext.FullTextFunction;
import org.elasticsearch.xpack.esql.plan.logical.Fork;
import org.elasticsearch.xpack.esql.plan.logical.InlineStats;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.MergePlan;
import org.elasticsearch.xpack.esql.plan.logical.PipelineBreaker;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.SharedPrefix;
import org.elasticsearch.xpack.esql.plan.logical.SharedPrefixRef;
import org.elasticsearch.xpack.esql.plan.logical.join.SubPlanJoin;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas.ForkSharePrefix;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import java.util.function.UnaryOperator;

/**
 * Makes the branches of a {@code FORK} that start with the same plan read it once.
 * <p>
 * {@code FROM events | WHERE ... | STATS ... BY session.id | FORK (SORT ... | LIMIT 25) (STATS ... BY browser) ...} has a copy of
 * everything before the {@code FORK} in each branch, and reads the source once for each. Two steps change that, one on each side of
 * the optimizer:
 * <ol>
 *   <li>{@link #share} runs on the analyzed plan. Where the branches have a plan in common, the largest one that is worth sharing
 *       (see {@link ForkSharePrefix}), each branch gets a {@link SharedPrefixRef} in its place and the plan is kept as a
 *       {@link SharedPrefix}. It cannot be done later: the optimizer prunes the columns each branch does not read, and pushes the
 *       filters and limits that follow into each branch, so the copies stop being the same.</li>
 *   <li>{@link #optimizePrefixes} runs on the optimized plan. The prefix is optimized once, on its own, as the query that returns the
 *       columns that any of the branches reads.</li>
 * </ol>
 * Executing the shared plan once and giving its rows to every branch is done by {@code SubPlansExecutor}.
 */
final class SharedForkPrefix {

    private SharedForkPrefix() {}

    /**
     * Gives each branch of the {@code FORK} in {@code analyzed}, if there is one and its branches have a plan in common that
     * {@code mode} allows to share, a reference to that plan in place of it.
     */
    static LogicalPlan share(LogicalPlan analyzed, ForkSharePrefix mode) {
        if (mode == ForkSharePrefix.OFF || analyzed.anyMatch(Fork.class::isInstance) == false) {
            return analyzed;
        }
        int[] shared = new int[1];
        LogicalPlan result = analyzed.transformDown(Fork.class, fork -> shareBranches(fork, mode, shared));
        if (shared[0] == 0) {
            return analyzed;
        }
        result.setAnalyzed();
        result.setPreOptimized();
        return result;
    }

    private static Fork shareBranches(Fork fork, ForkSharePrefix mode, int[] shared) {
        List<LogicalPlan> branches = fork.children();
        if (branches.size() < 2) {
            return fork;
        }
        // INLINE STATS runs in phases, see canRun, and wants an aggregation for a child, which a reference is not
        if (branches.stream().anyMatch(branch -> branch.anyMatch(InlineStats.class::isInstance))) {
            return fork;
        }
        List<List<LogicalPlan>> spines = new ArrayList<>(branches.size());
        for (LogicalPlan branch : branches) {
            spines.add(spine(branch));
        }
        // From the top of the first branch down, so that the plan that is shared is the largest one
        for (LogicalPlan candidate : spines.getFirst()) {
            if (canShare(candidate, mode) == false) {
                continue;
            }
            List<LogicalPlan> matches = new ArrayList<>(branches.size());
            matches.add(candidate);
            int key = SameQuery.key(candidate);
            for (int i = 1; i < branches.size(); i++) {
                LogicalPlan match = find(spines.get(i), candidate, key);
                if (match == null) {
                    break;
                }
                matches.add(match);
            }
            if (matches.size() == branches.size()) {
                shared[0]++;
                return replace(fork, candidate, matches, shared[0]);
            }
        }
        return fork;
    }

    /**
     * The nodes of a branch from its root down, following the first child. A plan that two branches share is somewhere on that path,
     * and where it is differs, as one branch may have more commands above it than another.
     */
    private static List<LogicalPlan> spine(LogicalPlan branch) {
        List<LogicalPlan> spine = new ArrayList<>();
        LogicalPlan node = branch;
        while (true) {
            spine.add(node);
            if (node.children().isEmpty() || node instanceof MergePlan) {
                return spine;
            }
            node = node.children().getFirst();
        }
    }

    private static boolean canShare(LogicalPlan candidate, ForkSharePrefix mode) {
        // a bare relation is read by each branch just the same, and is where a branch pushes its own filter to
        if (candidate.children().isEmpty()) {
            return false;
        }
        // A prefix that only reads and filters an index is read by each branch just the same, and each pushes its own filters and
        // aggregations to the shards, which a shared plan could not: sharing it is slower, see ForkSharePrefix.
        if (candidate.anyMatch(PipelineBreaker.class::isInstance) == false) {
            return false;
        }
        // The results of the plan are the only thing the branches get, so everything the plan needs must be in it and nothing it
        // needs can come from another phase. And two runs of a random plan are two draws, one run is not the same query.
        return SameQuery.runsOnceForAll(candidate)
            && candidate.anyMatch(
                p -> p instanceof SubPlanJoin || p instanceof InlineStats || p instanceof MergePlan || p instanceof SharedPrefixRef
            ) == false;
    }

    private static LogicalPlan find(List<LogicalPlan> spine, LogicalPlan candidate, int key) {
        for (LogicalPlan node : spine) {
            if (SameQuery.key(node) == key && SameQuery.exceptIds(candidate, node)) {
                return node;
            }
        }
        return null;
    }

    private static Fork replace(Fork fork, LogicalPlan candidate, List<LogicalPlan> matches, int ordinal) {
        SharedPrefix prefix = new SharedPrefix("fork_prefix_" + ordinal, candidate);
        List<LogicalPlan> branches = new ArrayList<>(matches.size());
        for (int i = 0; i < matches.size(); i++) {
            LogicalPlan match = matches.get(i);
            // The branch goes on with its own attributes for the rows, so that nothing above the prefix changes.
            SharedPrefixRef ref = new SharedPrefixRef(match.source(), prefix, match.output());
            branches.add(fork.children().get(i).transformDown(node -> node == match ? ref : node));
        }
        return fork.replaceChildren(branches);
    }

    /**
     * Whether a plan that has shared prefixes can run as it is. If not, it has to run with every branch reading its own copy, which is
     * what the plan was before {@link #share}.
     * <ul>
     *   <li>A plan with a join that runs a sub-plan ({@code INLINE STATS}, an {@code IN} subquery, a {@code JOIN} on a subquery) runs
     *       in phases, and the sub-plan is built from the left side of its join, which would hold a prefix that is not in the plan.</li>
     *   <li>A full text function reads the documents of an index. The rows of a prefix come from an exchange on the coordinator, and
     *       have no documents behind them.</li>
     * </ul>
     */
    static boolean canRun(LogicalPlan optimized) {
        if (optimized.anyMatch(SubPlanJoin.class::isInstance)) {
            return false;
        }
        boolean[] indexBound = new boolean[1];
        optimized.forEachDown(Fork.class, fork -> {
            for (LogicalPlan branch : fork.children()) {
                branch.forEachDown(node -> {
                    if (node instanceof SharedPrefixRef == false
                        && node.expressions().stream().anyMatch(e -> e.anyMatch(FullTextFunction.class::isInstance))) {
                        indexBound[0] = true;
                    }
                });
            }
        });
        return indexBound[0] == false;
    }

    /**
     * Optimizes the shared plans of an optimized plan. Each is optimized once, as a query of its own that returns the columns that
     * some branch reads, which is what lets the optimizer drop the rest from it. Those are the columns a branch refers to, or has
     * in its output for the {@code FORK} to take. The references are cut to the same columns.
     *
     * @param optimize the logical optimizer
     * @return the plan, or {@code null} if a prefix cannot run as it is, because it has a join that runs a sub-plan (an {@code IN}
     *         subquery, say, which is not known until the optimizer has rewritten the plan). The caller then runs the plan
     *         it had before {@link #share}.
     */
    @Nullable
    static LogicalPlan optimizePrefixes(LogicalPlan optimized, UnaryOperator<LogicalPlan> optimize) {
        if (optimized.anyMatch(SharedPrefixRef.class::isInstance) == false) {
            return optimized;
        }
        Map<String, SharedPrefix> prefixes = new HashMap<>();
        Map<String, TreeSet<Integer>> used = new HashMap<>();
        optimized.forEachDown(Fork.class, fork -> {
            for (LogicalPlan branch : fork.children()) {
                AttributeSet.Builder read = AttributeSet.builder();
                branch.forEachDown(node -> {
                    if (node instanceof SharedPrefixRef == false) {
                        read.addAll(node.references());
                    }
                });
                read.addAll(branch.output());
                AttributeSet readSet = read.build();
                branch.forEachDown(SharedPrefixRef.class, ref -> {
                    prefixes.putIfAbsent(ref.prefix().id(), ref.prefix());
                    TreeSet<Integer> columns = used.computeIfAbsent(ref.prefix().id(), id -> new TreeSet<>());
                    for (int i = 0; i < ref.output().size(); i++) {
                        if (readSet.contains(ref.output().get(i))) {
                            columns.add(i);
                        }
                    }
                });
            }
        });

        Map<String, SharedPrefix> optimizedPrefixes = new HashMap<>();
        Map<String, List<Integer>> kept = new HashMap<>();
        for (Map.Entry<String, SharedPrefix> entry : prefixes.entrySet()) {
            LogicalPlan plan = entry.getValue().plan();
            List<Attribute> output = plan.output();
            List<Integer> columns = new ArrayList<>(used.get(entry.getKey()));
            if (columns.isEmpty()) {
                // The rows are only counted. A page needs a column.
                columns.add(0);
            }
            if (columns.size() < output.size()) {
                List<Attribute> projected = new ArrayList<>(columns.size());
                for (int column : columns) {
                    projected.add(output.get(column));
                }
                plan = new Project(plan.source(), plan, projected);
                plan.setAnalyzed();
                plan.setPreOptimized();
            }
            kept.put(entry.getKey(), columns);
            LogicalPlan optimizedPrefix = optimize.apply(plan);
            if (optimizedPrefix.anyMatch(SubPlanJoin.class::isInstance)) {
                return null;
            }
            optimizedPrefixes.put(entry.getKey(), entry.getValue().withPlan(optimizedPrefix));
        }

        LogicalPlan result = optimized.transformUp(SharedPrefixRef.class, ref -> {
            String id = ref.prefix().id();
            List<Integer> columns = kept.get(id);
            if (columns == null) {
                return ref;
            }
            List<Attribute> output = new ArrayList<>(columns.size());
            for (int column : columns) {
                output.add(ref.output().get(column));
            }
            return new SharedPrefixRef(ref.source(), optimizedPrefixes.get(id), output);
        });
        result.setOptimized();
        return result;
    }
}
