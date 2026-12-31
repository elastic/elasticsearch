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
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.NonDeterministic;
import org.elasticsearch.xpack.esql.expression.function.fulltext.FullTextFunction;
import org.elasticsearch.xpack.esql.expression.predicate.Predicates;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.Fork;
import org.elasticsearch.xpack.esql.plan.logical.InlineStats;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.MergePlan;
import org.elasticsearch.xpack.esql.plan.logical.PipelineBreaker;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.SharedPrefixRef;
import org.elasticsearch.xpack.esql.plan.logical.WithSharedPrefix;
import org.elasticsearch.xpack.esql.plan.logical.join.SubPlanJoin;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas.ForkSharePrefix;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.UnaryOperator;

/**
 * Makes {@code FORK} branches that start with the same plan read it once.
 * <p>
 * Two steps surround the logical optimizer:
 * <ol>
 *   <li>{@link #share} runs on the pre-optimized plan. Subsets of ≥2 branches within a {@code FORK} that share a bounded prefix
 *       get {@link SharedPrefixRef} leaves in place of that prefix, and the unoptimized prefix plans are returned alongside the
 *       rewritten plan in {@link Shared}. Extracting before optimization preserves structural equality before per-branch column
 *       pruning and pushdowns diverge the copies.</li>
 *   <li>{@link #optimizePrefixes} runs on the optimized consumer plan. Each shared prefix is narrowed to the union of columns
 *       read by its branches, receives the disjunction of per-branch filters directly above its references (when every referencing
 *       branch has one), is optimized once on its own, and is attached as a real child via {@link WithSharedPrefix}.</li>
 * </ol>
 * Executing each shared plan once and broadcasting its pages to its consumer branches is done by {@code SubPlansExecutor}.
 */
final class SharedForkPrefix {

    /**
     * Result of {@link #share}: the rewritten plan (with {@link SharedPrefixRef} leaves) and the unoptimized prefix plans
     * keyed by prefix id. When nothing was shared, {@code plan} is the original input and {@code prefixes} is empty.
     */
    record Shared(LogicalPlan plan, Map<String, LogicalPlan> prefixes) {
        boolean hasShared() {
            return prefixes.isEmpty() == false;
        }
    }

    private SharedForkPrefix() {}

    /**
     * Extracts shared prefixes from {@code FORK} nodes in {@code analyzed} when {@code mode} allows it.
     * Bails out upfront for plans already known to be incompatible (e.g. {@link SubPlanJoin}) so the caller does not pay
     * for a wasted logical optimization pass.
     */
    static Shared share(LogicalPlan analyzed, ForkSharePrefix mode) {
        if (mode == ForkSharePrefix.OFF
            || analyzed.anyMatch(Fork.class::isInstance) == false
            || analyzed.anyMatch(SubPlanJoin.class::isInstance)) {
            return new Shared(analyzed, Map.of());
        }
        Map<String, LogicalPlan> prefixes = new LinkedHashMap<>();
        LogicalPlan result = analyzed.transformDown(Fork.class, fork -> shareBranches(fork, mode, prefixes));
        if (prefixes.isEmpty()) {
            return new Shared(analyzed, Map.of());
        }
        result.setAnalyzed();
        result.setPreOptimized();
        return new Shared(result, Map.copyOf(prefixes));
    }

    /**
     * Groups branches within {@code fork} that share a bounded prefix (≥2 branches per group).
     * Picks the candidate prefix that covers the largest number of unassigned branches (breaking ties in favor of the
     * largest/highest prefix on the spine) so that branches sharing a common aggregation with different per-branch filters
     * share one scan rather than splitting into multiple smaller groups.
     */
    private static Fork shareBranches(Fork fork, ForkSharePrefix mode, Map<String, LogicalPlan> prefixes) {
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

        List<LogicalPlan> rewritten = new ArrayList<>(branches);
        boolean[] assigned = new boolean[branches.size()];
        boolean changed = false;

        for (int i = 0; i < branches.size(); i++) {
            if (assigned[i]) {
                continue;
            }
            LogicalPlan bestCandidate = null;
            List<Integer> bestIndices = null;
            List<LogicalPlan> bestMatches = null;

            for (LogicalPlan candidate : spines.get(i)) {
                if (canShare(candidate, mode) == false) {
                    continue;
                }
                int key = SameQuery.key(candidate);
                List<Integer> indices = new ArrayList<>();
                List<LogicalPlan> matches = new ArrayList<>();
                indices.add(i);
                matches.add(candidate);
                for (int j = i + 1; j < branches.size(); j++) {
                    if (assigned[j]) {
                        continue;
                    }
                    LogicalPlan match = find(spines.get(j), candidate, key);
                    if (match != null) {
                        indices.add(j);
                        matches.add(match);
                    }
                }
                // Prefer the prefix covering the most branches; keep the first (largest) candidate on a tie.
                if (matches.size() >= 2 && (bestMatches == null || matches.size() > bestMatches.size())) {
                    bestCandidate = candidate;
                    bestIndices = indices;
                    bestMatches = matches;
                }
            }

            if (bestCandidate != null) {
                String id = "fork_prefix_" + (prefixes.size() + 1);
                prefixes.put(id, bestCandidate);
                for (int k = 0; k < bestIndices.size(); k++) {
                    int branchIdx = bestIndices.get(k);
                    LogicalPlan match = bestMatches.get(k);
                    SharedPrefixRef ref = new SharedPrefixRef(match.source(), id, match.output());
                    rewritten.set(branchIdx, rewritten.get(branchIdx).transformDown(node -> node == match ? ref : node));
                    assigned[branchIdx] = true;
                }
                changed = true;
            }
        }
        return changed ? fork.replaceChildren(rewritten) : fork;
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

    /**
     * Whether a plan that has shared prefixes can run as it is. If not, it has to run with every branch reading its own copy, which is
     * what the plan was before {@link #share}.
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
     * Optimizes the shared plans extracted by {@link #share} and attaches them to their owning {@link Fork} via
     * {@link WithSharedPrefix} so every subsequent tree walk sees them as real children.
     * <p>
     * Each shared plan is cut to the union of columns read by its referencing branches. When every branch referencing a prefix
     * shares the same deterministic filter directly above its {@link SharedPrefixRef} (for example after constant folding,
     * eval inlining, or {@code PushDownFiltersIntoFork}), that filter is pushed into the shared prefix so it runs once.
     *
     * @param optimized the optimized consumer plan containing {@link SharedPrefixRef} leaves
     * @param rawPrefixes the unoptimized prefix plans from {@link #share}
     * @param optimize the logical optimizer
     * @return the plan with {@link WithSharedPrefix} nodes, or {@code null} if a prefix cannot run shared (e.g. optimizer
     *         turned a join inside it into a {@link SubPlanJoin})
     */
    @Nullable
    static LogicalPlan optimizePrefixes(LogicalPlan optimized, Map<String, LogicalPlan> rawPrefixes, UnaryOperator<LogicalPlan> optimize) {
        if (optimized.anyMatch(SharedPrefixRef.class::isInstance) == false) {
            return optimized;
        }
        Map<String, LogicalPlan> remaining = new LinkedHashMap<>(rawPrefixes);
        boolean[] aborted = new boolean[1];

        LogicalPlan result = optimized.transformUp(Fork.class, fork -> {
            if (aborted[0]) {
                return fork;
            }
            return optimizeForkPrefixes(fork, remaining, optimize, aborted);
        });
        if (aborted[0]) {
            return null;
        }
        // Every surviving SharedPrefixRef must belong to an enclosing WithSharedPrefix.
        if (hasUnboundRef(result)) {
            return null;
        }
        result.setOptimized();
        return result;
    }

    private static LogicalPlan optimizeForkPrefixes(
        Fork fork,
        Map<String, LogicalPlan> remaining,
        UnaryOperator<LogicalPlan> optimize,
        boolean[] aborted
    ) {
        Map<String, TreeSet<Integer>> used = new LinkedHashMap<>();
        Map<String, List<Expression>> branchFilters = new HashMap<>();
        Map<String, Boolean> allBranchesFiltered = new HashMap<>();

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
                String id = ref.prefixId();
                LogicalPlan rawPrefix = remaining.get(id);
                if (rawPrefix == null) {
                    return;
                }
                TreeSet<Integer> columns = used.computeIfAbsent(id, k -> new TreeSet<>());
                for (int i = 0; i < ref.output().size(); i++) {
                    if (readSet.contains(ref.output().get(i))) {
                        columns.add(i);
                    }
                }
                Expression remappedFilter = extractRemappedBranchFilter(branch, ref, rawPrefix);
                if (remappedFilter != null) {
                    allBranchesFiltered.putIfAbsent(id, Boolean.TRUE);
                    branchFilters.computeIfAbsent(id, k -> new ArrayList<>()).add(remappedFilter);
                } else {
                    allBranchesFiltered.put(id, Boolean.FALSE);
                }
            });
        }

        if (used.isEmpty()) {
            return fork;
        }

        LinkedHashMap<String, LogicalPlan> optimizedForFork = new LinkedHashMap<>();
        Map<String, List<Integer>> kept = new HashMap<>();

        for (Map.Entry<String, TreeSet<Integer>> entry : used.entrySet()) {
            String id = entry.getKey();
            LogicalPlan plan = remaining.remove(id);
            List<Attribute> output = plan.output();
            List<Integer> columns = new ArrayList<>(entry.getValue());
            if (columns.isEmpty() && output.isEmpty() == false) {
                // The rows are only counted. A page needs a column.
                columns.add(0);
            }
            if (Boolean.TRUE.equals(allBranchesFiltered.get(id))) {
                List<Expression> filters = branchFilters.get(id);
                if (filters != null && filters.isEmpty() == false) {
                    Set<Expression> unique = new LinkedHashSet<>(filters);
                    // Only push when every branch shares the exact same filter: a synthetic OR above an Aggregate cannot
                    // push to data nodes and can regress moderate-selectivity queries by adding coordinator page compaction.
                    if (unique.size() == 1) {
                        plan = new Filter(plan.source(), plan, unique.iterator().next());
                        plan.setAnalyzed();
                        plan.setPreOptimized();
                    }
                }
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
            kept.put(id, columns);
            LogicalPlan optimizedPrefix = optimize.apply(plan);
            if (optimizedPrefix.anyMatch(SubPlanJoin.class::isInstance)) {
                aborted[0] = true;
                return fork;
            }
            optimizedForFork.put(id, optimizedPrefix);
        }

        Fork rewrittenFork = (Fork) fork.transformUp(SharedPrefixRef.class, ref -> {
            List<Integer> columns = kept.get(ref.prefixId());
            if (columns == null) {
                return ref;
            }
            List<Attribute> output = new ArrayList<>(columns.size());
            for (int column : columns) {
                output.add(ref.output().get(column));
            }
            return new SharedPrefixRef(ref.source(), ref.prefixId(), output);
        });
        WithSharedPrefix wrapped = new WithSharedPrefix(fork.source(), rewrittenFork, optimizedForFork);
        wrapped.setOptimized();
        return wrapped;
    }

    /**
     * Extracts the conjunction of deterministic {@link Filter}s sitting directly above {@code ref} in {@code branch} and remaps
     * their attribute references from {@code ref.output()} to {@code rawPrefix.output()} by position. Returns {@code null} if
     * the branch does not filter {@code ref} directly or references attributes outside {@code ref}.
     */
    @Nullable
    private static Expression extractRemappedBranchFilter(LogicalPlan branch, SharedPrefixRef ref, LogicalPlan rawPrefix) {
        List<Filter> filters = findDirectFiltersAbove(branch, ref);
        if (filters == null || filters.isEmpty()) {
            return null;
        }
        List<Attribute> refOutput = ref.output();
        List<Attribute> prefixOutput = rawPrefix.output();
        if (refOutput.size() != prefixOutput.size()) {
            return null;
        }
        Map<NameId, Attribute> remap = new HashMap<>(refOutput.size() * 2);
        for (int i = 0; i < refOutput.size(); i++) {
            remap.put(refOutput.get(i).id(), prefixOutput.get(i));
        }

        List<Expression> remapped = new ArrayList<>(filters.size());
        for (Filter filter : filters) {
            Expression condition = filter.condition();
            if (condition.anyMatch(e -> e instanceof NonDeterministic || e instanceof FullTextFunction)) {
                return null;
            }
            for (Attribute attr : condition.references()) {
                if (remap.containsKey(attr.id()) == false) {
                    return null;
                }
            }
            Expression rewritten = condition.transformDown(Attribute.class, attr -> remap.getOrDefault(attr.id(), attr));
            remapped.add(rewritten);
        }
        return Predicates.combineAnd(remapped);
    }

    /**
     * Returns consecutive {@link Filter} nodes sitting directly on top of {@code target} along {@code branch}, or {@code null}
     * if {@code target} is not found or has no {@link Filter} directly above it.
     */
    @Nullable
    private static List<Filter> findDirectFiltersAbove(LogicalPlan branch, SharedPrefixRef target) {
        List<LogicalPlan> path = new ArrayList<>();
        if (findPath(branch, target, path) == false) {
            return null;
        }
        // path is [branch, ..., parent, target]; walk backwards from target collecting consecutive Filter parents.
        List<Filter> filters = new ArrayList<>();
        for (int i = path.size() - 2; i >= 0; i--) {
            LogicalPlan parent = path.get(i);
            if (parent instanceof Filter filter) {
                filters.add(filter);
            } else {
                break;
            }
        }
        return filters.isEmpty() ? null : filters;
    }

    private static boolean findPath(LogicalPlan current, SharedPrefixRef target, List<LogicalPlan> path) {
        path.add(current);
        if (current == target) {
            return true;
        }
        // Only walk through consumer nodes; do not cross into another WithSharedPrefix's bound prefixes.
        List<LogicalPlan> children = current instanceof WithSharedPrefix shared ? List.of(shared.consumer()) : current.children();
        for (LogicalPlan child : children) {
            if (findPath(child, target, path)) {
                return true;
            }
        }
        path.removeLast();
        return false;
    }

    private static boolean hasUnboundRef(LogicalPlan plan) {
        return hasUnboundRef(plan, Set.of());
    }

    private static boolean hasUnboundRef(LogicalPlan node, Set<String> bound) {
        if (node instanceof SharedPrefixRef ref) {
            return bound.contains(ref.prefixId()) == false;
        }
        if (node instanceof WithSharedPrefix shared) {
            for (LogicalPlan prefix : shared.prefixes().values()) {
                if (hasUnboundRef(prefix, bound)) {
                    return true;
                }
            }
            Set<String> innerBound = new LinkedHashSet<>(bound);
            innerBound.addAll(shared.prefixes().keySet());
            return hasUnboundRef(shared.consumer(), innerBound);
        }
        for (LogicalPlan child : node.children()) {
            if (hasUnboundRef(child, bound)) {
                return true;
            }
        }
        return false;
    }
}
