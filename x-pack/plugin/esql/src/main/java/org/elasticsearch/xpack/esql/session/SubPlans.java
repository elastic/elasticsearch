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
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.join.PendingSubPlan;
import org.elasticsearch.xpack.esql.plan.logical.join.SubPlanHolder;
import org.elasticsearch.xpack.esql.plan.logical.join.SubPlanJoin;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SortedMap;
import java.util.SortedSet;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.UnaryOperator;

/**
 * An optimized plan split into the main plan and the sub-plans that have to run before it, for a query that runs in phases.
 * <p>
 * Each join that needs a sub-plan (a {@link SubPlanJoin}) gets a {@link SubPlanHolder} in place of its right side, and the right
 * side is kept here under the holder's id. A right side may contain holders of its own, and a sub-plan that is built from the left
 * side of its join shares the holders of that side. Those are the sub-plans it depends on, so the {@link #dependencies() dependencies}
 * between sub-plans are known before any of them runs.
 * <p>
 * The sub-plans then run one at a time: {@link #next()} gives one whose dependencies all have results, and {@link #complete} hands
 * its result to the join that reads its holder. What is kept here is what still has to run, not what already ran.
 * <p>
 * A subquery that the query uses in several joins is a sub-plan for each of them, each with a holder of its own. Only one of them
 * runs: {@link #next()} names the others that are the same query by then, see {@link SubPlan#sharedWith}, and the caller completes
 * each of them with the one result. They are compared when they can run, not when the plan is split, because a rewrite may change
 * one of them and not the other, and because two sub-plans are only the same once the sub-plans inside them have the same results.
 * <p>
 * Holder ids follow the order in which the sub-plans are found, bottom-up, which is also the order they run in: a sub-plan always
 * has a higher id than the ones it depends on.
 */
public final class SubPlans {

    /**
     * A sub-plan that can run now.
     *
     * @param id                    the id of the holder its result goes to
     * @param kind                  see {@link SubPlanJoin#subPlanKind}
     * @param origin                the source of the join that reads the result
     * @param isSubqueryJoin        see {@link SubPlanJoin#isSubqueryJoin}
     * @param resultSentToDataNodes see {@link SubPlanJoin#sendsResultToDataNodes}
     * @param checkCopiedResultSize see {@link SubPlanJoin#checksCopiedResultSize}
     * @param plan                  the plan to run, which has no holders
     * @param sharedWith            the other sub-plans that are the same query as this one, and take its result instead of running
     */
    public record SubPlan(
        int id,
        String kind,
        Source origin,
        boolean isSubqueryJoin,
        boolean resultSentToDataNodes,
        boolean checkCopiedResultSize,
        LogicalPlan plan,
        List<SharedResult> sharedWith
    ) {}

    /**
     * A sub-plan that takes the result of another one, which is the same query.
     *
     * @param id     the id of the holder the result goes to as well
     * @param output the columns of the result as this sub-plan names them, in the order of the result
     */
    public record SharedResult(int id, List<Attribute> output) {}

    /**
     * A sub-plan that has not run: the right side its join had, in which the stub of an {@code INLINE STATS} is still a stub.
     * The plan to run is built from it only when it can run, see {@link SubPlanJoin#subPlan}.
     */
    private static final class Pending {
        private final String kind;
        private final Source origin;
        private final boolean isSubqueryJoin;
        private final boolean resultSentToDataNodes;
        private final boolean checkCopiedResultSize;
        private LogicalPlan rightSide;

        Pending(SubPlanJoin join, LogicalPlan rightSide) {
            this.kind = join.subPlanKind();
            this.origin = join.source();
            this.isSubqueryJoin = join.isSubqueryJoin();
            this.resultSentToDataNodes = join.sendsResultToDataNodes();
            this.checkCopiedResultSize = join.checksCopiedResultSize();
            this.rightSide = rightSide;
        }
    }

    private final SortedMap<Integer, Pending> pending = new TreeMap<>();
    private final Map<Integer, Set<Integer>> dependencies = new HashMap<>();
    private LogicalPlan mainPlan;
    private int nextPhaseId;

    private SubPlans() {}

    /**
     * Splits an optimized plan. A plan without joins that need a sub-plan is its own main plan.
     */
    public static SubPlans of(LogicalPlan optimizedPlan) {
        SubPlans subPlans = new SubPlans();
        subPlans.mainPlan = subPlans.extract(optimizedPlan);
        subPlans.nextPhaseId = subPlans.pending.size();
        return subPlans;
    }

    /**
     * Children are visited before their parent, so the sub-plans inside a right side, and those in the left side of the same join,
     * are extracted, and get their ids, before the right side itself.
     */
    private LogicalPlan extract(LogicalPlan plan) {
        if (plan.anyMatch(p -> p instanceof SubPlanJoin) == false) {
            return plan;
        }
        LogicalPlan extracted = plan.transformUp(LogicalPlan.class, p -> {
            if (p instanceof SubPlanJoin join && join.right() instanceof SubPlanHolder == false && join.needsSubPlan()) {
                int id = pending.size();
                LogicalPlan rightSide = join.right();
                pending.put(id, new Pending(join, rightSide));
                dependencies.put(id, Collections.unmodifiableSortedSet(holderIds(join.subPlan(rightSide))));
                return join.replaceRight(new SubPlanHolder(rightSide.source(), id, rightSide.output(), inputs(join, rightSide)));
            }
            return p;
        });
        extracted.setOptimized();
        return extracted;
    }

    /**
     * The attributes of the join's left side that its right side reads. See {@link SubPlanHolder#inputs}.
     */
    private static List<Attribute> inputs(SubPlanJoin join, LogicalPlan rightSide) {
        if (join.isSubqueryJoin()) {
            return List.of();
        }
        AttributeSet leftOutput = join.left().outputSet();
        AttributeSet.Builder inputs = AttributeSet.builder();
        rightSide.forEachDown(p -> {
            for (Attribute reference : p.references()) {
                if (leftOutput.contains(reference)) {
                    inputs.add(reference);
                }
            }
        });
        return List.copyOf(inputs.build());
    }

    private static SortedSet<Integer> holderIds(LogicalPlan plan) {
        SortedSet<Integer> ids = new TreeSet<>();
        plan.forEachDown(SubPlanHolder.class, holder -> ids.add(holder.id()));
        return ids;
    }

    /**
     * The main plan as it is now. It can be mapped and run once {@link #next()} returns {@code null}.
     */
    public LogicalPlan mainPlan() {
        return mainPlan;
    }

    /**
     * For each sub-plan, by holder id, the ids of the sub-plans whose results it needs before it can run, as they were when the
     * plan was split.
     */
    public Map<Integer, Set<Integer>> dependencies() {
        return Collections.unmodifiableMap(dependencies);
    }

    /**
     * An id for a phase that has no holder, which no holder and no other such phase has.
     */
    public int newPhaseId() {
        return nextPhaseId++;
    }

    /**
     * The next sub-plan to run, or {@code null} when the main plan waits for none.
     * <p>
     * Only a sub-plan that the main plan still waits for, directly or through another sub-plan, is returned: a rewrite between two
     * sub-plans may have removed the join that would have read a result.
     */
    @Nullable
    public SubPlan next() {
        Map<Integer, LogicalPlan> runnable = new TreeMap<>();
        Map<Integer, SubPlanJoin> readers = new HashMap<>();
        Deque<Integer> toVisit = new ArrayDeque<>();
        collectReaders(mainPlan, readers, toVisit);
        while (toVisit.isEmpty() == false) {
            int id = toVisit.poll();
            Pending subPlan = pending.get(id);
            if (subPlan == null) {
                throw new IllegalStateException("no sub-plan for holder [" + id + "]");
            }
            LogicalPlan plan = readers.get(id).subPlan(subPlan.rightSide);
            if (collectReaders(plan, readers, toVisit) == false) {
                runnable.put(id, plan);
            }
        }
        if (runnable.isEmpty()) {
            if (readers.isEmpty() == false) {
                throw new IllegalStateException("sub-plans " + readers.keySet() + " wait for each other");
            }
            return null;
        }
        var first = runnable.entrySet().iterator().next();
        Pending subPlan = pending.get(first.getKey());
        LogicalPlan plan = first.getValue();
        plan.setOptimized();
        return new SubPlan(
            first.getKey(),
            subPlan.kind,
            subPlan.origin,
            subPlan.isSubqueryJoin,
            subPlan.resultSentToDataNodes,
            subPlan.checkCopiedResultSize,
            plan,
            sharedWith(first.getKey(), runnable)
        );
    }

    /**
     * The sub-plans that can run now and are the same query as the one with the given id.
     * <p>
     * Only a subquery is shared: the sub-plan of an {@code INLINE STATS} is built from the left side of its join. The result is also
     * built in another way for a join that sends it to the data nodes, and its size is checked for some joins only, so it is shared
     * only between joins that agree on both.
     */
    private List<SharedResult> sharedWith(int id, Map<Integer, LogicalPlan> runnable) {
        Pending subPlan = pending.get(id);
        LogicalPlan plan = runnable.get(id);
        if (subPlan.isSubqueryJoin == false || SameQuery.runsOnceForAll(plan) == false) {
            return List.of();
        }
        List<SharedResult> shared = new ArrayList<>();
        for (Map.Entry<Integer, LogicalPlan> entry : runnable.entrySet()) {
            Pending other = pending.get(entry.getKey());
            if (entry.getKey() != id
                && other.isSubqueryJoin
                && other.resultSentToDataNodes == subPlan.resultSentToDataNodes
                && other.checkCopiedResultSize == subPlan.checkCopiedResultSize
                && SameQuery.exceptIds(plan, entry.getValue())) {
                shared.add(new SharedResult(entry.getKey(), entry.getValue().output()));
            }
        }
        return shared;
    }

    /**
     * Records the joins of {@code plan} that read a holder, and queues the holders seen for the first time.
     *
     * @return whether the plan has any holder
     */
    private static boolean collectReaders(LogicalPlan plan, Map<Integer, SubPlanJoin> readers, Deque<Integer> toVisit) {
        boolean[] found = new boolean[1];
        plan.forEachDown(p -> {
            if (p instanceof SubPlanJoin join && join.right() instanceof SubPlanHolder holder) {
                found[0] = true;
                if (readers.putIfAbsent(holder.id(), join) == null) {
                    toVisit.add(holder.id());
                }
            }
        });
        return found[0];
    }

    /**
     * Hands the result of a sub-plan to the join that reads its holder, which rewrites itself with it.
     */
    public void complete(int id, LocalRelation result, SubPlanJoin.ResultContext context) {
        if (pending.remove(id) == null) {
            throw new IllegalStateException("no sub-plan for holder [" + id + "]");
        }
        int[] readers = new int[1];
        rewritePieces(plan -> plan.transformUp(LogicalPlan.class, p -> {
            if (p instanceof SubPlanJoin join && join.right() instanceof SubPlanHolder holder && holder.id() == id) {
                // A join may release the page of the result, or swap it for another, so a second join cannot read the same one.
                // Joins that share a result each have a holder, and get a page of their own, see SubPlan#sharedWith.
                if (readers[0]++ > 0) {
                    throw new IllegalStateException("more than one join reads the result of sub-plan [" + id + "]");
                }
                return join.withSubPlanResult(result, context);
            }
            return p;
        }));
    }

    /**
     * Rewrites the plan the query was split from, as it is now: the main plan with every sub-plan that has not run back on the right
     * side of its join.
     * <p>
     * The rewrite sees one plan, because what it may do to a sub-plan depends on the rest: a column of a sub-plan can only be pruned
     * when nothing above its join reads it, and a join whose sub-plan adds no column can be removed with it. The plan is then split
     * again, and each sub-plan keeps its id. A sub-plan whose join the rewrite removed stays behind without a reader, and
     * {@link #next()} does not return it.
     */
    public void rewrite(UnaryOperator<LogicalPlan> rewrite) {
        LogicalPlan rewritten = rewrite.apply(join(mainPlan));
        mainPlan = rewritten.transformUp(LogicalPlan.class, p -> {
            if (p instanceof SubPlanJoin join && join.right() instanceof PendingSubPlan subPlan) {
                // Children are visited before their parent, so the sub-plans inside this one already have their holders back
                LogicalPlan rightSide = subPlan.child();
                Pending pendingSubPlan = pending.get(subPlan.id());
                if (pendingSubPlan == null) {
                    throw new IllegalStateException("no sub-plan for holder [" + subPlan.id() + "]");
                }
                pendingSubPlan.rightSide = rightSide;
                return join.replaceRight(new SubPlanHolder(rightSide.source(), subPlan.id(), rightSide.output(), inputs(join, rightSide)));
            }
            return p;
        });
        if (mainPlan.anyMatch(p -> p instanceof PendingSubPlan)) {
            throw new IllegalStateException("a sub-plan is no longer the right side of a join:\n" + mainPlan);
        }
        mainPlan.setOptimized();
    }

    /**
     * Puts the sub-plans that have not run back in place of their holders, see {@link PendingSubPlan}.
     */
    private LogicalPlan join(LogicalPlan plan) {
        return plan.transformUp(LogicalPlan.class, p -> {
            if (p instanceof SubPlanJoin join && join.right() instanceof SubPlanHolder holder) {
                Pending subPlan = pending.get(holder.id());
                if (subPlan == null) {
                    throw new IllegalStateException("no sub-plan for holder [" + holder.id() + "]");
                }
                return join.replaceRight(new PendingSubPlan(holder.source(), holder.id(), join(subPlan.rightSide)));
            }
            return p;
        });
    }

    /**
     * Rewrites the main plan and every sub-plan that has not run, one by one. This is for a rewrite of single nodes: each piece is
     * rewritten without the others, with holders where they meet.
     */
    private void rewritePieces(UnaryOperator<LogicalPlan> rewrite) {
        mainPlan = rewrite.apply(mainPlan);
        mainPlan.setOptimized();
        for (Pending subPlan : pending.values()) {
            subPlan.rightSide = rewrite.apply(subPlan.rightSide);
        }
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder("SubPlans[pending=").append(pending.keySet()).append(", dependencies={");
        String separator = "";
        for (int id : pending.keySet()) {
            sb.append(separator).append(id).append("<-").append(dependencies.get(id));
            separator = ", ";
        }
        return sb.append("}]").toString();
    }
}
