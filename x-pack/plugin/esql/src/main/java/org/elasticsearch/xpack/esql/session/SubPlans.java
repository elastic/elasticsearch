/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.session;

import org.elasticsearch.compute.data.Page;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.join.PendingSubPlan;
import org.elasticsearch.xpack.esql.plan.logical.join.SubPlanHolder;
import org.elasticsearch.xpack.esql.plan.logical.join.SubPlanJoin;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalSupplier;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SortedMap;
import java.util.SortedSet;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicReference;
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
 * runs: {@link #next()} names the others that are the same query by then, see {@link SubPlan#sharedWith}, and the caller hands
 * each of them a copy of the one result with {@link #shareResult}. They are compared when they can run, not when the plan is split,
 * because a rewrite may change one of them and not the other, and because two sub-plans are only the same once the sub-plans inside
 * them have the same results.
 * <p>
 * A shared result reaches its join only once the left side of that join has no holder left. What a join becomes depends on its
 * left side: an {@code IN} subquery decides between a filter and a hash join from what that side reads, and the result of a sub-plan
 * in it may still change that, for example by removing a join. A sub-plan's own turn comes only after every sub-plan in the left
 * side of its join has run, so a shared result is never handed over later than the sub-plan would have run, and sooner where that
 * lets other sub-plans become the same query, as the outer ones of a subquery with a subquery of its own.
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
     * @param sharedWith            the ids of the other sub-plans that are the same query as this one, and take its result instead
     *                              of running, see {@link #shareResult}
     */
    public record SubPlan(
        int id,
        String kind,
        Source origin,
        boolean isSubqueryJoin,
        boolean resultSentToDataNodes,
        boolean checkCopiedResultSize,
        LogicalPlan plan,
        List<Integer> sharedWith
    ) {}

    /**
     * The result of another sub-plan, kept for a sub-plan until its turn comes.
     *
     * @param matched the plan this sub-plan would have run when it was found to be the same query as the one that ran. The result
     *                is for that plan only, so the sub-plan must still have this very instance when its turn comes. The plan that
     *                ran is not kept to compare with: its input may be released by then.
     * @param source  the source of the result
     * @param context holds a page of this sub-plan's own on the blocks of the result
     */
    private record SharedResult(LogicalPlan matched, Source source, SubPlanJoin.ResultContext context) {}

    /**
     * The {@link SameQuery#key} of the plan a sub-plan would run, which holds as long as that plan is the same instance.
     */
    private record Key(LogicalPlan plan, int key) {}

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

    private static final Logger logger = LogManager.getLogger(SubPlans.class);

    private final SortedMap<Integer, Pending> pending = new TreeMap<>();
    private final Map<Integer, SharedResult> sharedResults = new HashMap<>();
    /**
     * The plans of the sub-plans that the last {@link #next()} named in {@link SubPlan#sharedWith}, by id.
     */
    private final Map<Integer, LogicalPlan> matched = new HashMap<>();
    private final Map<Integer, Key> keys = new HashMap<>();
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
     * The query as it is now: the main plan with every sub-plan that has not run back on the right side of its join.
     */
    public LogicalPlan query() {
        return join(mainPlan).transformUp(PendingSubPlan.class, PendingSubPlan::child);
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
     * <p>
     * A sub-plan that has a {@link #shareResult shared result} is not returned. It is completed with that result once the left side
     * of its join has no holder left, if its plan is still the one that was compared with the plan that ran. If it is not by the
     * time its turn comes, a rewrite has changed it since, and it runs.
     */
    @Nullable
    public SubPlan next() {
        while (true) {
            Map<Integer, SubPlanJoin> readers = new HashMap<>();
            Map<Integer, LogicalPlan> runnable = runnable(readers);
            if (runnable.isEmpty()) {
                return null;
            }
            if (handOverSharedResult(runnable, readers)) {
                continue;
            }
            var first = runnable.entrySet().iterator().next();
            int id = first.getKey();
            LogicalPlan plan = first.getValue();
            Pending subPlan = pending.get(id);
            plan.setOptimized();
            List<Integer> sharedWith = sharedWith(id, runnable);
            matched.clear();
            for (int shared : sharedWith) {
                matched.put(shared, runnable.get(shared));
            }
            return new SubPlan(
                id,
                subPlan.kind,
                subPlan.origin,
                subPlan.isSubqueryJoin,
                subPlan.resultSentToDataNodes,
                subPlan.checkCopiedResultSize,
                plan,
                sharedWith
            );
        }
    }

    /**
     * Completes the first sub-plan that can run, has a shared result, and whose join can take it now.
     *
     * @return whether the plan changed
     */
    private boolean handOverSharedResult(Map<Integer, LogicalPlan> runnable, Map<Integer, SubPlanJoin> readers) {
        if (sharedResults.isEmpty()) {
            return false;
        }
        // The left sides of the joins in one plan are inside each other, so what is known of one is kept for the next
        Map<LogicalPlan, Boolean> hasHolder = new IdentityHashMap<>();
        boolean first = true;
        for (Map.Entry<Integer, LogicalPlan> entry : runnable.entrySet()) {
            int id = entry.getKey();
            SharedResult shared = sharedResults.get(id);
            // The first one's turn has come, and the left side of its join has no holder: those have lower ids
            if (shared != null && (first || hasHolder(readers.get(id).left(), hasHolder) == false)) {
                LogicalPlan plan = entry.getValue();
                AtomicReference<Page> pageHolder = shared.context.pageHolder();
                if (shared.matched == plan) {
                    sharedResults.remove(id);
                    logger.debug("Sub-plan [{}] takes the result of a sub-plan that ran before, which is the same query", id);
                    complete(id, new LocalRelation(shared.source, plan.output(), LocalSupplier.of(pageHolder.get())), shared.context);
                    return true;
                }
                if (first) {
                    // A rewrite has changed it since the other one ran, and it runs on its own
                    sharedResults.remove(id);
                    Releasables.closeExpectNoException(pageHolder.getAndSet(null));
                }
            }
            first = false;
        }
        return false;
    }

    private static boolean hasHolder(LogicalPlan plan, Map<LogicalPlan, Boolean> known) {
        Boolean hasHolder = known.get(plan);
        if (hasHolder == null) {
            hasHolder = plan instanceof SubPlanHolder;
            for (int i = 0; hasHolder == false && i < plan.children().size(); i++) {
                hasHolder = hasHolder(plan.children().get(i), known);
            }
            known.put(plan, hasHolder);
        }
        return hasHolder;
    }

    /**
     * The sub-plans that can run now, by id, each with the plan it would run. Empty when the main plan waits for none.
     *
     * @param readers filled with the join that reads each holder the main plan waits for, by holder id
     */
    private Map<Integer, LogicalPlan> runnable(Map<Integer, SubPlanJoin> readers) {
        Map<Integer, LogicalPlan> runnable = new TreeMap<>();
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
        if (runnable.isEmpty() && readers.isEmpty() == false) {
            throw new IllegalStateException("sub-plans " + readers.keySet() + " wait for each other");
        }
        return runnable;
    }

    /**
     * The sub-plans that can run now and are the same query as the one with the given id.
     * <p>
     * Only a subquery is shared: the sub-plan of an {@code INLINE STATS} is built from the left side of its join. The result is also
     * built in another way for a join that sends it to the data nodes, and its size is checked for some joins only, so it is shared
     * only between joins that agree on both. A sub-plan that already has a shared result keeps it.
     * <p>
     * Every sub-plan that can run is looked at each time, so the full comparison is kept for those with the same {@link SameQuery#key},
     * and that key is computed again only for a plan that changed.
     */
    private List<Integer> sharedWith(int id, Map<Integer, LogicalPlan> runnable) {
        Pending subPlan = pending.get(id);
        LogicalPlan plan = runnable.get(id);
        if (subPlan.isSubqueryJoin == false || runnable.size() == 1 || SameQuery.runsOnceForAll(plan) == false) {
            return List.of();
        }
        int key = key(id, plan);
        List<Integer> shared = new ArrayList<>();
        for (Map.Entry<Integer, LogicalPlan> entry : runnable.entrySet()) {
            Pending other = pending.get(entry.getKey());
            if (entry.getKey() != id
                && sharedResults.containsKey(entry.getKey()) == false
                && other.isSubqueryJoin
                && other.resultSentToDataNodes == subPlan.resultSentToDataNodes
                && other.checkCopiedResultSize == subPlan.checkCopiedResultSize
                && key(entry.getKey(), entry.getValue()) == key
                && SameQuery.exceptIds(plan, entry.getValue())) {
                shared.add(entry.getKey());
            }
        }
        return shared;
    }

    private int key(int id, LogicalPlan plan) {
        Key key = keys.get(id);
        if (key == null || key.plan != plan) {
            key = new Key(plan, SameQuery.key(plan));
            keys.put(id, key);
        }
        return key.key;
    }

    /**
     * Keeps a result for a sub-plan that {@link SubPlan#sharedWith} named, until its turn comes, see {@link #next()}.
     *
     * @param id      the sub-plan to give the result to
     * @param source  the source of the result
     * @param context the context to complete the sub-plan with, whose page holder holds a page of this sub-plan's own on the blocks
     *                of the result. That page is released here if the sub-plan runs after all, and otherwise by whoever releases
     *                the holder when the query ends.
     */
    public void shareResult(int id, Source source, SubPlanJoin.ResultContext context) {
        if (pending.containsKey(id) == false) {
            throw new IllegalStateException("no sub-plan for holder [" + id + "]");
        }
        LogicalPlan plan = matched.remove(id);
        if (plan == null) {
            throw new IllegalStateException("sub-plan [" + id + "] was not found to be the same query as the one that ran");
        }
        if (sharedResults.putIfAbsent(id, new SharedResult(plan, source, context)) != null) {
            throw new IllegalStateException("sub-plan [" + id + "] already has a shared result");
        }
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
                // Joins that share a result each have a holder, and get a page of their own, see #shareResult.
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
