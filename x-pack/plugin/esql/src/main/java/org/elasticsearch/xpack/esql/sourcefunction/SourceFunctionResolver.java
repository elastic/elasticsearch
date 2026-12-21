/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.sourcefunction;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.ContextPreservingActionListener;
import org.elasticsearch.action.support.RefCountingListener;
import org.elasticsearch.action.support.ThreadedActionListener;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.data.Vector;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.action.PlanningCpuTracker;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.parser.ParsingException;
import org.elasticsearch.xpack.esql.plan.logical.LeafPlan;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedRelation;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedSourceFunctionRelation;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executor;

/**
 * Turns every {@link UnresolvedSourceFunctionRelation} the parser left in a plan into the leaf that reads.
 * <p>
 * The whole of what is common to every source function lives here. Four steps per call — resolve the name, check
 * the shape, run the function's own validation, bind — and what the facility owns on every query's behalf: the
 * ceiling on how many calls one query may make, refusing a returned relation that names a view, and refusing an
 * answer no two places can hold, which is a relation, a block (or the vector its {@code asVector()} returns) or a
 * column id returned twice. It also refuses a function that bound nothing, one that answered with another call,
 * and one whose columns repeat an id.
 * Everything else a particular function needs — a privilege, a round-trip, a collaborator — belongs to that
 * function, not here. Nothing here reads a function's arguments, holds a collaborator, or itself checks a
 * privilege.
 * <p>
 * What it never does is change what a function handed back. A returned leaf is installed as it came. Beyond
 * refusing a leaf that is itself another call, two checks look at its kind, each only because the thing it checks
 * exists on one kind alone: a page where a relation carries one, and a view name where a relation names a pattern.
 * <p>
 * Resolution of the <i>name</i> happens before any of it, so a misspelled function is answered by its own
 * diagnostic at its own position rather than by whatever the next stage would have made of it.
 */
public class SourceFunctionResolver {

    /**
     * The most calls one query may make, counted per place a call appears once views are expanded, since a call
     * under a {@code FORK} is asked once per branch. Calls go out together, so without it one query string could
     * start any number of concurrent requests, and nothing later checks in time: {@code max_branch_count} applies
     * to the optimized plan, after every call has been made. The value is the one already chosen for how wide a
     * parsed plan may get, {@link QueryPragmas#MAX_PARSED_BRANCH_COUNT}.
     */
    static final int MAX_CALLS_PER_QUERY = QueryPragmas.MAX_PARSED_BRANCH_COUNT;

    private final SourceFunctionRegistry registry;
    private final Executor executor;
    private final ThreadContext threadContext;
    private final ViewLookup views;

    /**
     * Which of some index patterns name a view the caller may see, each mapped to that view. View resolution owns
     * the question, through the authorized lookup it also uses to refuse a view as the EQL command's target, so a
     * view the caller cannot read is answered as absent rather than disclosed.
     */
    @FunctionalInterface
    public interface ViewLookup {
        /** For a caller with no views to find. */
        ViewLookup NONE = (patterns, projectRouting, listener) -> listener.onResponse(Map.of());

        void viewsNamedIn(String[] patterns, String projectRouting, ActionListener<Map<String, String>> listener);
    }

    /**
     * @param executor the pool planning continues on. A function may complete its listener from anywhere - a
     *                 transport response arrives on a transport worker, a field-caps handler on
     *                 {@code search_coordination} - and the caller resumes planning on {@code search} and asserts
     *                 it. Making that the facility's business rather than each function's is the difference
     *                 between a contract and a thing every function has to remember.
     * @param threadContext the request's context, for the same reason: a function completing on a thread that never
     *                 had it, such as a storage client's I/O thread, would otherwise resume planning without the
     *                 caller's authentication and headers.
     * @param views    where a returned pattern is checked for naming a view; see {@link #refuseViews}.
     */
    public SourceFunctionResolver(SourceFunctionRegistry registry, Executor executor, ThreadContext threadContext, ViewLookup views) {
        this.registry = registry;
        this.executor = executor;
        this.threadContext = threadContext;
        this.views = views;
    }

    /**
     * Completes {@code listener} with the plan whose source functions have become reading leaves, or with the plan
     * untouched when it has none — which costs one walk and nothing else, so an ordinary query pays almost nothing.
     */
    public void resolveSourceFunctions(
        LogicalPlan parsed,
        ProjectMetadata projectMetadata,
        String projectRouting,
        ActionListener<LogicalPlan> listener
    ) {
        List<UnresolvedSourceFunctionRelation> leaves = new ArrayList<>();
        // Every place a call appears, not every call written: FORK and LET reach one leaf from several parents, and
        // each place is asked on its own, as SourceFunction#toRelation explains.
        parsed.forEachDown(node -> {
            if (node instanceof UnresolvedSourceFunctionRelation leaf) {
                leaves.add(leaf);
            }
        });
        if (leaves.isEmpty()) {
            listener.onResponse(parsed);
            return;
        }
        if (leaves.size() > MAX_CALLS_PER_QUERY) {
            // Before the shape checks below, and before anything is asked: a query this wide has to lose calls
            // whatever is wrong with the ones it has. The position is one of the calls past the ceiling rather
            // than a particular one -- leaves are collected in plan order, and a source list is assembled as
            // [patterns, then the subqueries and calls in written order], so the leaf at this index is not
            // reliably the one a reader would count as the first too many. It is a place in the query to start
            // cutting, not the place.
            listener.onFailure(
                new ParsingException(
                    leaves.get(MAX_CALLS_PER_QUERY).call().source(),
                    "a query may call up to [{}] source functions, found [{}]",
                    MAX_CALLS_PER_QUERY,
                    leaves.size()
                )
            );
            return;
        }

        // Every shape question is settled before any function binds, so a malformed call in a source list is
        // reported as what it is rather than as a failure of whatever the first well-formed call was doing.
        List<SourceFunction> functions = new ArrayList<>(leaves.size());
        try {
            for (UnresolvedSourceFunctionRelation leaf : leaves) {
                SourceFunctionInvocation call = leaf.call();
                SourceFunction function = registry.resolve(call.source(), call.name());
                function.signature().check(call);
                function.validate(call);
                functions.add(function);
            }
        } catch (Exception e) {
            listener.onFailure(e);
            return;
        }

        // One slot per leaf, written by that leaf's bind and by nothing else. The binds below run concurrently, so
        // the alternative is a shared structure and a lock around it; distinct slots of an array need neither,
        // which is why the collection is positional and the lookup substitute needs is built from it afterwards.
        LeafPlan[] relations = new LeafPlan[leaves.size()];
        // What the functions added to the response, read on the thread that completed each one and, in the last
        // slot, on the caller's thread once every bind has started. Restoring the context below keeps only the
        // headers of the thread that completed last, so a warning raised anywhere else would be lost; these are
        // added back once planning resumes, or before the query fails, as AllocationActionListener does both.
        List<Map<String, List<String>>> raised = new ArrayList<>(Collections.nCopies(leaves.size() + 1, null));
        // Forked here and not on the early return above: a query naming no function never leaves the caller's
        // thread, so it pays nothing for this.
        //
        // The rewrite is inside the fork rather than in front of it. The last function to complete releases the
        // last ref, so anything run before the fork runs on that function's thread - a transport worker, for a
        // function backed by a client call - and outside the metering this listener installs. Walking the plan is
        // planning work, so it belongs on the pool planning continues on, which is what the executor names.
        // The caller's context is restored around the continuation, whichever thread released the last ref.
        ActionListener<Void> onPlanningPool = new ThreadedActionListener<>(
            executor,
            new ContextPreservingActionListener<>(
                threadContext.newRestorableContext(true),
                PlanningCpuTracker.inheritMeteredCpu(
                    releasingOnFailure(
                        relations,
                        () -> raised.forEach(this::addResponseHeaders),
                        listener.delegateFailureAndWrap((l, ignored) -> {
                            raised.forEach(this::addResponseHeaders);
                            checkShapes(leaves, functions, relations);
                            refuseViews(
                                functions,
                                relations,
                                projectRouting,
                                l.map(none -> substitute(parsed, leaves, functions, relations))
                            );
                        })
                    )
                )
            )
        );
        try (var refs = new RefCountingListener(onPlanningPool)) {
            for (int i = 0; i < leaves.size(); i++) {
                UnresolvedSourceFunctionRelation leaf = leaves.get(i);
                SourceFunction function = functions.get(i);
                // Concurrently, not in sequence: a source list naming several functions that each need I/O should
                // cost one round-trip's latency rather than one per leaf.
                //
                // ActionListener.run, not a bare call: acquire() takes the ref before toRelation runs, so a function
                // that throws instead of completing would leave the count above zero for good and this method would
                // never answer its own listener. A function is not required to be no-throw, so the facility carries
                // the cost of one that is not.
                //
                // notifyOnce around the ref: a function that completes and THEN throws would otherwise release it
                // twice, answering this listener before the other leaves are bound.
                int slot = i;
                // The headers are read whichever way the function completes: a failed query's response carries the
                // warnings a function raised on its way to failing too.
                ActionListener<LeafPlan> bind = ActionListener.notifyOnce(
                    ActionListener.runBefore(
                        refs.acquire(relation -> relations[slot] = relation),
                        () -> raised.set(slot, threadContext.getResponseHeaders())
                    )
                );
                ActionListener.run(bind, l -> function.toRelation(leaf.call(), leaf.metadataFields(), projectMetadata, l));
            }
            raised.set(leaves.size(), threadContext.getResponseHeaders());
            // This thread's measurement commits only when it closes, and closing refs can hand planning to another
            // thread that runs on to finish() first; GlobExpander checkpoints before its hand-off for the same reason.
            PlanningCpuTracker.checkpointCurrentThread();
        }
    }

    private void addResponseHeaders(Map<String, List<String>> headers) {
        if (headers != null) {
            headers.forEach((key, values) -> values.forEach(value -> threadContext.addResponseHeader(key, value)));
        }
    }

    private static void checkShapes(List<UnresolvedSourceFunctionRelation> leaves, List<SourceFunction> functions, LeafPlan[] relations) {
        // A page is built while the query is planned, so nothing downstream releases one refused here. One on the
        // factory whose breaker is exactly the no-op one holds no reservation; a subclass may count, so any other is
        // released and refused, and first, so that a refusal below does not leave it held either.
        Released released = releaseChargedPages(relations);
        if (released.first() >= 0) {
            IllegalStateException refused = new IllegalStateException(
                "[" + functions.get(released.first()).name() + "] returned a page whose blocks are charged to a circuit breaker"
            );
            if (released.failure() != null) {
                refused.addSuppressed(released.failure());
            }
            throw refused;
        }
        if (released.failure() != null) {
            throw released.failure();
        }
        for (int i = 0; i < leaves.size(); i++) {
            // First, because everything after it dereferences the relation. A function that completes with
            // nothing is an author's mistake, and one worth naming here rather than as a null somewhere later.
            if (relations[i] == null) {
                throw new IllegalStateException("[" + functions.get(i).name() + "] bound no relation for a call in this query");
            }
            if (relations[i] instanceof UnresolvedSourceFunctionRelation) {
                throw new IllegalStateException("[" + leaves.get(i).call().name() + "] returned another source function call");
            }
        }
    }

    /**
     * When a bind fails, or the hand-off to the planning pool is rejected, the shapes are never looked at, so the pages
     * the other functions already returned are released here instead, and the warnings they raised are added back
     * by {@code replayWarnings}, since a failed query's response carries them too.
     */
    private static ActionListener<Void> releasingOnFailure(LeafPlan[] relations, Runnable replayWarnings, ActionListener<Void> delegate) {
        return ActionListener.wrap(delegate::onResponse, e -> {
            replayWarnings.run();
            // The query is failing anyway; a release that fails too must not stop the failure being answered.
            RuntimeException releasing = releaseChargedPages(relations).failure();
            if (releasing != null) {
                e.addSuppressed(releasing);
            }
            delegate.onFailure(e);
        });
    }

    /**
     * Releases every page charged to a circuit breaker, answering the slot of the first, or -1 if there is none, and
     * what went wrong releasing them, if anything.
     * <p>
     * A block is closed once for every place a page holds it, as releasing the page would, so one that
     * {@link Page#projectBlocks} put in a page twice gives back both of its references. A block two pages wrap
     * without either taking a reference is released by its first close, and is skipped after that rather than closed
     * again, as is a block over a vector another block already closed. A block the function already closed cannot be
     * read, so it is skipped and the rest of its page is still released. Every close is attempted whatever exception an
     * earlier one threw.
     */
    private static Released releaseChargedPages(LeafPlan[] relations) {
        int first = -1;
        RuntimeException failure = null;
        // Gathered before any is closed, since reading a page whose block was already closed through another throws.
        List<Block> charged = new ArrayList<>();
        for (int i = 0; i < relations.length; i++) {
            if (relations[i] instanceof LocalRelation local) {
                Page page = local.supplier().peek();
                if (page == null) {
                    continue;
                }
                List<Block> readable = new ArrayList<>(page.getBlockCount());
                for (int b = 0; b < page.getBlockCount(); b++) {
                    try {
                        readable.add(page.getBlock(b));
                    } catch (IllegalStateException e) {
                        failure = ExceptionsHelper.useOrSuppress(failure, e);
                    }
                }
                if (chargedToABreaker(readable)) {
                    charged.addAll(readable);
                    if (first < 0) {
                        first = i;
                    }
                }
            }
        }
        for (Block block : charged) {
            Vector vector = block.asVector();
            if (block.isReleased() == false && (vector == null || vector.isReleased() == false)) {
                try {
                    block.close();
                } catch (RuntimeException e) {
                    failure = ExceptionsHelper.useOrSuppress(failure, e);
                }
            }
        }
        return new Released(first, failure);
    }

    /** The slot of the first charged page, or -1, and what went wrong releasing the charged pages, or null. */
    private record Released(int first, @Nullable RuntimeException failure) {}

    private static boolean chargedToABreaker(List<Block> blocks) {
        for (Block block : blocks) {
            if (block.blockFactory().breaker().getClass() != NoopCircuitBreaker.class) {
                return true;
            }
        }
        return false;
    }

    private static LogicalPlan substitute(
        LogicalPlan parsed,
        List<UnresolvedSourceFunctionRelation> leaves,
        List<SourceFunction> functions,
        LeafPlan[] relations
    ) {
        // Each place a call appears needs its own relation, for the reasons on SourceFunction#toRelation. Refused
        // rather than repaired: freshening ids is the function's business. Keyed by identity, because two calls
        // from one view body carry equal Sources and could compare equal, and collapsing them would install the
        // same attribute ids twice.
        Map<LeafPlan, UnresolvedSourceFunctionRelation> installed = new IdentityHashMap<>(leaves.size());
        for (int i = 0; i < leaves.size(); i++) {
            if (installed.put(relations[i], leaves.get(i)) != null) {
                throw sharedBetweenPlaces(functions.get(i).name(), "relation");
            }
        }
        // Distinct relations can still share blocks or ids: a fresh LocalRelation around a cached page, or a fresh
        // page around a cached block. What is released is a block, and for a vector block also the vector it closes,
        // so both are checked. Keyed to the place rather than the leaf, because one leaf object stands at every place
        // a FORK reached it, and a block repeated within one place's page -- projectBlocks builds such pages -- is
        // not shared.
        Map<Object, Integer> released = new IdentityHashMap<>();
        Map<NameId, Integer> ids = new HashMap<>();
        for (int i = 0; i < leaves.size(); i++) {
            if (relations[i] instanceof LocalRelation local) {
                Page page = local.supplier().peek();
                for (int b = 0; page != null && b < page.getBlockCount(); b++) {
                    Block block = page.getBlock(b);
                    Object vector = block.asVector();
                    for (Object owned : vector == null ? List.of(block) : List.of(block, vector)) {
                        Integer place = released.put(owned, i);
                        if (place != null && place != i) {
                            throw sharedBetweenPlaces(functions.get(i).name(), "block");
                        }
                    }
                }
            }
            for (Attribute attribute : relations[i].output()) {
                Integer place = ids.put(attribute.id(), i);
                if (place != null && place != i) {
                    throw sharedBetweenPlaces(functions.get(i).name(), "column id");
                }
                if (place != null) {
                    throw new IllegalStateException(
                        "source function [" + functions.get(i).name() + "] returned two columns with the same id"
                    );
                }
            }
        }
        // One queue per leaf OBJECT, because that object stands at every place a FORK reached it and the walk
        // below is handed it once per place. Which of its relations goes to which place does not matter -- they
        // are answers to the one call -- so a queue is enough, and nothing depends on the two walks visiting in
        // the same order.
        Map<UnresolvedSourceFunctionRelation, Deque<LeafPlan>> bound = new IdentityHashMap<>(leaves.size());
        for (int i = 0; i < leaves.size(); i++) {
            bound.computeIfAbsent(leaves.get(i), ignored -> new ArrayDeque<>()).add(relations[i]);
        }
        return parsed.transformDown(UnresolvedSourceFunctionRelation.class, leaf -> {
            Deque<LeafPlan> answers = bound.get(leaf);
            LeafPlan relation = answers == null ? null : answers.poll();
            // Thrown rather than asserted: assertions are off in production, where a null would surface later as
            // an NPE naming no function, or as the user's own syntax being reported unresolved. Worded apart from
            // the function-completed-with-null case above, which reads the same from a stack trace and is not the
            // same fault: this one is a leaf the substitution walk reached that the collecting walk did not, so
            // the two walks disagree about the plan rather than a function having answered badly.
            if (relation == null) {
                throw new IllegalStateException("[" + leaf.call().name() + "] reached a call that was never collected");
            }
            return relation;
        });
    }

    /**
     * Refuses a relation that names a view, which is the one thing this resolver's placement cannot serve.
     * <p>
     * A view body is parsed and spliced into the plan before this runs, and that order is deliberate: it is what
     * lets a view body name a source function at all. The cost is here. By the time a function hands a pattern
     * back, the pass that expands views has finished, so a view named in that pattern would never be expanded and
     * the name would be resolved as an index -- leaving the user an unknown-index error about a view they can list.
     * Joining the expansion traversal instead would make it work and is declined on cost and on governance: a view
     * body belongs to a named view, and the settings, identity, privileges and telemetry keyed on that name are
     * things a function's output cannot supply. So this is refused rather than made to work, and it is refused
     * where a reader can see which function did it.
     * <p>
     * Only an exact name is refused, read as view resolution reads one (a selector stripped, date math resolved),
     * and only a view the caller may see: the lookup is the authorized one view resolution uses, so the refusal
     * tells nobody about a view they could not have listed. A wildcard matches views only when the query asked it
     * to, and a function's pattern is not where that was asked -- so a pattern that merely could have matched one is
     * left alone rather than refused on a setting its author never saw.
     */
    private void refuseViews(List<SourceFunction> functions, LeafPlan[] relations, String projectRouting, ActionListener<Void> listener) {
        // One lookup per relation, not one for all of them: view resolution applies an exclusion to every name before
        // it in the list, so one call's "-v" would otherwise hide the view another call named. The answers are kept by
        // slot and checked in order once all are in, so the call refused is the first that named a view, whichever
        // lookup finished first.
        List<Map<String, String>> found = new ArrayList<>(Collections.nCopies(relations.length, null));
        try (var refs = new RefCountingListener(listener.delegateFailureAndWrap((l, ignored) -> {
            for (int i = 0; i < relations.length; i++) {
                if (found.get(i) == null) {
                    continue;
                }
                for (String pattern : ((UnresolvedRelation) relations[i]).indexPattern().indexPattern().split(",")) {
                    String view = found.get(i).get(pattern.trim());
                    if (view != null) {
                        // A ParsingException rather than an IllegalStateException, because a user reaches this: a
                        // function that hands its argument back as the pattern is refused for the name the user
                        // wrote. Raised against the relation's own source, which for such a function is the call.
                        throw new ParsingException(
                            relations[i].source(),
                            "source function [{}] cannot read view [{}]: nothing after this point expands a view,"
                                + " so a function returns the relation it wants read rather than a view standing for one",
                            functions.get(i).name(),
                            view
                        );
                    }
                }
            }
            l.onResponse(null);
        }))) {
            for (int i = 0; i < relations.length; i++) {
                if (relations[i] instanceof UnresolvedRelation unresolved) {
                    int slot = i;
                    String[] patterns = unresolved.indexPattern().indexPattern().split(",");
                    views.viewsNamedIn(patterns, projectRouting, refs.acquire(answer -> found.set(slot, answer)));
                }
            }
            // As for the binds: closing refs can hand planning to the thread the last lookup answered on.
            PlanningCpuTracker.checkpointCurrentThread();
        }
    }

    /**
     * The refusal for a function that answered two places with something they cannot both have. Worded the same
     * way whichever thing it was, because what the author has to change is the same: answer each place afresh.
     */
    private static IllegalStateException sharedBetweenPlaces(String function, String what) {
        return new IllegalStateException(
            "source function ["
                + function
                + "] answered more than one place with the same "
                + what
                + ", which cannot stand in both. Each call in a source list, each FORK branch and each LET reference"
                + " is asked on its own, and each place needs its own"
        );
    }
}
