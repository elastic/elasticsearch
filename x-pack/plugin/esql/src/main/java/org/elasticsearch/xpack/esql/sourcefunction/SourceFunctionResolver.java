/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.sourcefunction;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.RefCountingListener;
import org.elasticsearch.action.support.ThreadedActionListener;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.metadata.ViewMetadata;
import org.elasticsearch.xpack.esql.action.PlanningCpuTracker;
import org.elasticsearch.xpack.esql.core.capabilities.Unresolvable;
import org.elasticsearch.xpack.esql.parser.ParsingException;
import org.elasticsearch.xpack.esql.plan.logical.LeafPlan;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedRelation;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedSourceFunctionRelation;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;

import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executor;

/**
 * Turns every {@link UnresolvedSourceFunctionRelation} the parser left in a plan into the leaf that reads.
 * <p>
 * The whole of what is common to every source function lives here, and it is four things: resolve the name, check
 * the shape, run the function's own validation, and bind. Everything else a particular function needs — a
 * privilege, a round-trip, a collaborator — belongs to that function, not here. Nothing here reads a function's
 * arguments, holds a collaborator, or checks a privilege.
 * <p>
 * Resolution of the <i>name</i> happens before any of it, so a misspelled function is answered by its own
 * diagnostic at its own position rather than by whatever the next stage would have made of it.
 */
public class SourceFunctionResolver {

    /**
     * The most calls one query may make, counted over the whole plan once views have been expanded.
     * <p>
     * Checked here because nothing later checks it in time: the configurable {@code max_branch_count} is applied
     * to the <i>optimized</i> plan, long after every call in this query has been made, and the parser's own width
     * check only covers the {@code Fork} node. Calls go out together rather than in turn, so a wide source list
     * spends one query string on that many concurrent requests.
     * <p>
     * Set to {@link QueryPragmas#MAX_PARSED_BRANCH_COUNT} for its value and not for its reach: it is the number
     * already chosen for how wide a parsed plan may get, so there is one here rather than a second to drift from it.
     */
    static final int MAX_CALLS_PER_QUERY = QueryPragmas.MAX_PARSED_BRANCH_COUNT;

    private final SourceFunctionRegistry registry;
    private final Executor executor;

    /**
     * @param executor the pool planning continues on. A function may complete its listener from anywhere - a
     *                 transport response lands on a transport worker, a field-caps handler on
     *                 {@code search_coordination} - and the caller resumes planning on {@code search} and asserts
     *                 it. Making that the facility's business rather than each function's is the difference
     *                 between a contract and a thing every function has to remember; the sibling
     *                 {@code DatasetResolver} takes the same executor for the same reason.
     */
    public SourceFunctionResolver(SourceFunctionRegistry registry, Executor executor) {
        this.registry = registry;
        this.executor = executor;
    }

    /**
     * Completes {@code listener} with the plan whose source functions have become reading leaves, or with the plan
     * untouched when it has none — which costs one walk and nothing else, so an ordinary query pays almost nothing.
     */
    public void resolveSourceFunctions(LogicalPlan parsed, ProjectMetadata projectMetadata, ActionListener<LogicalPlan> listener) {
        List<UnresolvedSourceFunctionRelation> leaves = new ArrayList<>();
        // Distinct by identity, because a plan may reach one leaf from more than one parent: FORK hands every
        // branch the one plan above it -- LogicalPlanBuilder#visitForkCommand applies each branch's factory to the
        // same input -- so FROM f("x") | FORK (..) (..) walks down to one leaf once per branch. Collected per
        // occurrence, a call the user wrote once is asked once per branch: a function doing I/O pays a round trip
        // per branch, and every relation but the last is built and thrown away. Identity rather than equality for
        // the reason the map below is: two calls written separately must each bind, and they can compare equal.
        //
        // Counted rather than merely de-duplicated. Asking once means the one relation is then installed in every
        // place that leaf occupied, and a relation carrying a page cannot be read from more than one of them --
        // see readableRepeatedly, which the count decides to apply.
        Map<UnresolvedSourceFunctionRelation, Integer> occurrences = new IdentityHashMap<>();
        parsed.forEachDown(node -> {
            if (node instanceof UnresolvedSourceFunctionRelation leaf && occurrences.merge(leaf, 1, Integer::sum) == 1) {
                leaves.add(leaf);
            }
        });
        if (leaves.isEmpty()) {
            listener.onResponse(parsed);
            return;
        }
        if (leaves.size() > MAX_CALLS_PER_QUERY) {
            // Before the shape checks below, and before anything is asked: a query this wide has to lose calls
            // whatever is wrong with the ones it has, and the position is the first call it has no room for, so
            // the message points at where cutting starts.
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
        // Forked here and not on the early return above: a query naming no function never leaves the caller's
        // thread, so it pays nothing for this.
        //
        // The rewrite is inside the fork rather than in front of it. The last function to complete releases the
        // last ref, so anything run before the fork runs on that function's thread - a transport worker, for a
        // function backed by a client call - and outside the metering this listener installs. Walking the plan is
        // planning work, so it belongs on the pool planning continues on, which is what the executor names.
        ActionListener<Void> onPlanningPool = new ThreadedActionListener<>(
            executor,
            PlanningCpuTracker.inheritMeteredCpu(
                listener.map(ignored -> substitute(parsed, leaves, functions, relations, occurrences, projectMetadata))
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
                int slot = i;
                ActionListener<LeafPlan> bind = refs.acquire(relation -> relations[slot] = relation);
                ActionListener.run(bind, l -> function.toRelation(leaf.call(), leaf.metadataFields(), projectMetadata, l));
            }
        }
    }

    private static LogicalPlan substitute(
        LogicalPlan parsed,
        List<UnresolvedSourceFunctionRelation> leaves,
        List<SourceFunction> functions,
        LeafPlan[] relations,
        Map<UnresolvedSourceFunctionRelation, Integer> occurrences,
        ProjectMetadata projectMetadata
    ) {
        // Keyed by identity rather than by equality. Two calls written in one query do differ today, because an
        // invocation's first component is its Source and the parser gives each its own - so equality would work.
        // It is identity because the alternative depends on that staying true: were a call's identity ever to stop
        // including its position, an equality-keyed map would silently collapse two leaves onto one relation
        // instance, installing the same attribute ids twice in one plan. Built here rather than filled by the
        // binds: every write to it is on this thread, so it is a plain map.
        for (int i = 0; i < leaves.size(); i++) {
            checkAuthorizationDeclaration(functions.get(i), relations[i]);
            checkNoViewIsNamed(functions.get(i), relations[i], projectMetadata);
        }
        Map<UnresolvedSourceFunctionRelation, LeafPlan> bound = new IdentityHashMap<>(leaves.size());
        for (int i = 0; i < leaves.size(); i++) {
            UnresolvedSourceFunctionRelation leaf = leaves.get(i);
            bound.put(leaf, readableRepeatedly(relations[i], occurrences.get(leaf)));
        }
        return parsed.transformDown(UnresolvedSourceFunctionRelation.class, leaf -> {
            LeafPlan relation = bound.get(leaf);
            // Thrown rather than asserted: assertions are off in production, where a null would surface later as
            // an NPE naming no function, or as the user's own syntax being reported unresolved.
            if (relation == null) {
                throw new IllegalStateException("[" + leaf.call().name() + "] bound no relation for a call in this query");
            }
            if (relation instanceof UnresolvedSourceFunctionRelation) {
                throw new IllegalStateException("[" + leaf.call().name() + "] returned another source function call");
            }
            return relation;
        });
    }

    /**
     * Makes a relation that is about to be installed in several places safe to read from each of them.
     * <p>
     * Reached here by asking a call once and installing its relation under every FORK branch, which without
     * {@link LocalRelation#readableRepeatedly()} crashes on the released block or hangs the request.
     * <p>
     * Only where a leaf really does occur more than once, so a call written once and read once pays no copy. And
     * only for {@code LocalRelation}: a leaf a function left unresolved becomes its own relation per occurrence
     * further down, the way a written-out index pattern does, so there is nothing to make safe.
     */
    private static LeafPlan readableRepeatedly(LeafPlan relation, int occurrences) {
        if (occurrences > 1 && relation instanceof LocalRelation local) {
            return local.readableRepeatedly();
        }
        return relation;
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
     * This expires. Views are to become plan nodes rather than spliced text, and a node can carry the identity and
     * the authorization context a spliced body cannot, at which point the case stops being special.
     * <p>
     * Only an exact name is refused. A wildcard matches views only when the query asked it to, and a function's
     * pattern is not where that was asked -- so a pattern that merely could have matched one is left alone rather
     * than refused on a setting its author never saw.
     */
    private static void checkNoViewIsNamed(SourceFunction function, LeafPlan relation, ProjectMetadata projectMetadata) {
        // Null where a caller has no cluster state to offer, which is every test driving the facility on its own:
        // with no metadata there are no views, and a check over nothing is not the same as a check that passed.
        if (projectMetadata == null) {
            return;
        }
        if (relation instanceof UnresolvedRelation unresolved) {
            ViewMetadata views = projectMetadata.custom(ViewMetadata.TYPE, ViewMetadata.EMPTY);
            if (views.views().isEmpty()) {
                return;
            }
            // Split because one pattern can be a comma-separated list, which is how a function returning several
            // names returns them -- a list with a view in it is as unserveable as a view on its own.
            for (String named : unresolved.indexPattern().indexPattern().split(",")) {
                String name = named.trim();
                if (views.getView(name) != null) {
                    throw new IllegalStateException(
                        "source function ["
                            + function.name()
                            + "] returned a relation naming view ["
                            + name
                            + "], which nothing downstream will expand: a function returns the relation it wants"
                            + " read, not a view standing for one"
                    );
                }
            }
        }
    }

    /**
     * Holds a function to what it declared. Two of the three {@link SourceFunction.Authorization} values are a
     * claim about the relation handed back rather than about the function's conduct, so they are checked here
     * instead of trusted: one whose data the engine authorizes has to hand back something the engine still
     * completes, and one with nothing to authorize must not leave work for a pass that would then be the only
     * thing standing between a caller and the data. The remaining value cannot be checked from here at all --
     * whether a function really did authorize its own read is not visible in what it returned -- so it is a
     * declaration a reviewer reads, which is the whole reason the method has no default.
     * <p>
     * Not a {@code VerificationException}: a mismatch is the function author's mistake and no query can provoke
     * one, so it fails the way a broken invariant fails rather than as something a user could have written.
     */
    private static void checkAuthorizationDeclaration(SourceFunction function, LeafPlan relation) {
        boolean completedByTheEngine = relation instanceof Unresolvable;
        switch (function.authorization()) {
            case ENGINE -> {
                if (completedByTheEngine == false) {
                    throw new IllegalStateException(
                        "source function ["
                            + function.name()
                            + "] declares the engine authorizes it, so it must return a relation the engine completes, not ["
                            + relation.getClass().getSimpleName()
                            + "]"
                    );
                }
            }
            case NONE -> {
                if (completedByTheEngine) {
                    throw new IllegalStateException(
                        "source function ["
                            + function.name()
                            + "] declares there is nothing to authorize, so it must return a resolved relation, not ["
                            + relation.getClass().getSimpleName()
                            + "]"
                    );
                }
            }
            case FUNCTION -> {
            }
        }
    }
}
