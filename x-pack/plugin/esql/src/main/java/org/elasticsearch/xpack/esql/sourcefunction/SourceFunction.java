/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.sourcefunction;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.plan.logical.LeafPlan;

import java.util.List;

/**
 * A function that stands where an index pattern stands: {@code FROM logs-*, NAME(<arguments>)}.
 * <p>
 * It is a function from an invocation to a relation. The input is a {@link SourceFunctionInvocation} — a name and
 * an ordered argument list, which is everything the user wrote and nothing else. The output is a plan leaf that
 * denotes rows, and then the function is done: no stage after this one has a source-function branch in it.
 * <p>
 * It does not return a schema, because a relation has an output. A function whose columns follow from its
 * arguments returns a resolved leaf; a function whose columns are only knowable by looking returns an
 * <i>unresolved</i> leaf, which the ordinary analyzer then resolves. Not every stage, though: resolution runs
 * immediately after view expansion and before every stage that completes a relation, so a leaf a function
 * returns reaches all of those, but not view expansion, which has already run by then. A function wanting a
 * view expanded returns that relation itself, and one naming a view is refused rather than read as an index
 * that does not exist.
 * <p>
 * Three things a function cannot do, each of which something else owns. It cannot authorize: nothing here checks
 * a privilege, so a function reaching something access-controlled does that itself, and dispatching the action
 * its REST equivalent dispatches is how to do it without inventing a rule. It cannot choose where it runs, since
 * placement follows the leaf it returned. And it cannot know how it was written — nothing downstream may branch
 * on whether a leaf came from a call, which is what would let an index pattern become one of these later.
 * <p>
 * One instance per function, held by {@link SourceFunctionRegistry} and identical on every node. A source list may
 * mix functions with patterns and subqueries, so a function describes one leaf and never assumes it is alone.
 */
public interface SourceFunction {

    /**
     * The function's name, lowercase. {@link SourceFunctionRegistry} resolves a call to it without regard to case,
     * matching how ES|QL treats every other name a user types.
     */
    String name();

    /**
     * The arity and argument kinds this function accepts, checked before {@link #validate} with wording shared by
     * every source function. Once it holds, a position declared with a single kind answers through its accessor on
     * {@link SourceFunctionInvocation} whenever the argument was written.
     */
    SourceFunctionSignature signature();

    /**
     * Whatever must be true of an invocation beyond its {@link #signature()}. Raises
     * {@code ParsingException} against the offending argument's source rather
     * than the whole call's, so the error points at what the user has to change.
     */
    default void validate(SourceFunctionInvocation call) {}

    /**
     * Completes {@code listener} with the {@link LeafPlan} this invocation denotes.
     * <p>
     * Asynchronous because some functions cannot answer without I/O; one needing none completes inline. Called
     * after the shape has been checked and {@link #validate} has passed for every call in the query. Nothing hands
     * a function the query's task, so it cannot be cancelled: a function must complete its listener.
     * <p>
     * Asked once for every place a call appears rather than once per call written: {@code FORK} hands every branch
     * the plan above it, and {@code LetResolver} splices a bound plan in by reference, so one leaf can be reached
     * from several parents. As with an index under a fork, each place is answered separately, so a function
     * reading something that changes underneath it may hand two places different rows, and one whose answer has
     * to be stable across a query owns making it so.
     * <p>
     * Every place comes back with its own relation. One block is released by whichever consumer reads it first,
     * and one set of attribute ids cannot sit under two parents, so the same block, or the vector its
     * {@code asVector()} returns, at two places is refused, naming the function, whatever its reference count. The
     * check goes no deeper, so a function must not hold anything a block it returns would close. A relation the
     * engine completes is no different: what runs downstream keys a leaf by identity and pairs it with a scope that
     * varies per place.
     * <p>
     * A function that materializes its rows builds the page on a block factory whose breaker is a no-op, such as
     * {@code PlannerUtils.NON_BREAKING_BLOCK_FACTORY}, and the facility refuses and releases any other. The page is
     * built while the query is planned rather than by the operator that will read it, so an accounted one could
     * outlive anything that would release its reservation.
     *
     * @param metadataFields the names from the user's {@code METADATA} clause, threaded to every leaf in the source
     *                       list. A leaf that binds its own metadata consumes them; one that does not may ignore
     *                       them, because the analyzer binds any name absent from a leaf's output to NULL. The
     *                       attributes among them are shared by every leaf in the list and every place a call is
     *                       asked from, so a resolved relation that outputs a metadata column mints its own
     *                       attribute for it rather than putting one of these in its output: two places returning
     *                       the same one are refused as sharing a column id.
     * @param projectMetadata the cluster state a function may need to look something up in, or {@code null} where
     *                       the caller has none to offer, which is every test that drives the facility on its own
     */
    void toRelation(
        SourceFunctionInvocation call,
        List<NamedExpression> metadataFields,
        ProjectMetadata projectMetadata,
        ActionListener<LeafPlan> listener
    );
}
