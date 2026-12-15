/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.sourcefunction;

import org.apache.lucene.util.SetOnce;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.LimitedBreaker;
import org.elasticsearch.common.util.concurrent.AbstractRunnable;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.LongVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.parser.ParsingException;
import org.elasticsearch.xpack.esql.plan.IndexPattern;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.LeafPlan;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.Row;
import org.elasticsearch.xpack.esql.plan.logical.UnionAll;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedRelation;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedSourceFunctionRelation;
import org.elasticsearch.xpack.esql.plan.logical.local.ImmediateLocalSupplier;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalSupplier;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;

/**
 * The facility driven by a function that exists only here.
 * <p>
 * That is the point of these tests rather than an accident of them: a function written in a test exercises every
 * part of the shared path, so nothing in that path can have been shaped by a particular shipped function's needs.
 * A test that reached for a real function would prove the opposite.
 */
public class SourceFunctionResolverTests extends ESTestCase {
    /**
     * A function whose rows are a literal. Four methods, and none of them about a wire format, a data node or a
     * privilege — a function of this shape has none of those, and the facility gives it no seam to acquire one.
     */
    private static class Numbers implements SourceFunction {

        private final AtomicInteger bindings = new AtomicInteger();

        @Override
        public String name() {
            return "numbers";
        }

        @Override
        public SourceFunctionSignature signature() {
            return SourceFunctionSignature.of(SourceFunctionSignature.string("upto"));
        }

        @Override
        public void validate(SourceFunctionInvocation call) {
            if (call.string(0).matches("\\d+") == false) {
                throw new ParsingException(call.arguments().get(0).source(), "[numbers] takes a number, found [{}]", call.string(0));
            }
        }

        @Override
        public void toRelation(
            SourceFunctionInvocation call,
            List<NamedExpression> metadataFields,
            ProjectMetadata projectMetadata,
            ActionListener<LeafPlan> listener
        ) {
            bindings.incrementAndGet();
            listener.onResponse(counting(call.source(), Long.parseLong(call.string(0))));
        }
    }

    public void testPlanWithNoSourceFunctionIsHandedBackUntouched() {
        LogicalPlan plan = new UnresolvedRelation(
            Source.EMPTY,
            new IndexPattern(Source.EMPTY, "logs"),
            false,
            List.of(),
            IndexMode.STANDARD,
            null
        );
        assertSame(plan, resolve(new Numbers(), plan));
    }

    public void testTheLeafBecomesTheRelationTheFunctionReturned() {
        LogicalPlan resolved = resolve(new Numbers(), call("3"));

        assertThat(resolved, instanceOf(LocalRelation.class));
        LocalRelation rows = (LocalRelation) resolved;
        assertThat(rows.output().size(), equalTo(1));
        assertThat(rows.output().get(0).name(), equalTo("n"));
        assertThat(rows.supplier().get().getPositionCount(), equalTo(3));
    }

    /** A function is one leaf of a source list and never assumes it is alone in it. */
    public void testFunctionBesideAnIndexPattern() {
        LogicalPlan plan = new UnionAll(
            Source.EMPTY,
            List.of(
                new UnresolvedRelation(Source.EMPTY, new IndexPattern(Source.EMPTY, "logs"), false, List.of(), IndexMode.STANDARD, null),
                call("2")
            ),
            List.of()
        );

        LogicalPlan resolved = resolve(new Numbers(), plan);

        List<LogicalPlan> children = resolved.children();
        assertThat(children.get(0), instanceOf(UnresolvedRelation.class));
        assertThat(children.get(1), instanceOf(LocalRelation.class));
    }

    /** Every call in one list binds, and each gets its own leaf rather than one being reused for both. */
    public void testSeveralCallsEachBind() {
        Numbers function = new Numbers();
        LogicalPlan plan = new UnionAll(Source.EMPTY, List.of(call("1"), call("2")), List.of());

        LogicalPlan resolved = resolve(function, plan);

        assertThat(function.bindings.get(), equalTo(2));
        assertThat(((LocalRelation) resolved.children().get(0)).supplier().get().getPositionCount(), equalTo(1));
        assertThat(((LocalRelation) resolved.children().get(1)).supplier().get().getPositionCount(), equalTo(2));
    }

    /** A leaf nested under other commands is still found and still replaced. */
    public void testLeafBelowAnotherCommandIsReplaced() {
        LogicalPlan plan = new Filter(Source.EMPTY, call("1"), Literal.TRUE);
        assertThat(resolve(new Numbers(), plan).children().get(0), instanceOf(LocalRelation.class));
    }

    public void testUnknownNameIsAParseErrorAtTheCall() {
        Source source = new Source(1, 5, "nope(1)");
        LogicalPlan plan = new UnresolvedSourceFunctionRelation(
            source,
            new SourceFunctionInvocation(source, "nope", List.of(new SourceFunctionArgument.Value(source, DataType.KEYWORD, "1"))),
            List.of()
        );

        ParsingException e = expectThrows(ParsingException.class, () -> resolve(new Numbers(), plan));
        assertThat(e.getMessage(), containsString("unknown source function [nope], expected one of [numbers]"));
    }

    /** The shape is checked by the shared signature, so a function writes no arity code of its own. */
    public void testWrongArityIsRefusedBeforeTheFunctionIsAsked() {
        Numbers function = new Numbers();

        expectThrows(ParsingException.class, () -> resolve(function, callWithNoArguments()));
        assertThat("the function must not have been asked to bind", function.bindings.get(), equalTo(0));
    }

    /** A function's own validation runs, and runs before it binds. */
    public void testValidationRefusesBeforeBinding() {
        Numbers function = new Numbers();

        ParsingException e = expectThrows(ParsingException.class, () -> resolve(function, call("many")));
        assertThat(e.getMessage(), containsString("[numbers] takes a number, found [many]"));
        assertThat(function.bindings.get(), equalTo(0));
    }

    /**
     * A map argument reaches the function as the last element of one flat list, as a scalar function's does - and
     * this goes through the resolver so that it is the function, not the record, that is shown to receive it.
     */
    public void testMapArrivesAsAnArgument() {
        MapReading function = new MapReading();
        Source source = Source.EMPTY;
        UnresolvedSourceFunctionRelation leaf = new UnresolvedSourceFunctionRelation(
            source,
            new SourceFunctionInvocation(
                source,
                "mapreading",
                List.of(
                    new SourceFunctionArgument.Value(source, DataType.KEYWORD, "1"),
                    new SourceFunctionArgument.NamedValues(source, Map.of("k", "v"))
                )
            ),
            List.of()
        );

        resolve(function, leaf);

        assertThat(function.seen, equalTo(Map.of("k", "v")));
    }

    /**
     * Two functions that answer only once released bind concurrently: neither completes while the other is still
     * outstanding, so the resolver cannot be answering them one at a time. This is what the facility's refcounting
     * is for, and every other function here completes inline.
     */
    public void testFunctionsBindConcurrently() throws Exception {
        Deferred left = new Deferred("left");
        Deferred right = new Deferred("right");
        SourceFunctionResolver resolver = new SourceFunctionResolver(
            new SourceFunctionRegistry(List.of(left, right)),
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            new ThreadContext(Settings.EMPTY),
            SourceFunctionResolver.ViewLookup.NONE
        );
        LogicalPlan plan = new UnionAll(Source.EMPTY, List.of(named("left"), named("right")), List.of());
        PlainActionFuture<LogicalPlan> future = new PlainActionFuture<>();

        resolver.resolveSourceFunctions(plan, null, null, future);

        // Both were asked before either answered, which an implementation binding in sequence could not manage.
        assertThat(left.asked.await(10, TimeUnit.SECONDS), equalTo(true));
        assertThat(right.asked.await(10, TimeUnit.SECONDS), equalTo(true));
        assertThat(future.isDone(), equalTo(false));

        left.release();
        right.release();
        LogicalPlan resolved = future.actionGet(10, TimeUnit.SECONDS);
        assertThat(resolved.children().get(0), instanceOf(LocalRelation.class));
        assertThat(resolved.children().get(1), instanceOf(LocalRelation.class));
    }

    /**
     * Every call binds when the answers arrive together from as many threads as there are calls.
     * <p>
     * {@link #testFunctionsBindConcurrently} proves the binds are <i>outstanding</i> at the same time, but it
     * releases them one after another on the test thread, so nothing else here has two answers landing at once.
     * This covers that: the releases are held at a barrier and go through together, across the whole width.
     * <p>
     * What it is not is a gate on how the binds are collected, though it looks like one: a shared unsynchronized
     * map would pass it, because such a map is pre-sized from the leaf count and the window left is a probe
     * collision of a few instructions. A race that narrow is not made deterministic by repeating it, which is why
     * the resolver gives each bind a slot of its own instead.
     */
    public void testEveryCallBindsWhenTheAnswersArriveTogether() throws Exception {
        int calls = 16;
        for (int attempt = 0; attempt < 20; attempt++) {
            List<Deferred> functions = new ArrayList<>(calls);
            List<LogicalPlan> children = new ArrayList<>(calls);
            for (int i = 0; i < calls; i++) {
                functions.add(new Deferred("f" + i));
                children.add(named("f" + i));
            }
            SourceFunctionResolver resolver = new SourceFunctionResolver(
                new SourceFunctionRegistry(new ArrayList<SourceFunction>(functions)),
                EsExecutors.DIRECT_EXECUTOR_SERVICE,
                new ThreadContext(Settings.EMPTY),
                SourceFunctionResolver.ViewLookup.NONE
            );
            PlainActionFuture<LogicalPlan> future = new PlainActionFuture<>();

            resolver.resolveSourceFunctions(new UnionAll(Source.EMPTY, children, List.of()), null, null, future);

            for (Deferred function : functions) {
                assertThat(function.asked.await(10, TimeUnit.SECONDS), equalTo(true));
            }

            // One thread per call, all started together, so the answers overlap rather than queue.
            startInParallel(calls, i -> functions.get(i).release());

            LogicalPlan resolved = future.actionGet(10, TimeUnit.SECONDS);
            // Every child bound, and bound to a relation rather than to whatever another call's bind left behind.
            assertThat(resolved.children(), hasSize(calls));
            for (LogicalPlan child : resolved.children()) {
                assertThat(child, instanceOf(LocalRelation.class));
            }
        }
    }

    /** A function that fails its listener fails the query, rather than the resolver answering with a partial plan. */
    public void testBindFailureFailsTheQuery() {
        Deferred failing = new Deferred("left");
        SourceFunctionResolver resolver = new SourceFunctionResolver(
            new SourceFunctionRegistry(List.of(failing)),
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            new ThreadContext(Settings.EMPTY),
            SourceFunctionResolver.ViewLookup.NONE
        );
        PlainActionFuture<LogicalPlan> future = new PlainActionFuture<>();

        resolver.resolveSourceFunctions(named("left"), null, null, future);
        failing.fail(new IllegalStateException("listing refused"));

        IllegalStateException e = expectThrows(IllegalStateException.class, future::actionGet);
        assertThat(e.getMessage(), containsString("listing refused"));
    }

    /**
     * The plan comes back on the executor the resolver was given, whatever thread the function answered on.
     * <p>
     * This is not decoration: the caller resumes planning on a particular pool and asserts it, while a function
     * that does I/O completes wherever its response landed - a transport worker, or the pool a field-caps handler
     * runs on. Without the fork, every function doing I/O has to remember to do this itself, and forgetting it
     * trips an assertion on a snapshot build and silently runs planning on the wrong pool in production.
     */
    public void testPlanIsHandedBackOnTheGivenExecutor() throws Exception {
        AtomicInteger forks = new AtomicInteger();
        Executor recording = command -> {
            forks.incrementAndGet();
            command.run();
        };
        Deferred function = new Deferred("left");
        SourceFunctionResolver resolver = new SourceFunctionResolver(
            new SourceFunctionRegistry(List.of(function)),
            recording,
            new ThreadContext(Settings.EMPTY),
            SourceFunctionResolver.ViewLookup.NONE
        );
        PlainActionFuture<LogicalPlan> future = new PlainActionFuture<>();

        resolver.resolveSourceFunctions(named("left"), null, null, future);
        // Answered from another thread, as a function doing I/O would be.
        Thread elsewhere = new Thread(function::release);
        elsewhere.start();
        elsewhere.join();

        assertThat(future.actionGet(10, TimeUnit.SECONDS), instanceOf(LocalRelation.class));
        assertThat(forks.get(), equalTo(1));
    }

    /**
     * A function completing on a thread that never had the request's context, as a storage client's I/O thread would,
     * still hands planning back under the caller's context, so authentication and headers reach what runs next.
     */
    public void testPlanIsHandedBackUnderTheCallersContext() throws Exception {
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        Deferred function = new Deferred("left");
        SourceFunctionResolver resolver = new SourceFunctionResolver(
            new SourceFunctionRegistry(List.of(function)),
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            threadContext,
            SourceFunctionResolver.ViewLookup.NONE
        );
        AtomicReference<String> seen = new AtomicReference<>();
        PlainActionFuture<LogicalPlan> future = new PlainActionFuture<>();

        try (var ignored = threadContext.stashContext()) {
            threadContext.putHeader("caller", "the-callers-value");
            resolver.resolveSourceFunctions(
                named("left"),
                null,
                null,
                ActionListener.runBefore(future, () -> seen.set(threadContext.getHeader("caller")))
            );
        }
        Thread elsewhere = new Thread(function::release);
        elsewhere.start();
        elsewhere.join();

        assertThat(future.actionGet(10, TimeUnit.SECONDS), instanceOf(LocalRelation.class));
        assertThat(seen.get(), equalTo("the-callers-value"));
    }

    /** Restoring the caller's context keeps what a function added to the response, such as a warning. */
    public void testAFunctionsWarningSurvivesTheContextRestore() {
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        SourceFunction warning = new SourceFunction() {
            @Override
            public String name() {
                return "left";
            }

            @Override
            public SourceFunctionSignature signature() {
                return SourceFunctionSignature.of(SourceFunctionSignature.string("x"));
            }

            @Override
            public void toRelation(
                SourceFunctionInvocation call,
                List<NamedExpression> metadataFields,
                ProjectMetadata projectMetadata,
                ActionListener<LeafPlan> listener
            ) {
                threadContext.addResponseHeader("Warning", "the function warned");
                listener.onResponse(counting(call.source(), 1));
            }
        };
        SourceFunctionResolver resolver = new SourceFunctionResolver(
            new SourceFunctionRegistry(List.of(warning)),
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            threadContext,
            SourceFunctionResolver.ViewLookup.NONE
        );
        AtomicReference<List<String>> seen = new AtomicReference<>();
        PlainActionFuture<LogicalPlan> future = new PlainActionFuture<>();

        resolver.resolveSourceFunctions(
            named("left"),
            null,
            null,
            ActionListener.runBefore(future, () -> seen.set(threadContext.getResponseHeaders().get("Warning")))
        );

        assertThat(future.actionGet(10, TimeUnit.SECONDS), instanceOf(LocalRelation.class));
        assertThat(seen.get(), equalTo(List.of("the function warned")));
    }

    /**
     * Two functions completing on different threads each keep their warning. Restoring the caller's context keeps only the
     * headers of the thread that completed last, so the first function's warning has to be carried across on its own.
     */
    public void testEachFunctionsWarningSurvivesWhenTheyCompleteOnDifferentThreads() throws Exception {
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        SourceFunction warnsInline = new SourceFunction() {
            @Override
            public String name() {
                return "left";
            }

            @Override
            public SourceFunctionSignature signature() {
                return SourceFunctionSignature.of(SourceFunctionSignature.string("x"));
            }

            @Override
            public void toRelation(
                SourceFunctionInvocation call,
                List<NamedExpression> metadataFields,
                ProjectMetadata projectMetadata,
                ActionListener<LeafPlan> listener
            ) {
                threadContext.addResponseHeader("Warning", "left warned");
                listener.onResponse(counting(call.source(), 1));
            }
        };
        Deferred later = new Deferred("right");
        SourceFunctionResolver resolver = new SourceFunctionResolver(
            new SourceFunctionRegistry(List.of(warnsInline, later)),
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            threadContext,
            SourceFunctionResolver.ViewLookup.NONE
        );
        AtomicReference<List<String>> seen = new AtomicReference<>();
        PlainActionFuture<LogicalPlan> future = new PlainActionFuture<>();

        try (var ignored = threadContext.stashContext()) {
            resolver.resolveSourceFunctions(
                new UnionAll(Source.EMPTY, List.of(named("left"), named("right")), List.of()),
                null,
                null,
                ActionListener.runBefore(future, () -> seen.set(threadContext.getResponseHeaders().get("Warning")))
            );
        }
        Thread elsewhere = new Thread(() -> {
            threadContext.addResponseHeader("Warning", "right warned");
            later.release();
        });
        elsewhere.start();
        elsewhere.join();

        future.actionGet(10, TimeUnit.SECONDS);
        assertThat(seen.get(), containsInAnyOrder("left warned", "right warned"));
    }

    /**
     * A warning one function raised is kept when another function's bind fails on a different thread: a failed query's
     * response carries warnings too, and restoring the caller's context keeps only the failing thread's headers.
     */
    public void testAWarningSurvivesWhenAnotherFunctionFails() throws Exception {
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        SourceFunction warnsInline = new SourceFunction() {
            @Override
            public String name() {
                return "left";
            }

            @Override
            public SourceFunctionSignature signature() {
                return SourceFunctionSignature.of(SourceFunctionSignature.string("x"));
            }

            @Override
            public void toRelation(
                SourceFunctionInvocation call,
                List<NamedExpression> metadataFields,
                ProjectMetadata projectMetadata,
                ActionListener<LeafPlan> listener
            ) {
                threadContext.addResponseHeader("Warning", "left warned");
                listener.onResponse(counting(call.source(), 1));
            }
        };
        Deferred later = new Deferred("right");
        SourceFunctionResolver resolver = new SourceFunctionResolver(
            new SourceFunctionRegistry(List.of(warnsInline, later)),
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            threadContext,
            SourceFunctionResolver.ViewLookup.NONE
        );
        AtomicReference<List<String>> seen = new AtomicReference<>();
        PlainActionFuture<LogicalPlan> future = new PlainActionFuture<>();

        try (var ignored = threadContext.stashContext()) {
            resolver.resolveSourceFunctions(
                new UnionAll(Source.EMPTY, List.of(named("left"), named("right")), List.of()),
                null,
                null,
                ActionListener.runBefore(future, () -> seen.set(threadContext.getResponseHeaders().get("Warning")))
            );
        }
        Thread elsewhere = new Thread(() -> later.fail(new IllegalArgumentException("right failed")));
        elsewhere.start();
        elsewhere.join();

        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> future.actionGet(10, TimeUnit.SECONDS));
        assertThat(e.getMessage(), equalTo("right failed"));
        assertThat(seen.get(), contains("left warned"));
    }

    /**
     * A function that warns and then fails keeps its warning even when another function completes after it on a
     * different thread, so the failing thread is not the one whose headers the restored context keeps.
     */
    public void testAFailingFunctionsOwnWarningSurvives() throws Exception {
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        Deferred failing = new Deferred("left");
        Deferred later = new Deferred("right");
        SourceFunctionResolver resolver = new SourceFunctionResolver(
            new SourceFunctionRegistry(List.of(failing, later)),
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            threadContext,
            SourceFunctionResolver.ViewLookup.NONE
        );
        AtomicReference<List<String>> seen = new AtomicReference<>();
        PlainActionFuture<LogicalPlan> future = new PlainActionFuture<>();

        try (var ignored = threadContext.stashContext()) {
            resolver.resolveSourceFunctions(
                new UnionAll(Source.EMPTY, List.of(named("left"), named("right")), List.of()),
                null,
                null,
                ActionListener.runBefore(future, () -> seen.set(threadContext.getResponseHeaders().get("Warning")))
            );
        }
        Thread warnsAndFails = new Thread(() -> {
            threadContext.addResponseHeader("Warning", "left warned");
            failing.fail(new IllegalArgumentException("left failed"));
        });
        warnsAndFails.start();
        warnsAndFails.join();
        Thread completesLast = new Thread(later::release);
        completesLast.start();
        completesLast.join();

        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> future.actionGet(10, TimeUnit.SECONDS));
        assertThat(e.getMessage(), equalTo("left failed"));
        assertThat(seen.get(), contains("left warned"));
    }

    /** A function that warns on the caller's thread and completes on another still has its warning kept. */
    public void testAWarningRaisedBeforeCompletingElsewhereSurvives() throws Exception {
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        Deferred function = new Deferred("left") {
            @Override
            public void toRelation(
                SourceFunctionInvocation call,
                List<NamedExpression> metadataFields,
                ProjectMetadata projectMetadata,
                ActionListener<LeafPlan> listener
            ) {
                threadContext.addResponseHeader("Warning", "warned before going elsewhere");
                super.toRelation(call, metadataFields, projectMetadata, listener);
            }
        };
        SourceFunctionResolver resolver = new SourceFunctionResolver(
            new SourceFunctionRegistry(List.of(function)),
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            threadContext,
            SourceFunctionResolver.ViewLookup.NONE
        );
        AtomicReference<List<String>> seen = new AtomicReference<>();
        PlainActionFuture<LogicalPlan> future = new PlainActionFuture<>();

        try (var ignored = threadContext.stashContext()) {
            resolver.resolveSourceFunctions(
                named("left"),
                null,
                null,
                ActionListener.runBefore(future, () -> seen.set(threadContext.getResponseHeaders().get("Warning")))
            );
        }
        Thread elsewhere = new Thread(function::release);
        elsewhere.start();
        elsewhere.join();

        future.actionGet(10, TimeUnit.SECONDS);
        assertThat(seen.get(), equalTo(List.of("warned before going elsewhere")));
    }

    /** And a query naming no function never leaves the caller's thread, so it pays nothing for that fork. */
    public void testNoFunctionMeansNoFork() {
        AtomicInteger forks = new AtomicInteger();
        Executor recording = command -> {
            forks.incrementAndGet();
            command.run();
        };
        SourceFunctionResolver resolver = new SourceFunctionResolver(
            new SourceFunctionRegistry(List.of()),
            recording,
            new ThreadContext(Settings.EMPTY),
            SourceFunctionResolver.ViewLookup.NONE
        );
        PlainActionFuture<LogicalPlan> future = new PlainActionFuture<>();

        LogicalPlan plan = new UnresolvedRelation(
            Source.EMPTY,
            new IndexPattern(Source.EMPTY, "logs"),
            false,
            List.of(),
            IndexMode.STANDARD,
            null
        );
        resolver.resolveSourceFunctions(plan, null, null, future);

        assertThat(future.actionGet(), equalTo(plan));
        assertThat(forks.get(), equalTo(0));
    }

    /** Answers its listener only when told to, so a test can hold two binds open at once. */
    private static class Deferred implements SourceFunction {

        private final String name;
        private final SetOnce<Source> source = new SetOnce<>();
        private final CountDownLatch asked = new CountDownLatch(1);
        private final SetOnce<ActionListener<LeafPlan>> listener = new SetOnce<>();

        Deferred(String name) {
            this.name = name;
        }

        void release() {
            listener.get().onResponse(counting(source.get(), 0));
        }

        void fail(Exception e) {
            listener.get().onFailure(e);
        }

        @Override
        public String name() {
            return name;
        }

        @Override
        public SourceFunctionSignature signature() {
            return SourceFunctionSignature.of(SourceFunctionSignature.string("x"));
        }

        @Override
        public void toRelation(
            SourceFunctionInvocation call,
            List<NamedExpression> metadataFields,
            ProjectMetadata projectMetadata,
            ActionListener<LeafPlan> listener
        ) {
            this.source.set(call.source());
            this.listener.set(listener);
            asked.countDown();
        }
    }

    /** Completes its listener with nothing, which is the one way a leaf can be left unbound. */
    private static class Nulling implements SourceFunction {

        @Override
        public String name() {
            return "nulling";
        }

        @Override
        public SourceFunctionSignature signature() {
            return SourceFunctionSignature.of(SourceFunctionSignature.string("x"));
        }

        @Override
        public void toRelation(
            SourceFunctionInvocation call,
            List<NamedExpression> metadataFields,
            ProjectMetadata projectMetadata,
            ActionListener<LeafPlan> listener
        ) {
            listener.onResponse(null);
        }
    }

    /** One charged block, wrapped in a fresh page for every place the function is asked: an author's mistake. */
    private static class SharingOneChargedBlock implements SourceFunction {
        private final CircuitBreaker breaker = new LimitedBreaker(CircuitBreaker.REQUEST, ByteSizeValue.ofMb(1));
        private final Block shared = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE)
            .breaker(breaker)
            .build()
            .newConstantLongBlockWith(1L, 1);

        @Override
        public String name() {
            return "sharing_charged";
        }

        @Override
        public SourceFunctionSignature signature() {
            return SourceFunctionSignature.of(SourceFunctionSignature.string("x"));
        }

        @Override
        public void toRelation(
            SourceFunctionInvocation call,
            List<NamedExpression> metadataFields,
            ProjectMetadata projectMetadata,
            ActionListener<LeafPlan> listener
        ) {
            Attribute column = new ReferenceAttribute(Source.EMPTY, "n", DataType.LONG);
            listener.onResponse(new LocalRelation(call.source(), List.of(column), LocalSupplier.of(new Page(shared))));
        }
    }

    /** Builds its page on a factory charged to a real breaker, which nothing on a failure path would release. */
    private static class Accounted implements SourceFunction {
        private final CircuitBreaker breaker = new LimitedBreaker(CircuitBreaker.REQUEST, ByteSizeValue.ofMb(1));

        @Override
        public String name() {
            return "accounted";
        }

        @Override
        public SourceFunctionSignature signature() {
            return SourceFunctionSignature.of(SourceFunctionSignature.string("x"));
        }

        @Override
        public void toRelation(
            SourceFunctionInvocation call,
            List<NamedExpression> metadataFields,
            ProjectMetadata projectMetadata,
            ActionListener<LeafPlan> listener
        ) {
            BlockFactory factory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
            listener.onResponse(
                new LocalRelation(
                    call.source(),
                    List.of(new ReferenceAttribute(call.source(), "n", DataType.LONG)),
                    LocalSupplier.of(new Page(factory.newConstantLongBlockWith(1L, 1)))
                )
            );
        }
    }

    /** Hands back another call rather than a relation, which the rewrite would otherwise leave in the plan. */
    private static class Recursing implements SourceFunction {

        @Override
        public String name() {
            return "recursing";
        }

        @Override
        public SourceFunctionSignature signature() {
            return SourceFunctionSignature.of(SourceFunctionSignature.string("x"));
        }

        @Override
        public void toRelation(
            SourceFunctionInvocation call,
            List<NamedExpression> metadataFields,
            ProjectMetadata projectMetadata,
            ActionListener<LeafPlan> listener
        ) {
            listener.onResponse(new UnresolvedSourceFunctionRelation(call.source(), call, metadataFields));
        }
    }

    /**
     * A function completing with nothing is refused by name. Unguarded the rewrite leaves the leaf in place and the
     * query fails further on as an NPE naming no function, which is a bug report nobody can act on.
     */
    public void testAFunctionBindingNoRelationIsRefusedByName() {
        IllegalStateException e = expectThrows(IllegalStateException.class, () -> resolve(new Nulling(), named("nulling")));
        assertThat(e.getMessage(), containsString("[nulling] bound no relation for a call in this query"));
    }

    /**
     * A page charged to a circuit breaker is refused before it is used: it is built while the query is planned, so a
     * failure anywhere after would leave its reservation held with nothing to release it. The refusal is itself such a
     * failure, so the page is released before it.
     */
    public void testAPageChargedToABreakerIsRefusedAndReleased() {
        Accounted function = new Accounted();
        IllegalStateException e = expectThrows(IllegalStateException.class, () -> resolve(function, named("accounted")));
        assertThat(e.getMessage(), containsString("[accounted] returned a page whose blocks are charged to a circuit breaker"));
        assertThat(function.breaker.getUsed(), equalTo(0L));
    }

    /**
     * When another call in the query fails, the shapes are never looked at, and a charged page already bound is
     * released on the failure path instead.
     */
    public void testAChargedPageIsReleasedWhenAnotherCallFails() {
        Accounted accounted = new Accounted();
        SourceFunctionResolver resolver = new SourceFunctionResolver(
            new SourceFunctionRegistry(List.of(accounted, new Throwing())),
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            new ThreadContext(Settings.EMPTY),
            SourceFunctionResolver.ViewLookup.NONE
        );
        LogicalPlan plan = new UnionAll(Source.EMPTY, List.of(named("accounted"), named("boom")), List.of());
        PlainActionFuture<LogicalPlan> future = new PlainActionFuture<>();
        resolver.resolveSourceFunctions(plan, null, null, future);
        IllegalStateException e = expectThrows(IllegalStateException.class, future::actionGet);
        assertThat(e.getMessage(), containsString("cannot say what my columns are"));
        assertThat(accounted.breaker.getUsed(), equalTo(0L));
    }

    /**
     * Two pages a function returned for two places may wrap one charged block. It is closed once, the refusal still
     * names the function, and the breaker ends empty rather than the second close throwing.
     */
    public void testAChargedBlockSharedByTwoPagesIsReleasedOnce() {
        SharingOneChargedBlock function = new SharingOneChargedBlock();
        LogicalPlan plan = new UnionAll(Source.EMPTY, List.of(named("sharing_charged"), named("sharing_charged")), List.of());
        IllegalStateException e = expectThrows(IllegalStateException.class, () -> resolve(function, plan));
        assertThat(e.getMessage(), containsString("[sharing_charged] returned a page whose blocks are charged to a circuit breaker"));
        assertThat(function.breaker.getUsed(), equalTo(0L));
    }

    /** And when another call fails, the same shared block is released once and the failure still arrives. */
    public void testAChargedBlockSharedByTwoPagesIsReleasedOnceWhenAnotherCallFails() {
        SharingOneChargedBlock function = new SharingOneChargedBlock();
        SourceFunctionResolver resolver = new SourceFunctionResolver(
            new SourceFunctionRegistry(List.of(function, new Throwing())),
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            new ThreadContext(Settings.EMPTY),
            SourceFunctionResolver.ViewLookup.NONE
        );
        LogicalPlan plan = new UnionAll(
            Source.EMPTY,
            List.of(named("sharing_charged"), named("sharing_charged"), named("boom")),
            List.of()
        );
        PlainActionFuture<LogicalPlan> future = new PlainActionFuture<>();
        resolver.resolveSourceFunctions(plan, null, null, future);
        IllegalStateException e = expectThrows(IllegalStateException.class, () -> future.actionGet(10, TimeUnit.SECONDS));
        assertThat(e.getMessage(), containsString("cannot say what my columns are"));
        assertThat(function.breaker.getUsed(), equalTo(0L));
    }

    /**
     * A page may hold one charged block twice, with a reference for each, as {@link Page#projectBlocks} builds it.
     * Both references are given back, so the breaker ends empty.
     */
    public void testAChargedBlockHeldTwiceByOnePageIsReleasedTwice() {
        HoldingOneChargedBlockTwice function = new HoldingOneChargedBlockTwice();
        IllegalStateException e = expectThrows(IllegalStateException.class, () -> resolve(function, named("held_twice")));
        assertThat(e.getMessage(), containsString("[held_twice] returned a page whose blocks are charged to a circuit breaker"));
        assertThat(function.breaker.getUsed(), equalTo(0L));
    }

    /** And when another call fails, the same two references are given back on the failure path. */
    public void testAChargedBlockHeldTwiceByOnePageIsReleasedTwiceWhenAnotherCallFails() {
        HoldingOneChargedBlockTwice function = new HoldingOneChargedBlockTwice();
        SourceFunctionResolver resolver = new SourceFunctionResolver(
            new SourceFunctionRegistry(List.of(function, new Throwing())),
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            new ThreadContext(Settings.EMPTY),
            SourceFunctionResolver.ViewLookup.NONE
        );
        LogicalPlan plan = new UnionAll(Source.EMPTY, List.of(named("held_twice"), named("boom")), List.of());
        PlainActionFuture<LogicalPlan> future = new PlainActionFuture<>();
        resolver.resolveSourceFunctions(plan, null, null, future);
        IllegalStateException e = expectThrows(IllegalStateException.class, () -> future.actionGet(10, TimeUnit.SECONDS));
        assertThat(e.getMessage(), containsString("cannot say what my columns are"));
        assertThat(function.breaker.getUsed(), equalTo(0L));
    }

    /**
     * When another call fails and a page cannot even be read, because its function closed a block it returned, the
     * query still fails with the failure that ended it, carrying the unreadable page as suppressed, and the pages
     * that can be read are still released.
     */
    public void testAnUnreadablePageDoesNotHideTheFailureOrKeepOtherPagesHeld() {
        Accounted accounted = new Accounted();
        SourceFunctionResolver resolver = new SourceFunctionResolver(
            new SourceFunctionRegistry(List.of(new ReturningAClosedBlock(), accounted, new Throwing())),
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            new ThreadContext(Settings.EMPTY),
            SourceFunctionResolver.ViewLookup.NONE
        );
        LogicalPlan plan = new UnionAll(Source.EMPTY, List.of(named("closed_block"), named("accounted"), named("boom")), List.of());
        PlainActionFuture<LogicalPlan> future = new PlainActionFuture<>();
        resolver.resolveSourceFunctions(plan, null, null, future);
        IllegalStateException e = expectThrows(IllegalStateException.class, () -> future.actionGet(10, TimeUnit.SECONDS));
        assertThat(e.getMessage(), containsString("cannot say what my columns are"));
        assertThat(e.getSuppressed().length, equalTo(1));
        assertThat(e.getSuppressed()[0].getMessage(), containsString("can't read released block"));
        assertThat(accounted.breaker.getUsed(), equalTo(0L));
    }

    /**
     * With no call failing, an unreadable page next to a charged one does not hide the refusal: the charged page is
     * released and refused by its function's name, and the read failure is kept beside it.
     */
    public void testAnUnreadablePageDoesNotHideTheRefusalOfAChargedOne() {
        Accounted accounted = new Accounted();
        SourceFunctionResolver resolver = new SourceFunctionResolver(
            new SourceFunctionRegistry(List.of(new ReturningAClosedBlock(), accounted)),
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            new ThreadContext(Settings.EMPTY),
            SourceFunctionResolver.ViewLookup.NONE
        );
        LogicalPlan plan = new UnionAll(Source.EMPTY, List.of(named("closed_block"), named("accounted")), List.of());
        PlainActionFuture<LogicalPlan> future = new PlainActionFuture<>();
        resolver.resolveSourceFunctions(plan, null, null, future);
        IllegalStateException e = expectThrows(IllegalStateException.class, () -> future.actionGet(10, TimeUnit.SECONDS));
        assertThat(e.getMessage(), equalTo("[accounted] returned a page whose blocks are charged to a circuit breaker"));
        assertThat(e.getSuppressed().length, equalTo(1));
        assertThat(e.getSuppressed()[0].getMessage(), containsString("can't read released block"));
        assertThat(accounted.breaker.getUsed(), equalTo(0L));
    }

    /**
     * When the hand-off to the planning pool is rejected, planning never resumes, so the charged pages already bound
     * are released on the rejection and the rejection is what the query fails with.
     */
    public void testAChargedPageIsReleasedWhenTheHandOffIsRejected() {
        Accounted accounted = new Accounted();
        Executor rejecting = command -> ((AbstractRunnable) command).onRejection(new EsRejectedExecutionException("rejected", true));
        SourceFunctionResolver resolver = new SourceFunctionResolver(
            new SourceFunctionRegistry(List.of(accounted)),
            rejecting,
            new ThreadContext(Settings.EMPTY),
            SourceFunctionResolver.ViewLookup.NONE
        );
        PlainActionFuture<LogicalPlan> future = new PlainActionFuture<>();
        resolver.resolveSourceFunctions(named("accounted"), null, null, future);
        expectThrows(EsRejectedExecutionException.class, () -> future.actionGet(10, TimeUnit.SECONDS));
        assertThat(accounted.breaker.getUsed(), equalTo(0L));
    }

    /**
     * A page whose closed block sits after a live charged one: the closed block is skipped, the live one is still
     * released, and so is every other charged page, while the failure that ended the query is what it fails with.
     */
    public void testALiveBlockBesideAClosedOneIsStillReleased() {
        ClosingItsSecondBlock closing = new ClosingItsSecondBlock();
        Accounted accounted = new Accounted();
        SourceFunctionResolver resolver = new SourceFunctionResolver(
            new SourceFunctionRegistry(List.of(closing, accounted, new Throwing())),
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            new ThreadContext(Settings.EMPTY),
            SourceFunctionResolver.ViewLookup.NONE
        );
        LogicalPlan plan = new UnionAll(Source.EMPTY, List.of(named("second_closed"), named("accounted"), named("boom")), List.of());
        PlainActionFuture<LogicalPlan> future = new PlainActionFuture<>();
        resolver.resolveSourceFunctions(plan, null, null, future);
        IllegalStateException e = expectThrows(IllegalStateException.class, () -> future.actionGet(10, TimeUnit.SECONDS));
        assertThat(e.getMessage(), containsString("cannot say what my columns are"));
        assertThat(closing.breaker.getUsed(), equalTo(0L));
        assertThat(accounted.breaker.getUsed(), equalTo(0L));
    }

    /**
     * Two places may each get a block over one charged vector. Closing the first block closes the vector, so the
     * second is skipped rather than closing it again, and the pages after it are still released.
     */
    public void testBlocksOverOneVectorAtTwoPlacesAreReleasedOnce() {
        SharingOneChargedVector sharing = new SharingOneChargedVector();
        Accounted accounted = new Accounted();
        SourceFunctionResolver resolver = new SourceFunctionResolver(
            new SourceFunctionRegistry(List.of(sharing, accounted, new Throwing())),
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            new ThreadContext(Settings.EMPTY),
            SourceFunctionResolver.ViewLookup.NONE
        );
        LogicalPlan plan = new UnionAll(
            Source.EMPTY,
            List.of(named("sharing_vector"), named("sharing_vector"), named("accounted"), named("boom")),
            List.of()
        );
        PlainActionFuture<LogicalPlan> future = new PlainActionFuture<>();
        resolver.resolveSourceFunctions(plan, null, null, future);
        IllegalStateException e = expectThrows(IllegalStateException.class, () -> future.actionGet(10, TimeUnit.SECONDS));
        assertThat(e.getMessage(), containsString("cannot say what my columns are"));
        assertThat(sharing.breaker.getUsed(), equalTo(0L));
        assertThat(accounted.breaker.getUsed(), equalTo(0L));
    }

    /** A page of two charged blocks whose second the function has already closed. */
    private static class ClosingItsSecondBlock implements SourceFunction {
        private final CircuitBreaker breaker = new LimitedBreaker(CircuitBreaker.REQUEST, ByteSizeValue.ofMb(1));

        @Override
        public String name() {
            return "second_closed";
        }

        @Override
        public SourceFunctionSignature signature() {
            return SourceFunctionSignature.of(SourceFunctionSignature.string("x"));
        }

        @Override
        public void toRelation(
            SourceFunctionInvocation call,
            List<NamedExpression> metadataFields,
            ProjectMetadata projectMetadata,
            ActionListener<LeafPlan> listener
        ) {
            BlockFactory factory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
            Block second = factory.newConstantLongBlockWith(2L, 1);
            Page page = new Page(factory.newConstantLongBlockWith(1L, 1), second);
            second.close();
            List<Attribute> columns = List.of(
                new ReferenceAttribute(call.source(), "a", DataType.LONG),
                new ReferenceAttribute(call.source(), "b", DataType.LONG)
            );
            listener.onResponse(new LocalRelation(call.source(), columns, LocalSupplier.of(page)));
        }
    }

    /** One charged vector, wrapped in a fresh block and page for every place the function is asked. */
    private static class SharingOneChargedVector implements SourceFunction {
        private final CircuitBreaker breaker = new LimitedBreaker(CircuitBreaker.REQUEST, ByteSizeValue.ofMb(1));
        private final LongVector shared = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE)
            .breaker(breaker)
            .build()
            .newConstantLongVector(1L, 1);

        @Override
        public String name() {
            return "sharing_vector";
        }

        @Override
        public SourceFunctionSignature signature() {
            return SourceFunctionSignature.of(SourceFunctionSignature.string("x"));
        }

        @Override
        public void toRelation(
            SourceFunctionInvocation call,
            List<NamedExpression> metadataFields,
            ProjectMetadata projectMetadata,
            ActionListener<LeafPlan> listener
        ) {
            Attribute column = new ReferenceAttribute(Source.EMPTY, "n", DataType.LONG);
            listener.onResponse(new LocalRelation(call.source(), List.of(column), LocalSupplier.of(new Page(shared.asBlock()))));
        }
    }

    /** One charged block put in its page twice, with a reference for each. */
    private static class HoldingOneChargedBlockTwice implements SourceFunction {
        private final CircuitBreaker breaker = new LimitedBreaker(CircuitBreaker.REQUEST, ByteSizeValue.ofMb(1));

        @Override
        public String name() {
            return "held_twice";
        }

        @Override
        public SourceFunctionSignature signature() {
            return SourceFunctionSignature.of(SourceFunctionSignature.string("x"));
        }

        @Override
        public void toRelation(
            SourceFunctionInvocation call,
            List<NamedExpression> metadataFields,
            ProjectMetadata projectMetadata,
            ActionListener<LeafPlan> listener
        ) {
            BlockFactory factory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
            Page once = new Page(factory.newConstantLongBlockWith(1L, 1));
            Page twice = once.projectBlocks(new int[] { 0, 0 });
            once.releaseBlocks();
            List<Attribute> columns = List.of(
                new ReferenceAttribute(call.source(), "a", DataType.LONG),
                new ReferenceAttribute(call.source(), "b", DataType.LONG)
            );
            listener.onResponse(new LocalRelation(call.source(), columns, LocalSupplier.of(twice)));
        }
    }

    /** Returns a page whose charged block it has already closed, so the page cannot be read. */
    private static class ReturningAClosedBlock implements SourceFunction {
        private final CircuitBreaker breaker = new LimitedBreaker(CircuitBreaker.REQUEST, ByteSizeValue.ofMb(1));

        @Override
        public String name() {
            return "closed_block";
        }

        @Override
        public SourceFunctionSignature signature() {
            return SourceFunctionSignature.of(SourceFunctionSignature.string("x"));
        }

        @Override
        public void toRelation(
            SourceFunctionInvocation call,
            List<NamedExpression> metadataFields,
            ProjectMetadata projectMetadata,
            ActionListener<LeafPlan> listener
        ) {
            BlockFactory factory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
            Block block = factory.newConstantLongBlockWith(1L, 1);
            Page page = new Page(block);
            block.close();
            listener.onResponse(
                new LocalRelation(call.source(), List.of(new ReferenceAttribute(call.source(), "n", DataType.LONG)), LocalSupplier.of(page))
            );
        }
    }

    /**
     * And a function handing back another call is refused too, rather than the leaf surviving the rewrite and being
     * reported to the user as their own syntax being unresolved.
     */
    public void testAFunctionReturningAnotherCallIsRefusedByName() {
        IllegalStateException e = expectThrows(IllegalStateException.class, () -> resolve(new Recursing(), named("recursing")));
        assertThat(e.getMessage(), containsString("[recursing] returned another source function call"));
    }

    private static UnresolvedSourceFunctionRelation named(String function) {
        Source source = Source.EMPTY;
        return new UnresolvedSourceFunctionRelation(
            source,
            new SourceFunctionInvocation(source, function, List.of(new SourceFunctionArgument.Value(source, DataType.KEYWORD, "1"))),
            List.of()
        );
    }

    /** Records the named values it was handed, so a test can assert the function saw them rather than the record. */
    private static class MapReading implements SourceFunction {

        private Map<String, Object> seen;

        @Override
        public String name() {
            return "mapreading";
        }

        @Override
        public SourceFunctionSignature signature() {
            return SourceFunctionSignature.of(
                SourceFunctionSignature.string("upto"),
                SourceFunctionSignature.optional(SourceFunctionSignature.namedValues("options"))
            );
        }

        @Override
        public void toRelation(
            SourceFunctionInvocation call,
            List<NamedExpression> metadataFields,
            ProjectMetadata projectMetadata,
            ActionListener<LeafPlan> listener
        ) {
            seen = call.namedValues(1);
            listener.onResponse(counting(call.source(), 0));
        }
    }

    /** Throws where a function may well throw: working out its own columns, before the listener goes anywhere. */
    private static class Throwing implements SourceFunction {

        @Override
        public String name() {
            return "boom";
        }

        @Override
        public SourceFunctionSignature signature() {
            return SourceFunctionSignature.of(SourceFunctionSignature.string("x"));
        }

        @Override
        public void toRelation(
            SourceFunctionInvocation call,
            List<NamedExpression> metadataFields,
            ProjectMetadata projectMetadata,
            ActionListener<LeafPlan> listener
        ) {
            throw new IllegalStateException("cannot say what my columns are");
        }
    }

    /**
     * A function may throw instead of completing its listener, and the failure has to arrive the way every other
     * failure does: through the listener. Without the guard the exception escapes this method synchronously - so a
     * caller that catches it and then waits on the listener waits for good, because the ref acquired before the
     * function ran is never released and the count never reaches zero.
     */
    public void testFunctionThrowingInsteadOfCompletingFailsTheQuery() {
        SourceFunctionResolver resolver = new SourceFunctionResolver(
            new SourceFunctionRegistry(List.of(new Throwing())),
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            new ThreadContext(Settings.EMPTY),
            SourceFunctionResolver.ViewLookup.NONE
        );
        Source source = Source.EMPTY;
        UnresolvedSourceFunctionRelation leaf = new UnresolvedSourceFunctionRelation(
            source,
            new SourceFunctionInvocation(source, "boom", List.of(new SourceFunctionArgument.Value(source, DataType.KEYWORD, "1"))),
            List.of()
        );
        PlainActionFuture<LogicalPlan> future = new PlainActionFuture<>();
        resolver.resolveSourceFunctions(leaf, null, null, future);

        IllegalStateException e = expectThrows(IllegalStateException.class, future::actionGet);
        assertThat(e.getMessage(), containsString("cannot say what my columns are"));
    }

    /** Completes its listener and then throws, which is the shape the resolver's notifyOnce wrapper is there for. */
    private static class CompletesThenThrows implements SourceFunction {

        @Override
        public String name() {
            return "completes_then_throws";
        }

        @Override
        public SourceFunctionSignature signature() {
            return SourceFunctionSignature.of(SourceFunctionSignature.string("x"));
        }

        @Override
        public void toRelation(
            SourceFunctionInvocation call,
            List<NamedExpression> metadataFields,
            ProjectMetadata projectMetadata,
            ActionListener<LeafPlan> listener
        ) {
            listener.onResponse(counting(call.source(), 2));
            throw new IllegalStateException("answered, and then fell over");
        }
    }

    /**
     * A function that answers and then throws is answered, not failed. {@code ActionListener.run} catches what
     * {@code toRelation} threw and routes it to the listener the function has already completed, so the second
     * notification is the one the wrapper swallows. Without it the reference count is released twice: an
     * {@code AssertionError} here, and in production, where assertions are off, a count reaching zero early and
     * the plan substituted while a bind is still outstanding. Delete the {@code notifyOnce} call in
     * {@code resolveSourceFunctions} and this is what reds.
     */
    public void testAFunctionCompletingAndThenThrowingIsAnswered() {
        assertThat(resolve(new CompletesThenThrows(), named("completes_then_throws")), instanceOf(LocalRelation.class));
    }

    /**
     * Two leaves can compare equal - {@link UnresolvedSourceFunctionRelation}'s equality excludes its own source -
     * so each must still bind and receive its own relation. Keyed by equality instead, both would collapse onto
     * one relation instance and the same attribute ids would be installed twice in one plan.
     */
    public void testTwoCallsSharingASourceEachGetTheirOwnRelation() {
        UnresolvedSourceFunctionRelation left = call("2");
        UnresolvedSourceFunctionRelation right = call("2");
        assertThat(left, equalTo(right));

        Numbers function = new Numbers();
        LogicalPlan resolved = resolve(function, new UnionAll(Source.EMPTY, List.of(left, right), List.of()));

        assertThat(function.bindings.get(), equalTo(2));
        List<LogicalPlan> children = resolved.children();
        assertThat(children.get(0), instanceOf(LocalRelation.class));
        assertThat(children.get(1), instanceOf(LocalRelation.class));
        assertThat(children.get(0) == children.get(1), equalTo(false));
    }

    /**
     * And the mirror of it: one leaf the plan reaches from several parents is asked once per parent. {@code FORK}
     * builds that shape — {@code LogicalPlanBuilder#visitForkCommand} applies every branch's factory to the one
     * plan above it — so {@code FROM f(x) | FORK (..) (..)} arrives here with the same leaf object under each
     * branch, and each place gets its own relation. A function doing I/O therefore pays a round trip per place,
     * which is what the rest of the pipeline already costs for a fork.
     */
    public void testALeafReachedFromSeveralParentsIsAskedPerParent() {
        Numbers function = new Numbers();
        UnresolvedSourceFunctionRelation shared = call("2");
        LogicalPlan plan = forkedOver(shared);

        LogicalPlan resolved = resolve(function, plan);

        assertThat(function.bindings.get(), equalTo(2));
        LogicalPlan left = resolved.children().get(0).children().get(0);
        LogicalPlan right = resolved.children().get(1).children().get(0);
        assertThat(left, instanceOf(LocalRelation.class));
        assertThat(right, instanceOf(LocalRelation.class));
        // Two places, two relations, which is what an index pattern already does: an UnresolvedRelation under two
        // branches is visited once per branch by Analyzer.ResolveTable and yields a new EsRelation each time.
        // Nothing is shared, so nothing has to be made safe to share.
        assertNotSame(left, right);
        // And each carries its own page, so one reader releasing its block cannot reach the other's.
        Page first = ((LocalRelation) left).supplier().get();
        Page second = ((LocalRelation) right).supplier().get();
        assertNotSame(first, second);
        assertNotSame(first.getBlock(0), second.getBlock(0));
    }

    /** What a function hands back is installed as it came: the facility adds no wrapper of its own. */
    public void testARelationIsInstalledExactlyAsItCameBack() {
        LogicalPlan resolved = resolve(new Numbers(), call("2"));

        assertThat(((LocalRelation) resolved).supplier(), instanceOf(ImmediateLocalSupplier.class));
    }

    /**
     * Answers every call from one relation built once, which is the obvious thing to write for a function whose
     * rows follow from its arguments, and what a per-argument cache produces for free.
     */
    private static class Caching implements SourceFunction {
        private final LocalRelation cached = counting(Source.EMPTY, 2);

        @Override
        public String name() {
            return "caching";
        }

        @Override
        public SourceFunctionSignature signature() {
            return SourceFunctionSignature.of(SourceFunctionSignature.string("x"));
        }

        @Override
        public void toRelation(
            SourceFunctionInvocation call,
            List<NamedExpression> metadataFields,
            ProjectMetadata projectMetadata,
            ActionListener<LeafPlan> listener
        ) {
            listener.onResponse(cached);
        }
    }

    /**
     * One relation may not stand in two places, and the facility will not repair it: the first consumer releases
     * the page and the second reads a released block, while the attributes are shared too, so one plan would
     * carry the same ids under two parents. Refused with the function named, rather than crashing in execution
     * with a message that names nothing the author can act on.
     */
    public void testAFunctionAnsweringTwoCallsWithOneRelationIsRefused() {
        IllegalStateException e = expectThrows(
            IllegalStateException.class,
            () -> resolve(new Caching(), new UnionAll(Source.EMPTY, List.of(named("caching"), named("caching")), List.of()))
        );
        assertThat(e.getMessage(), containsString("source function [caching] answered more than one place with the same relation"));
    }

    /**
     * And the arm asking per place created: ONE call, written once, standing under two parents. A function that
     * caches per argument is wrong the moment one argument is reached twice in a query -- the two places would
     * hold one page and one set of attribute ids. Refused the same way, and the message has to name that shape,
     * because the author of such a function is looking for a second call that was never written.
     */
    public void testOneCallUnderSeveralParentsAnsweredWithOneRelationIsRefused() {
        UnresolvedSourceFunctionRelation shared = named("caching");
        LogicalPlan plan = forkedOver(shared);

        IllegalStateException e = expectThrows(IllegalStateException.class, () -> resolve(new Caching(), plan));

        assertThat(e.getMessage(), containsString("source function [caching] answered more than one place"));
        assertThat(e.getMessage(), containsString("each FORK branch and each LET reference"));
    }

    /** The discriminating half: that same cached relation under a single call stands, because it is in one place. */
    public void testACachedRelationUnderOneCallStands() {
        assertThat(resolve(new Caching(), named("caching")), instanceOf(LocalRelation.class));
    }

    /**
     * And the same refusal for a relation the engine completes, which is the case that reads as harmless. Each
     * occurrence of an unresolved leaf does become its own relation downstream, so sharing one looks free — but
     * what runs downstream keys a leaf by identity and pairs it with a scope that varies per place.
     * A stage that collects one scoped relation per occurrence and then skips any relation already in an identity
     * map resolves an object at two places once, under whichever scope reached it first, and the other place
     * inherits that answer.
     * One rule for both kinds, because a carve-out is what a function author reads as permission.
     */
    public void testAFunctionAnsweringTwoPlacesWithOneUnresolvedRelationIsRefused() {
        IllegalStateException e = expectThrows(
            IllegalStateException.class,
            () -> resolve(
                new CachingUnresolved(),
                new UnionAll(Source.EMPTY, List.of(named("caching_unresolved"), named("caching_unresolved")), List.of())
            )
        );
        assertThat(e.getMessage(), containsString("source function [caching_unresolved] answered more than one place"));
    }

    /**
     * Distinct relation objects are not enough, and this is the shape that proves it: a function holding one
     * page, wrapping it in a new {@link LocalRelation} with freshly minted columns per call. Object identity
     * passes it, and both places would still read the one page — whichever consumer gets there first releases
     * the blocks the other is still holding.
     */
    public void testTwoPlacesAnsweredWithOnePageIsRefused() {
        IllegalStateException e = expectThrows(
            IllegalStateException.class,
            () -> resolve(
                new SharingOnePage(),
                new UnionAll(Source.EMPTY, List.of(named("sharing_one_page"), named("sharing_one_page")), List.of())
            )
        );
        assertThat(e.getMessage(), containsString("source function [sharing_one_page] answered more than one place"));
        assertThat(e.getMessage(), containsString("same block"));
    }

    /**
     * A page is only a wrapper, and a block is what gets released: a fresh page per call around one cached block
     * passes a page check and still hands both places the block the first reader releases.
     */
    public void testTwoPlacesAnsweredWithOneBlockInFreshPagesIsRefused() {
        IllegalStateException e = expectThrows(
            IllegalStateException.class,
            () -> resolve(
                new SharingOneBlock(),
                new UnionAll(Source.EMPTY, List.of(named("sharing_one_block"), named("sharing_one_block")), List.of())
            )
        );
        assertThat(e.getMessage(), containsString("source function [sharing_one_block] answered more than one place"));
        assertThat(e.getMessage(), containsString("same block"));
    }

    /** One column id twice in one place's output is malformed, and is named as that rather than as two places. */
    public void testOneColumnIdTwiceInOnePlaceIsRefusedAsSuch() {
        IllegalStateException e = expectThrows(
            IllegalStateException.class,
            () -> resolve(new OneIdInTwoColumns(), named("one_id_in_two_columns"))
        );
        assertThat(e.getMessage(), containsString("source function [one_id_in_two_columns] returned two columns with the same id"));
    }

    /** Under FORK one leaf object stands at both places, so the check must tell places apart, not leaves. */
    public void testOneLeafAtTwoPlacesAnsweredWithOneBlockIsRefused() {
        UnresolvedSourceFunctionRelation shared = named("sharing_one_block");
        IllegalStateException e = expectThrows(IllegalStateException.class, () -> resolve(new SharingOneBlock(), forkedOver(shared)));
        assertThat(e.getMessage(), containsString("same block"));
    }

    public void testOneLeafAtTwoPlacesAnsweredWithOneVectorIsRefused() {
        UnresolvedSourceFunctionRelation shared = named("sharing_one_vector");
        IllegalStateException e = expectThrows(IllegalStateException.class, () -> resolve(new SharingOneVector(), forkedOver(shared)));
        assertThat(e.getMessage(), containsString("same block"));
    }

    private static LogicalPlan forkedOver(UnresolvedSourceFunctionRelation shared) {
        return new UnionAll(
            Source.EMPTY,
            List.of(new Filter(Source.EMPTY, shared, Literal.TRUE), new Filter(Source.EMPTY, shared, Literal.TRUE)),
            List.of()
        );
    }

    /** Below the block: a fresh block per call wrapping one held vector still shares what gets released. */
    public void testTwoPlacesAnsweredWithOneVectorInFreshBlocksIsRefused() {
        IllegalStateException e = expectThrows(
            IllegalStateException.class,
            () -> resolve(
                new SharingOneVector(),
                new UnionAll(Source.EMPTY, List.of(named("sharing_one_vector"), named("sharing_one_vector")), List.of())
            )
        );
        assertThat(e.getMessage(), containsString("source function [sharing_one_vector] answered more than one place"));
    }

    /** The discriminating half: a block repeated within one place's page is not sharing between places. */
    public void testOneBlockInTwoColumnsOfOnePlaceStands() {
        assertThat(resolve(new OneBlockInTwoColumns(), named("one_block_in_two_columns")), instanceOf(LocalRelation.class));
    }

    /**
     * And the other half of the obligation, which no page check would catch: its own page each time, and one
     * static column list, so the two places carry attributes with the same {@code NameId}s. Ids are what the
     * rest of the engine resolves references by, so one plan would carry the same ids under two parents.
     */
    public void testTwoPlacesAnsweredWithOneColumnIdIsRefused() {
        IllegalStateException e = expectThrows(
            IllegalStateException.class,
            () -> resolve(
                new SharingColumnIds(),
                new UnionAll(Source.EMPTY, List.of(named("sharing_column_ids"), named("sharing_column_ids")), List.of())
            )
        );
        assertThat(e.getMessage(), containsString("source function [sharing_column_ids] answered more than one place"));
        assertThat(e.getMessage(), containsString("same column id"));
        assertThat(e.getMessage(), containsString("Each call in a source list"));
    }

    /**
     * The id check is not a page check: a relation of a kind that carries no page, built fresh per call over one
     * column, still puts that column's id under both parents.
     */
    public void testTwoPlacesAnsweredWithOneColumnIdInARowIsRefused() {
        IllegalStateException e = expectThrows(
            IllegalStateException.class,
            () -> resolve(
                new SharingRowColumn(),
                new UnionAll(Source.EMPTY, List.of(named("sharing_row_column"), named("sharing_row_column")), List.of())
            )
        );
        assertThat(e.getMessage(), containsString("source function [sharing_row_column] answered more than one place"));
        assertThat(e.getMessage(), containsString("same column id"));
    }

    /** A new {@link Row} per call, around one held field, so only the column's id is shared. */
    private static class SharingRowColumn implements SourceFunction {
        private final Alias field = new Alias(Source.EMPTY, "n", Literal.integer(Source.EMPTY, 1));

        @Override
        public String name() {
            return "sharing_row_column";
        }

        @Override
        public SourceFunctionSignature signature() {
            return SourceFunctionSignature.of(SourceFunctionSignature.string("x"));
        }

        @Override
        public void toRelation(
            SourceFunctionInvocation call,
            List<NamedExpression> metadataFields,
            ProjectMetadata projectMetadata,
            ActionListener<LeafPlan> listener
        ) {
            listener.onResponse(new Row(call.source(), List.of(field)));
        }
    }

    /** One page held across calls, with columns minted fresh each time, so only the page is shared. */
    private static class SharingOnePage implements SourceFunction {
        private final LocalSupplier shared = counting(Source.EMPTY, 2).supplier();

        @Override
        public String name() {
            return "sharing_one_page";
        }

        @Override
        public SourceFunctionSignature signature() {
            return SourceFunctionSignature.of(SourceFunctionSignature.string("x"));
        }

        @Override
        public void toRelation(
            SourceFunctionInvocation call,
            List<NamedExpression> metadataFields,
            ProjectMetadata projectMetadata,
            ActionListener<LeafPlan> listener
        ) {
            Attribute column = new ReferenceAttribute(Source.EMPTY, "n", DataType.LONG);
            listener.onResponse(new LocalRelation(call.source(), List.of(column), shared));
        }
    }

    /** A fresh block per call around one held vector: the block closes the vector, so the vector is what is shared. */
    private static class SharingOneVector implements SourceFunction {
        private final LongVector shared = PlannerUtils.NON_BREAKING_BLOCK_FACTORY.newConstantLongVector(7L, 2);

        @Override
        public String name() {
            return "sharing_one_vector";
        }

        @Override
        public SourceFunctionSignature signature() {
            return SourceFunctionSignature.of(SourceFunctionSignature.string("x"));
        }

        @Override
        public void toRelation(
            SourceFunctionInvocation call,
            List<NamedExpression> metadataFields,
            ProjectMetadata projectMetadata,
            ActionListener<LeafPlan> listener
        ) {
            Attribute column = new ReferenceAttribute(Source.EMPTY, "n", DataType.LONG);
            listener.onResponse(new LocalRelation(call.source(), List.of(column), LocalSupplier.of(new Page(shared.asBlock()))));
        }
    }

    /** One place whose output names one attribute twice. */
    private static class OneIdInTwoColumns implements SourceFunction {
        @Override
        public String name() {
            return "one_id_in_two_columns";
        }

        @Override
        public SourceFunctionSignature signature() {
            return SourceFunctionSignature.of(SourceFunctionSignature.string("x"));
        }

        @Override
        public void toRelation(
            SourceFunctionInvocation call,
            List<NamedExpression> metadataFields,
            ProjectMetadata projectMetadata,
            ActionListener<LeafPlan> listener
        ) {
            Attribute column = new ReferenceAttribute(Source.EMPTY, "n", DataType.LONG);
            Page page = counting(Source.EMPTY, 2).supplier().peek().projectBlocks(new int[] { 0, 0 });
            listener.onResponse(new LocalRelation(call.source(), List.of(column, column), LocalSupplier.of(page)));
        }
    }

    /** One place, one page holding one block twice, as {@link Page#projectBlocks} builds: nothing is shared. */
    private static class OneBlockInTwoColumns implements SourceFunction {
        @Override
        public String name() {
            return "one_block_in_two_columns";
        }

        @Override
        public SourceFunctionSignature signature() {
            return SourceFunctionSignature.of(SourceFunctionSignature.string("x"));
        }

        @Override
        public void toRelation(
            SourceFunctionInvocation call,
            List<NamedExpression> metadataFields,
            ProjectMetadata projectMetadata,
            ActionListener<LeafPlan> listener
        ) {
            Page page = counting(Source.EMPTY, 2).supplier().peek().projectBlocks(new int[] { 0, 0 });
            List<Attribute> columns = List.of(
                new ReferenceAttribute(Source.EMPTY, "a", DataType.LONG),
                new ReferenceAttribute(Source.EMPTY, "b", DataType.LONG)
            );
            listener.onResponse(new LocalRelation(call.source(), columns, LocalSupplier.of(page)));
        }
    }

    /** A fresh page and fresh columns per call, around one held block. */
    private static class SharingOneBlock implements SourceFunction {
        private final Block shared = counting(Source.EMPTY, 2).supplier().peek().getBlock(0);

        @Override
        public String name() {
            return "sharing_one_block";
        }

        @Override
        public SourceFunctionSignature signature() {
            return SourceFunctionSignature.of(SourceFunctionSignature.string("x"));
        }

        @Override
        public void toRelation(
            SourceFunctionInvocation call,
            List<NamedExpression> metadataFields,
            ProjectMetadata projectMetadata,
            ActionListener<LeafPlan> listener
        ) {
            Attribute column = new ReferenceAttribute(Source.EMPTY, "n", DataType.LONG);
            listener.onResponse(new LocalRelation(call.source(), List.of(column), LocalSupplier.of(new Page(shared))));
        }
    }

    /** The mirror: a page of its own each call, around one column list, so only the ids are shared. */
    private static class SharingColumnIds implements SourceFunction {
        private final List<Attribute> columns = List.of(new ReferenceAttribute(Source.EMPTY, "n", DataType.LONG));

        @Override
        public String name() {
            return "sharing_column_ids";
        }

        @Override
        public SourceFunctionSignature signature() {
            return SourceFunctionSignature.of(SourceFunctionSignature.string("x"));
        }

        @Override
        public void toRelation(
            SourceFunctionInvocation call,
            List<NamedExpression> metadataFields,
            ProjectMetadata projectMetadata,
            ActionListener<LeafPlan> listener
        ) {
            listener.onResponse(new LocalRelation(call.source(), columns, counting(Source.EMPTY, 2).supplier()));
        }
    }

    /** As {@link Caching}, but handing back a leaf the engine completes rather than one it does not. */
    private static class CachingUnresolved implements SourceFunction {
        private final UnresolvedRelation cached = new UnresolvedRelation(
            Source.EMPTY,
            new IndexPattern(Source.EMPTY, "logs"),
            false,
            List.of(),
            IndexMode.STANDARD,
            null
        );

        @Override
        public String name() {
            return "caching_unresolved";
        }

        @Override
        public SourceFunctionSignature signature() {
            return SourceFunctionSignature.of(SourceFunctionSignature.string("x"));
        }

        @Override
        public void toRelation(
            SourceFunctionInvocation call,
            List<NamedExpression> metadataFields,
            ProjectMetadata projectMetadata,
            ActionListener<LeafPlan> listener
        ) {
            listener.onResponse(cached);
        }
    }

    /**
     * A query may name many calls, and they go out together, so the ceiling is checked before any of them is
     * asked rather than by the branch-count check on the optimized plan, which would arrive after every one of
     * them had been made.
     */
    public void testAQueryWiderThanTheCeilingIsRefusedBeforeAnythingIsAsked() {
        Numbers function = new Numbers();
        List<LogicalPlan> calls = new ArrayList<>();
        for (int i = 0; i <= SourceFunctionResolver.MAX_CALLS_PER_QUERY; i++) {
            calls.add(call("1"));
        }

        ParsingException e = expectThrows(ParsingException.class, () -> resolve(function, new UnionAll(Source.EMPTY, calls, List.of())));

        assertThat(
            e.getMessage(),
            containsString("a query may call up to [" + SourceFunctionResolver.MAX_CALLS_PER_QUERY + "] source functions, found [")
        );
        assertThat("nothing may have been asked", function.bindings.get(), equalTo(0));
    }

    /** And a query exactly at the ceiling is not refused, so the check discriminates rather than always firing. */
    public void testAQueryAtTheCeilingIsAllowed() {
        Numbers function = new Numbers();
        List<LogicalPlan> calls = new ArrayList<>();
        for (int i = 0; i < SourceFunctionResolver.MAX_CALLS_PER_QUERY; i++) {
            calls.add(call("1"));
        }

        resolve(function, new UnionAll(Source.EMPTY, calls, List.of()));

        assertThat(function.bindings.get(), equalTo(SourceFunctionResolver.MAX_CALLS_PER_QUERY));
    }

    /** A call of the same function with nothing in the parentheses, which its signature refuses. */
    private static UnresolvedSourceFunctionRelation callWithNoArguments() {
        Source source = Source.EMPTY;
        return new UnresolvedSourceFunctionRelation(source, new SourceFunctionInvocation(source, "numbers", List.of()), List.of());
    }

    private static UnresolvedSourceFunctionRelation call(String argument) {
        Source source = Source.EMPTY;
        return new UnresolvedSourceFunctionRelation(
            source,
            new SourceFunctionInvocation(source, "numbers", List.of(new SourceFunctionArgument.Value(source, DataType.KEYWORD, argument))),
            List.of()
        );
    }

    /**
     * A leaf built by hand: one {@code long} column holding {@code 0..count}. The facility takes any
     * {@link LeafPlan}, so nothing here needs a base class to produce one — which is also what keeps these tests
     * about resolution rather than about how a particular kind of function fills a page.
     */
    private static LocalRelation counting(Source source, long count) {
        Attribute column = new ReferenceAttribute(Source.EMPTY, "n", DataType.LONG);
        LongBlock block;
        try (LongBlock.Builder builder = PlannerUtils.NON_BREAKING_BLOCK_FACTORY.newLongBlockBuilder((int) count)) {
            for (long i = 0; i < count; i++) {
                builder.appendLong(i);
            }
            block = builder.build();
        }
        return new LocalRelation(source, List.of(column), LocalSupplier.of(new Page((int) count, block)));
    }

    private static LogicalPlan resolve(SourceFunction function, LogicalPlan plan) {
        SourceFunctionResolver resolver = new SourceFunctionResolver(
            new SourceFunctionRegistry(List.of(function)),
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            new ThreadContext(Settings.EMPTY),
            SourceFunctionResolver.ViewLookup.NONE
        );
        PlainActionFuture<LogicalPlan> future = new PlainActionFuture<>();
        resolver.resolveSourceFunctions(plan, null, null, future);
        return future.actionGet();
    }

    /** The same, with a view lookup of the test's choosing, which is where the view check asks. */
    private static LogicalPlan resolve(SourceFunction function, LogicalPlan plan, SourceFunctionResolver.ViewLookup views) {
        SourceFunctionResolver resolver = new SourceFunctionResolver(
            new SourceFunctionRegistry(List.of(function)),
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            new ThreadContext(Settings.EMPTY),
            views
        );
        PlainActionFuture<LogicalPlan> future = new PlainActionFuture<>();
        resolver.resolveSourceFunctions(plan, null, "_alias:linked", future);
        return future.actionGet();
    }

    /**
     * Answers as view resolution would for a project holding one view, {@code v}, that the caller may read: the
     * name itself and its {@code ::data} form name it. Reading a name and authorizing it are view resolution's,
     * and tested there; what this stands in for is its answer.
     */
    private static SourceFunctionResolver.ViewLookup viewV() {
        return (patterns, projectRouting, listener) -> {
            Map<String, String> found = new LinkedHashMap<>();
            for (String pattern : patterns) {
                if (pattern.trim().equals("v") || pattern.trim().equals("v::data")) {
                    found.put(pattern.trim(), "v");
                }
            }
            listener.onResponse(found);
        };
    }

    /**
     * One call's exclusion does not hide a view another call named. View resolution applies an exclusion to every name
     * before it in its list, so asking about both calls' patterns at once would let {@code -v} cancel the first call's
     * {@code v}; each call's patterns are asked about on their own.
     */
    public void testOneCallsExclusionDoesNotHideAnotherCallsView() {
        SourceFunctionResolver resolver = new SourceFunctionResolver(
            new SourceFunctionRegistry(List.of(new Echoing())),
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            new ThreadContext(Settings.EMPTY),
            viewVExcludingInOrder()
        );
        LogicalPlan plan = new UnionAll(Source.EMPTY, List.of(echo("v"), echo("logs,-v")), List.of());
        PlainActionFuture<LogicalPlan> future = new PlainActionFuture<>();
        resolver.resolveSourceFunctions(plan, null, null, future);
        ParsingException e = expectThrows(ParsingException.class, future::actionGet);
        assertThat(e.getMessage(), containsString("source function [echoing] cannot read view [v]"));
    }

    /**
     * When two calls each name a view, the first call is the one refused, whichever lookup answers first: the lookups
     * run concurrently, and the message should not depend on which finished.
     */
    public void testTheFirstCallNamingAViewIsRefusedWhicheverLookupAnswersFirst() {
        List<Runnable> answers = new ArrayList<>();
        SourceFunctionResolver.ViewLookup deferred = (patterns, projectRouting, listener) -> answers.add(() -> {
            Map<String, String> found = new LinkedHashMap<>();
            for (String pattern : patterns) {
                if (pattern.trim().equals("v") || pattern.trim().equals("w")) {
                    found.put(pattern.trim(), pattern.trim());
                }
            }
            listener.onResponse(found);
        });
        SourceFunctionResolver resolver = new SourceFunctionResolver(
            new SourceFunctionRegistry(List.of(new Echoing())),
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            new ThreadContext(Settings.EMPTY),
            deferred
        );
        PlainActionFuture<LogicalPlan> future = new PlainActionFuture<>();
        resolver.resolveSourceFunctions(new UnionAll(Source.EMPTY, List.of(echo("v"), echo("w")), List.of()), null, null, future);
        assertThat(answers.size(), equalTo(2));
        answers.get(1).run();
        answers.get(0).run();
        ParsingException e = expectThrows(ParsingException.class, future::actionGet);
        assertThat(e.getMessage(), containsString("cannot read view [v]"));
    }

    /** A call whose own exclusion removes the view it named reads nothing that is a view, and is left alone. */
    public void testACallsOwnExclusionStillRemovesItsView() {
        SourceFunctionResolver resolver = new SourceFunctionResolver(
            new SourceFunctionRegistry(List.of(new Echoing())),
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            new ThreadContext(Settings.EMPTY),
            viewVExcludingInOrder()
        );
        PlainActionFuture<LogicalPlan> future = new PlainActionFuture<>();
        resolver.resolveSourceFunctions(echo("v,logs,-v"), null, null, future);
        assertThat(future.actionGet(), instanceOf(UnresolvedRelation.class));
    }

    /**
     * Answers as view resolution does for a project holding the view {@code v}: an exclusion removes every match of its
     * name earlier in the list it was asked about, which is what makes asking about several calls at once unsafe.
     */
    private static SourceFunctionResolver.ViewLookup viewVExcludingInOrder() {
        return (patterns, projectRouting, listener) -> {
            Map<String, String> found = new LinkedHashMap<>();
            for (String pattern : patterns) {
                String name = pattern.trim();
                if (name.startsWith("-")) {
                    found.remove(name.substring(1));
                } else if (name.equals("v")) {
                    found.put(name, "v");
                }
            }
            listener.onResponse(found);
        };
    }

    private static UnresolvedSourceFunctionRelation echo(String pattern) {
        Source source = Source.EMPTY;
        return new UnresolvedSourceFunctionRelation(
            source,
            new SourceFunctionInvocation(source, "echoing", List.of(new SourceFunctionArgument.Value(source, DataType.KEYWORD, pattern))),
            List.of()
        );
    }

    /** Hands back its argument as the index pattern to read, as a function reading what the user named would. */
    private static class Echoing implements SourceFunction {
        @Override
        public String name() {
            return "echoing";
        }

        @Override
        public SourceFunctionSignature signature() {
            return SourceFunctionSignature.of(SourceFunctionSignature.string("x"));
        }

        @Override
        public void toRelation(
            SourceFunctionInvocation call,
            List<NamedExpression> metadataFields,
            ProjectMetadata projectMetadata,
            ActionListener<LeafPlan> listener
        ) {
            String pattern = (String) ((SourceFunctionArgument.Value) call.arguments().get(0)).value();
            listener.onResponse(
                new UnresolvedRelation(
                    call.source(),
                    new IndexPattern(call.source(), pattern),
                    false,
                    metadataFields,
                    IndexMode.STANDARD,
                    null
                )
            );
        }
    }

    /** Hands back an index pattern of the test's choosing, which is the shape a view name would arrive in. */
    private static class Patterned implements SourceFunction {
        private final String pattern;

        Patterned(String pattern) {
            this.pattern = pattern;
        }

        @Override
        public String name() {
            return "patterned";
        }

        @Override
        public SourceFunctionSignature signature() {
            return SourceFunctionSignature.of(SourceFunctionSignature.string("x"));
        }

        @Override
        public void toRelation(
            SourceFunctionInvocation call,
            List<NamedExpression> metadataFields,
            ProjectMetadata projectMetadata,
            ActionListener<LeafPlan> listener
        ) {
            listener.onResponse(
                new UnresolvedRelation(
                    call.source(),
                    new IndexPattern(call.source(), pattern),
                    false,
                    metadataFields,
                    IndexMode.STANDARD,
                    null
                )
            );
        }
    }

    /**
     * A view a function names would never be expanded -- expansion has already run by the time a function is asked
     * -- so the name would reach the user as an unknown index for a view they can list. Refused instead, naming
     * both the function and the view.
     */
    public void testAFunctionReturningAViewNameIsRefused() {
        ParsingException e = expectThrows(ParsingException.class, () -> resolve(new Patterned("v"), named("patterned"), viewV()));
        assertThat(e.getMessage(), containsString("source function [patterned] cannot read view [v]"));
    }

    /** A selector naming the view is refused for the view it names, which is how view resolution reads it. */
    public void testAFunctionReturningAViewThroughASelectorIsRefusedForTheView() {
        ParsingException e = expectThrows(ParsingException.class, () -> resolve(new Patterned("v::data"), named("patterned"), viewV()));
        assertThat(e.getMessage(), containsString("source function [patterned] cannot read view [v]"));
    }

    /** And a view inside a comma-separated list is found too, which is how a function returning several names returns them. */
    public void testAFunctionReturningAListWithAViewInItIsRefused() {
        ParsingException e = expectThrows(
            ParsingException.class,
            () -> resolve(new Patterned("logs, v ,other"), named("patterned"), viewV())
        );
        assertThat(e.getMessage(), containsString("cannot read view [v]"));
    }

    /** An ordinary index name is not refused for a view existing elsewhere in the project, so the check discriminates. */
    public void testAFunctionReturningAnIndexNameIsAllowedWhereAViewExists() {
        LogicalPlan resolved = resolve(new Patterned("logs"), named("patterned"), viewV());
        assertThat(resolved, instanceOf(UnresolvedRelation.class));
        assertThat(((UnresolvedRelation) resolved).indexPattern().indexPattern(), equalTo("logs"));
    }

    /**
     * Where the lookup reports no view the same return stands. That is the answer for a view the caller may not
     * read as much as for a name that is no view, so the refusal says nothing about a view the caller could not
     * have listed: they see the unknown index they would have seen anyway.
     */
    public void testTheSameReturnStandsWhereTheLookupReportsNoView() {
        LogicalPlan resolved = resolve(new Patterned("v"), named("patterned"), SourceFunctionResolver.ViewLookup.NONE);
        assertThat(resolved, instanceOf(UnresolvedRelation.class));
    }

    /** The lookup is asked about every returned name, under the query's own project routing. */
    public void testTheLookupIsAskedAboutEveryReturnedNameUnderTheQuerysRouting() {
        List<String> asked = new ArrayList<>();
        AtomicReference<String> routing = new AtomicReference<>();
        resolve(new Patterned("logs,other"), named("patterned"), (patterns, projectRouting, listener) -> {
            asked.addAll(List.of(patterns));
            routing.set(projectRouting);
            listener.onResponse(Map.of());
        });
        assertThat(asked, equalTo(List.of("logs", "other")));
        assertThat(routing.get(), equalTo("_alias:linked"));
    }

    /** A failed lookup fails the query rather than letting a pattern through unchecked. */
    public void testAFailedLookupFailsTheQuery() {
        IllegalStateException e = expectThrows(
            IllegalStateException.class,
            () -> resolve(
                new Patterned("v"),
                named("patterned"),
                (patterns, projectRouting, listener) -> listener.onFailure(new IllegalStateException("lookup failed"))
            )
        );
        assertThat(e.getMessage(), equalTo("lookup failed"));
    }

}
