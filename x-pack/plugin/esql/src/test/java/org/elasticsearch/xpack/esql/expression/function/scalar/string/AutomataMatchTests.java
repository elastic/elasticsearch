/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.string;

import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.automaton.Automaton;
import org.apache.lucene.util.automaton.ByteRunAutomaton;
import org.apache.lucene.util.automaton.Operations;
import org.apache.lucene.util.automaton.UTF32ToUTF8;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.LocalCircuitBreaker;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.expression.LoadFromPageEvaluator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.test.ComputeTestCase;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.predicate.regex.AbstractStringPattern;
import org.elasticsearch.xpack.esql.core.expression.predicate.regex.RLikePattern;
import org.elasticsearch.xpack.esql.core.expression.predicate.regex.WildcardPattern;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvAutomataMatch;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CyclicBarrier;

import static org.hamcrest.Matchers.both;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.startsWith;

/**
 * The automaton that {@code LIKE} and {@code RLIKE} evaluators run is built within a budget and is charged to the request
 * breaker, once, while any evaluator runs it.
 */
public class AutomataMatchTests extends ComputeTestCase {

    public void testBuildCountsWhatItKeepsAgainstTheFoldBudget() {
        FoldContext foldCtx = new FoldContext(ByteSizeValue.ofMb(10).getBytes());
        CircuitBreaker budget = foldCtx.circuitBreakerView(Source.EMPTY);
        AutomataMatch.Compiled first = AutomataMatch.Compiled.build(Source.EMPTY, foldCtx, randomPattern(), randomBoolean());
        assertThat(first.ramBytesUsed(), greaterThan(first.automaton().ramBytesUsed()));
        assertThat("what was reserved to build it is given back", budget.getUsed(), equalTo(first.ramBytesUsed()));

        AutomataMatch.Compiled second = AutomataMatch.Compiled.build(Source.EMPTY, foldCtx, randomPattern(), randomBoolean());
        assertThat("the patterns of a plan add up", budget.getUsed(), equalTo(first.ramBytesUsed() + second.ramBytesUsed()));
    }

    public void testPatternsOfOnePlanShareTheFoldBudget() {
        RLikePattern pattern = new RLikePattern("(a|b)*a(a|b){8}");
        long one = AutomataMatch.Compiled.build(Source.EMPTY, FoldContext.small(), pattern, false).ramBytesUsed();
        // room to build any one of them, and to keep three
        FoldContext foldCtx = new FoldContext(ByteSizeValue.ofMb(1).getBytes() + 3 * one);
        int built = 0;
        try {
            for (; built < 100; built++) {
                AutomataMatch.Compiled.build(Source.EMPTY, foldCtx, pattern, false);
            }
            fail("the budget is never exhausted");
        } catch (FoldContext.FoldTooMuchMemoryException e) {
            assertThat(built, both(greaterThanOrEqualTo(3)).and(lessThanOrEqualTo(3 + (int) (ByteSizeValue.ofMb(1).getBytes() / one))));
        }
    }

    public void testBuildIsRefusedPastTheFoldLimit() {
        AbstractStringPattern pattern = randomFrom(new RLikePattern("(a|b)*a(a|b){10}"), new WildcardPattern("*a??????????"));
        FoldContext tooSmall = new FoldContext(ByteSizeValue.ofKb(16).getBytes());
        expectThrows(
            FoldContext.FoldTooMuchMemoryException.class,
            () -> AutomataMatch.Compiled.build(Source.EMPTY, tooSmall, pattern, false)
        );
    }

    /** At its peak the build holds the automaton it reads, the bound on the one it converts to and the table that runs it. */
    public void testEveryStepIsReservedWhileItRuns() {
        AbstractStringPattern pattern = randomFrom(
            new RLikePattern("ab.{" + between(1, 50) + "}c"),
            new WildcardPattern("a?c?" + "é".repeat(between(1, 50))),
            new RLikePattern("(a|b)*a(a|b){3}")
        );
        Automaton utf32 = pattern.createAutomaton(false);
        Automaton utf8 = new UTF32ToUTF8().convert(utf32);
        Automaton dfa = Operations.determinize(utf8, Operations.DEFAULT_DETERMINIZE_WORK_LIMIT);
        long expected = utf32.ramBytesUsed() + AutomataMatch.Compiled.utf8Bytes(utf32) + AutomataMatch.Compiled.runTableBytes(dfa);
        if (utf8.isDeterministic() == false) {
            expected += dfa.ramBytesUsed();
        }

        long[] peak = new long[1];
        CircuitBreaker limited = newLimitedBreaker(ByteSizeValue.ofMb(100));
        CircuitBreaker recording = new NoopCircuitBreaker("recording") {
            @Override
            public void addEstimateBytesAndMaybeBreak(long bytes, String label) {
                limited.addEstimateBytesAndMaybeBreak(bytes, label);
                peak[0] = Math.max(peak[0], limited.getUsed());
            }

            @Override
            public void addWithoutBreaking(long bytes) {
                limited.addWithoutBreaking(bytes);
            }

            @Override
            public long getUsed() {
                return limited.getUsed();
            }
        };
        AutomataMatch.Compiled compiled = AutomataMatch.Compiled.build(recording, pattern, false);
        assertThat(pattern.pattern(), peak[0], equalTo(Math.max(expected, compiled.ramBytesUsed())));
        assertThat("only the result stays reserved", limited.getUsed(), equalTo(compiled.ramBytesUsed()));
        limited.addWithoutBreaking(-compiled.ramBytesUsed());
    }

    /**
     * A long literal has a small automaton, but the table that runs it has an entry per state and distinct byte.
     */
    public void testLongLiteralNeedsRoomForItsRunTable() {
        StringBuilder literal = new StringBuilder();
        for (int i = 0; i < 20_000; i++) {
            literal.append((char) ('a' + i % 26)).append((char) ('A' + i % 26));
        }
        WildcardPattern pattern = new WildcardPattern(literal.toString());
        expectThrows(
            FoldContext.FoldTooMuchMemoryException.class,
            () -> AutomataMatch.Compiled.build(Source.EMPTY, new FoldContext(ByteSizeValue.ofMb(7).getBytes()), pattern, false)
        );
        FoldContext enough = new FoldContext(ByteSizeValue.ofMb(64).getBytes());
        AutomataMatch.Compiled compiled = AutomataMatch.Compiled.build(Source.EMPTY, enough, pattern, false);
        assertThat(compiled.automaton().ramBytesUsed(), greaterThan(ByteSizeValue.ofMb(7).getBytes()));
    }

    public void testRunTableBytesIsWhatTheRunAutomatonAllocates() {
        Automaton dfa = utf8Dfa(randomPattern().createAutomaton(randomBoolean()));
        ByteRunAutomaton run = new ByteRunAutomaton(dfa, true);
        long table = run.ramBytesUsed() - dfa.ramBytesUsed();
        assertThat(AutomataMatch.Compiled.runTableBytes(dfa), both(greaterThanOrEqualTo(table)).and(lessThanOrEqualTo(table + 256)));
    }

    public void testUtf8BoundCoversWhatTheConversionBuilds() {
        AbstractStringPattern pattern = randomFrom(
            new RLikePattern(".{" + between(1, 200) + "}"),
            new RLikePattern("[^a]{" + between(1, 200) + "}"),
            new RLikePattern("(é|ü|x)+[a-zא-ת]*"),
            new WildcardPattern("?".repeat(between(1, 200))),
            new WildcardPattern("plain ascii*"),
            randomPattern()
        );
        Automaton utf32 = pattern.createAutomaton(randomBoolean());
        Automaton utf8 = new UTF32ToUTF8().convert(utf32);
        // the builder's four ints a transition as its array grows by an eighth; then the builder with the finished three ints a
        // transition and two ints and a bit a state; and the map of an int per state converted
        long transitions = utf8.getNumTransitions();
        long peak = Math.max(34 * transitions, 30 * transitions + 9L * utf8.getNumStates()) + 4L * utf32.getNumStates();
        assertThat(pattern.pattern(), AutomataMatch.Compiled.utf8Bytes(utf32), greaterThanOrEqualTo(peak));
    }

    /** No range of code points becomes more states or ranges of bytes than the bound allows for one. */
    public void testUtf8BoundPerRange() {
        int[] edges = { 0, 0x7F, 0x80, 0x7FF, 0x800, 0xFFF, 0x1000, 0xD7FF, 0xE000, 0xFFFF, 0x10000, 0x3FFFF, 0x40000, 0xFFFFF, 0x100000 };
        List<int[]> ranges = new ArrayList<>();
        for (int min : edges) {
            for (int max : edges) {
                for (int d = -1; d <= 1; d++) {
                    ranges.add(new int[] { min, max + d });
                    ranges.add(new int[] { min + d, max });
                }
            }
            ranges.add(new int[] { min, 0x10FFFF });
            ranges.add(new int[] { min, 0x10FFFE });
        }
        for (int i = 0; i < 20_000; i++) {
            ranges.add(new int[] { between(0, 0x10FFFF), between(0, 0x10FFFF) });
        }
        for (int[] range : ranges) {
            int min = Math.min(range[0], range[1]);
            int max = Math.max(range[0], range[1]);
            if (min < 0) {
                continue;
            }
            Automaton utf32 = new Automaton();
            int from = utf32.createState();
            int to = utf32.createState();
            utf32.setAccept(to, true);
            utf32.addTransition(from, to, min, max);
            utf32.finishState();
            Automaton utf8 = new UTF32ToUTF8().convert(utf32);
            String name = "[" + Integer.toHexString(min) + "-" + Integer.toHexString(max) + "]";
            if (max < 0x80) {
                assertThat(name, utf8.getNumStates(), equalTo(2));
                assertThat(name, utf8.getNumTransitions(), equalTo(1));
            } else {
                assertThat(name, utf8.getNumStates() - 2, lessThanOrEqualTo(AutomataMatch.Compiled.UTF8_STATES_PER_RANGE));
                assertThat(name, utf8.getNumTransitions(), lessThanOrEqualTo(AutomataMatch.Compiled.UTF8_TRANSITIONS_PER_RANGE));
            }
        }
    }

    public void testTooComplexIsAClientError() {
        AbstractStringPattern pattern = randomFrom(new RLikePattern("(a|b)*a(a|b){13}"), new WildcardPattern("*a?????????????"));
        var e = expectThrows(
            IllegalArgumentException.class,
            () -> AutomataMatch.Compiled.build(Source.EMPTY, FoldContext.small(), pattern, false)
        );
        assertThat(e.getMessage(), equalTo("Pattern was too complex to determinize"));
    }

    public void testChargesShareOneChargeOnTheRequestBreaker() {
        AutomataMatch.Compiled compiled = AutomataMatch.Compiled.build(Source.EMPTY, FoldContext.small(), randomPattern(), false);
        BlockFactory root = blockFactory();
        CircuitBreaker request = root.breaker();
        DriverContext first = new DriverContext(root.bigArrays(), root, null);
        DriverContext second = new DriverContext(root.bigArrays(), root, null);

        Releasable firstCharge = compiled.charge(first);
        assertThat(request.getUsed(), equalTo(compiled.ramBytesUsed()));
        Releasable secondCharge = compiled.charge(second);
        assertThat(request.getUsed(), equalTo(compiled.ramBytesUsed()));

        firstCharge.close();
        firstCharge.close();
        assertThat("held until the last is closed, however often another is", request.getUsed(), equalTo(compiled.ramBytesUsed()));
        secondCharge.close();
        assertThat(request.getUsed(), equalTo(0L));

        try (Releasable again = compiled.charge(first)) {
            assertThat(request.getUsed(), equalTo(compiled.ramBytesUsed()));
        }
        assertThat(request.getUsed(), equalTo(0L));
    }

    /** A driver's own breaker reserves ahead and is confined to its thread; the charge goes past it to the request's. */
    public void testChargeGoesToTheRequestBreakerNotTheDrivers() {
        AutomataMatch.Compiled compiled = AutomataMatch.Compiled.build(Source.EMPTY, FoldContext.small(), randomPattern(), false);
        BlockFactory root = blockFactory();
        try (
            LocalCircuitBreaker local = new LocalCircuitBreaker(
                root.breaker(),
                ByteSizeValue.ofMb(1).getBytes(),
                ByteSizeValue.ofMb(2).getBytes()
            )
        ) {
            DriverContext context = new DriverContext(root.bigArrays(), root.newChildFactory(local), null);
            try (Releasable charge = compiled.charge(context)) {
                assertThat(root.breaker().getUsed(), equalTo(compiled.ramBytesUsed()));
            }
            assertThat(root.breaker().getUsed(), equalTo(0L));
        }
    }

    public void testConcurrentChargesBalance() throws Exception {
        AutomataMatch.Compiled compiled = AutomataMatch.Compiled.build(Source.EMPTY, FoldContext.small(), randomPattern(), false);
        BlockFactory root = blockFactory();
        DriverContext context = new DriverContext(root.bigArrays(), root, null);
        int threads = between(2, 8);
        CyclicBarrier start = new CyclicBarrier(threads);
        List<Thread> running = new ArrayList<>();
        List<Throwable> failures = new ArrayList<>();
        for (int t = 0; t < threads; t++) {
            Thread thread = new Thread(() -> {
                try {
                    start.await();
                    for (int i = 0; i < 1000; i++) {
                        try (Releasable charge = compiled.charge(context)) {
                            long used = root.breaker().getUsed();
                            if (used != compiled.ramBytesUsed()) {
                                throw new AssertionError("charged [" + used + "] while held");
                            }
                        }
                    }
                } catch (Throwable e) {
                    synchronized (failures) {
                        failures.add(e);
                    }
                }
            });
            thread.start();
            running.add(thread);
        }
        for (Thread thread : running) {
            thread.join();
        }
        assertThat(failures, equalTo(List.of()));
        assertThat(root.breaker().getUsed(), equalTo(0L));
    }

    public void testEvaluatorChargesWhenItFirstRunsAndReleasesWhenClosed() {
        boolean multivalue = randomBoolean();
        ExpressionEvaluator.Factory factory = factory(multivalue, ctx -> new LoadFromPageEvaluator(0), new WildcardPattern("a?c*"));
        assertThat(factory.toString(), startsWith((multivalue ? "Mv" : "") + "AutomataMatchEvaluator["));

        DriverContext context = newDriverContext();
        CircuitBreaker request = context.blockFactory().parent().breaker();
        Page page;
        try (BytesRefBlock.Builder values = context.blockFactory().newBytesRefBlockBuilder(2)) {
            page = new Page(values.appendBytesRef(new BytesRef("abcd")).appendBytesRef(new BytesRef("abd")).build());
        }
        long before = request.getUsed();
        try (ExpressionEvaluator evaluator = factory.get(context); ExpressionEvaluator another = factory.get(context)) {
            assertThat(evaluator.toString(), startsWith((multivalue ? "Mv" : "") + "AutomataMatchEvaluator["));
            assertThat("nothing is charged for an evaluator that hasn't run", request.getUsed(), equalTo(before));
            long charged = 0;
            for (ExpressionEvaluator e : List.of(evaluator, another, evaluator)) {
                try (BooleanBlock result = (BooleanBlock) e.eval(page)) {
                    assertTrue(result.getBoolean(0));
                    assertFalse(result.getBoolean(1));
                }
                if (charged == 0) {
                    charged = request.getUsed() - before;
                    assertThat(charged, greaterThan(0L));
                }
                assertThat("charged once, whichever evaluator runs", request.getUsed() - before, equalTo(charged));
            }
            if (factory instanceof AutomataMatch.ChargingFactory charging) {
                assertThat(charged, equalTo(charging.compiled().ramBytesUsed()));
            }
        } finally {
            page.releaseBlocks();
        }
        assertThat(request.getUsed(), equalTo(0L));
    }

    /** As when a sibling expression fails to build: the evaluator is dropped without being closed. */
    public void testEvaluatorDroppedBeforeItRunsHoldsNothing() {
        ExpressionEvaluator.Factory factory = factory(randomBoolean(), ctx -> new LoadFromPageEvaluator(0), new RLikePattern("a.*"));
        DriverContext context = newDriverContext();
        factory.get(context);
        assertThat(context.blockFactory().parent().breaker().getUsed(), equalTo(0L));
    }

    public void testRefusedChargeFailsTheEvaluationAndLeavesNothingBehind() {
        ExpressionEvaluator.Factory factory = factory(
            randomBoolean(),
            ctx -> new LoadFromPageEvaluator(0),
            new RLikePattern("(a|b)*a(a|b){8}")
        );
        BlockFactory small = blockFactory(ByteSizeValue.ofKb(2));
        DriverContext context = new DriverContext(small.bigArrays(), small, null);
        Page page;
        try (BytesRefBlock.Builder values = context.blockFactory().newBytesRefBlockBuilder(1)) {
            page = new Page(values.appendBytesRef(new BytesRef("a")).build());
        }
        try (ExpressionEvaluator evaluator = factory.get(context)) {
            expectThrows(CircuitBreakingException.class, () -> evaluator.eval(page));
        } finally {
            page.releaseBlocks();
        }
        assertThat(small.breaker().getUsed(), equalTo(0L));
    }

    private static ExpressionEvaluator.Factory factory(
        boolean multivalue,
        ExpressionEvaluator.Factory field,
        AbstractStringPattern pattern
    ) {
        return multivalue
            ? MvAutomataMatch.toEvaluator(Source.EMPTY, FoldContext.small(), field, pattern)
            : AutomataMatch.toEvaluator(Source.EMPTY, FoldContext.small(), field, pattern, false);
    }

    private DriverContext newDriverContext() {
        BlockFactory blockFactory = blockFactory();
        return new DriverContext(blockFactory.bigArrays(), blockFactory, null);
    }

    private static Automaton utf8Dfa(Automaton utf32) {
        return Operations.determinize(new UTF32ToUTF8().convert(utf32), Operations.DEFAULT_DETERMINIZE_WORK_LIMIT);
    }

    private static AbstractStringPattern randomPattern() {
        return randomFrom(
            new RLikePattern("(a|b)*a(a|b){3}"),
            new RLikePattern("é.+ü"),
            new WildcardPattern("a?c*"),
            new WildcardPattern("")
        );
    }
}
