/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.string;

import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.RamUsageEstimator;
import org.apache.lucene.util.automaton.Automata;
import org.apache.lucene.util.automaton.Automaton;
import org.apache.lucene.util.automaton.ByteRunAutomaton;
import org.apache.lucene.util.automaton.Operations;
import org.apache.lucene.util.automaton.TooComplexToDeterminizeException;
import org.apache.lucene.util.automaton.Transition;
import org.apache.lucene.util.automaton.UTF32ToUTF8;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.compute.ann.Evaluator;
import org.elasticsearch.compute.ann.Fixed;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.core.SuppressForbidden;
import org.elasticsearch.lucene.util.automaton.CircuitBreakingOperations;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.predicate.regex.AbstractStringPattern;
import org.elasticsearch.xpack.esql.core.tree.Source;

import static org.elasticsearch.xpack.esql.core.expression.predicate.regex.AbstractStringPattern.BREAKER_LABEL;

/**
 * Matches {@link BytesRef}s against {@link Automaton automata}.
 */
public class AutomataMatch {
    /**
     * Build an {@link ExpressionEvaluator.Factory} that will match
     * {@link BytesRef}s against {@code pattern} and return a {@link BooleanBlock}.
     * The automaton is built here and accounted as {@link Compiled} describes.
     */
    public static ExpressionEvaluator.Factory toEvaluator(
        Source source,
        FoldContext foldCtx,
        ExpressionEvaluator.Factory field,
        AbstractStringPattern pattern,
        boolean caseInsensitive
    ) {
        Compiled compiled = Compiled.build(source, foldCtx, pattern, caseInsensitive);
        return new ChargingFactory(compiled, new AutomataMatchEvaluator.Factory(source, field, compiled.automaton(), compiled.dot()));
    }

    /**
     * Wraps the evaluators of {@code delegate}, which run {@code compiled}, so that each keeps it charged while it runs it.
     */
    public record ChargingFactory(Compiled compiled, ExpressionEvaluator.Factory delegate) implements ExpressionEvaluator.Factory {
        @Override
        public ExpressionEvaluator get(DriverContext context) {
            return new ChargingEvaluator(compiled, delegate.get(context), context);
        }

        @Override
        public boolean eagerEvalSafeInLazy() {
            return delegate.eagerEvalSafeInLazy();
        }

        @Override
        public String toString() {
            return delegate.toString();
        }
    }

    private static final class ChargingEvaluator implements ExpressionEvaluator {
        private static final long BASE_RAM_BYTES_USED = RamUsageEstimator.shallowSizeOfInstance(ChargingEvaluator.class);

        private final Compiled compiled;
        private final ExpressionEvaluator delegate;
        private final DriverContext context;
        private Releasable charge;

        ChargingEvaluator(Compiled compiled, ExpressionEvaluator delegate, DriverContext context) {
            this.compiled = compiled;
            this.delegate = delegate;
            this.context = context;
        }

        @Override
        public Block eval(Page page) {
            if (charge == null) {
                // not when it is built: an evaluator dropped while its expression is still being built is never closed
                charge = compiled.charge(context);
            }
            return delegate.eval(page);
        }

        @Override
        public long baseRamBytesUsed() {
            return BASE_RAM_BYTES_USED + delegate.baseRamBytesUsed();
        }

        @Override
        public void close() {
            Releasables.closeExpectNoException(delegate, charge);
        }

        @Override
        public String toString() {
            return delegate.toString();
        }
    }

    /**
     * A pattern compiled to the UTF-8 automaton that evaluators run. It is built once, while the query is planned, and
     * shared by the evaluators of every driver.
     * <p>
     * Its memory is counted in two places, because the plan that holds it can't release anything. Building it, and then
     * holding it, count against the fold budget of the query, which is never given back what the plan keeps: that bounds
     * all the patterns of one plan together. It is also charged to the request breaker, once, from the first time an
     * evaluator runs it until the last evaluator that ran it is closed, so that it is weighed with the memory of other
     * requests while it is in use.
     */
    public static final class Compiled {
        /**
         * The most states and ranges of bytes {@link UTF32ToUTF8} makes of one range of code points, with a small margin:
         * 15 and 22 are the most there are. A range of ASCII becomes one range of bytes and no state.
         */
        static final int UTF8_STATES_PER_RANGE = 16;
        static final int UTF8_TRANSITIONS_PER_RANGE = 24;
        /**
         * Peak bytes per state and per transition of the automaton {@link UTF32ToUTF8} builds. Its builder keeps four ints
         * a transition in an array that grows by an eighth, so 34 bytes while the old array is copied; then the builder
         * and the finished automaton, of three ints a transition and two a state, are live together.
         */
        static final long UTF8_BYTES_PER_STATE = 16;
        static final long UTF8_BYTES_PER_TRANSITION = 40;

        private final ByteRunAutomaton automaton;
        private final String dot;
        private final long ramBytesUsed;

        private CircuitBreaker chargedTo;
        private int charges;

        private Compiled(ByteRunAutomaton automaton, String dot) {
            this.automaton = automaton;
            this.dot = dot;
            this.ramBytesUsed = automaton.ramBytesUsed() + RamUsageEstimator.sizeOf(dot);
        }

        /**
         * Compiles {@code pattern} within the fold budget of the query, which keeps counting the result.
         *
         * @throws IllegalArgumentException if the pattern is too deeply nested or too complex
         * @throws FoldContext.FoldTooMuchMemoryException if it doesn't fit in what is left of the budget
         */
        public static Compiled build(Source source, FoldContext foldCtx, AbstractStringPattern pattern, boolean caseInsensitive) {
            return build(foldCtx.circuitBreakerView(source), pattern, caseInsensitive);
        }

        /** Every step is reserved on {@code budget} before it runs. Only the result stays reserved. */
        @SuppressForbidden(reason = "TODO: replace with manual depth tracking before the overflow occurs")
        static Compiled build(CircuitBreaker budget, AbstractStringPattern pattern, boolean caseInsensitive) {
            Compiled compiled;
            long held = 0;
            try {
                // The empty pattern will accept the empty string
                Automaton utf32 = pattern.pattern().isEmpty()
                    ? Automata.makeEmptyString()
                    : pattern.createAutomaton(caseInsensitive, budget, BREAKER_LABEL);
                held += reserve(budget, utf32.ramBytesUsed());
                /*
                 * ByteRunAutomaton has a way to convert utf32 to utf8, but if we used it
                 * we couldn’t get a nice toDot - so we call UTF32ToUTF8 ourselves.
                 */
                held += reserve(budget, utf8Bytes(utf32));
                Automaton utf8 = new UTF32ToUTF8().convert(utf32);
                Automaton dfa = CircuitBreakingOperations.determinize(
                    utf8,
                    Operations.DEFAULT_DETERMINIZE_WORK_LIMIT,
                    budget,
                    BREAKER_LABEL
                );
                if (dfa != utf8) {
                    held += reserve(budget, dfa.ramBytesUsed());
                }
                held += reserve(budget, runTableBytes(dfa));
                compiled = new Compiled(new ByteRunAutomaton(dfa, true), toDot(dfa));
            } catch (TooComplexToDeterminizeException e) {
                throw new IllegalArgumentException("Pattern was too complex to determinize", e);
            } catch (StackOverflowError e) { // TODO: unsafe - replace with manual depth tracking
                throw new IllegalArgumentException("Pattern nesting is too deep to evaluate", e);
            } finally {
                budget.addWithoutBreaking(-held, BREAKER_LABEL);
            }
            budget.addEstimateBytesAndMaybeBreak(compiled.ramBytesUsed, BREAKER_LABEL);
            return compiled;
        }

        private static long reserve(CircuitBreaker budget, long bytes) {
            budget.addEstimateBytesAndMaybeBreak(bytes, BREAKER_LABEL);
            return bytes;
        }

        /** An upper bound on the peak bytes of {@link UTF32ToUTF8#convert}, which gives no way to account what it builds. */
        static long utf8Bytes(Automaton utf32) {
            long states = utf32.getNumStates();
            long transitions = 0;
            Transition transition = new Transition();
            for (int state = 0; state < utf32.getNumStates(); state++) {
                int count = utf32.initTransition(state, transition);
                for (int i = 0; i < count; i++) {
                    utf32.getNextTransition(transition);
                    if (transition.max < 0x80) {
                        transitions++;
                    } else {
                        states += UTF8_STATES_PER_RANGE;
                        transitions += UTF8_TRANSITIONS_PER_RANGE;
                    }
                }
            }
            // and its map from each state to the one made of it
            return states * UTF8_BYTES_PER_STATE + transitions * UTF8_BYTES_PER_TRANSITION + (long) utf32.getNumStates() * Integer.BYTES;
        }

        /**
         * What {@link ByteRunAutomaton} allocates for {@code dfa}: a transition per state and class of bytes, a bit per
         * state, the class of each byte and the start of each class, with room for their headers.
         */
        static long runTableBytes(Automaton dfa) {
            long states = Math.max(1, dfa.getNumStates());
            long classes = dfa.getStartPoints().length;
            return states * classes * Integer.BYTES + states / Byte.SIZE + (256 + classes) * Integer.BYTES + 256;
        }

        public ByteRunAutomaton automaton() {
            return automaton;
        }

        /** The automaton in <a href="https://graphviz.org/doc/info/lang.html">dot</a>, for the description of an evaluator. */
        public String dot() {
            return dot;
        }

        /** The bytes {@link #charge} charges: the automaton and its description. */
        public long ramBytesUsed() {
            return ramBytesUsed;
        }

        /**
         * Charges the automaton to the request breaker unless another evaluator already holds it there. Closing the
         * result gives up this evaluator's hold, and the last one to close releases the charge.
         */
        public synchronized Releasable charge(DriverContext context) {
            if (charges == 0) {
                // the root breaker, because the charge outlives this driver and its breaker is confined to its thread
                CircuitBreaker breaker = context.blockFactory().parent().breaker();
                breaker.addEstimateBytesAndMaybeBreak(ramBytesUsed, BREAKER_LABEL);
                chargedTo = breaker;
            }
            charges++;
            return Releasables.releaseOnce(this::release);
        }

        private synchronized void release() {
            if (--charges == 0) {
                chargedTo.addWithoutBreaking(-ramBytesUsed, BREAKER_LABEL);
                chargedTo = null;
            }
        }
    }

    /**
     * UTF-8 {@link ByteRunAutomaton} for {@code utf32Automaton}, or {@code null} when the
     * automaton is too complex to determinize. Callers that match many inputs against one
     * pattern must compile once and reuse the result.
     */
    @Nullable
    public static ByteRunAutomaton compile(Automaton utf32Automaton) {
        try {
            Automaton automaton = Operations.determinize(
                new UTF32ToUTF8().convert(utf32Automaton),
                Operations.DEFAULT_DETERMINIZE_WORK_LIMIT
            );
            return new ByteRunAutomaton(automaton, true);
        } catch (TooComplexToDeterminizeException e) {
            return null;
        }
    }

    /**
     * Whether {@code input} is accepted by {@code utf32Automaton} after converting that automaton
     * to UTF-8. {@code null} when the automaton is too complex to determinize — callers must treat
     * that as unknown rather than a miss, so a file is kept rather than skipped unread.
     * Compiles on every call; prefer {@link #compile} plus {@link #matches(BytesRef, ByteRunAutomaton)}
     * when the same pattern is applied to many values.
     */
    @Nullable
    public static Boolean matches(BytesRef input, Automaton utf32Automaton) {
        ByteRunAutomaton run = compile(utf32Automaton);
        if (run == null) {
            return null;
        }
        return matches(input, run);
    }

    /** Whether {@code input} is accepted by a previously {@link #compile compiled} automaton. */
    public static boolean matches(BytesRef input, ByteRunAutomaton run) {
        if (input == null) {
            return false;
        }
        return run.run(input.bytes, input.offset, input.length);
    }

    @Evaluator
    static boolean process(BytesRef input, @Fixed(includeInToString = false) ByteRunAutomaton automaton, @Fixed String pattern) {
        if (input == null) {
            return false;
        }
        return automaton.run(input.bytes, input.offset, input.length);
    }

    private static final int MAX_LENGTH = 1024 * 64;

    /**
     * Convert an {@link Automaton} to <a href="https://graphviz.org/doc/info/lang.html">dot</a>.
     * <p>
     *  This was borrowed from {@link Automaton#toDot} but has been modified to snip if the length
     *  grows too much and to format the bytes differently.
     * </p>
     */
    public static String toDot(Automaton automaton) {
        StringBuilder b = new StringBuilder();
        b.append("digraph Automaton {\n");
        b.append("  rankdir = LR\n");
        b.append("  node [width=0.2, height=0.2, fontsize=8]\n");
        int numStates = automaton.getNumStates();
        if (numStates > 0) {
            b.append("  initial [shape=plaintext,label=\"\"]\n");
            b.append("  initial -> 0\n");
        }

        Transition t = new Transition();

        too_big: for (int state = 0; state < numStates; ++state) {
            b.append("  ");
            b.append(state);
            if (automaton.isAccept(state)) {
                b.append(" [shape=doublecircle,label=\"").append(state).append("\"]\n");
            } else {
                b.append(" [shape=circle,label=\"").append(state).append("\"]\n");
            }

            int numTransitions = automaton.initTransition(state, t);

            for (int i = 0; i < numTransitions; ++i) {
                automaton.getNextTransition(t);

                assert t.max >= t.min;

                b.append("  ");
                b.append(state);
                b.append(" -> ");
                b.append(t.dest);
                b.append(" [label=\"");
                appendByte(t.min, b);
                if (t.max != t.min) {
                    b.append('-');
                    appendByte(t.max, b);
                }

                b.append("\"]\n");
                if (b.length() >= MAX_LENGTH) {
                    b.append("...snip...");
                    break too_big;
                }
            }
        }

        b.append('}');
        return b.toString();
    }

    static void appendByte(int c, StringBuilder b) {
        if (c > 255) {
            throw new UnsupportedOperationException("can only format bytes but got [" + c + "]");
        }
        if (c == 34) {
            b.append("\\\"");
            return;
        }
        if (c == 92) {
            b.append("\\\\");
            return;
        }
        if (c >= 33 && c <= 126) {
            b.appendCodePoint(c);
            return;
        }
        b.append("0x");
        String hex = Integer.toHexString(c);
        switch (hex.length()) {
            case 1 -> b.append('0').append(hex);
            case 2 -> b.append(hex);
            default -> throw new UnsupportedOperationException("can only format bytes");
        }
    }
}
