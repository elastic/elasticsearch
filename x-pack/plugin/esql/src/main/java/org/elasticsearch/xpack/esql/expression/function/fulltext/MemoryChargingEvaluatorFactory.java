/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.fulltext;

import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;

/**
 * Accounts for memory that an evaluator factory holds for all of its evaluators, such as a compiled Lucene query, in
 * the request circuit breaker. A factory can't be closed, so the charge follows its evaluators: the bytes are charged
 * when the first evaluator evaluates a page and released when the last evaluator that evaluated one is closed. Drivers
 * that share the factory charge the bytes once.
 * <p>
 * An evaluator charges on its first page and not when it is created, because only an evaluator that runs in a driver
 * is sure to be closed. The factory of an enclosing expression creates its children one after the other and does not
 * close the ones it has created when a later one fails, so a charge taken at creation could stay on the breaker.
 * <p>
 * The charge goes to the breaker of the parent block factory, which all drivers of a request share. A driver's own
 * breaker is local to its thread, and the evaluator that releases the charge can belong to a different driver than the
 * one that took it.
 */
final class MemoryChargingEvaluatorFactory implements ExpressionEvaluator.Factory {
    static final String LABEL = "esql_runtime_search";

    private final ExpressionEvaluator.Factory delegate;
    private final long bytes;

    /** The breaker holding the charge, or {@code null} while no evaluator holds a share of it. Guarded by {@code this}. */
    private CircuitBreaker charged;
    /** The evaluators that have evaluated a page and are not closed. Guarded by {@code this}. */
    private int chargingEvaluators;

    MemoryChargingEvaluatorFactory(ExpressionEvaluator.Factory delegate, long bytes) {
        this.delegate = delegate;
        this.bytes = bytes;
    }

    /** The factory whose memory this one accounts for. */
    ExpressionEvaluator.Factory delegate() {
        return delegate;
    }

    @Override
    public ExpressionEvaluator get(DriverContext context) {
        return new ChargedEvaluator(delegate.get(context), context.blockFactory().parent().breaker());
    }

    private synchronized Releasable acquire(CircuitBreaker breaker) {
        if (chargingEvaluators == 0) {
            breaker.addEstimateBytesAndMaybeBreak(bytes, LABEL);
            charged = breaker;
        }
        chargingEvaluators++;
        return Releasables.releaseOnce(this::release);
    }

    private synchronized void release() {
        if (--chargingEvaluators == 0) {
            charged.addWithoutBreaking(-bytes, LABEL);
            charged = null;
        }
    }

    @Override
    public boolean eagerEvalSafeInLazy() {
        return delegate.eagerEvalSafeInLazy();
    }

    @Override
    public String toString() {
        return delegate.toString();
    }

    private final class ChargedEvaluator implements ExpressionEvaluator {
        private static final long BASE_RAM_BYTES_USED = RamUsageEstimator.shallowSizeOfInstance(ChargedEvaluator.class);

        private final ExpressionEvaluator delegate;
        private final CircuitBreaker breaker;
        /**
         * This evaluator's share of the factory's charge, or {@code null} before its first page. A driver runs on one
         * thread at a time, so the field needs no synchronization.
         */
        private Releasable charge;

        ChargedEvaluator(ExpressionEvaluator delegate, CircuitBreaker breaker) {
            this.delegate = delegate;
            this.breaker = breaker;
        }

        @Override
        public Block eval(Page page) {
            if (charge == null) {
                charge = acquire(breaker);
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
}
