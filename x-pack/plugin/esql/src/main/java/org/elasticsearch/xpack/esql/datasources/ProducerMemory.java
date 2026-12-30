/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.ConcurrentReservingCircuitBreaker;
import org.elasticsearch.compute.data.LocalCircuitBreaker;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;

/**
 * The memory scope of one external-source operator's producers: the {@link BlockFactory} its I/O and parser
 * threads build blocks with, backed by a {@link ConcurrentReservingCircuitBreaker} of its own so those threads
 * charge a local reserve instead of contending on the query's shared breaker for every block.
 * <p>
 * The operator's close returns the reserve. The driver closes its operators before it reports on every path,
 * including an abort that does not wait for async actions, so the reserve is never left on the shared breaker
 * after the driver completes. A producer still winding down after that keeps working: its charges and releases
 * then pass straight through to the shared breaker, so they stay exact and cannot leak.
 */
final class ProducerMemory implements Releasable {
    @Nullable
    private final BlockFactory blockFactory;
    @Nullable
    private final ConcurrentReservingCircuitBreaker breaker;

    private ProducerMemory(@Nullable BlockFactory blockFactory, @Nullable ConcurrentReservingCircuitBreaker breaker) {
        this.blockFactory = blockFactory;
        this.breaker = breaker;
    }

    /**
     * Opens the producer scope for the operator of {@code driverContext}. The reserve wraps the driver's root
     * (thread-safe) breaker and is sized like the driver's {@link LocalCircuitBreaker}. A context without a block
     * factory (only reachable from mocks) gets a scope without one.
     */
    static ProducerMemory open(DriverContext driverContext) {
        BlockFactory root = AsyncExternalSourceOperatorFactory.producerBlockFactory(driverContext);
        if (root == null) {
            return new ProducerMemory(null, null);
        }
        LocalCircuitBreaker.SizeSettings settings = driverContext.localBreakerSettings();
        if (settings == null) {
            settings = LocalCircuitBreaker.SizeSettings.DEFAULT_SETTINGS;
        }
        ConcurrentReservingCircuitBreaker breaker = new ConcurrentReservingCircuitBreaker(root.breaker(), settings);
        return new ProducerMemory(root.newProducerFactory(breaker), breaker);
    }

    @Nullable
    BlockFactory blockFactory() {
        return blockFactory;
    }

    @Nullable
    CircuitBreaker breaker() {
        return breaker;
    }

    /**
     * Returns the reserve. Called from the operator's close; idempotent and safe while producers still run.
     */
    @Override
    public void close() {
        Releasables.close(breaker);
    }
}
