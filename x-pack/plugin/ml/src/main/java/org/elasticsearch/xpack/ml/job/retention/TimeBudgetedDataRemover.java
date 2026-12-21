/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.ml.job.retention;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.function.BooleanSupplier;

/**
 * Limits how long a {@link MlDataRemover} can use of the shared maintenance time. When only the budget of this remover is
 * spent, the remover stops and reports completion, so the next removers still run. The overall timeout still stops the chain.
 * <p>
 * The budget is checked by the delegate between units of work (for example jobs). A single long operation is not interrupted.
 */
public class TimeBudgetedDataRemover implements MlDataRemover {

    private static final Logger logger = LogManager.getLogger(TimeBudgetedDataRemover.class);

    private final MlDataRemover delegate;
    private final Clock clock;
    private final Duration budget;

    public TimeBudgetedDataRemover(MlDataRemover delegate, Clock clock, Duration budget) {
        this.delegate = delegate;
        this.clock = clock;
        this.budget = budget;
    }

    @Override
    public void remove(float requestsPerSecond, ActionListener<Boolean> listener, BooleanSupplier isTimedOutSupplier) {
        Instant budgetEnd = Instant.now(clock).plus(budget);
        BooleanSupplier budgetSpent = () -> Instant.now(clock).isAfter(budgetEnd);
        delegate.remove(requestsPerSecond, listener.delegateFailureAndWrap((l, completed) -> {
            if (completed == false && isTimedOutSupplier.getAsBoolean() == false) {
                logger.info("Time budget [{}] for [{}] is spent, continuing with the next data removal", budget, delegate.getClass());
                l.onResponse(true);
            } else {
                l.onResponse(completed);
            }
        }), () -> isTimedOutSupplier.getAsBoolean() || budgetSpent.getAsBoolean());
    }
}
