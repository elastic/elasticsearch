/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.approximation;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.session.Result;

import java.util.function.UnaryOperator;

/**
 * Drives approximation subplan execution and substitutes sample probabilities into the main plan.
 */
public interface ApproximationDriver {

    /**
     * Builds an approximation driver for the logical plan.
     */
    static ApproximationDriver create(LogicalPlan logicalPlan, ApproximationSettings settings) {
        // Verification has already been done before (in SubstituteApproximationPlan)
        // with the minimum transport version for this plan. Therefore, we can just
        // use the current version here instead.
        logicalPlan = ApproximationVerifier.approximated(logicalPlan);
        ApproximationVerifier.QueryProperties queryProperties = ApproximationVerifier.verifyPlanOrThrow(
            logicalPlan,
            TransportVersion.current()
        );
        if (queryProperties.forkBranchProperties() == null) {
            return new Approximation(logicalPlan, queryProperties, settings, false);
        } else {
            return new ForkApproximation(logicalPlan, queryProperties, settings);
        }
    }

    /**
     * Returns the next subplan to execute for calibration, or {@code null} if the main plan can run.
     */
    LogicalPlan firstSubPlan();

    /**
     * Processes a subplan result and returns the substitution of the placeholders that it allows,
     * which leaves a plan as it is until this calibration step is complete. The result is processed
     * once, and the substitution can then be applied to each of the plans the query is split into.
     */
    UnaryOperator<LogicalPlan> processResult(Result result);

    /**
     * Processes a subplan result and returns the main plan with placeholders substituted
     * when this calibration step is complete.
     */
    default LogicalPlan newMainPlan(LogicalPlan mainPlan, Result result) {
        return processResult(result).apply(mainPlan);
    }
}
