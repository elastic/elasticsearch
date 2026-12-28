/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.physical;

import org.elasticsearch.xpack.esql.core.expression.Expression;

/**
 * An aggregate whose input is to be sampled, and that corrects its results for that. It is a placeholder: the
 * optimizer replaces it by the regular aggregate it stands for, either on top of sampled input and with corrections
 * for the sampling, or as is when no sampling is needed.
 */
public interface IsSampled {

    /**
     * Returns the probability that the input is sampled with.
     */
    Expression sampleProbability();

    /**
     * Returns the seed to sample whole time series with, so that all nodes sample the same time series.
     */
    long seed();

    /**
     * Returns the regular aggregate this one stands for, without sampling its input.
     */
    AggregateExec withoutSampling();
}
