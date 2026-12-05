/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.core.expression;

/**
 * Marker interface for functions that never decrease as their only non-foldable argument grows, such as time buckets:
 * {@code a <= b} implies {@code f(a) <= f(b)}. So if {@code f(a) == f(b)}, every input between {@code a} and {@code b}
 * gives the same result, and rows sorted on the input can be evaluated once per run of equal results, see
 * {@code RunEvaluation}.
 * <p>
 * A marked function must be deterministic and must not emit warnings for that argument: a run takes the result of
 * its ends, so the rows between them are never evaluated on their own.
 */
public interface Monotonic {}
