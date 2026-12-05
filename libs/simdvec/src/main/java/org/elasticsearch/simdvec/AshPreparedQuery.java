/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.simdvec;

/**
 * A projected ASH query prepared for one of the layouts that need no per-document correction beyond scale and offset
 * ({@link AshFastScan}, {@link AshInt4Row}): the query the layout's scorer takes, and the affine map from the integer the
 * scorer returns for a code to the approximate dot product {@code <q, code - center>}.
 */
public record AshPreparedQuery(ScoringQuery query, float scale, float bias) {

    /** Returns the approximate dot product with the code the scorer returned {@code raw} for. */
    public float dotProduct(float raw) {
        return Math.fma(raw, scale, bias);
    }
}
