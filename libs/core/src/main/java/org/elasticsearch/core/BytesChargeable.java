/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.core;

/**
 * Allows an implementer to report how much heap memory it will need to use, so that a caller can
 * reserve that amount on a circuit breaker before the memory is allocated.
 */
@FunctionalInterface
public interface BytesChargeable {
    /**
     * @return the number of bytes of heap this object will need to use. Never negative.
     */
    long bytesToCharge();
}
