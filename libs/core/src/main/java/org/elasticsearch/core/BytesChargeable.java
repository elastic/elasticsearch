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
 * A reader that reports the heap one decode of its storage can allocate, so a caller can reserve it on a circuit breaker
 * before the reader allocates it.
 */
@FunctionalInterface
public interface BytesChargeable {
    /**
     * @return the largest number of bytes a single decode of this reader's storage can allocate, or {@code 0} if this
     *         reader's storage never buffers more than the value's own bytes (e.g. uncompressed storage). Never negative.
     */
    long bytesToCharge();
}
