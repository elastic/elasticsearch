/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.store;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * Shard codec state for tests that counts how often its transient state is released. It lives in this package, rather than
 * nested in the tests using it, as {@code AccountableFieldsTestCoverage} requires a fields test of every {@code Accountable}
 * in the packages it scans, such as {@code org.elasticsearch.index.shard}.
 */
public final class ReleaseCountingShardCodecState implements ShardCodecState {

    private final AtomicInteger released = new AtomicInteger();

    /** How often {@link #releaseTransientState} was called. */
    public int released() {
        return released.get();
    }

    @Override
    public void releaseTransientState() {
        released.incrementAndGet();
    }

    @Override
    public long ramBytesUsed() {
        return 0;
    }
}
