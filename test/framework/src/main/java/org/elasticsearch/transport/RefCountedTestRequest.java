/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.transport;

import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.core.AbstractRefCounted;
import org.elasticsearch.core.RefCounted;

import java.io.IOException;

/**
 * A request that counts references for real, as one that owns pooled bytes does. Leak-tracked, so a test that never releases it
 * fails.
 */
public class RefCountedTestRequest extends AbstractTransportRequest {

    private final AbstractRefCounted counted = AbstractRefCounted.of(() -> {});
    private final RefCounted refs = LeakTracker.wrap(counted);

    public RefCountedTestRequest() {}

    public RefCountedTestRequest(StreamInput in) throws IOException {
        super(in);
    }

    @Override
    public void incRef() {
        refs.incRef();
    }

    @Override
    public boolean tryIncRef() {
        return refs.tryIncRef();
    }

    @Override
    public boolean decRef() {
        return refs.decRef();
    }

    @Override
    public boolean hasReferences() {
        return refs.hasReferences();
    }

    public int refCount() {
        return counted.refCount();
    }
}
