/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.filter;

import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.core.Releasable;

/**
 * The trees built for one driver's bulk scorer of a {@link DocFilterQuery}. The weight of a query is shared by every driver
 * reading a shard, but a tree evaluates expressions, which need the {@link DriverContext} of the driver that runs it. The
 * driver calls {@link #bind()} around the code that builds the bulk scorer, and a tree built there takes the scope's context
 * and is owned by the scope. Closing the scope closes the trees built under it that are still open, and no others.
 */
public final class DocFilterScope implements Releasable {
    private static final ThreadLocal<DocFilterScope> CURRENT = new ThreadLocal<>();

    private final DriverContext driverContext;
    private final OpenTrees open = new OpenTrees();

    public DocFilterScope(DriverContext driverContext) {
        this.driverContext = driverContext;
    }

    public DriverContext driverContext() {
        return driverContext;
    }

    /** Makes this the scope of the calling thread until the returned releasable is closed, then restores the previous one. */
    public Releasable bind() {
        DocFilterScope previous = CURRENT.get();
        CURRENT.set(this);
        return () -> {
            if (previous == null) {
                CURRENT.remove();
            } else {
                CURRENT.set(previous);
            }
        };
    }

    static DocFilterScope current() {
        return CURRENT.get();
    }

    OpenTrees open() {
        return open;
    }

    @Override
    public void close() {
        open.closeAll();
    }
}
