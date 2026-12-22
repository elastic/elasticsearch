/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.test;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.common.collect.Iterators;
import org.elasticsearch.core.IOUtils;

import java.io.Closeable;
import java.io.IOException;

/**
 * Adapter to make one or more {@link TestCluster} instances compatible with things like try-with-resources blocks and IOUtils.
 */
// NB it is deliberate that TestCluster does not implement AutoCloseable or Closeable, because if we do that then IDEs tell us that we
// should be using a try-with-resources block everywhere and that is almost never correct. The lifecycle of these clusters is managed by the
// test framework itself and should not be touched by most test code. This class provides adapters for the few cases where you do want to
// auto-close these things.
public record CloseableTestClusterWrapper(TestCluster testCluster) implements Closeable {
    @Override
    public void close() throws IOException {
        testCluster().close();
    }

    public static Iterable<Closeable> wrap(Iterable<? extends TestCluster> clusters) {
        return () -> Iterators.map(clusters.iterator(), CloseableTestClusterWrapper::new);
    }

    public static Iterable<Closeable> wrap(TestCluster... clusters) {
        return wrap(() -> Iterators.forArray(clusters));
    }

    /**
     * Closes every node or cluster even if closing an earlier one fails, adding later failures as suppressed. Unlike
     * {@link IOUtils#close(Iterable)}, this continues past an {@link AssertionError}, such as a node shutdown timeout.
     */
    static void closeAll(Iterable<? extends Closeable> closeables) throws IOException {
        Throwable failure = null;
        for (Closeable closeable : closeables) {
            try {
                closeable.close();
            } catch (IOException | RuntimeException | AssertionError e) {
                failure = ExceptionsHelper.useOrSuppress(failure, e);
            }
        }
        if (failure instanceof IOException e) {
            throw e;
        }
        if (failure instanceof RuntimeException e) {
            throw e;
        }
        if (failure instanceof AssertionError e) {
            throw e;
        }
    }
}
