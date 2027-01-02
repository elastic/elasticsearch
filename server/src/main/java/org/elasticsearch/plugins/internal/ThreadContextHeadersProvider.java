/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.plugins.internal;

import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.tasks.Task;

import java.util.Set;

/**
 * Elasticsearch plugins may provide an implementation of this class (via SPI) in order to add request headers that the node's
 * {@link ThreadContext} preserves when the context is stashed.
 */
public interface ThreadContextHeadersProvider {

    /**
     * Request headers that {@link ThreadContext#stashContext()} preserves, in addition to {@link Task#HEADERS_TO_COPY}, for work within
     * the local cluster. They are not preserved when the context is stashed for a request to a remote cluster.
     */
    Set<String> localHeadersToPreserve();
}
