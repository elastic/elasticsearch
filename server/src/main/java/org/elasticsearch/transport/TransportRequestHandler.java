/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.transport;

import org.elasticsearch.tasks.Task;

public interface TransportRequestHandler<T extends TransportRequest> {

    /**
     * Handles the request and responds on the channel. The transport holds a reference to the request until the handler responds or
     * throws, so it must not do both. The handler needs its own reference only for work that runs after it responds.
     */
    void messageReceived(T request, TransportChannel channel, Task task) throws Exception;
}
