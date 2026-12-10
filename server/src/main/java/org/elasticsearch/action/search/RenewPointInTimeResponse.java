/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.search;

import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.support.TransportAction;
import org.elasticsearch.common.io.stream.StreamOutput;

/**
 * How many readers of a point in time were renewed, see {@link TransportRenewPointInTimeAction}.
 */
public class RenewPointInTimeResponse extends ActionResponse {
    private final int total;
    private final int renewed;

    public RenewPointInTimeResponse(int total, int renewed) {
        this.total = total;
        this.renewed = renewed;
    }

    /**
     * The readers of the point in time, without the shards that were missing when it opened.
     */
    public int total() {
        return total;
    }

    /**
     * The readers that were renewed. The others are gone or relocating, or their node couldn't renew them.
     */
    public int renewed() {
        return renewed;
    }

    @Override
    public void writeTo(StreamOutput out) {
        TransportAction.localOnly();
    }
}
