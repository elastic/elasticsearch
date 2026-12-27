/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.search;

import org.elasticsearch.action.ActionRequestValidationException;
import org.elasticsearch.action.UntypedActionRequest;
import org.elasticsearch.action.ValidateActions;
import org.elasticsearch.action.support.TransportAction;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.core.TimeValue;

import java.util.Objects;

/**
 * Renews the readers of a point in time, see {@link TransportRenewPointInTimeAction}. Like {@link ClosePointInTimeRequest} it
 * names no indices, since a user whose privileges come through an alias can't name the ones of the point in time. Security
 * requires the privilege to renew on some index instead.
 */
public class RenewPointInTimeRequest extends UntypedActionRequest {
    private final BytesReference id;
    private final TimeValue keepAlive;

    /**
     * @param id        the id of the point in time
     * @param keepAlive how long its readers live from now without being used
     */
    public RenewPointInTimeRequest(BytesReference id, TimeValue keepAlive) {
        this.id = Objects.requireNonNull(id);
        this.keepAlive = Objects.requireNonNull(keepAlive);
    }

    public BytesReference id() {
        return id;
    }

    public TimeValue keepAlive() {
        return keepAlive;
    }

    @Override
    public ActionRequestValidationException validate() {
        ActionRequestValidationException e = null;
        if (id.length() == 0) {
            e = ValidateActions.addValidationError("id is empty", e);
        }
        if (keepAlive.millis() <= 0) {
            e = ValidateActions.addValidationError("keep alive must be positive", e);
        }
        return e;
    }

    @Override
    public void writeTo(StreamOutput out) {
        TransportAction.localOnly();
    }
}
