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
import org.elasticsearch.action.IndicesRequest;
import org.elasticsearch.action.UntypedActionRequest;
import org.elasticsearch.action.ValidateActions;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.action.support.TransportAction;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.core.TimeValue;

import java.util.Objects;

/**
 * Renews the readers of a point in time, see {@link TransportRenewPointInTimeAction}. Its indices are those of the point in
 * time, as for a search on it.
 */
public class RenewPointInTimeRequest extends UntypedActionRequest implements IndicesRequest {
    private final BytesReference id;
    private final TimeValue keepAlive;
    private String[] indices;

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
    public String[] indices() {
        if (indices == null) {
            indices = SearchContextId.decodeIndices(id);
        }
        return indices;
    }

    @Override
    public IndicesOptions indicesOptions() {
        return IndicesOptions.STRICT_NO_EXPAND_FORBID_CLOSED;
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
