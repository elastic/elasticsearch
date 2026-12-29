/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.streaming;

import org.elasticsearch.action.ActionRequestValidationException;
import org.elasticsearch.action.UntypedActionRequest;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;

import java.io.IOException;
import java.util.Objects;

import static org.elasticsearch.action.ValidateActions.addValidationError;

/**
 * A request to delete one stored ES|QL stream, the counterpart of {@code DeleteAsyncResultRequest}.
 * <p>
 * It names exactly one stream by the id the stream POST returned (the encoded form of a {@link StreamId}). It is sent between nodes,
 * because the delete is forwarded to the node that runs the stream task.
 * <p>
 * The wire format has no {@code TransportVersion} guard, on purpose: the stream actions are not in any release (they are on {@code main}
 * only, and the stream endpoints exist on snapshot builds only), so no node of a released version can send or receive this request. The
 * request goes to the node named in the stream id, which is the node that ran the stream POST, so it always has the stream actions. Before
 * the delete was forwarded this request was local only, and {@code writeTo} threw. The first release that ships the stream actions
 * defines this format, and a change after that needs a {@code TransportVersion}.
 */
public class DeleteStreamResultRequest extends UntypedActionRequest {

    private final String id;

    public DeleteStreamResultRequest(String id) {
        this.id = id;
    }

    public DeleteStreamResultRequest(StreamInput in) throws IOException {
        super(in);
        this.id = in.readString();
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        super.writeTo(out);
        out.writeString(id);
    }

    @Override
    public ActionRequestValidationException validate() {
        if (Strings.hasLength(id) == false) {
            return addValidationError("id is required", null);
        }
        return null;
    }

    public String id() {
        return id;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        DeleteStreamResultRequest request = (DeleteStreamResultRequest) o;
        return Objects.equals(id, request.id);
    }

    @Override
    public int hashCode() {
        return Objects.hash(id);
    }
}
