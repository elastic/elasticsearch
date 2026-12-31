/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.transport.TransportResponse;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSplit;

import java.io.IOException;
import java.util.List;

/**
 * Response to {@link NextExternalSplitsRequest} carrying up to {@code maxSplits} splits,
 * an {@code eof} marker when the coordinator broker has exhausted all pages, any
 * informational page warnings produced during listing/refill, and an optional relayed leading-key
 * TopK bound.
 */
public class NextExternalSplitsResponse extends TransportResponse {

    private final List<ExternalSplit> splits;
    private final boolean eof;
    private final List<String> warnings;
    @Nullable
    private final TopKRelayBound topKBound;

    public NextExternalSplitsResponse(List<ExternalSplit> splits, boolean eof, List<String> warnings) {
        this(splits, eof, warnings, null);
    }

    public NextExternalSplitsResponse(List<ExternalSplit> splits, boolean eof, List<String> warnings, @Nullable TopKRelayBound topKBound) {
        this.splits = splits == null ? List.of() : List.copyOf(splits);
        this.eof = eof;
        this.warnings = warnings == null ? List.of() : List.copyOf(warnings);
        this.topKBound = topKBound;
    }

    public NextExternalSplitsResponse(StreamInput in) throws IOException {
        super();
        this.splits = in.readNamedWriteableCollectionAsList(ExternalSplit.class);
        this.eof = in.readBoolean();
        this.warnings = in.readStringCollectionAsList();
        this.topKBound = in.getTransportVersion().supports(NextExternalSplitsRequest.ESQL_EXTERNAL_TOPK_BOUND_RELAY)
            ? in.readOptionalWriteable(TopKRelayBound::readFrom)
            : null;
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeNamedWriteableCollection(splits);
        out.writeBoolean(eof);
        out.writeStringCollection(warnings);
        if (out.getTransportVersion().supports(NextExternalSplitsRequest.ESQL_EXTERNAL_TOPK_BOUND_RELAY)) {
            out.writeOptionalWriteable(topKBound);
        }
    }

    public List<ExternalSplit> splits() {
        return splits;
    }

    public boolean eof() {
        return eof;
    }

    public List<String> warnings() {
        return warnings;
    }

    @Nullable
    public TopKRelayBound topKBound() {
        return topKBound;
    }
}
