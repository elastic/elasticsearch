/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.transport.TransportResponse;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSplit;

import java.io.IOException;
import java.util.List;

/**
 * Response to {@link NextExternalSplitsRequest} carrying up to {@code maxSplits} splits,
 * an {@code eof} marker when the coordinator broker has exhausted all pages, and any
 * informational page warnings produced during listing/refill.
 */
public class NextExternalSplitsResponse extends TransportResponse {

    private final List<ExternalSplit> splits;
    private final boolean eof;
    private final List<String> warnings;

    public NextExternalSplitsResponse(List<ExternalSplit> splits, boolean eof, List<String> warnings) {
        this.splits = splits == null ? List.of() : List.copyOf(splits);
        this.eof = eof;
        this.warnings = warnings == null ? List.of() : List.copyOf(warnings);
    }

    public NextExternalSplitsResponse(StreamInput in) throws IOException {
        super();
        this.splits = in.readNamedWriteableCollectionAsList(ExternalSplit.class);
        this.eof = in.readBoolean();
        this.warnings = in.readStringCollectionAsList();
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeNamedWriteableCollection(splits);
        out.writeBoolean(eof);
        out.writeStringCollection(warnings);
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
}
