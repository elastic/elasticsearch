/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.ml.datafeed.extractor.esql;

import org.elasticsearch.common.bytes.BytesReference;

import java.util.List;

/**
 * The documents of one ES|QL response. {@code starts} lists, in order, the first row and every row that follows a gap long enough
 * to need a clock skip, so the datafeed job can post the response in batches.
 */
public record EsqlPayload(BytesReference ndjson, List<PostStart> starts) {

    /** Where a posting batch starts in {@link #ndjson()}: the byte offset of its first row and that row's time. */
    public record PostStart(int byteOffset, long recordTimeMs) {}

    public EsqlPayload {
        assert starts.isEmpty() == false && starts.get(0).byteOffset() == 0 : "the first start is the beginning of the payload";
        starts = List.copyOf(starts);
    }
}
