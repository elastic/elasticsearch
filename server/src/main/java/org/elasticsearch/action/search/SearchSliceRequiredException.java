/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.search;

import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.index.SliceIndexing;
import org.elasticsearch.rest.RestStatus;

import java.io.IOException;

/**
 * Raised when a search-style request targets a slice-enabled index without selecting its slices.
 * <p>
 * It has its own type, rather than being an {@link IllegalArgumentException}, so that a caller can still tell it apart after it
 * has crossed the wire, from another node or another cluster. The request is wrong as a whole: a caller that tolerates the
 * failure of some shards must not turn this rejection into a partial result.
 */
public final class SearchSliceRequiredException extends ElasticsearchException {

    /**
     * @param requestDescription the kind of request that was rejected, for example {@code search request}. The targeted indices
     *                           are not named: an expression can expand to many indices, and to indices the caller did not name.
     */
    public SearchSliceRequiredException(String requestDescription) {
        super(
            "["
                + SliceIndexing.FIELD_NAME
                + "] is required when [index.slice.enabled] is true for "
                + requestDescription
                + ": at least one targeted index is slice-enabled"
        );
    }

    public SearchSliceRequiredException(StreamInput in) throws IOException {
        super(in);
    }

    @Override
    public RestStatus status() {
        return RestStatus.BAD_REQUEST;
    }
}
