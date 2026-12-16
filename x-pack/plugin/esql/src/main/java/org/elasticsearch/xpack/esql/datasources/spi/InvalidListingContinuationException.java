/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import java.io.IOException;

/**
 * Typed signal raised at the storage-provider boundary when the remote store rejects a paged
 * listing continuation token as invalid or expired. Never retried; allows the coordinator to
 * prune only the cached prefix carrying that token.
 */
public final class InvalidListingContinuationException extends IOException {

    public InvalidListingContinuationException(String message, Throwable cause) {
        super(message, cause);
    }
}
