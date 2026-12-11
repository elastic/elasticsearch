/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.core.termsenum.action;

/**
 * A terms enum request set {@code allow_partial} but a node or cluster it has to reach predates the flag. Silently dropping
 * the flag would answer a question the caller did not ask, and skipping that node or cluster would leave its terms out of a
 * response that does not say so, so the whole request fails instead. A dedicated type lets the coordinator recognise this
 * failure when it arrives wrapped in a transport exception and fail the request rather than treat it as one unavailable node.
 */
public final class AllowPartialNotSupportedException extends IllegalArgumentException {

    public AllowPartialNotSupportedException() {
        super("[allow_partial] is not supported by all nodes in the cluster");
    }
}
