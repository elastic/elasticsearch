/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.core.termsenum.action;

import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.rest.RestStatus;

/**
 * A terms enum request set {@code allow_partial} but a node or cluster it has to reach predates the flag. Silently dropping
 * the flag would answer a question the caller did not ask, and skipping that node or cluster would leave its terms out of a
 * response that does not say so, so the whole request fails instead.
 *
 * <p>The coordinator has to recognise this failure when it comes back from another node or a remote cluster, and exceptions
 * lose their type on that trip: a subclass of {@link IllegalArgumentException} is written as a plain one. So the type is not
 * what identifies it. {@link #MARKER_KEY} is exception metadata, which is serialized with the exception, and
 * {@link #isCausedBy} looks for that.
 */
public final class AllowPartialNotSupportedException extends ElasticsearchStatusException {

    /** Metadata that survives serialization, marking the failure for a coordinator that only sees a generic exception. */
    static final String MARKER_KEY = "es.terms_enum.allow_partial_unsupported";

    public AllowPartialNotSupportedException() {
        super("[allow_partial] is not supported by all nodes in the cluster", RestStatus.BAD_REQUEST);
        addMetadata(MARKER_KEY, "true");
    }

    /**
     * Whether {@code failure}, or anything it wraps, is this failure, including a copy that crossed a node or cluster
     * boundary and so is no longer an instance of this class.
     */
    public static boolean isCausedBy(Throwable failure) {
        return failure != null
            && ExceptionsHelper.unwrapCausesAndSuppressed(
                failure,
                t -> t instanceof AllowPartialNotSupportedException
                    || (t instanceof ElasticsearchException e && e.getMetadata(MARKER_KEY) != null)
            ).isPresent();
    }
}
