/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.xpack.core.security.SecurityContext;
import org.elasticsearch.xpack.core.security.authc.Authentication;

/**
 * The refusals a node applies to a received plan that reads external data. The plan's read is executed as the
 * coordinator planned it, without re-checking the dataset against this node's registry or the user's privileges: the
 * sender is trusted. A request on the transport port carries an identity its sending node writes and this node does not
 * verify, so a peer that can send one can already act as any user here. That holds for a node of this cluster and for
 * a remote cluster connected with certificates, which is trusted the same way. What a node refuses is who sent the plan
 * and in what shape:
 * <ul>
 *   <li>any external node in a request that arrived on the remote-cluster server port, or under a cross-cluster-access
 *       authentication ({@link #isCrossClusterAccess}): datasets are local to the cluster that registered them, a remote
 *       cluster's plan is built from indices only, and a direct request over that port must not be able to read external
 *       data with this node's credentials. The port is checked as well as the identity because a linked serverless
 *       project calls in on it as a user, not as a cross-cluster subject;</li>
 *   <li>an external node in a request shape no coordinator sends ({@link #unexpectedShape}).</li>
 * </ul>
 */
public final class ExternalSourceAuthorizer {

    private final SecurityContext securityContext;

    /** @param threadContext the handler's thread context, read for the request's authentication */
    public ExternalSourceAuthorizer(ThreadContext threadContext) {
        this.securityContext = new SecurityContext(Settings.EMPTY, threadContext);
    }

    /**
     * Whether the request in the current thread context is authenticated as cross-cluster access. {@code false} when
     * security is disabled, since then no authentication is in the context at all.
     */
    public boolean isCrossClusterAccess() {
        Authentication authentication = securityContext.getAuthentication();
        return authentication != null && authentication.isCrossClusterAccess();
    }

    /**
     * The refusal for an external node from the remote-cluster server port, under a cross-cluster-access authentication or
     * in a remote-cluster compute.
     */
    public static ElasticsearchStatusException notLocal() {
        return new ElasticsearchStatusException(
            "external datasets are local to the cluster that registered them and cannot be read by a cross-cluster request",
            RestStatus.BAD_REQUEST
        );
    }

    /** The refusal for an external node in a request shape no coordinator sends. */
    public static ElasticsearchStatusException unexpectedShape(String what) {
        return new ElasticsearchStatusException("external datasets cannot be read by {}", RestStatus.BAD_REQUEST, what);
    }
}
