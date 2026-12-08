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
import org.elasticsearch.core.Nullable;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.transport.RemoteClusterPortSettings;
import org.elasticsearch.xpack.core.security.SecurityContext;
import org.elasticsearch.xpack.core.security.authc.Authentication;
import org.elasticsearch.xpack.esql.plan.logical.ExternalRelation;
import org.elasticsearch.xpack.esql.plan.physical.ExternalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.FragmentExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;

/**
 * What a node checks on a plan it received over the wire that reads external data.
 * <p>
 * Such a read is executed as the coordinator planned it: the dataset was authorized and resolved where the query was
 * planned, and the receiving node looks nothing up in its own registry. The sender is trusted. A request on the ordinary
 * transport port carries an identity its sending node writes and the receiving node does not verify, so a peer that can
 * send one can already act as any user here: a node of this cluster, and a remote cluster connected with certificates,
 * which is trusted the same way. What a node refuses is who sent the plan and in what shape:
 * <ul>
 *   <li>a plan from outside the cluster ({@link #fromOutsideCluster}): datasets are local to the cluster that registered
 *       them, a remote cluster's plan is built from indices only, and no coordinator sends an external read to another
 *       cluster. That covers the remote-cluster server port, whoever the caller claims to be (a linked serverless project
 *       calls in there as a user, not as a cross-cluster subject), and a cross-cluster-access authentication;</li>
 *   <li>a plan in a shape no coordinator sends ({@link #unexpectedShape}).</li>
 * </ul>
 */
public final class ReceivedExternalPlans {

    private ReceivedExternalPlans() {}

    /**
     * Whether the plan reads external data: any {@link ExternalSourceExec} in the physical tree or {@link ExternalRelation}
     * inside a {@link FragmentExec}'s logical fragment, wherever they sit (under an exchange, in a {@code UnionAll} branch,
     * on the right side of a join), whether or not it names a registered dataset. {@code null} stands for a plan that was
     * not sent (an absent lookup pre-join plan).
     */
    public static boolean readsExternalData(@Nullable PhysicalPlan plan) {
        if (plan == null) {
            return false;
        }
        return plan.anyMatch(
            node -> node instanceof ExternalSourceExec
                || (node instanceof FragmentExec fragment && fragment.fragment().anyMatch(ExternalRelation.class::isInstance))
        );
    }

    /**
     * Whether the request came from outside this cluster: it arrived on the remote-cluster server port, or it carries a
     * cross-cluster-access authentication.
     *
     * @param profileName   the transport profile the request arrived on
     * @param threadContext the request's thread context, read for its authentication; none is there with security off
     */
    public static boolean fromOutsideCluster(String profileName, ThreadContext threadContext) {
        if (RemoteClusterPortSettings.REMOTE_CLUSTER_PROFILE.equals(profileName)) {
            return true;
        }
        Authentication authentication = new SecurityContext(Settings.EMPTY, threadContext).getAuthentication();
        return authentication != null && authentication.isCrossClusterAccess();
    }

    /** The refusal of an external read from outside the cluster ({@link #fromOutsideCluster}) or in a remote-cluster compute. */
    public static ElasticsearchStatusException notLocal() {
        return new ElasticsearchStatusException(
            "external datasets are local to the cluster that registered them and cannot be read by a cross-cluster request",
            RestStatus.BAD_REQUEST
        );
    }

    /** The refusal of an external read in a request shape no coordinator sends. */
    public static ElasticsearchStatusException unexpectedShape(String what) {
        return new ElasticsearchStatusException("external datasets cannot be read by {}", RestStatus.BAD_REQUEST, what);
    }
}
