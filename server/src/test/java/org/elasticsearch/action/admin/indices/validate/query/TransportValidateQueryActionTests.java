/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.admin.indices.validate.query;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.search.SearchSliceMissingException;
import org.elasticsearch.action.support.broadcast.BroadcastShardOperationFailedException;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.block.ClusterBlockException;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.node.DiscoveryNodeUtils;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.test.ESSingleNodeTestCase;
import org.elasticsearch.transport.RemoteTransportException;
import org.elasticsearch.transport.SendRequestTransportException;

import java.util.concurrent.atomic.AtomicReferenceArray;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.instanceOf;

public class TransportValidateQueryActionTests extends ESSingleNodeTestCase {

    /*
     * This test covers a fallthrough bug that we had, where if the index we were validating against did not exist, we would invoke the
     * failure listener, and then fallthrough and invoke the success listener too. This would cause problems when the listener was
     * ultimately wrapping sending a response on the channel, as it could lead to us sending both a failure or success responses, and having
     * them garbled together, or trying to write one after the channel had closed, etc.
     */
    public void testListenerOnlyInvokedOnceWhenIndexDoesNotExist() {
        assertThat(
            safeAwaitFailure(
                ValidateQueryResponse.class,
                listener -> client().admin()
                    .indices()
                    .validateQuery(new ValidateQueryRequest("non-existent-index"), ActionListener.assertOnce(listener))
            ),
            instanceOf(IndexNotFoundException.class)
        );
    }

    public void testReadBlockFailsValidateQuery() {
        createIndex("blocked", Settings.builder().put(IndexMetadata.SETTING_BLOCKS_READ, true).build());

        ValidateQueryRequest request = new ValidateQueryRequest("blocked").query(QueryBuilders.matchAllQuery());
        ClusterBlockException failure = safeAwaitFailure(
            ClusterBlockException.class,
            ValidateQueryResponse.class,
            listener -> client().admin().indices().validateQuery(request, listener)
        );
        assertThat(failure.getMessage(), containsString("index [blocked] blocked by"));
        assertThat(failure.getMessage(), containsString("index read (api)"));
    }

    public void testNoSliceRejectedWhenSliceEnabledIndex() {
        createIndex("slice-enabled", Settings.builder().put(IndexSettings.SLICE_ENABLED.getKey(), true).build());

        SearchSliceMissingException failure = safeAwaitFailure(
            SearchSliceMissingException.class,
            ValidateQueryResponse.class,
            listener -> client().admin().indices().validateQuery(new ValidateQueryRequest("slice-enabled"), listener)
        );
        assertThat(failure.getMessage(), containsString("[_slice] is required when [index.slice.enabled] is true"));
    }

    public void testRoutingRejectedWhenSliceEnabledIndex() {
        createIndex("slice-enabled", Settings.builder().put(IndexSettings.SLICE_ENABLED.getKey(), true).build());

        ValidateQueryRequest request = new ValidateQueryRequest("slice-enabled").routing("manual");
        Exception failure = safeAwaitFailure(
            ValidateQueryResponse.class,
            listener -> client().admin().indices().validateQuery(request, listener)
        );
        assertThat(failure, instanceOf(IllegalArgumentException.class));
        assertThat(failure.getMessage(), containsString("[routing] is not allowed when [index.slice.enabled] is true"));
    }

    public void testSliceAcceptedWhenSliceDisabledIndex() {
        createIndex("slice-disabled");

        ValidateQueryRequest request = new ValidateQueryRequest("slice-disabled").searchSlice("s1");
        ValidateQueryResponse response = safeAwait(listener -> client().admin().indices().validateQuery(request, listener));
        assertTrue(response.isValid());
    }

    public void testSliceAcceptedWhenSliceEnabledIndex() {
        createIndex("slice-enabled", Settings.builder().put(IndexSettings.SLICE_ENABLED.getKey(), true).build());

        ValidateQueryRequest request = new ValidateQueryRequest("slice-enabled").searchSlice("s1");
        ValidateQueryResponse response = safeAwait(listener -> client().admin().indices().validateQuery(request, listener));
        assertTrue(response.isValid());
    }

    /**
     * A trip on this node while it sends a shard request says nothing about the query or the shard, so it fails the request with a 429.
     * A trip on the node that holds the shard is a failure of that shard.
     */
    public void testTripWhileSendingShardRequestFailsValidateQuery() {
        TransportValidateQueryAction action = getInstanceFromNode(TransportValidateQueryAction.class);
        ValidateQueryRequest request = new ValidateQueryRequest("index");
        ShardId shardId = new ShardId("index", "_na_", 0);
        CircuitBreakingException trip = new CircuitBreakingException("tripped", CircuitBreaker.Durability.TRANSIENT);

        Exception sendFailure = new SendRequestTransportException(
            DiscoveryNodeUtils.create("node"),
            ValidateQueryAction.NAME + "[s]",
            trip
        );
        CircuitBreakingException failure = expectThrows(
            CircuitBreakingException.class,
            () -> action.newResponse(request, shardFailure(shardId, sendFailure), ClusterState.EMPTY_STATE)
        );
        assertSame(trip, failure);
        assertEquals(RestStatus.TOO_MANY_REQUESTS, failure.status());

        Exception dataNodeFailure = new RemoteTransportException("tripped on the data node", trip);
        ValidateQueryResponse response = action.newResponse(request, shardFailure(shardId, dataNodeFailure), ClusterState.EMPTY_STATE);
        assertEquals(1, response.getFailedShards());
        assertEquals(RestStatus.TOO_MANY_REQUESTS, response.getShardFailures().getFirst().status());
    }

    private static AtomicReferenceArray<Object> shardFailure(ShardId shardId, Exception e) {
        return new AtomicReferenceArray<>(new Object[] { new BroadcastShardOperationFailedException(shardId, e) });
    }
}
