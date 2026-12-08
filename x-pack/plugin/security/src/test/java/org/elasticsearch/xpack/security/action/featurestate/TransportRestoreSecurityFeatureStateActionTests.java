/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.security.action.featurestate;

import org.elasticsearch.ElasticsearchSecurityException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.client.NoOpClient;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.junit.After;
import org.junit.Before;

import static org.hamcrest.Matchers.sameInstance;

public class TransportRestoreSecurityFeatureStateActionTests extends ESTestCase {

    private ThreadPool threadPool;

    @Before
    public void createThreadPool() {
        threadPool = new TestThreadPool(getTestName());
    }

    @After
    public void stopThreadPool() {
        terminate(threadPool);
    }

    public void testAllowedWhenActionIsAuthorized() {
        final PlainActionFuture<Void> future = new PlainActionFuture<>();
        TransportRestoreSecurityFeatureStateAction.authorizeRestore(client(null), randomBoolean(), future);
        future.actionGet();
    }

    public void testRejectedWhenEnforced() {
        final var denied = new ElasticsearchSecurityException("denied", RestStatus.FORBIDDEN);
        final PlainActionFuture<Void> future = new PlainActionFuture<>();
        TransportRestoreSecurityFeatureStateAction.authorizeRestore(client(denied), true, future);
        assertThat(expectThrows(ElasticsearchSecurityException.class, future::actionGet), sameInstance(denied));
    }

    public void testDeprecationWarningWhenNotEnforced() {
        final PlainActionFuture<Void> future = new PlainActionFuture<>();
        TransportRestoreSecurityFeatureStateAction.authorizeRestore(
            client(new ElasticsearchSecurityException("denied", RestStatus.FORBIDDEN)),
            false,
            future
        );
        future.actionGet();
        assertWarnings(
            "Restoring the security feature state without the [manage_security] cluster privilege is deprecated and will be rejected "
                + "in a future version. Set [xpack.security.authz.restore_security_feature_state.require_manage_security] to [true] "
                + "to reject such requests now."
        );
    }

    public void testOtherFailuresArePropagatedWhenNotEnforced() {
        final var failure = randomFrom(new IllegalStateException("boom"), new ElasticsearchSecurityException("unauthenticated"));
        final PlainActionFuture<Void> future = new PlainActionFuture<>();
        TransportRestoreSecurityFeatureStateAction.authorizeRestore(client(failure), false, future);
        assertThat(expectThrows(Exception.class, future::actionGet), sameInstance(failure));
    }

    private NoOpClient client(Exception failure) {
        return new NoOpClient(threadPool) {
            @Override
            @SuppressWarnings("unchecked")
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                assertThat(action, sameInstance(TransportRestoreSecurityFeatureStateAction.TYPE));
                if (failure == null) {
                    listener.onResponse((Response) ActionResponse.Empty.INSTANCE);
                } else {
                    listener.onFailure(failure);
                }
            }
        };
    }
}
