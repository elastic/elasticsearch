/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.security.authz;

import org.elasticsearch.ElasticsearchSecurityException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.client.NoOpClient;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.core.security.SecurityContext;
import org.elasticsearch.xpack.core.security.action.user.HasPrivilegesAction;
import org.elasticsearch.xpack.core.security.action.user.HasPrivilegesRequest;
import org.elasticsearch.xpack.core.security.action.user.HasPrivilegesResponse;
import org.elasticsearch.xpack.core.security.authc.Authentication;
import org.elasticsearch.xpack.core.security.authc.AuthenticationTestHelper;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.arrayContaining;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.sameInstance;

public class RestoreSecurityFeatureStateAuthorizerTests extends ESTestCase {

    private ThreadPool threadPool;
    private SecurityContext securityContext;

    @Before
    public void createServices() {
        threadPool = new TestThreadPool(getTestName());
        securityContext = new SecurityContext(Settings.EMPTY, threadPool.getThreadContext());
    }

    @After
    public void stopThreadPool() {
        terminate(threadPool);
    }

    public void testAllowedWithManageSecurity() throws IOException {
        final Authentication authentication = authenticate();
        final PlainActionFuture<Void> future = new PlainActionFuture<>();
        authorizer(randomBoolean(), hasPrivileges(authentication, true)).authorize(future);
        future.actionGet();
    }

    public void testRejectedWhenEnforced() throws IOException {
        final Authentication authentication = authenticate();
        final PlainActionFuture<Void> future = new PlainActionFuture<>();
        authorizer(true, hasPrivileges(authentication, false)).authorize(future);
        final var e = expectThrows(ElasticsearchSecurityException.class, future::actionGet);
        assertThat(e.status(), equalTo(RestStatus.FORBIDDEN));
        assertThat(
            e.getMessage(),
            equalTo(
                "user ["
                    + authentication.getEffectiveSubject().getUser().principal()
                    + "] does not have the [manage_security] cluster privilege required to restore the security feature state"
            )
        );
    }

    public void testDeprecationWarningWhenNotEnforced() throws IOException {
        final Authentication authentication = authenticate();
        final PlainActionFuture<Void> future = new PlainActionFuture<>();
        authorizer(false, hasPrivileges(authentication, false)).authorize(future);
        future.actionGet();
        assertWarnings(
            "Restoring the security feature state without the [manage_security] cluster privilege is deprecated and will be rejected "
                + "in a future version. Set [xpack.security.authz.restore_security_feature_state.require_manage_security] to [true] "
                + "to reject such requests now."
        );
    }

    public void testPrivilegeCheckFailureIsPropagated() throws IOException {
        authenticate();
        final var failure = new IllegalStateException("boom");
        final PlainActionFuture<Void> future = new PlainActionFuture<>();
        authorizer(randomBoolean(), client((request, listener) -> listener.onFailure(failure))).authorize(future);
        assertThat(expectThrows(IllegalStateException.class, future::actionGet), sameInstance(failure));
    }

    public void testFailsWithoutAuthentication() {
        final PlainActionFuture<Void> future = new PlainActionFuture<>();
        authorizer(randomBoolean(), client((request, listener) -> fail("privileges must not be checked"))).authorize(future);
        assertThat(expectThrows(IllegalStateException.class, future::actionGet).getMessage(), containsString("no authentication"));
    }

    private RestoreSecurityFeatureStateAuthorizer authorizer(boolean enforce, NoOpClient client) {
        final Settings settings = Settings.builder()
            .put(RestoreSecurityFeatureStateAuthorizer.REQUIRE_MANAGE_SECURITY_SETTING.getKey(), enforce)
            .build();
        return new RestoreSecurityFeatureStateAuthorizer(settings, client, securityContext);
    }

    private Authentication authenticate() throws IOException {
        final Authentication authentication = AuthenticationTestHelper.builder().build();
        authentication.writeToContext(threadPool.getThreadContext());
        return authentication;
    }

    private NoOpClient hasPrivileges(Authentication authentication, boolean manageSecurity) {
        final String username = authentication.getEffectiveSubject().getUser().principal();
        return client((request, listener) -> {
            assertThat(request.username(), equalTo(username));
            assertThat(request.clusterPrivileges(), arrayContaining("manage_security"));
            listener.onResponse(
                new HasPrivilegesResponse(username, manageSecurity, Map.of("manage_security", manageSecurity), List.of(), Map.of())
            );
        });
    }

    /**
     * A client that only answers {@link HasPrivilegesAction}, since a real one needs the full security stack. The ITs cover real
     * privilege checks.
     */
    private NoOpClient client(HasPrivilegesHandler handler) {
        return new NoOpClient(threadPool) {
            @Override
            @SuppressWarnings("unchecked")
            protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                assertThat(action, sameInstance(HasPrivilegesAction.INSTANCE));
                handler.handle((HasPrivilegesRequest) request, (ActionListener<HasPrivilegesResponse>) listener);
            }
        };
    }

    @FunctionalInterface
    private interface HasPrivilegesHandler {
        void handle(HasPrivilegesRequest request, ActionListener<HasPrivilegesResponse> listener);
    }
}
