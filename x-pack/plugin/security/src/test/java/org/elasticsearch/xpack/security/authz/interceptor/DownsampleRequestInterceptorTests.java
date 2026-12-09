/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.security.authz.interceptor;

import org.elasticsearch.ElasticsearchSecurityException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.downsample.DownsampleAction;
import org.elasticsearch.action.downsample.DownsampleConfig;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.license.MockLicenseState;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.search.aggregations.bucket.histogram.DateHistogramInterval;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.core.XPackSettings;
import org.elasticsearch.xpack.core.security.authc.Authentication;
import org.elasticsearch.xpack.core.security.authc.Authentication.RealmRef;
import org.elasticsearch.xpack.core.security.authc.AuthenticationTestHelper;
import org.elasticsearch.xpack.core.security.authz.AuthorizationEngine.AuthorizationInfo;
import org.elasticsearch.xpack.core.security.authz.AuthorizationEngine.RequestInfo;
import org.elasticsearch.xpack.core.security.authz.permission.FieldPermissionsCache;
import org.elasticsearch.xpack.core.security.authz.permission.Role;
import org.elasticsearch.xpack.core.security.authz.privilege.IndexPrivilege;
import org.elasticsearch.xpack.core.security.user.InternalUsers;
import org.elasticsearch.xpack.core.security.user.User;
import org.elasticsearch.xpack.security.Security;
import org.elasticsearch.xpack.security.audit.AuditTrailService;
import org.elasticsearch.xpack.security.authz.RBACEngine;
import org.elasticsearch.xpack.security.authz.store.CompositeRolesStore;
import org.junit.Before;

import java.util.Set;

import static org.elasticsearch.test.ActionListenerUtils.anyActionListener;
import static org.elasticsearch.xpack.core.security.test.TestRestrictedIndices.RESTRICTED_INDICES;
import static org.hamcrest.Matchers.equalTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Runs the interceptor against the real {@link RBACEngine}, so that the roles below are evaluated the same way as in production.
 */
public class DownsampleRequestInterceptorTests extends ESTestCase {

    private static final String SOURCE = "source";
    private static final String TARGET = "target";

    private CompositeRolesStore rolesStore;
    private RBACEngine engine;
    private DownsampleRequestInterceptor interceptor;

    @Before
    public void createInterceptor() {
        // Mocked so that each test can hand the role under test to the engine directly.
        rolesStore = mock(CompositeRolesStore.class);
        // No timer factory: it only times the loading of the authorized indices, which the interceptor never asks for.
        engine = new RBACEngine(Settings.EMPTY, rolesStore, new FieldPermissionsCache(Settings.EMPTY), null);

        MockLicenseState licenseState = mock(MockLicenseState.class);
        when(licenseState.copyCurrentLicenseState()).thenReturn(licenseState);
        when(licenseState.isAllowed(Security.AUDITING_FEATURE)).thenReturn(true);
        ClusterService clusterService = mock(ClusterService.class);
        when(clusterService.getClusterSettings()).thenReturn(new ClusterSettings(Settings.EMPTY, Set.of(XPackSettings.AUDIT_ENABLED)));
        interceptor = new DownsampleRequestInterceptor(
            new ThreadContext(Settings.EMPTY),
            new AuditTrailService(null, licenseState, clusterService)
        );
    }

    public void testDeniedWhenTargetCanBeReadButSourceCannot() {
        Role role = Role.builder(RESTRICTED_INDICES, "role").add(IndexPrivilege.MANAGE, SOURCE).add(IndexPrivilege.READ, TARGET).build();
        assertDenied(intercept(userAuthentication(), role));
    }

    public void testDeniedWhenTargetHasMorePrivilegesThanSource() {
        Role role = Role.builder(RESTRICTED_INDICES, "role").add(IndexPrivilege.MANAGE, SOURCE).add(IndexPrivilege.ALL, "*").build();
        // "all" on every index covers the source too, so this role on its own is fine
        intercept(userAuthentication(), role).actionGet();

        role = Role.builder(RESTRICTED_INDICES, "role").add(IndexPrivilege.MANAGE, SOURCE).add(IndexPrivilege.ALL, TARGET).build();
        assertDenied(intercept(userAuthentication(), role));
    }

    /**
     * The index lifecycle management downsamples with the privileges of the user that stored the policy, and that user has usually no
     * privileges on the name that is generated for the target.
     */
    public void testGrantedWhenUserHasNoPrivilegesOnTarget() {
        Role role = Role.builder(RESTRICTED_INDICES, "role").add(IndexPrivilege.MANAGE, SOURCE).build();
        intercept(userAuthentication(), role).actionGet();
    }

    public void testGrantedWhenTargetHasTheSameOrFewerPrivileges() {
        Role role = Role.builder(RESTRICTED_INDICES, "role").add(IndexPrivilege.MANAGE, SOURCE, TARGET).build();
        intercept(userAuthentication(), role).actionGet();

        role = Role.builder(RESTRICTED_INDICES, "role").add(IndexPrivilege.MANAGE, SOURCE).add(IndexPrivilege.READ, SOURCE, TARGET).build();
        intercept(userAuthentication(), role).actionGet();
    }

    /**
     * Internal users are not checked, even with a role that would be denied for a regular user. The data stream lifecycle relies on
     * this to downsample the backing indices of system data streams.
     */
    public void testInternalUsersAreExempt() {
        Role role = Role.builder(RESTRICTED_INDICES, "role").add(IndexPrivilege.MANAGE, SOURCE).add(IndexPrivilege.READ, TARGET).build();
        Authentication authentication = AuthenticationTestHelper.builder()
            .internal(randomFrom(InternalUsers.DATA_STREAM_LIFECYCLE_USER, InternalUsers.XPACK_USER))
            .build();
        intercept(authentication, role).actionGet();
    }

    private static Authentication userAuthentication() {
        return AuthenticationTestHelper.builder()
            .user(new User("user_1", "role"))
            .realmRef(new RealmRef("realm", "type", "node", null))
            .build(false);
    }

    private static void assertDenied(PlainActionFuture<Void> future) {
        ElasticsearchSecurityException e = expectThrows(ElasticsearchSecurityException.class, future::actionGet);
        assertThat(e.status(), equalTo(RestStatus.FORBIDDEN));
        assertThat(
            e.getMessage(),
            equalTo("Downsampling an index is not allowed when the target index has more permissions than the source index")
        );
    }

    private PlainActionFuture<Void> intercept(Authentication authentication, Role role) {
        doAnswer(invocation -> {
            final ActionListener<Tuple<Role, Role>> listener = invocation.getArgument(1);
            listener.onResponse(new Tuple<>(role, role));
            return null;
        }).when(rolesStore).getRoles(any(), anyActionListener());

        RequestInfo requestInfo = new RequestInfo(
            authentication,
            new DownsampleAction.Request(
                TEST_REQUEST_TIMEOUT,
                SOURCE,
                TARGET,
                null,
                new DownsampleConfig(DateHistogramInterval.HOUR, null)
            ),
            DownsampleAction.NAME,
            null
        );
        PlainActionFuture<AuthorizationInfo> authorizationInfo = new PlainActionFuture<>();
        engine.resolveAuthorizationInfo(requestInfo, authorizationInfo);

        PlainActionFuture<Void> future = new PlainActionFuture<>();
        interceptor.intercept(requestInfo, engine, authorizationInfo.actionGet()).addListener(future);
        return future;
    }
}
