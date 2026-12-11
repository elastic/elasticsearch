/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.security.authz.interceptor;

import org.elasticsearch.ElasticsearchSecurityException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.admin.cluster.snapshots.restore.RestoreSnapshotRequest;
import org.elasticsearch.action.admin.cluster.snapshots.restore.TransportRestoreSnapshotAction;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.license.MockLicenseState;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.transport.EmptyRequest;
import org.elasticsearch.transport.TransportRequest;
import org.elasticsearch.xpack.core.XPackSettings;
import org.elasticsearch.xpack.core.security.authc.Authentication;
import org.elasticsearch.xpack.core.security.authc.AuthenticationTestHelper;
import org.elasticsearch.xpack.core.security.authz.AuthorizationEngine;
import org.elasticsearch.xpack.core.security.authz.AuthorizationEngine.AuthorizationInfo;
import org.elasticsearch.xpack.core.security.authz.AuthorizationEngine.PrivilegesCheckResult;
import org.elasticsearch.xpack.core.security.authz.AuthorizationEngine.PrivilegesToCheck;
import org.elasticsearch.xpack.core.security.authz.AuthorizationEngine.RequestInfo;
import org.elasticsearch.xpack.core.security.user.User;
import org.elasticsearch.xpack.security.Security;
import org.elasticsearch.xpack.security.audit.AuditTrail;
import org.elasticsearch.xpack.security.audit.AuditTrailService;
import org.junit.Before;

import java.util.Set;

import static org.elasticsearch.test.ActionListenerUtils.anyActionListener;
import static org.hamcrest.Matchers.arrayContaining;
import static org.hamcrest.Matchers.equalTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

public class RestoreSnapshotRequestInterceptorTests extends ESTestCase {

    private static final String FEATURE = "security";
    private static final String WARNING = "Restoring the security feature state without the [manage_security] cluster privilege is "
        + "deprecated and will be rejected in a future version. Set "
        + "[xpack.security.authz.restore_security_feature_state.require_manage_security] to [true] to reject such requests now.";

    private ThreadContext threadContext;
    private AuditTrail auditTrail;
    private AuditTrailService auditTrailService;
    private Authentication authentication;
    private AuthorizationInfo authorizationInfo;
    // Mocked like in the other interceptor tests: the privilege check itself is the authorization engine's concern.
    private AuthorizationEngine engine;

    @Before
    public void createServices() {
        threadContext = new ThreadContext(Settings.EMPTY);
        auditTrail = mock(AuditTrail.class);
        final MockLicenseState licenseState = mock(MockLicenseState.class);
        when(licenseState.copyCurrentLicenseState()).thenReturn(licenseState);
        when(licenseState.isAllowed(Security.AUDITING_FEATURE)).thenReturn(true);
        final ClusterService clusterService = mock(ClusterService.class);
        when(clusterService.getClusterSettings()).thenReturn(
            new ClusterSettings(
                Settings.builder().put(XPackSettings.AUDIT_ENABLED.getKey(), true).build(),
                Set.of(XPackSettings.AUDIT_ENABLED)
            )
        );
        auditTrailService = new AuditTrailService(auditTrail, licenseState, clusterService);
        authentication = AuthenticationTestHelper.builder().user(new User("john", "role")).build(false);
        authorizationInfo = mock(AuthorizationInfo.class);
        engine = mock(AuthorizationEngine.class);
    }

    public void testRequestsFeatureState() {
        assertFalse(RestoreSnapshotRequestInterceptor.requestsFeatureState(restoreRequest(false), FEATURE));
        assertTrue(RestoreSnapshotRequestInterceptor.requestsFeatureState(restoreRequest(true), FEATURE));
        assertFalse(RestoreSnapshotRequestInterceptor.requestsFeatureState(restoreRequest(randomBoolean(), "none"), FEATURE));
        assertFalse(RestoreSnapshotRequestInterceptor.requestsFeatureState(restoreRequest(randomBoolean(), "other"), FEATURE));
        assertTrue(RestoreSnapshotRequestInterceptor.requestsFeatureState(restoreRequest(randomBoolean(), FEATURE), FEATURE));
        assertTrue(RestoreSnapshotRequestInterceptor.requestsFeatureState(restoreRequest(randomBoolean(), "other", FEATURE), FEATURE));
    }

    public void testIgnoresRequestsThatDoNotRestoreTheSecurityFeatureState() {
        final RestoreSnapshotRequestInterceptor interceptor = interceptor(randomBoolean());
        assertTrue(interceptor.intercept(requestInfo(new EmptyRequest()), engine, authorizationInfo).isSuccess());
        assertTrue(interceptor.intercept(requestInfo(restoreRequest(false)), engine, authorizationInfo).isSuccess());
        assertTrue(interceptor.intercept(requestInfo(restoreRequest(true, "none")), engine, authorizationInfo).isSuccess());
        verifyNoInteractions(engine, auditTrail);
    }

    public void testAllowsWithManageSecurity() {
        respondToPrivilegeCheck(PrivilegesCheckResult.ALL_CHECKS_SUCCESS_NO_DETAILS);
        final PlainActionFuture<Void> future = new PlainActionFuture<>();
        interceptor(randomBoolean()).intercept(requestInfo(restoreRequest(randomBoolean(), FEATURE)), engine, authorizationInfo)
            .addListener(future);
        future.actionGet();
        verifyNoInteractions(auditTrail);
    }

    public void testRejectsAndAuditsWithoutManageSecurityWhenEnforced() {
        respondToPrivilegeCheck(PrivilegesCheckResult.SOME_CHECKS_FAILURE_NO_DETAILS);
        final RestoreSnapshotRequest request = restoreRequest(randomBoolean(), FEATURE);
        final PlainActionFuture<Void> future = new PlainActionFuture<>();
        interceptor(true).intercept(requestInfo(request), engine, authorizationInfo).addListener(future);
        final ElasticsearchSecurityException e = expectThrows(ElasticsearchSecurityException.class, future::actionGet);
        assertThat(e.status(), equalTo(RestStatus.FORBIDDEN));
        assertThat(
            e.getMessage(),
            equalTo("user [john] does not have the [manage_security] cluster privilege required to restore the security feature state")
        );
        verify(auditTrail).accessDenied(any(), eq(authentication), eq(TransportRestoreSnapshotAction.TYPE.name()), eq(request), any());
    }

    public void testWarnsWithoutManageSecurityWhenNotEnforced() {
        respondToPrivilegeCheck(PrivilegesCheckResult.SOME_CHECKS_FAILURE_NO_DETAILS);
        final PlainActionFuture<Void> future = new PlainActionFuture<>();
        interceptor(false).intercept(requestInfo(restoreRequest(randomBoolean(), FEATURE)), engine, authorizationInfo).addListener(future);
        future.actionGet();
        assertWarnings(WARNING);
        verifyNoInteractions(auditTrail);
    }

    public void testPropagatesPrivilegeCheckFailure() {
        final Exception failure = new IllegalStateException("boom");
        doAnswer(invocation -> {
            invocation.<ActionListener<PrivilegesCheckResult>>getArgument(3).onFailure(failure);
            return null;
        }).when(engine).checkPrivileges(any(), any(), anyCollection(), anyActionListener());
        final PlainActionFuture<Void> future = new PlainActionFuture<>();
        interceptor(randomBoolean()).intercept(requestInfo(restoreRequest(randomBoolean(), FEATURE)), engine, authorizationInfo)
            .addListener(future);
        assertSame(failure, expectThrows(IllegalStateException.class, future::actionGet));
    }

    private void respondToPrivilegeCheck(PrivilegesCheckResult result) {
        doAnswer(invocation -> {
            final PrivilegesToCheck privileges = invocation.getArgument(1);
            assertThat(privileges.cluster(), arrayContaining("manage_security"));
            assertThat(privileges.index().length, equalTo(0));
            assertThat(privileges.application().length, equalTo(0));
            invocation.<ActionListener<PrivilegesCheckResult>>getArgument(3).onResponse(result);
            return null;
        }).when(engine).checkPrivileges(eq(authorizationInfo), any(), anyCollection(), anyActionListener());
    }

    private RestoreSnapshotRequestInterceptor interceptor(boolean enforce) {
        final Settings settings = Settings.builder()
            .put(RestoreSnapshotRequestInterceptor.REQUIRE_MANAGE_SECURITY_SETTING.getKey(), enforce)
            .build();
        return new RestoreSnapshotRequestInterceptor(settings, FEATURE, threadContext, auditTrailService);
    }

    private RequestInfo requestInfo(TransportRequest request) {
        return new RequestInfo(authentication, request, TransportRestoreSnapshotAction.TYPE.name(), null);
    }

    private static RestoreSnapshotRequest restoreRequest(boolean includeGlobalState, String... featureStates) {
        return new RestoreSnapshotRequest(TEST_REQUEST_TIMEOUT, "repo", "snap").includeGlobalState(includeGlobalState)
            .featureStates(featureStates);
    }
}
