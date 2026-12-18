/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.security.authz.interceptor;

import org.elasticsearch.ElasticsearchSecurityException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.admin.indices.alias.Alias;
import org.elasticsearch.action.admin.indices.alias.IndicesAliasesRequest;
import org.elasticsearch.action.admin.indices.alias.TransportIndicesAliasesAction;
import org.elasticsearch.action.admin.indices.rollover.RolloverAction;
import org.elasticsearch.action.admin.indices.rollover.RolloverRequest;
import org.elasticsearch.action.admin.indices.shrink.ResizeRequest;
import org.elasticsearch.action.admin.indices.shrink.ResizeType;
import org.elasticsearch.action.admin.indices.shrink.TransportResizeAction;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.license.MockLicenseState;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.transport.TransportRequest;
import org.elasticsearch.xpack.core.XPackSettings;
import org.elasticsearch.xpack.core.security.SecurityContext;
import org.elasticsearch.xpack.core.security.authc.Authentication;
import org.elasticsearch.xpack.core.security.authc.Authentication.RealmRef;
import org.elasticsearch.xpack.core.security.authc.AuthenticationTestHelper;
import org.elasticsearch.xpack.core.security.authz.AuthorizationEngine;
import org.elasticsearch.xpack.core.security.authz.AuthorizationEngine.AuthorizationResult;
import org.elasticsearch.xpack.core.security.authz.AuthorizationEngine.EmptyAuthorizationInfo;
import org.elasticsearch.xpack.core.security.authz.AuthorizationEngine.RequestInfo;
import org.elasticsearch.xpack.core.security.authz.accesscontrol.IndicesAccessControl;
import org.elasticsearch.xpack.core.security.authz.permission.DocumentPermissions;
import org.elasticsearch.xpack.core.security.authz.permission.FieldPermissions;
import org.elasticsearch.xpack.core.security.authz.permission.FieldPermissionsDefinition;
import org.elasticsearch.xpack.core.security.user.User;
import org.elasticsearch.xpack.security.Security;
import org.elasticsearch.xpack.security.audit.AuditTrail;
import org.elasticsearch.xpack.security.audit.AuditTrailService;
import org.elasticsearch.xpack.security.audit.AuditUtil;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.test.ActionListenerUtils.anyActionListener;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

public class IndicesAliasesRequestInterceptorTests extends ESTestCase {

    public void testInterceptorThrowsWhenFLSDLSEnabled() {
        checkInterceptorWithDlsFlsConfigured(
            true,
            "Alias requests are not allowed for users who have field or document level security enabled on one of the indices"
        );
    }

    public void testInterceptorWorksAsNormalWhenFLSDLSDisabled() {
        checkInterceptorWithDlsFlsConfigured(
            false,
            "Adding an alias is not allowed when the alias has more permissions than any of the indices"
        );
    }

    public void testRolloverWithBodyAliasesIsRejectedWhenTheTargetHasDlsOrFls() {
        assertDlsFlsRejection(rolloverRequest("view-x"), RolloverAction.NAME, "my-alias");
    }

    public void testRolloverWithoutBodyAliasesIsNotChecked() {
        assertNotChecked(rolloverRequest(null), RolloverAction.NAME, "my-alias");
    }

    public void testRolloverWithBodyAliasesIsAllowedWhenTheTargetHasNoDlsOrFls() {
        final AuthorizationEngine engine = mock(AuthorizationEngine.class);
        intercept(rolloverRequest("view-x"), RolloverAction.NAME, "my-alias", true, false, AuthorizationResult.granted(), engine, null);
        verifyAliasPermissionsChecked(engine, Map.of("my-alias", List.of("view-x")));
    }

    public void testRolloverWithBodyAliasesIsAllowedWhenTheDlsFlsFeatureIsDisabled() {
        final AuthorizationEngine engine = mock(AuthorizationEngine.class);
        intercept(rolloverRequest("view-x"), RolloverAction.NAME, "my-alias", false, true, AuthorizationResult.granted(), engine, null);
        verifyAliasPermissionsChecked(engine, Map.of("my-alias", List.of("view-x")));
    }

    public void testRolloverWithBodyAliasWithMorePermissionsThanTheTargetIsRejectedAndAudited() {
        assertAliasWithMorePermissionsIsRejectedAndAudited(rolloverRequest("view-x"), RolloverAction.NAME, "my-alias");
    }

    public void testRolloverAliasPermissionsAreCheckedForTheResolvedDateMathAliasName() {
        assertDateMathAliasIsResolved(rolloverRequest("<view-{now/d}>"), RolloverAction.NAME, "my-alias");
    }

    public void testRolloverTargetWithADataSelectorIsCheckedForDlsOrFlsUnderTheIndexName() {
        // the access control of the first pass is keyed by "my-alias", and looking up a name with a data selector is not valid
        final ElasticsearchSecurityException e = expectThrows(
            ElasticsearchSecurityException.class,
            () -> intercept(
                rolloverRequest("my-alias::data", "view-x"),
                RolloverAction.NAME,
                "my-alias",
                true,
                true,
                AuthorizationResult.granted(),
                mock(AuthorizationEngine.class),
                null
            )
        );
        assertEquals(RestStatus.BAD_REQUEST, e.status());
    }

    public void testRolloverTargetWithADataSelectorIsComparedUnderTheIndexName() {
        final AuthorizationEngine engine = mock(AuthorizationEngine.class);
        intercept(
            rolloverRequest("my-alias::data", "view-x"),
            RolloverAction.NAME,
            "my-alias",
            true,
            false,
            AuthorizationResult.granted(),
            engine,
            null
        );
        verifyAliasPermissionsChecked(engine, Map.of("my-alias", List.of("view-x")));
    }

    public void testResizeWithoutBodyAliasesIsNotChecked() {
        assertNotChecked(resizeRequest(null), TransportResizeAction.TYPE.name(), "target");
    }

    public void testResizeWithBodyAliasesIsAllowedWhenTheirPermissionsAreWithinTheTargets() {
        final AuthorizationEngine engine = mock(AuthorizationEngine.class);
        intercept(
            resizeRequest("view-x"),
            TransportResizeAction.TYPE.name(),
            "target",
            true,
            false,
            AuthorizationResult.granted(),
            engine,
            null
        );
        verifyAliasPermissionsChecked(engine, Map.of("target", List.of("view-x")));
    }

    public void testResizeWithBodyAliasWithMorePermissionsThanTheTargetIsRejectedAndAudited() {
        assertAliasWithMorePermissionsIsRejectedAndAudited(resizeRequest("view-x"), TransportResizeAction.TYPE.name(), "target");
    }

    public void testResizeAliasPermissionsAreCheckedForTheResolvedDateMathAliasName() {
        assertDateMathAliasIsResolved(resizeRequest("<view-{now/d}>"), TransportResizeAction.TYPE.name(), "target");
    }

    private void assertDlsFlsRejection(TransportRequest request, String action, String index) {
        final ElasticsearchSecurityException e = expectThrows(
            ElasticsearchSecurityException.class,
            () -> intercept(request, action, index, true, true, AuthorizationResult.granted(), mock(AuthorizationEngine.class), null)
        );
        assertEquals(RestStatus.BAD_REQUEST, e.status());
        assertEquals(
            "Alias requests are not allowed for users who have field or document level security enabled on one of the indices",
            e.getMessage()
        );
    }

    private void assertNotChecked(TransportRequest request, String action, String index) {
        final AuthorizationEngine engine = mock(AuthorizationEngine.class);
        intercept(request, action, index, true, true, AuthorizationResult.granted(), engine, null);
        verifyNoInteractions(engine);
    }

    private void assertAliasWithMorePermissionsIsRejectedAndAudited(TransportRequest request, String action, String index) {
        final AuthorizationEngine engine = mock(AuthorizationEngine.class);
        final AuditTrail auditTrail = mock(AuditTrail.class);
        final ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        final String requestId = AuditUtil.getOrGenerateRequestId(threadContext);
        final Authentication authentication = AuthenticationTestHelper.builder().build();
        final ElasticsearchSecurityException e = expectThrows(
            ElasticsearchSecurityException.class,
            () -> intercept(
                request,
                action,
                index,
                true,
                false,
                AuthorizationResult.deny(),
                engine,
                auditTrail,
                threadContext,
                authentication
            )
        );
        assertEquals(RestStatus.FORBIDDEN, e.status());
        assertEquals("Adding an alias is not allowed when the alias has more permissions than any of the indices", e.getMessage());
        verifyAliasPermissionsChecked(engine, Map.of(index, List.of("view-x")));
        verify(auditTrail).accessDenied(eq(requestId), eq(authentication), eq(action), eq(request), eq(EmptyAuthorizationInfo.INSTANCE));
    }

    private void assertDateMathAliasIsResolved(TransportRequest request, String action, String index) {
        final AuthorizationEngine engine = mock(AuthorizationEngine.class);
        intercept(request, action, index, true, false, AuthorizationResult.granted(), engine, null);
        verify(engine).validateIndexPermissionsAreSubset(
            any(),
            eq(EmptyAuthorizationInfo.INSTANCE),
            argThat(
                (Map<String, List<String>> indexToAliases) -> indexToAliases.size() == 1
                    && indexToAliases.get(index).size() == 1
                    && indexToAliases.get(index).get(0).startsWith("view-")
            ),
            anyActionListener()
        );
    }

    private static void verifyAliasPermissionsChecked(AuthorizationEngine engine, Map<String, List<String>> indexToAliases) {
        verify(engine).validateIndexPermissionsAreSubset(
            any(),
            eq(EmptyAuthorizationInfo.INSTANCE),
            eq(indexToAliases),
            anyActionListener()
        );
    }

    private static RolloverRequest rolloverRequest(String bodyAlias) {
        return rolloverRequest("my-alias", bodyAlias);
    }

    private static RolloverRequest rolloverRequest(String target, String bodyAlias) {
        final RolloverRequest request = new RolloverRequest(target, null);
        if (bodyAlias != null) {
            request.getCreateIndexRequest().alias(new Alias(bodyAlias));
        }
        return request;
    }

    private static ResizeRequest resizeRequest(String bodyAlias) {
        final ResizeRequest request = new ResizeRequest(
            TEST_REQUEST_TIMEOUT,
            TEST_REQUEST_TIMEOUT,
            randomFrom(ResizeType.values()),
            "source",
            "target"
        );
        if (bodyAlias != null) {
            request.getTargetIndexRequest().alias(new Alias(bodyAlias));
        }
        return request;
    }

    /**
     * Intercepts the request for a caller whose first authorization pass resolved the given access control for the given index (the
     * rollover target or the resize target index), and for whom the alias permissions check has the given result.
     */
    private void intercept(
        TransportRequest request,
        String action,
        String index,
        boolean dlsFlsFeatureEnabled,
        boolean indexHasDlsOrFls,
        AuthorizationResult aliasPermissionsResult,
        AuthorizationEngine engine,
        AuditTrail auditTrail
    ) {
        intercept(
            request,
            action,
            index,
            dlsFlsFeatureEnabled,
            indexHasDlsOrFls,
            aliasPermissionsResult,
            engine,
            auditTrail,
            new ThreadContext(Settings.EMPTY),
            AuthenticationTestHelper.builder().build()
        );
    }

    @SuppressWarnings("unchecked")
    private void intercept(
        TransportRequest request,
        String action,
        String index,
        boolean dlsFlsFeatureEnabled,
        boolean indexHasDlsOrFls,
        AuthorizationResult aliasPermissionsResult,
        AuthorizationEngine engine,
        AuditTrail auditTrail,
        ThreadContext threadContext,
        Authentication authentication
    ) {
        final IndicesAccessControl.IndexAccessControl indexAccessControl;
        if (indexHasDlsOrFls) {
            final boolean useFls = randomBoolean();
            indexAccessControl = new IndicesAccessControl.IndexAccessControl(
                useFls ? new FieldPermissions(new FieldPermissionsDefinition(new String[] { "foo" }, null)) : FieldPermissions.DEFAULT,
                useFls ? DocumentPermissions.allowAll() : DocumentPermissions.filteredBy(Set.of(new BytesArray("{\"match_all\":{}}")))
            );
        } else {
            indexAccessControl = new IndicesAccessControl.IndexAccessControl(FieldPermissions.DEFAULT, DocumentPermissions.allowAll());
        }
        new SecurityContext(Settings.EMPTY, threadContext).putIndicesAccessControl(
            new IndicesAccessControl(true, Map.of(index, indexAccessControl))
        );
        final AuditTrailService auditTrailService = mock(AuditTrailService.class);
        when(auditTrailService.get()).thenReturn(auditTrail != null ? auditTrail : mock(AuditTrail.class));
        doAnswer(invocation -> {
            ((ActionListener<AuthorizationResult>) invocation.getArgument(3)).onResponse(aliasPermissionsResult);
            return null;
        }).when(engine).validateIndexPermissionsAreSubset(any(), any(), anyMap(), anyActionListener());
        final IndicesAliasesRequestInterceptor interceptor = new IndicesAliasesRequestInterceptor(
            threadContext,
            auditTrailService,
            dlsFlsFeatureEnabled
        );
        final RequestInfo requestInfo = new RequestInfo(authentication, request, action, null);
        final PlainActionFuture<Void> future = new PlainActionFuture<>();
        interceptor.intercept(requestInfo, engine, EmptyAuthorizationInfo.INSTANCE).addListener(future);
        future.actionGet();
    }

    @SuppressWarnings("unchecked")
    public void checkInterceptorWithDlsFlsConfigured(boolean dlsFlsFeatureEnabled, String expectedErrorMessage) {
        MockLicenseState licenseState = mock(MockLicenseState.class);
        when(licenseState.copyCurrentLicenseState()).thenReturn(licenseState);
        when(licenseState.isAllowed(Security.AUDITING_FEATURE)).thenReturn(true);
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        var clusterService = mock(ClusterService.class);
        when(clusterService.getClusterSettings()).thenReturn(new ClusterSettings(Settings.EMPTY, Set.of(XPackSettings.AUDIT_ENABLED)));
        AuditTrailService auditTrailService = new AuditTrailService(null, licenseState, clusterService);
        Authentication authentication = AuthenticationTestHelper.builder()
            .user(new User("not-john", "not-role"))
            .realmRef(new RealmRef("auth_name", "auth_type", "node"))
            .runAs()
            .user(new User("john", "role"))
            .realmRef(new RealmRef("look_name", "look_type", "node"))
            .build();
        final FieldPermissions fieldPermissions;
        final boolean useFls = randomBoolean();
        if (useFls) {
            fieldPermissions = new FieldPermissions(new FieldPermissionsDefinition(new String[] { "foo" }, null));
        } else {
            fieldPermissions = FieldPermissions.DEFAULT;
        }
        final boolean useDls = (useFls == false) || randomBoolean();
        final Set<BytesReference> queries;
        if (useDls) {
            queries = Collections.singleton(new BytesArray(randomAlphaOfLengthBetween(2, 8)));
        } else {
            queries = null;
        }
        final String action = TransportIndicesAliasesAction.NAME;
        IndicesAccessControl accessControl = new IndicesAccessControl(
            true,
            Collections.singletonMap(
                "foo",
                new IndicesAccessControl.IndexAccessControl(
                    fieldPermissions,
                    (useDls) ? DocumentPermissions.filteredBy(queries) : DocumentPermissions.allowAll()
                )
            )
        );
        new SecurityContext(Settings.EMPTY, threadContext).putIndicesAccessControl(accessControl);
        IndicesAliasesRequestInterceptor interceptor = new IndicesAliasesRequestInterceptor(
            threadContext,
            auditTrailService,
            dlsFlsFeatureEnabled
        );

        IndicesAliasesRequest indicesAliasesRequest = new IndicesAliasesRequest(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT);
        if (randomBoolean()) {
            indicesAliasesRequest.addAliasAction(IndicesAliasesRequest.AliasActions.remove().index("bar").alias(randomAlphaOfLength(4)));
        }
        indicesAliasesRequest.addAliasAction(IndicesAliasesRequest.AliasActions.add().index("foo").alias(randomAlphaOfLength(4)));
        if (randomBoolean()) {
            indicesAliasesRequest.addAliasAction(IndicesAliasesRequest.AliasActions.removeIndex().index("foofoo"));
        }
        PlainActionFuture<Void> plainActionFuture = new PlainActionFuture<>();
        RequestInfo requestInfo = new RequestInfo(authentication, indicesAliasesRequest, action, null);
        AuthorizationEngine mockEngine = mock(AuthorizationEngine.class);
        doAnswer(invocationOnMock -> {
            ActionListener<AuthorizationResult> listener = (ActionListener<AuthorizationResult>) invocationOnMock.getArguments()[3];
            listener.onResponse(AuthorizationResult.deny());
            return null;
        }).when(mockEngine)
            .validateIndexPermissionsAreSubset(eq(requestInfo), eq(EmptyAuthorizationInfo.INSTANCE), anyMap(), anyActionListener());
        ElasticsearchSecurityException securityException = expectThrows(ElasticsearchSecurityException.class, () -> {
            interceptor.intercept(requestInfo, mockEngine, EmptyAuthorizationInfo.INSTANCE).addListener(plainActionFuture);
            plainActionFuture.actionGet();
        });
        assertEquals(expectedErrorMessage, securityException.getMessage());
    }

    @SuppressWarnings("unchecked")
    public void testInterceptorThrowsWhenTargetHasGreaterPermissions() throws Exception {
        MockLicenseState licenseState = mock(MockLicenseState.class);
        when(licenseState.copyCurrentLicenseState()).thenReturn(licenseState);
        when(licenseState.isAllowed(Security.AUDITING_FEATURE)).thenReturn(true);
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        var noopAuditClusterService = mock(ClusterService.class);
        when(noopAuditClusterService.getClusterSettings()).thenReturn(
            new ClusterSettings(Settings.EMPTY, Set.of(XPackSettings.AUDIT_ENABLED))
        );
        AuditTrailService auditTrailService = new AuditTrailService(null, licenseState, noopAuditClusterService);
        Authentication authentication = AuthenticationTestHelper.builder()
            .user(new User("not-john", "not-role"))
            .realmRef(new RealmRef("auth_name", "auth_type", "node"))
            .runAs()
            .user(new User("john", "role"))
            .realmRef(new RealmRef("look_name", "look_type", "node"))
            .build();
        final String action = TransportIndicesAliasesAction.NAME;
        IndicesAccessControl accessControl = new IndicesAccessControl(true, Collections.emptyMap());
        new SecurityContext(Settings.EMPTY, threadContext).putIndicesAccessControl(accessControl);
        IndicesAliasesRequestInterceptor interceptor = new IndicesAliasesRequestInterceptor(threadContext, auditTrailService, false);

        final IndicesAliasesRequest indicesAliasesRequest = new IndicesAliasesRequest(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT);
        if (randomBoolean()) {
            indicesAliasesRequest.addAliasAction(IndicesAliasesRequest.AliasActions.remove().index("bar").alias(randomAlphaOfLength(4)));
        }
        indicesAliasesRequest.addAliasAction(IndicesAliasesRequest.AliasActions.add().index("index").alias("alias"));
        if (randomBoolean()) {
            indicesAliasesRequest.addAliasAction(IndicesAliasesRequest.AliasActions.removeIndex().index("foofoo"));
        }

        AuthorizationEngine mockEngine = mock(AuthorizationEngine.class);
        {
            PlainActionFuture<Void> plainActionFuture = new PlainActionFuture<>();
            RequestInfo requestInfo = new RequestInfo(authentication, indicesAliasesRequest, action, null);
            doAnswer(invocationOnMock -> {
                ActionListener<AuthorizationResult> listener = (ActionListener<AuthorizationResult>) invocationOnMock.getArguments()[3];
                listener.onResponse(AuthorizationResult.deny());
                return null;
            }).when(mockEngine)
                .validateIndexPermissionsAreSubset(
                    eq(requestInfo),
                    eq(EmptyAuthorizationInfo.INSTANCE),
                    any(Map.class),
                    anyActionListener()
                );
            ElasticsearchSecurityException securityException = expectThrows(ElasticsearchSecurityException.class, () -> {
                interceptor.intercept(requestInfo, mockEngine, EmptyAuthorizationInfo.INSTANCE).addListener(plainActionFuture);
                plainActionFuture.actionGet();
            });
            assertEquals(
                "Adding an alias is not allowed when the alias has more permissions than any of the indices",
                securityException.getMessage()
            );
        }

        // swap target and source for success
        final IndicesAliasesRequest successRequest = new IndicesAliasesRequest(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT);
        if (randomBoolean()) {
            successRequest.addAliasAction(IndicesAliasesRequest.AliasActions.remove().index("bar").alias(randomAlphaOfLength(4)));
        }
        successRequest.addAliasAction(IndicesAliasesRequest.AliasActions.add().index("alias").alias("index"));
        if (randomBoolean()) {
            successRequest.addAliasAction(IndicesAliasesRequest.AliasActions.removeIndex().index("foofoo"));
        }

        {
            PlainActionFuture<Void> plainActionFuture = new PlainActionFuture<>();
            RequestInfo requestInfo = new RequestInfo(authentication, successRequest, action, null);
            doAnswer(invocationOnMock -> {
                ActionListener<AuthorizationResult> listener = (ActionListener<AuthorizationResult>) invocationOnMock.getArguments()[3];
                listener.onResponse(AuthorizationResult.granted());
                return null;
            }).when(mockEngine)
                .validateIndexPermissionsAreSubset(
                    eq(requestInfo),
                    eq(EmptyAuthorizationInfo.INSTANCE),
                    any(Map.class),
                    anyActionListener()
                );
            interceptor.intercept(requestInfo, mockEngine, EmptyAuthorizationInfo.INSTANCE).addListener(plainActionFuture);
            plainActionFuture.actionGet();
        }
    }
}
