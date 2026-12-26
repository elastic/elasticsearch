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
import org.elasticsearch.cluster.metadata.DataStream;
import org.elasticsearch.cluster.metadata.DataStreamTestHelper;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.index.IndexVersion;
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

import java.util.List;
import java.util.Set;

import static org.elasticsearch.test.ActionListenerUtils.anyActionListener;
import static org.elasticsearch.xpack.core.security.test.TestRestrictedIndices.RESTRICTED_INDICES;
import static org.hamcrest.Matchers.containsString;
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
    private static final String SYSTEM_INDEX = ".system-target";

    private CompositeRolesStore rolesStore;
    private RBACEngine engine;
    private DownsampleRequestInterceptor interceptor;
    private ProjectMetadata project;

    @Before
    public void createInterceptor() {
        project = ProjectMetadata.builder(randomProjectIdOrDefault()).build();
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
            new AuditTrailService(null, licenseState, clusterService),
            () -> project,
            name -> name.equals(SYSTEM_INDEX)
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

    public void testGrantedWhenUserHasNoPrivilegesOnGeneratedTargetName() {
        addIndex(SOURCE);
        Role role = Role.builder(RESTRICTED_INDICES, "role").add(IndexPrivilege.MANAGE, SOURCE).build();
        String generatedName = DownsampleConfig.generateDownsampleIndexName(project.index(SOURCE), DateHistogramInterval.HOUR);
        intercept(userAuthentication(), role, SOURCE, generatedName).actionGet();
    }

    public void testGrantedWhenUserHasNoPrivilegesOnGeneratedTargetNameOfDownsampledSource() {
        // The generated name of a downsample index ends with the name of the original index, not with the name of the source.
        String originName = "origin";
        String downsampledSource = DownsampleConfig.DOWNSAMPLED_INDEX_PREFIX + "1h-" + originName;
        project = ProjectMetadata.builder(project)
            .put(
                IndexMetadata.builder(downsampledSource)
                    .settings(
                        indexSettings(IndexVersion.current(), 1, 0).put(IndexMetadata.INDEX_DOWNSAMPLE_ORIGIN_NAME.getKey(), originName)
                    )
                    .build(),
                false
            )
            .build();
        Role role = Role.builder(RESTRICTED_INDICES, "role").add(IndexPrivilege.MANAGE, downsampledSource).build();
        String generatedName = DownsampleConfig.generateDownsampleIndexName(project.index(downsampledSource), DateHistogramInterval.HOUR);
        assertThat(generatedName, equalTo(DownsampleConfig.DOWNSAMPLED_INDEX_PREFIX + "1h-" + originName));
        intercept(userAuthentication(), role, downsampledSource, generatedName).actionGet();
    }

    public void testDeniedWhenNewTargetHasCustomNameAndCannotBeCreated() {
        addIndex(SOURCE);
        Role role = Role.builder(RESTRICTED_INDICES, "role").add(IndexPrivilege.MANAGE, SOURCE).build();
        assertDeniedCreation(intercept(userAuthentication(), role));

        // write on the target is not enough to create it, even when the source has it too so the target is not more privileged
        role = Role.builder(RESTRICTED_INDICES, "role")
            .add(IndexPrivilege.MANAGE, SOURCE)
            .add(IndexPrivilege.WRITE, SOURCE, TARGET)
            .build();
        assertDeniedCreation(intercept(userAuthentication(), role));
    }

    public void testDeniedWhenNewTargetOnlyResemblesTheGeneratedName() {
        addIndex(SOURCE);
        Role role = Role.builder(RESTRICTED_INDICES, "role").add(IndexPrivilege.MANAGE, SOURCE).build();
        // The generated target of another index whose name ends with the source name: it would block the lifecycle of that index
        assertDeniedCreation(intercept(userAuthentication(), role, SOURCE, "downsample-1h-other-" + SOURCE));
        // The generated name for a different interval than the requested one
        assertDeniedCreation(intercept(userAuthentication(), role, SOURCE, "downsample-1d-" + SOURCE));
        // A custom label in place of the interval
        assertDeniedCreation(intercept(userAuthentication(), role, SOURCE, "downsample-custom-" + SOURCE));
    }

    public void testGrantedWhenTargetIsSystemNameSoTheDownsampleActionRejectsIt() {
        addIndex(SOURCE);
        Role role = Role.builder(RESTRICTED_INDICES, "role").add(IndexPrivilege.MANAGE, SOURCE).build();
        intercept(userAuthentication(), role, SOURCE, SYSTEM_INDEX).actionGet();
    }

    public void testDeniedWhenNewTargetHasCustomNameAndSourceDoesNotExist() {
        Role role = Role.builder(RESTRICTED_INDICES, "role").add(IndexPrivilege.MANAGE, SOURCE).build();
        assertDeniedCreation(intercept(userAuthentication(), role, SOURCE, "downsample-1h-" + SOURCE));
    }

    public void testGrantedWhenNewTargetHasCustomNameAndCanBeCreated() {
        addIndex(SOURCE);
        Role role = Role.builder(RESTRICTED_INDICES, "role")
            .add(IndexPrivilege.MANAGE, SOURCE)
            .add(IndexPrivilege.CREATE_INDEX, TARGET)
            .build();
        intercept(userAuthentication(), role).actionGet();
    }

    public void testGrantedWhenTargetExistsEvenWithoutCreatePrivilege() {
        addIndex(SOURCE);
        addIndex(TARGET);
        Role role = Role.builder(RESTRICTED_INDICES, "role").add(IndexPrivilege.MANAGE, SOURCE).build();
        intercept(userAuthentication(), role).actionGet();
    }

    public void testGrantedWhenTargetHasTheSameOrFewerPrivileges() {
        Role role = Role.builder(RESTRICTED_INDICES, "role").add(IndexPrivilege.MANAGE, SOURCE, TARGET).build();
        intercept(userAuthentication(), role).actionGet();

        // an existing target does not need to be created
        addIndex(TARGET);
        role = Role.builder(RESTRICTED_INDICES, "role").add(IndexPrivilege.MANAGE, SOURCE).add(IndexPrivilege.READ, SOURCE, TARGET).build();
        intercept(userAuthentication(), role).actionGet();
    }

    public void testInternalUsersAreExempt() {
        Role role = Role.builder(RESTRICTED_INDICES, "role").add(IndexPrivilege.MANAGE, SOURCE).add(IndexPrivilege.READ, TARGET).build();
        Authentication authentication = AuthenticationTestHelper.builder()
            .internal(randomFrom(InternalUsers.DATA_STREAM_LIFECYCLE_USER, InternalUsers.XPACK_USER))
            .build();
        intercept(authentication, role).actionGet();
    }

    public void testGrantedWhenSourceBackingIndexInheritsPrivilegesFromDataStream() {
        DataStream dataStream = updateMockedProjectWithDataStream("metrics-" + randomAlphaOfLength(4));
        String backingIndex = dataStream.getIndices().getFirst().getName();
        String target = "downsample-1h-" + backingIndex;
        Role role = Role.builder(RESTRICTED_INDICES, "role").add(IndexPrivilege.ALL, "metrics-*", "downsample-*").build();
        intercept(userAuthentication(), role, backingIndex, target).actionGet();
    }

    public void testDeniedWhenTargetHasMorePrivilegesThanTheDataStreamOfTheSource() {
        DataStream dataStream = updateMockedProjectWithDataStream("metrics-" + randomAlphaOfLength(4));
        String backingIndex = dataStream.getIndices().getFirst().getName();
        String target = "downsample-1h-" + backingIndex;
        Role role = Role.builder(RESTRICTED_INDICES, "role")
            .add(IndexPrivilege.READ, "metrics-*")
            .add(IndexPrivilege.ALL, "downsample-*")
            .build();
        assertDenied(intercept(userAuthentication(), role, backingIndex, target));

        // no privileges on the data stream, so nothing is inherited
        role = Role.builder(RESTRICTED_INDICES, "role").add(IndexPrivilege.ALL, "downsample-*").build();
        assertDenied(intercept(userAuthentication(), role, backingIndex, target));
    }

    private void addIndex(String name) {
        project = ProjectMetadata.builder(project)
            .put(IndexMetadata.builder(name).settings(indexSettings(IndexVersion.current(), 1, 0)).build(), false)
            .build();
    }

    /**
     * Overrides the mocked {@link #project} with a new project that contains a data stream with the provided name
     * @return the data stream
     */
    private DataStream updateMockedProjectWithDataStream(String name) {
        project = DataStreamTestHelper.getProjectWithDataStreams(List.of(Tuple.tuple(name, 1)), List.of());
        return project.dataStreams().get(name);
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

    private static void assertDeniedCreation(PlainActionFuture<Void> future) {
        ElasticsearchSecurityException e = expectThrows(ElasticsearchSecurityException.class, future::actionGet);
        assertThat(e.status(), equalTo(RestStatus.FORBIDDEN));
        assertThat(e.getMessage(), containsString("requires the [create_index] privilege"));
    }

    private PlainActionFuture<Void> intercept(Authentication authentication, Role role) {
        return intercept(authentication, role, SOURCE, TARGET);
    }

    private PlainActionFuture<Void> intercept(Authentication authentication, Role role, String source, String target) {
        doAnswer(invocation -> {
            final ActionListener<Tuple<Role, Role>> listener = invocation.getArgument(1);
            listener.onResponse(new Tuple<>(role, role));
            return null;
        }).when(rolesStore).getRoles(any(), anyActionListener());

        RequestInfo requestInfo = new RequestInfo(
            authentication,
            new DownsampleAction.Request(
                TEST_REQUEST_TIMEOUT,
                source,
                target,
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
