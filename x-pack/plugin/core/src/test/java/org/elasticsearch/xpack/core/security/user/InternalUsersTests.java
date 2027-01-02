/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.core.security.user;

import org.apache.lucene.util.automaton.Automaton;
import org.apache.lucene.util.automaton.CharacterRunAutomaton;
import org.apache.lucene.util.automaton.Operations;
import org.elasticsearch.action.admin.cluster.health.TransportClusterHealthAction;
import org.elasticsearch.action.admin.cluster.node.tasks.cancel.TransportCancelTasksAction;
import org.elasticsearch.action.admin.cluster.node.tasks.get.TransportGetTaskAction;
import org.elasticsearch.action.admin.cluster.repositories.cleanup.TransportCleanupRepositoryAction;
import org.elasticsearch.action.admin.cluster.shards.TransportClusterSearchShardsAction;
import org.elasticsearch.action.admin.cluster.snapshots.create.TransportCreateSnapshotAction;
import org.elasticsearch.action.admin.cluster.snapshots.delete.TransportDeleteSnapshotAction;
import org.elasticsearch.action.admin.cluster.snapshots.restore.TransportRestoreSnapshotAction;
import org.elasticsearch.action.admin.cluster.state.ClusterStateAction;
import org.elasticsearch.action.admin.cluster.storedscripts.TransportDeleteStoredScriptAction;
import org.elasticsearch.action.admin.indices.create.TransportCreateIndexAction;
import org.elasticsearch.action.admin.indices.delete.TransportDeleteIndexAction;
import org.elasticsearch.action.admin.indices.forcemerge.ForceMergeAction;
import org.elasticsearch.action.admin.indices.mapping.put.TransportPutMappingAction;
import org.elasticsearch.action.admin.indices.readonly.TransportAddIndexBlockAction;
import org.elasticsearch.action.admin.indices.refresh.RefreshAction;
import org.elasticsearch.action.admin.indices.refresh.TransportUnpromotableShardRefreshAction;
import org.elasticsearch.action.admin.indices.rollover.RolloverAction;
import org.elasticsearch.action.admin.indices.segments.IndicesSegmentsAction;
import org.elasticsearch.action.admin.indices.settings.put.TransportUpdateSettingsAction;
import org.elasticsearch.action.admin.indices.shrink.TransportResizeAction;
import org.elasticsearch.action.admin.indices.stats.IndicesStatsAction;
import org.elasticsearch.action.admin.indices.template.put.PutComponentTemplateAction;
import org.elasticsearch.action.bulk.TransportBulkAction;
import org.elasticsearch.action.datastreams.ModifyDataStreamsAction;
import org.elasticsearch.action.downsample.DownsampleAction;
import org.elasticsearch.action.get.TransportGetAction;
import org.elasticsearch.action.index.TransportIndexAction;
import org.elasticsearch.action.ingest.PutPipelineTransportAction;
import org.elasticsearch.action.search.TransportClosePointInTimeAction;
import org.elasticsearch.action.search.TransportOpenPointInTimeAction;
import org.elasticsearch.action.search.TransportSearchAction;
import org.elasticsearch.action.search.TransportSearchScrollAction;
import org.elasticsearch.action.support.IndexComponentSelector;
import org.elasticsearch.cluster.metadata.DataStream;
import org.elasticsearch.cluster.metadata.DataStreamOptions;
import org.elasticsearch.cluster.metadata.IndexAbstraction;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.IndexNameExpressionResolver;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.reindex.ReindexAction;
import org.elasticsearch.tasks.TaskCancellationService;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.transport.RemoteClusterService;
import org.elasticsearch.transport.TransportRequest;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xpack.core.XPackPlugin;
import org.elasticsearch.xpack.core.action.XPackInfoAction;
import org.elasticsearch.xpack.core.ml.action.UpdateJobAction;
import org.elasticsearch.xpack.core.security.authc.Authentication;
import org.elasticsearch.xpack.core.security.authc.AuthenticationTestHelper;
import org.elasticsearch.xpack.core.security.authz.RoleDescriptor;
import org.elasticsearch.xpack.core.security.authz.permission.ApplicationPermission;
import org.elasticsearch.xpack.core.security.authz.permission.ClusterPermission;
import org.elasticsearch.xpack.core.security.authz.permission.FieldPermissionsCache;
import org.elasticsearch.xpack.core.security.authz.permission.IndicesPermission;
import org.elasticsearch.xpack.core.security.authz.permission.RemoteClusterPermissions;
import org.elasticsearch.xpack.core.security.authz.permission.RemoteIndicesPermission;
import org.elasticsearch.xpack.core.security.authz.permission.Role;
import org.elasticsearch.xpack.core.security.authz.permission.RunAsPermission;
import org.elasticsearch.xpack.core.security.authz.permission.SimpleRole;
import org.elasticsearch.xpack.core.security.support.MetadataUtils;
import org.elasticsearch.xpack.core.security.test.TestRestrictedIndices;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.elasticsearch.xpack.core.security.test.TestRestrictedIndices.INTERNAL_SECURITY_MAIN_INDEX_7;
import static org.elasticsearch.xpack.core.security.test.TestRestrictedIndices.INTERNAL_SECURITY_TOKENS_INDEX_7;
import static org.elasticsearch.xpack.core.security.test.TestRestrictedIndices.SECURITY_MAIN_ALIAS;
import static org.elasticsearch.xpack.core.security.test.TestRestrictedIndices.SECURITY_TOKENS_ALIAS;
import static org.elasticsearch.xpack.core.security.user.UsernamesField.CROSS_PROJECT_SEARCH_USER_NAME;
import static org.elasticsearch.xpack.core.security.user.UsernamesField.ENRICH_NAME;
import static org.elasticsearch.xpack.core.security.user.UsernamesField.REINDEX_DATA_STREAM_NAME;
import static org.hamcrest.Matchers.arrayContaining;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;
import static org.mockito.Mockito.mock;

public class InternalUsersTests extends ESTestCase {

    public void testSystemUser() {
        assertThat(InternalUsers.getUser("_system"), is(InternalUsers.SYSTEM_USER));
    }

    public void testXPackUser() {
        assertThat(InternalUsers.getUser("_xpack"), is(InternalUsers.XPACK_USER));

        final SimpleRole role = getLocalClusterRole(InternalUsers.XPACK_USER);

        assertThat(role.runAs().toString(), Operations.isTotal(role.runAs().getPrivilege().getAutomaton()), is(true));
        assertThat(role.application(), is(ApplicationPermission.NONE));
        assertThat(role.remoteIndices(), is(RemoteIndicesPermission.NONE));

        final List<String> sampleClusterActions = List.of(
            ClusterStateAction.NAME,
            PutComponentTemplateAction.NAME,
            TransportDeleteStoredScriptAction.TYPE.name(),
            UpdateJobAction.NAME,
            TransportCleanupRepositoryAction.TYPE.name()
        );
        checkClusterAccess(InternalUsers.XPACK_USER, role, randomFrom(sampleClusterActions), true);

        final List<String> sampleIndexActions = List.of(
            TransportGetAction.TYPE.name(),
            TransportBulkAction.NAME,
            RefreshAction.NAME,
            TransportCreateIndexAction.TYPE.name(),
            TransportPutMappingAction.TYPE.name(),
            TransportDeleteIndexAction.TYPE.name()
        );
        checkIndexAccess(role, randomFrom(sampleIndexActions), randomAlphaOfLengthBetween(3, 12), true);
        checkIndexAccess(
            role,
            randomFrom(sampleIndexActions),
            randomFrom(SECURITY_MAIN_ALIAS, INTERNAL_SECURITY_MAIN_INDEX_7, SECURITY_TOKENS_ALIAS, INTERNAL_SECURITY_TOKENS_INDEX_7),
            false
        );
    }

    public void testXPackSecurityUser() {
        assertThat(InternalUsers.getUser("_xpack_security"), is(InternalUsers.XPACK_SECURITY_USER));

        final SimpleRole role = getLocalClusterRole(InternalUsers.XPACK_SECURITY_USER);

        assertThat(role.runAs().toString(), Operations.isTotal(role.runAs().getPrivilege().getAutomaton()), is(true));
        assertThat(role.application(), is(ApplicationPermission.NONE));
        assertThat(role.remoteIndices(), is(RemoteIndicesPermission.NONE));

        final List<String> sampleClusterActions = List.of(
            ClusterStateAction.NAME,
            PutComponentTemplateAction.NAME,
            TransportDeleteStoredScriptAction.TYPE.name(),
            UpdateJobAction.NAME,
            TransportCleanupRepositoryAction.TYPE.name()
        );
        checkClusterAccess(InternalUsers.XPACK_SECURITY_USER, role, randomFrom(sampleClusterActions), true);

        final List<String> sampleIndexActions = List.of(
            TransportGetAction.TYPE.name(),
            TransportBulkAction.NAME,
            RefreshAction.NAME,
            TransportCreateIndexAction.TYPE.name(),
            TransportPutMappingAction.TYPE.name(),
            TransportDeleteIndexAction.TYPE.name()
        );
        checkIndexAccess(
            role,
            randomFrom(sampleIndexActions),
            randomFrom(SECURITY_MAIN_ALIAS, INTERNAL_SECURITY_MAIN_INDEX_7, SECURITY_TOKENS_ALIAS, INTERNAL_SECURITY_TOKENS_INDEX_7),
            true
        );
        checkIndexAccess(role, randomFrom(sampleIndexActions), randomAlphaOfLengthBetween(3, 12), true);
    }

    public void testSecurityProfileUser() {
        assertThat(InternalUsers.getUser("_security_profile"), is(InternalUsers.SECURITY_PROFILE_USER));

        final SimpleRole role = getLocalClusterRole(InternalUsers.SECURITY_PROFILE_USER);

        assertThat(role.cluster().privileges(), hasSize(0));
        assertThat(role.runAs(), is(RunAsPermission.NONE));
        assertThat(role.application(), is(ApplicationPermission.NONE));
        assertThat(role.remoteIndices(), is(RemoteIndicesPermission.NONE));

        final List<String> sampleAllowedActions = List.of(
            TransportGetAction.TYPE.name(),
            TransportBulkAction.NAME,
            RefreshAction.NAME,
            TransportCreateIndexAction.TYPE.name(),
            TransportPutMappingAction.TYPE.name(),
            TransportDeleteIndexAction.TYPE.name()
        );
        checkIndexAccess(role, randomFrom(sampleAllowedActions), ".security-profile", true);
        checkIndexAccess(role, randomFrom(sampleAllowedActions), ".security-profile-" + randomIntBetween(1, 9), true);
        checkIndexAccess(
            role,
            randomFrom(sampleAllowedActions),
            randomFrom(SECURITY_MAIN_ALIAS, INTERNAL_SECURITY_MAIN_INDEX_7, SECURITY_TOKENS_ALIAS, INTERNAL_SECURITY_TOKENS_INDEX_7),
            false
        );
        checkIndexAccess(role, randomFrom(sampleAllowedActions), randomAlphaOfLengthBetween(3, 12), false);
    }

    public void testAsyncSearchUser() {
        assertThat(InternalUsers.getUser("_async_search"), is(InternalUsers.ASYNC_SEARCH_USER));

        final SimpleRole role = getLocalClusterRole(InternalUsers.ASYNC_SEARCH_USER);

        assertThat(role.runAs(), is(RunAsPermission.NONE));
        assertThat(role.application(), is(ApplicationPermission.NONE));
        assertThat(role.remoteIndices(), is(RemoteIndicesPermission.NONE));

        checkClusterAccess(InternalUsers.ASYNC_SEARCH_USER, role, TransportCancelTasksAction.NAME, true);
        checkClusterAccess(InternalUsers.ASYNC_SEARCH_USER, role, ClusterStateAction.NAME, false);

        final List<String> sampleAllowedActions = List.of(
            TransportGetAction.TYPE.name(),
            TransportBulkAction.NAME,
            RefreshAction.NAME,
            TransportCreateIndexAction.TYPE.name(),
            TransportPutMappingAction.TYPE.name(),
            TransportDeleteIndexAction.TYPE.name()
        );
        checkIndexAccess(role, randomFrom(sampleAllowedActions), XPackPlugin.ASYNC_RESULTS_INDEX, true);
        checkIndexAccess(
            role,
            randomFrom(sampleAllowedActions),
            XPackPlugin.ASYNC_RESULTS_INDEX + "-" + randomAlphaOfLengthBetween(4, 8),
            true
        );
        checkIndexAccess(role, randomFrom(sampleAllowedActions), randomAlphaOfLengthBetween(3, 12), false);
    }

    public void testStorageUser() {
        assertThat(InternalUsers.getUser("_storage"), is(InternalUsers.STORAGE_USER));

        final SimpleRole role = getLocalClusterRole(InternalUsers.STORAGE_USER);

        assertThat(role.cluster().privileges(), hasSize(0));
        assertThat(role.runAs(), is(RunAsPermission.NONE));
        assertThat(role.application(), is(ApplicationPermission.NONE));
        assertThat(role.remoteIndices(), is(RemoteIndicesPermission.NONE));

        final List<String> sampleAllowedActions = List.of(RefreshAction.NAME, TransportUnpromotableShardRefreshAction.NAME);
        checkIndexAccess(role, randomFrom(sampleAllowedActions), randomAlphaOfLengthBetween(4, 8), true);
        checkIndexAccess(role, randomFrom(sampleAllowedActions), ".ds-" + randomAlphaOfLengthBetween(4, 8), true);
        checkIndexAccess(role, randomFrom(sampleAllowedActions), INTERNAL_SECURITY_MAIN_INDEX_7, true);

        final List<String> sampleDeniedActions = List.of(
            TransportGetAction.TYPE.name(),
            TransportBulkAction.NAME,
            TransportPutMappingAction.TYPE.name(),
            TransportDeleteIndexAction.TYPE.name()
        );
        checkIndexAccess(role, randomFrom(sampleDeniedActions), randomAlphaOfLengthBetween(4, 8), false);
        checkIndexAccess(role, randomFrom(sampleDeniedActions), ".ds-" + randomAlphaOfLengthBetween(4, 8), false);
        checkIndexAccess(role, randomFrom(sampleDeniedActions), INTERNAL_SECURITY_MAIN_INDEX_7, false);
    }

    /**
     * The data stream lifecycle clones an index with a resize, which creates the clone. A resize does not allow its target to hold more
     * privileges than its source, so the user needs the privilege to create an index on the source of the resize as well as on the clone.
     */
    public void testDataStreamLifecycleUserCanCreateTheIndexOfAResize() {
        final SimpleRole role = getLocalClusterRole(InternalUsers.DATA_STREAM_LIFECYCLE_USER);

        checkIndexAccess(role, TransportResizeAction.TYPE.name(), randomAlphaOfLengthBetween(3, 12), true);
        checkIndexAccess(role, TransportCreateIndexAction.TYPE.name(), ".ds-" + randomAlphaOfLengthBetween(3, 12), true);
        checkIndexAccess(role, TransportCreateIndexAction.TYPE.name(), "dlm-clone-" + randomAlphaOfLengthBetween(3, 12), true);
        checkIndexAccess(role, TransportCreateIndexAction.TYPE.name(), INTERNAL_SECURITY_MAIN_INDEX_7, false);
    }

    public void testDataStreamLifecycleUser() {
        assertThat(InternalUsers.getUser("_data_stream_lifecycle"), is(InternalUsers.DATA_STREAM_LIFECYCLE_USER));
        assertThat(
            InternalUsers.DATA_STREAM_LIFECYCLE_USER.getLocalClusterRoleDescriptor().get().getMetadata(),
            equalTo(MetadataUtils.DEFAULT_RESERVED_METADATA)
        );

        final SimpleRole role = getLocalClusterRole(InternalUsers.DATA_STREAM_LIFECYCLE_USER);

        assertThat(role.runAs(), is(RunAsPermission.NONE));
        assertThat(role.application(), is(ApplicationPermission.NONE));
        assertThat(role.remoteIndices(), is(RemoteIndicesPermission.NONE));

        final List<String> sampleClusterActions = List.of(
            TransportCreateSnapshotAction.TYPE.name(),
            TransportDeleteSnapshotAction.TYPE.name(),
            TransportRestoreSnapshotAction.TYPE.name()
        );
        checkClusterAccess(InternalUsers.DATA_STREAM_LIFECYCLE_USER, role, randomFrom(sampleClusterActions), true);

        final List<String> allowedSystemDataStreams = Arrays.asList(
            ".fleet-actions-results",
            ".fleet-fileds*",
            ".workflows*",
            ".kibana_change_history*",
            ".kibana-notifications*",
            ".context-engine-session-events*",
            ".context-engine-session-memory*",
            ".serverless-recovery-history"
        );
        for (var group : role.indices().groups()) {
            if (group.allowRestrictedIndices()) {
                assertThat(group.indices(), arrayContaining(allowedSystemDataStreams.toArray(new String[0])));
            }
        }

        final List<String> sampleIndexActions = List.of(
            RolloverAction.NAME,
            TransportDeleteIndexAction.TYPE.name(),
            ForceMergeAction.NAME,
            IndicesStatsAction.NAME,
            TransportUpdateSettingsAction.TYPE.name(),
            DownsampleAction.NAME,
            TransportAddIndexBlockAction.TYPE.name()
        );

        final List<String> sampleSystemDataStreamActions = List.of(
            RolloverAction.NAME,
            TransportDeleteIndexAction.TYPE.name(),
            ForceMergeAction.NAME,
            IndicesStatsAction.NAME,
            TransportUpdateSettingsAction.TYPE.name(),
            DownsampleAction.NAME,
            TransportAddIndexBlockAction.TYPE.name()
        );
        final String dataStream = randomAlphaOfLengthBetween(3, 12);

        checkDataStreamAccess(role, randomFrom(sampleIndexActions), dataStream, false, IndexComponentSelector.DATA, true);
        // Also check backing index access
        checkIndexAccess(
            role,
            randomFrom(sampleIndexActions),
            DataStream.BACKING_INDEX_PREFIX + dataStream + randomAlphaOfLengthBetween(4, 8),
            true
        );

        checkDataStreamAccess(role, randomFrom(sampleIndexActions), dataStream, false, IndexComponentSelector.FAILURES, true);
        // Also check failure index access
        checkIndexAccess(
            role,
            randomFrom(sampleIndexActions),
            DataStream.FAILURE_STORE_PREFIX + dataStream + randomAlphaOfLengthBetween(4, 8),
            true
        );

        allowedSystemDataStreams.forEach(allowedSystemDataStream -> {
            checkDataStreamAccess(
                role,
                randomFrom(sampleSystemDataStreamActions),
                allowedSystemDataStream,
                true,
                IndexComponentSelector.DATA,
                true
            );
            checkIndexAccess(
                role,
                randomFrom(sampleSystemDataStreamActions),
                DataStream.BACKING_INDEX_PREFIX + allowedSystemDataStream + randomAlphaOfLengthBetween(4, 8),
                true
            );

            checkDataStreamAccess(
                role,
                randomFrom(sampleSystemDataStreamActions),
                allowedSystemDataStream,
                true,
                IndexComponentSelector.FAILURES,
                true
            );
            checkIndexAccess(
                role,
                randomFrom(sampleSystemDataStreamActions),
                DataStream.FAILURE_STORE_PREFIX + allowedSystemDataStream + randomAlphaOfLengthBetween(4, 8),
                true
            );
        });

        checkIndexAccess(role, randomFrom(sampleSystemDataStreamActions), randomFrom(TestRestrictedIndices.SAMPLE_RESTRICTED_NAMES), false);
    }

    public void testReindexDataStreamUser() {
        assertThat(InternalUsers.getUser(REINDEX_DATA_STREAM_NAME), is(InternalUsers.REINDEX_DATA_STREAM_USER));
        assertThat(
            InternalUsers.REINDEX_DATA_STREAM_USER.getLocalClusterRoleDescriptor().get().getMetadata(),
            equalTo(MetadataUtils.DEFAULT_RESERVED_METADATA)
        );

        final SimpleRole role = getLocalClusterRole(InternalUsers.REINDEX_DATA_STREAM_USER);

        assertThat(role.cluster(), is(ClusterPermission.NONE));
        assertThat(role.runAs(), is(RunAsPermission.NONE));
        assertThat(role.application(), is(ApplicationPermission.NONE));
        assertThat(role.remoteIndices(), is(RemoteIndicesPermission.NONE));

        final List<String> sampleIndexActions = List.of(
            TransportDeleteIndexAction.TYPE.name(),
            "indices:admin/data_stream/index/reindex",
            "indices:admin/index/create_from_source",
            TransportAddIndexBlockAction.TYPE.name(),
            TransportCreateIndexAction.TYPE.name(),
            TransportClusterSearchShardsAction.TYPE.name(),
            TransportUpdateSettingsAction.TYPE.name(),
            RefreshAction.NAME,
            ReindexAction.NAME,
            TransportClosePointInTimeAction.TYPE.name(),
            TransportOpenPointInTimeAction.TYPE.name(),
            TransportSearchAction.NAME,
            TransportBulkAction.NAME,
            TransportIndexAction.NAME,
            TransportSearchScrollAction.TYPE.name(),
            ModifyDataStreamsAction.NAME
        );

        final String dataStream = randomAlphaOfLengthBetween(3, 12);
        checkDataStreamAccess(role, randomFrom(sampleIndexActions), dataStream, false, IndexComponentSelector.DATA, true);
        // Also check backing index access
        checkIndexAccess(
            role,
            randomFrom(sampleIndexActions),
            DataStream.BACKING_INDEX_PREFIX + dataStream + randomAlphaOfLengthBetween(4, 8),
            true
        );
    }

    public void testEnrichUser() {
        assertThat(InternalUsers.getUser(ENRICH_NAME), is(InternalUsers.ENRICH_USER));
        assertThat(
            InternalUsers.ENRICH_USER.getLocalClusterRoleDescriptor().get().getMetadata(),
            equalTo(MetadataUtils.DEFAULT_RESERVED_METADATA)
        );

        final SimpleRole role = getLocalClusterRole(InternalUsers.ENRICH_USER);

        assertThat(role.runAs(), is(RunAsPermission.NONE));
        assertThat(role.application(), is(ApplicationPermission.NONE));
        assertThat(role.remoteIndices(), is(RemoteIndicesPermission.NONE));

        // Cluster: health and task-get are covered by "monitor"; pipeline put by "manage_ingest_pipelines"
        checkClusterAccess(InternalUsers.ENRICH_USER, role, TransportClusterHealthAction.TYPE.name(), true);
        checkClusterAccess(InternalUsers.ENRICH_USER, role, TransportGetTaskAction.TYPE.name(), true);
        checkClusterAccess(InternalUsers.ENRICH_USER, role, PutPipelineTransportAction.TYPE.name(), true);
        // Security-admin actions must be denied
        checkClusterAccess(InternalUsers.ENRICH_USER, role, TransportCreateSnapshotAction.TYPE.name(), false);

        final List<String> sampleAllowedActions = List.of(
            TransportCreateIndexAction.TYPE.name(),
            TransportBulkAction.NAME,
            ForceMergeAction.NAME,
            RefreshAction.NAME,
            IndicesSegmentsAction.NAME,
            TransportUpdateSettingsAction.TYPE.name(),
            TransportSearchAction.NAME,
            TransportDeleteIndexAction.TYPE.name()
        );
        // Allowed on .enrich-* (restricted system indices)
        checkIndexAccess(role, randomFrom(sampleAllowedActions), ".enrich-my-policy-1234", true);
        checkIndexAccess(role, randomFrom(sampleAllowedActions), ".enrich-" + randomAlphaOfLengthBetween(3, 8), true);
        // Denied on regular indices
        checkIndexAccess(role, randomFrom(sampleAllowedActions), randomAlphaOfLengthBetween(3, 12), false);
        // Denied on other system indices
        checkIndexAccess(role, randomFrom(sampleAllowedActions), INTERNAL_SECURITY_MAIN_INDEX_7, false);
    }

    public void testRegularUser() {
        var username = randomAlphaOfLengthBetween(4, 12);
        expectThrows(IllegalStateException.class, () -> InternalUsers.getUser(username));
    }

    public void testCrossProjectSearchUser() {
        final InternalUser crossProjectSearchUser = InternalUsers.CROSS_PROJECT_SEARCH_USER;
        assertThat(InternalUsers.getUser(CROSS_PROJECT_SEARCH_USER_NAME), is(crossProjectSearchUser));

        assertThat(crossProjectSearchUser.getRemoteAccessRoleDescriptor().isPresent(), equalTo(false));

        Optional<RoleDescriptor> localClusterRoleDescriptor = crossProjectSearchUser.getLocalClusterRoleDescriptor();
        assertThat(localClusterRoleDescriptor.isPresent(), equalTo(true));
        assertThat(localClusterRoleDescriptor.get().getMetadata(), equalTo(MetadataUtils.DEFAULT_RESERVED_METADATA));

        final SimpleRole role = getLocalClusterRole(crossProjectSearchUser);

        assertThat(role.indices(), is(IndicesPermission.NONE));
        assertThat(role.runAs(), is(RunAsPermission.NONE));
        assertThat(role.application(), is(ApplicationPermission.NONE));
        assertThat(role.remoteIndices(), is(RemoteIndicesPermission.NONE));
        assertThat(role.remoteCluster(), is(RemoteClusterPermissions.NONE));
        assertThat(role.hasFieldOrDocumentLevelSecurity(), is(false));
        assertThat(role.hasWorkflowsRestriction(), is(false));

        final List<String> allowedClusterActions = List.of(
            RemoteClusterService.REMOTE_CLUSTER_HANDSHAKE_ACTION_NAME,
            TaskCancellationService.REMOTE_CLUSTER_BAN_PARENT_ACTION_NAME,
            TaskCancellationService.REMOTE_CLUSTER_CANCEL_CHILD_ACTION_NAME,
            "cluster:internal:data/read/esql/open_exchange",
            "cluster:internal:data/read/esql/exchange",
            XPackInfoAction.NAME
        );

        for (String clusterAction : allowedClusterActions) {
            checkClusterAccess(crossProjectSearchUser, role, clusterAction, true);
        }

        checkClusterAccess(
            crossProjectSearchUser,
            role,
            randomFrom(ClusterStateAction.NAME, TransportService.HANDSHAKE_ACTION_NAME),
            false
        );

    }

    private static SimpleRole getLocalClusterRole(InternalUser internalUser) {
        final FieldPermissionsCache fieldPermissionsCache = new FieldPermissionsCache(Settings.EMPTY);
        return Role.buildFromRoleDescriptor(
            internalUser.getLocalClusterRoleDescriptor().get(),
            fieldPermissionsCache,
            TestRestrictedIndices.RESTRICTED_INDICES
        );
    }

    private static void checkClusterAccess(InternalUser user, SimpleRole role, String action, boolean expectedValue) {
        Authentication authentication = AuthenticationTestHelper.builder().internal(user).build();
        assertThat(
            "Role [" + role + "] for user [" + user + "] should grant " + action,
            role.cluster().check(action, mock(TransportRequest.class), authentication),
            is(expectedValue)
        );

    }

    private static void checkIndexAccess(SimpleRole role, String action, String indexName, boolean expectedValue) {
        if (expectedValue) {
            // Can't check this if "expectedValue" is false, because the role might grant the action for a different index
            assertThat("Role " + role + " should grant " + action, role.indices().check(action), is(true));
        }

        final Automaton automaton = role.indices().allowedActionsMatcher(indexName);
        assertThat(
            "Role " + role + ", action " + action + " access to " + indexName,
            new CharacterRunAutomaton(automaton).run(action),
            is(expectedValue)
        );

        final IndexMetadata metadata = IndexMetadata.builder(indexName).settings(indexSettings(IndexVersion.current(), 1, 1)).build();
        final IndexAbstraction.ConcreteIndex index = new IndexAbstraction.ConcreteIndex(metadata);
        assertThat(
            "Role " + role + ", action " + action + " access to " + indexName,
            role.allowedIndicesMatcher(action).test(index, null),
            is(expectedValue)
        );
    }

    private static void checkDataStreamAccess(
        SimpleRole role,
        String action,
        String dataStreamName,
        boolean isSystem,
        IndexComponentSelector selector,
        boolean expectedValue
    ) {
        if (expectedValue) {
            // Can't check this if "expectedValue" is false, because the role might grant the action for a different index
            assertThat("Role " + role + " should grant " + action, role.indices().check(action), is(true));
        }

        final String combinedName = new IndexNameExpressionResolver.ResolvedExpression(dataStreamName, selector).combined();
        final Automaton automaton = role.indices().allowedActionsMatcher(combinedName);
        assertThat(
            "Role " + role + ", action " + action + " access to " + combinedName,
            new CharacterRunAutomaton(automaton).run(action),
            is(expectedValue)
        );

        final IndexMetadata metadata = IndexMetadata.builder(".ds-" + dataStreamName)
            .settings(indexSettings(IndexVersion.current(), 1, 1))
            .build();

        DataStream dataStream = new DataStream(
            dataStreamName,
            List.of(metadata.getIndex()),
            randomLongBetween(0, 1000),
            Map.of(),
            isSystem || randomBoolean(),
            false,
            isSystem,
            false,
            IndexMode.STANDARD,
            null,
            DataStreamOptions.EMPTY,
            List.of(),
            false,
            null
        );

        assertThat(
            "Role " + role + ", action " + action + " access to " + combinedName,
            role.allowedIndicesMatcher(action).test(dataStream, selector),
            is(expectedValue)
        );
    }
}
