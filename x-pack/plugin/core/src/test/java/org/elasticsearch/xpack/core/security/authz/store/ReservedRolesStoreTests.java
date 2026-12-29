/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.core.security.authz.store;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.Version;
import org.elasticsearch.action.admin.cluster.health.TransportClusterHealthAction;
import org.elasticsearch.action.admin.cluster.remote.TransportRemoteInfoAction;
import org.elasticsearch.action.admin.cluster.repositories.get.GetRepositoriesAction;
import org.elasticsearch.action.admin.cluster.repositories.put.TransportPutRepositoryAction;
import org.elasticsearch.action.admin.cluster.reroute.TransportClusterRerouteAction;
import org.elasticsearch.action.admin.cluster.settings.ClusterUpdateSettingsAction;
import org.elasticsearch.action.admin.cluster.shards.TransportClusterSearchShardsAction;
import org.elasticsearch.action.admin.cluster.snapshots.create.TransportCreateSnapshotAction;
import org.elasticsearch.action.admin.cluster.snapshots.get.TransportGetSnapshotsAction;
import org.elasticsearch.action.admin.cluster.snapshots.status.TransportSnapshotsStatusAction;
import org.elasticsearch.action.admin.cluster.state.ClusterStateAction;
import org.elasticsearch.action.admin.cluster.stats.TransportClusterStatsAction;
import org.elasticsearch.action.admin.indices.alias.TransportIndicesAliasesAction;
import org.elasticsearch.action.admin.indices.alias.get.GetAliasesAction;
import org.elasticsearch.action.admin.indices.create.AutoCreateAction;
import org.elasticsearch.action.admin.indices.create.TransportCreateIndexAction;
import org.elasticsearch.action.admin.indices.delete.TransportDeleteIndexAction;
import org.elasticsearch.action.admin.indices.get.GetIndexAction;
import org.elasticsearch.action.admin.indices.mapping.get.GetFieldMappingsAction;
import org.elasticsearch.action.admin.indices.mapping.get.GetMappingsAction;
import org.elasticsearch.action.admin.indices.mapping.put.TransportAutoPutMappingAction;
import org.elasticsearch.action.admin.indices.mapping.put.TransportPutMappingAction;
import org.elasticsearch.action.admin.indices.recovery.RecoveryAction;
import org.elasticsearch.action.admin.indices.resolve.ResolveIndexAction;
import org.elasticsearch.action.admin.indices.rollover.RolloverAction;
import org.elasticsearch.action.admin.indices.segments.IndicesSegmentsAction;
import org.elasticsearch.action.admin.indices.settings.get.GetSettingsAction;
import org.elasticsearch.action.admin.indices.settings.put.TransportUpdateSettingsAction;
import org.elasticsearch.action.admin.indices.shards.TransportIndicesShardStoresAction;
import org.elasticsearch.action.admin.indices.stats.IndicesStatsAction;
import org.elasticsearch.action.admin.indices.template.delete.TransportDeleteIndexTemplateAction;
import org.elasticsearch.action.admin.indices.template.get.GetIndexTemplatesAction;
import org.elasticsearch.action.admin.indices.template.put.TransportPutIndexTemplateAction;
import org.elasticsearch.action.admin.indices.validate.query.ValidateQueryAction;
import org.elasticsearch.action.bulk.TransportBulkAction;
import org.elasticsearch.action.datastreams.CreateDataStreamAction;
import org.elasticsearch.action.datastreams.DeleteDataStreamAction;
import org.elasticsearch.action.datastreams.GetDataStreamAction;
import org.elasticsearch.action.delete.TransportDeleteAction;
import org.elasticsearch.action.fieldcaps.TransportFieldCapabilitiesAction;
import org.elasticsearch.action.get.TransportGetAction;
import org.elasticsearch.action.index.TransportIndexAction;
import org.elasticsearch.action.ingest.DeletePipelineTransportAction;
import org.elasticsearch.action.ingest.GetPipelineAction;
import org.elasticsearch.action.ingest.PutPipelineTransportAction;
import org.elasticsearch.action.ingest.SimulatePipelineAction;
import org.elasticsearch.action.search.TransportMultiSearchAction;
import org.elasticsearch.action.search.TransportOpenPointInTimeAction;
import org.elasticsearch.action.search.TransportSearchAction;
import org.elasticsearch.action.search.TransportSearchShardsAction;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.action.update.TransportUpdateAction;
import org.elasticsearch.cluster.metadata.AliasMetadata;
import org.elasticsearch.cluster.metadata.IndexAbstraction;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.set.Sets;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.rest.root.MainRestPlugin;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.transport.TransportRequest;
import org.elasticsearch.xpack.core.XPackPlugin;
import org.elasticsearch.xpack.core.action.XPackInfoAction;
import org.elasticsearch.xpack.core.esql.EsqlViewActionNames;
import org.elasticsearch.xpack.core.ilm.action.DeleteLifecycleAction;
import org.elasticsearch.xpack.core.ilm.action.ExplainLifecycleAction;
import org.elasticsearch.xpack.core.ilm.action.GetLifecycleAction;
import org.elasticsearch.xpack.core.ilm.action.GetStatusAction;
import org.elasticsearch.xpack.core.ilm.action.ILMActions;
import org.elasticsearch.xpack.core.ilm.action.RemoveIndexLifecyclePolicyAction;
import org.elasticsearch.xpack.core.inference.action.GetInferenceModelAction;
import org.elasticsearch.xpack.core.inference.action.PutInferenceModelAction;
import org.elasticsearch.xpack.core.ml.MlConfigIndex;
import org.elasticsearch.xpack.core.ml.MlMetaIndex;
import org.elasticsearch.xpack.core.ml.action.CloseJobAction;
import org.elasticsearch.xpack.core.ml.action.DeleteCalendarAction;
import org.elasticsearch.xpack.core.ml.action.DeleteCalendarEventAction;
import org.elasticsearch.xpack.core.ml.action.DeleteDatafeedAction;
import org.elasticsearch.xpack.core.ml.action.DeleteExpiredDataAction;
import org.elasticsearch.xpack.core.ml.action.DeleteFilterAction;
import org.elasticsearch.xpack.core.ml.action.DeleteForecastAction;
import org.elasticsearch.xpack.core.ml.action.DeleteJobAction;
import org.elasticsearch.xpack.core.ml.action.DeleteModelSnapshotAction;
import org.elasticsearch.xpack.core.ml.action.DeleteTrainedModelAction;
import org.elasticsearch.xpack.core.ml.action.EstimateModelMemoryAction;
import org.elasticsearch.xpack.core.ml.action.EvaluateDataFrameAction;
import org.elasticsearch.xpack.core.ml.action.ExplainDataFrameAnalyticsAction;
import org.elasticsearch.xpack.core.ml.action.FinalizeJobExecutionAction;
import org.elasticsearch.xpack.core.ml.action.FlushJobAction;
import org.elasticsearch.xpack.core.ml.action.ForecastJobAction;
import org.elasticsearch.xpack.core.ml.action.GetBucketsAction;
import org.elasticsearch.xpack.core.ml.action.GetCalendarEventsAction;
import org.elasticsearch.xpack.core.ml.action.GetCalendarsAction;
import org.elasticsearch.xpack.core.ml.action.GetCategoriesAction;
import org.elasticsearch.xpack.core.ml.action.GetDataFrameAnalyticsAction;
import org.elasticsearch.xpack.core.ml.action.GetDataFrameAnalyticsStatsAction;
import org.elasticsearch.xpack.core.ml.action.GetDatafeedsAction;
import org.elasticsearch.xpack.core.ml.action.GetDatafeedsStatsAction;
import org.elasticsearch.xpack.core.ml.action.GetFiltersAction;
import org.elasticsearch.xpack.core.ml.action.GetInfluencersAction;
import org.elasticsearch.xpack.core.ml.action.GetJobsAction;
import org.elasticsearch.xpack.core.ml.action.GetJobsStatsAction;
import org.elasticsearch.xpack.core.ml.action.GetModelSnapshotsAction;
import org.elasticsearch.xpack.core.ml.action.GetOverallBucketsAction;
import org.elasticsearch.xpack.core.ml.action.GetRecordsAction;
import org.elasticsearch.xpack.core.ml.action.GetTrainedModelsAction;
import org.elasticsearch.xpack.core.ml.action.GetTrainedModelsStatsAction;
import org.elasticsearch.xpack.core.ml.action.InferModelAction;
import org.elasticsearch.xpack.core.ml.action.IsolateDatafeedAction;
import org.elasticsearch.xpack.core.ml.action.KillProcessAction;
import org.elasticsearch.xpack.core.ml.action.MlInfoAction;
import org.elasticsearch.xpack.core.ml.action.OpenJobAction;
import org.elasticsearch.xpack.core.ml.action.PersistJobAction;
import org.elasticsearch.xpack.core.ml.action.PostCalendarEventsAction;
import org.elasticsearch.xpack.core.ml.action.PostDataAction;
import org.elasticsearch.xpack.core.ml.action.PreviewDatafeedAction;
import org.elasticsearch.xpack.core.ml.action.PutCalendarAction;
import org.elasticsearch.xpack.core.ml.action.PutDataFrameAnalyticsAction;
import org.elasticsearch.xpack.core.ml.action.PutDatafeedAction;
import org.elasticsearch.xpack.core.ml.action.PutFilterAction;
import org.elasticsearch.xpack.core.ml.action.PutJobAction;
import org.elasticsearch.xpack.core.ml.action.PutTrainedModelAction;
import org.elasticsearch.xpack.core.ml.action.RevertModelSnapshotAction;
import org.elasticsearch.xpack.core.ml.action.SetUpgradeModeAction;
import org.elasticsearch.xpack.core.ml.action.StartDataFrameAnalyticsAction;
import org.elasticsearch.xpack.core.ml.action.StartDatafeedAction;
import org.elasticsearch.xpack.core.ml.action.StopDataFrameAnalyticsAction;
import org.elasticsearch.xpack.core.ml.action.StopDatafeedAction;
import org.elasticsearch.xpack.core.ml.action.UpdateCalendarJobAction;
import org.elasticsearch.xpack.core.ml.action.UpdateDatafeedAction;
import org.elasticsearch.xpack.core.ml.action.UpdateFilterAction;
import org.elasticsearch.xpack.core.ml.action.UpdateJobAction;
import org.elasticsearch.xpack.core.ml.action.UpdateModelSnapshotAction;
import org.elasticsearch.xpack.core.ml.action.UpdateProcessAction;
import org.elasticsearch.xpack.core.ml.action.ValidateDetectorAction;
import org.elasticsearch.xpack.core.ml.action.ValidateJobConfigAction;
import org.elasticsearch.xpack.core.ml.annotations.AnnotationIndex;
import org.elasticsearch.xpack.core.ml.job.persistence.AnomalyDetectorsIndexFields;
import org.elasticsearch.xpack.core.ml.notifications.NotificationsIndex;
import org.elasticsearch.xpack.core.monitoring.action.MonitoringBulkAction;
import org.elasticsearch.xpack.core.rollup.action.GetRollupIndexCapsAction;
import org.elasticsearch.xpack.core.security.action.ClearSecurityCacheAction;
import org.elasticsearch.xpack.core.security.action.DelegatePkiAuthenticationAction;
import org.elasticsearch.xpack.core.security.action.apikey.CloneApiKeyAction;
import org.elasticsearch.xpack.core.security.action.apikey.CreateApiKeyAction;
import org.elasticsearch.xpack.core.security.action.apikey.CreateApiKeyRequest;
import org.elasticsearch.xpack.core.security.action.apikey.GetApiKeyAction;
import org.elasticsearch.xpack.core.security.action.apikey.GetApiKeyRequest;
import org.elasticsearch.xpack.core.security.action.apikey.GrantApiKeyAction;
import org.elasticsearch.xpack.core.security.action.apikey.InvalidateApiKeyAction;
import org.elasticsearch.xpack.core.security.action.apikey.QueryApiKeyAction;
import org.elasticsearch.xpack.core.security.action.apikey.QueryApiKeyRequest;
import org.elasticsearch.xpack.core.security.action.privilege.DeletePrivilegesAction;
import org.elasticsearch.xpack.core.security.action.privilege.DeletePrivilegesRequest;
import org.elasticsearch.xpack.core.security.action.privilege.GetBuiltinPrivilegesAction;
import org.elasticsearch.xpack.core.security.action.privilege.GetPrivilegesAction;
import org.elasticsearch.xpack.core.security.action.privilege.GetPrivilegesRequest;
import org.elasticsearch.xpack.core.security.action.privilege.PutPrivilegesAction;
import org.elasticsearch.xpack.core.security.action.privilege.PutPrivilegesRequest;
import org.elasticsearch.xpack.core.security.action.profile.ActivateProfileAction;
import org.elasticsearch.xpack.core.security.action.profile.ActivateProfileRequest;
import org.elasticsearch.xpack.core.security.action.profile.GetProfilesAction;
import org.elasticsearch.xpack.core.security.action.profile.SuggestProfilesAction;
import org.elasticsearch.xpack.core.security.action.profile.SuggestProfilesRequest;
import org.elasticsearch.xpack.core.security.action.profile.UpdateProfileDataAction;
import org.elasticsearch.xpack.core.security.action.profile.UpdateProfileDataRequest;
import org.elasticsearch.xpack.core.security.action.role.GetRolesAction;
import org.elasticsearch.xpack.core.security.action.role.PutRoleAction;
import org.elasticsearch.xpack.core.security.action.saml.SamlAuthenticateAction;
import org.elasticsearch.xpack.core.security.action.saml.SamlPrepareAuthenticationAction;
import org.elasticsearch.xpack.core.security.action.service.CreateServiceAccountTokenAction;
import org.elasticsearch.xpack.core.security.action.service.CreateUserManagedServiceAccountTokenAction;
import org.elasticsearch.xpack.core.security.action.service.DeleteServiceAccountTokenAction;
import org.elasticsearch.xpack.core.security.action.service.DeleteUserManagedServiceAccountAction;
import org.elasticsearch.xpack.core.security.action.service.DeleteUserManagedServiceAccountTokenAction;
import org.elasticsearch.xpack.core.security.action.service.GetServiceAccountAction;
import org.elasticsearch.xpack.core.security.action.service.GetServiceAccountCredentialsAction;
import org.elasticsearch.xpack.core.security.action.service.GetServiceAccountNodesCredentialsAction;
import org.elasticsearch.xpack.core.security.action.service.PutUserManagedServiceAccountAction;
import org.elasticsearch.xpack.core.security.action.service.QueryServiceAccountAction;
import org.elasticsearch.xpack.core.security.action.token.CreateTokenAction;
import org.elasticsearch.xpack.core.security.action.token.InvalidateTokenAction;
import org.elasticsearch.xpack.core.security.action.user.GetUsersAction;
import org.elasticsearch.xpack.core.security.action.user.ProfileHasPrivilegesAction;
import org.elasticsearch.xpack.core.security.action.user.PutUserAction;
import org.elasticsearch.xpack.core.security.authc.Authentication;
import org.elasticsearch.xpack.core.security.authc.AuthenticationTestHelper;
import org.elasticsearch.xpack.core.security.authz.RoleDescriptor;
import org.elasticsearch.xpack.core.security.authz.accesscontrol.IndicesAccessControl;
import org.elasticsearch.xpack.core.security.authz.permission.FieldPermissionsCache;
import org.elasticsearch.xpack.core.security.authz.permission.RemoteClusterPermissions;
import org.elasticsearch.xpack.core.security.authz.permission.RemoteIndicesPermission;
import org.elasticsearch.xpack.core.security.authz.permission.Role;
import org.elasticsearch.xpack.core.security.authz.privilege.ApplicationPrivilegeDescriptor;
import org.elasticsearch.xpack.core.security.authz.privilege.ApplicationPrivilegeTests;
import org.elasticsearch.xpack.core.security.support.StringMatcher;
import org.elasticsearch.xpack.core.security.test.TestRestrictedIndices;
import org.elasticsearch.xpack.core.security.user.RemoteMonitoringUser;
import org.elasticsearch.xpack.core.security.user.SystemUser;
import org.elasticsearch.xpack.core.security.user.UsernamesField;
import org.elasticsearch.xpack.core.textstructure.action.FindStructureAction;
import org.elasticsearch.xpack.core.transform.action.DeleteTransformAction;
import org.elasticsearch.xpack.core.transform.action.GetCheckpointAction;
import org.elasticsearch.xpack.core.transform.action.GetTransformAction;
import org.elasticsearch.xpack.core.transform.action.GetTransformStatsAction;
import org.elasticsearch.xpack.core.transform.action.PreviewTransformAction;
import org.elasticsearch.xpack.core.transform.action.PutTransformAction;
import org.elasticsearch.xpack.core.transform.action.SetTransformUpgradeModeAction;
import org.elasticsearch.xpack.core.transform.action.StartTransformAction;
import org.elasticsearch.xpack.core.transform.action.StopTransformAction;
import org.elasticsearch.xpack.core.transform.action.UpdateTransformAction;
import org.elasticsearch.xpack.core.transform.action.ValidateTransformAction;
import org.elasticsearch.xpack.core.transform.transforms.persistence.TransformInternalIndexConstants;
import org.elasticsearch.xpack.core.watcher.execution.TriggeredWatchStoreField;
import org.elasticsearch.xpack.core.watcher.history.HistoryStoreField;
import org.elasticsearch.xpack.core.watcher.transport.actions.ack.AckWatchAction;
import org.elasticsearch.xpack.core.watcher.transport.actions.activate.ActivateWatchAction;
import org.elasticsearch.xpack.core.watcher.transport.actions.delete.DeleteWatchAction;
import org.elasticsearch.xpack.core.watcher.transport.actions.execute.ExecuteWatchAction;
import org.elasticsearch.xpack.core.watcher.transport.actions.get.GetWatchAction;
import org.elasticsearch.xpack.core.watcher.transport.actions.put.PutWatchAction;
import org.elasticsearch.xpack.core.watcher.transport.actions.service.WatcherServiceAction;
import org.elasticsearch.xpack.core.watcher.transport.actions.stats.WatcherStatsAction;
import org.elasticsearch.xpack.core.watcher.watch.Watch;
import org.junit.Before;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.elasticsearch.xpack.core.security.authz.store.ReservedRolesStore.INCLUDED_RESERVED_ROLES_SETTING;
import static org.elasticsearch.xpack.core.security.test.TestRestrictedIndices.RESTRICTED_INDICES;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.emptyIterable;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasEntry;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Unit tests for the {@link ReservedRolesStore}
 */
public class ReservedRolesStoreTests extends ESTestCase {

    @Before
    public void initReservedRolesStore() {
        // Initialize the reserved roles store so that static fields are populated.
        // In production code, this is guaranteed by how components are initialized by the Security plugin
        new ReservedRolesStore();
    }

    private static final String READ_CROSS_CLUSTER_NAME = "internal:transport/proxy/indices:data/read/query";

    private static final Map<String, Map<String, Set<String>>> ALERTZERO_WORKER_INDEX_PRIVILEGES = Map.ofEntries(
        Map.entry(
            "alertzero_alert_triage",
            Map.ofEntries(
                Map.entry(".adhoc.alerts-security.attack.discovery.alerts-sample", Set.of()),
                Map.entry(".ai-index-idx-elastic-index", Set.of("view_index_metadata")),
                Map.entry(".alerts-security.alerts-sample", Set.of("index", "maintenance", "read")),
                Map.entry(".alerts-security.attack.discovery.alerts-sample", Set.of()),
                Map.entry(".internal.adhoc.alerts-security.attack.discovery.alerts-sample", Set.of()),
                Map.entry(".internal.alerts-security.alerts-sample", Set.of("index", "maintenance")),
                Map.entry(".internal.alerts-security.attack.discovery.alerts-sample", Set.of()),
                Map.entry(".internal.preview.alerts-security.alerts-sample", Set.of()),
                Map.entry(".kibana-elastic-ai-assistant-anonymization-fields-sample", Set.of()),
                Map.entry(".preview.alerts-security.alerts-sample", Set.of()),
                Map.entry("ai-index-idx-security-investigations", Set.of("auto_configure", "index", "read", "view_index_metadata")),
                Map.entry("ai-index-idx-security-attack-fingerprints", Set.of()),
                Map.entry(".ai-index-idx-security-triage-decisions", Set.of("auto_configure", "index", "read")),
                Map.entry("apm-sample-transactionsample", Set.of()),
                Map.entry("auditbeat-sample", Set.of()),
                Map.entry("endgame-sample", Set.of()),
                Map.entry("entities-latest-sample", Set.of()),
                Map.entry("filebeat-sample", Set.of()),
                Map.entry("logs-endpoint.events.file-sample", Set.of()),
                Map.entry("logs-endpoint.events.network-sample", Set.of()),
                Map.entry("logs-endpoint.events.process-sample", Set.of()),
                Map.entry("logs-endpoint.events.registry-sample", Set.of()),
                Map.entry("logs-endpoint.events.sample", Set.of()),
                Map.entry("logs-sample", Set.of()),
                Map.entry("metrics-endpoint.metadata_current_sample", Set.of()),
                Map.entry("packetbeat-sample", Set.of()),
                Map.entry("traces-apmsample", Set.of()),
                Map.entry("winlogbeat-sample", Set.of()),
                Map.entry("unrelated-index", Set.of()),
                Map.entry(".kibana", Set.of()),
                Map.entry(".alerts-observability.logs.alerts-default", Set.of())
            )
        ),
        Map.entry(
            "alertzero_attack_discovery",
            Map.ofEntries(
                Map.entry(
                    ".adhoc.alerts-security.attack.discovery.alerts-sample",
                    Set.of("index", "maintenance", "read", "view_index_metadata")
                ),
                Map.entry(".ai-index-idx-elastic-index", Set.of("view_index_metadata")),
                Map.entry(".alerts-security.alerts-sample", Set.of("index", "maintenance", "read", "view_index_metadata")),
                Map.entry(".alerts-security.attack.discovery.alerts-sample", Set.of("index", "maintenance", "read", "view_index_metadata")),
                Map.entry(".internal.adhoc.alerts-security.attack.discovery.alerts-sample", Set.of("index", "maintenance")),
                Map.entry(".internal.alerts-security.alerts-sample", Set.of("index", "maintenance")),
                Map.entry(".internal.alerts-security.attack.discovery.alerts-sample", Set.of("index", "maintenance")),
                Map.entry(".internal.preview.alerts-security.alerts-sample", Set.of()),
                Map.entry(".kibana-elastic-ai-assistant-anonymization-fields-sample", Set.of("read")),
                Map.entry(".preview.alerts-security.alerts-sample", Set.of()),
                Map.entry("ai-index-idx-security-investigations", Set.of("auto_configure", "index", "read", "view_index_metadata")),
                Map.entry("ai-index-idx-security-attack-fingerprints", Set.of("auto_configure", "index", "read", "view_index_metadata")),
                Map.entry(".ai-index-idx-security-triage-decisions", Set.of()),
                Map.entry("apm-sample-transactionsample", Set.of("read")),
                Map.entry("auditbeat-sample", Set.of("read")),
                Map.entry("endgame-sample", Set.of("read")),
                Map.entry("entities-latest-sample", Set.of("read")),
                Map.entry("filebeat-sample", Set.of("read")),
                Map.entry("logs-endpoint.events.file-sample", Set.of("read")),
                Map.entry("logs-endpoint.events.network-sample", Set.of("read")),
                Map.entry("logs-endpoint.events.process-sample", Set.of("read")),
                Map.entry("logs-endpoint.events.registry-sample", Set.of("read")),
                Map.entry("logs-endpoint.events.sample", Set.of("read")),
                Map.entry("logs-sample", Set.of("read")),
                Map.entry("metrics-endpoint.metadata_current_sample", Set.of()),
                Map.entry("packetbeat-sample", Set.of("read")),
                Map.entry("traces-apmsample", Set.of("read")),
                Map.entry("winlogbeat-sample", Set.of("read")),
                Map.entry("unrelated-index", Set.of()),
                Map.entry(".kibana", Set.of()),
                Map.entry(".alerts-observability.logs.alerts-default", Set.of())
            )
        ),
        Map.entry(
            "alertzero_endpoint_analysis",
            Map.ofEntries(
                Map.entry(
                    ".adhoc.alerts-security.attack.discovery.alerts-sample",
                    Set.of("index", "maintenance", "read", "view_index_metadata")
                ),
                Map.entry(".ai-index-idx-elastic-index", Set.of("view_index_metadata")),
                Map.entry(".alerts-security.alerts-sample", Set.of("index", "maintenance", "read", "view_index_metadata")),
                Map.entry(".alerts-security.attack.discovery.alerts-sample", Set.of("index", "maintenance", "read", "view_index_metadata")),
                Map.entry(".internal.adhoc.alerts-security.attack.discovery.alerts-sample", Set.of("index", "maintenance")),
                Map.entry(".internal.alerts-security.alerts-sample", Set.of("index", "maintenance")),
                Map.entry(".internal.alerts-security.attack.discovery.alerts-sample", Set.of("index", "maintenance")),
                Map.entry(".internal.preview.alerts-security.alerts-sample", Set.of()),
                Map.entry(".kibana-elastic-ai-assistant-anonymization-fields-sample", Set.of()),
                Map.entry(".preview.alerts-security.alerts-sample", Set.of()),
                Map.entry("ai-index-idx-security-investigations", Set.of("auto_configure", "index", "read", "view_index_metadata")),
                Map.entry("ai-index-idx-security-attack-fingerprints", Set.of()),
                Map.entry(".ai-index-idx-security-triage-decisions", Set.of()),
                Map.entry("apm-sample-transactionsample", Set.of()),
                Map.entry("auditbeat-sample", Set.of()),
                Map.entry("endgame-sample", Set.of()),
                Map.entry("entities-latest-sample", Set.of()),
                Map.entry("filebeat-sample", Set.of()),
                Map.entry("logs-endpoint.events.file-sample", Set.of("read", "view_index_metadata")),
                Map.entry("logs-endpoint.events.network-sample", Set.of("read", "view_index_metadata")),
                Map.entry("logs-endpoint.events.process-sample", Set.of("read", "view_index_metadata")),
                Map.entry("logs-endpoint.events.registry-sample", Set.of("read", "view_index_metadata")),
                Map.entry("logs-endpoint.events.sample", Set.of()),
                Map.entry("logs-sample", Set.of()),
                Map.entry("metrics-endpoint.metadata_current_sample", Set.of()),
                Map.entry("packetbeat-sample", Set.of()),
                Map.entry("traces-apmsample", Set.of()),
                Map.entry("winlogbeat-sample", Set.of()),
                Map.entry("unrelated-index", Set.of()),
                Map.entry(".kibana", Set.of()),
                Map.entry(".alerts-observability.logs.alerts-default", Set.of())
            )
        ),
        Map.entry(
            "alertzero_threat_hunt",
            Map.ofEntries(
                Map.entry(".adhoc.alerts-security.attack.discovery.alerts-sample", Set.of()),
                Map.entry(".ai-index-idx-elastic-index", Set.of("view_index_metadata")),
                Map.entry(".alerts-security.alerts-sample", Set.of()),
                Map.entry(".alerts-security.attack.discovery.alerts-sample", Set.of()),
                Map.entry(".internal.adhoc.alerts-security.attack.discovery.alerts-sample", Set.of()),
                Map.entry(".internal.alerts-security.alerts-sample", Set.of()),
                Map.entry(".internal.alerts-security.attack.discovery.alerts-sample", Set.of()),
                Map.entry(".internal.preview.alerts-security.alerts-sample", Set.of()),
                Map.entry(".kibana-elastic-ai-assistant-anonymization-fields-sample", Set.of()),
                Map.entry(".preview.alerts-security.alerts-sample", Set.of()),
                Map.entry("ai-index-idx-security-investigations", Set.of("auto_configure", "index", "read", "view_index_metadata")),
                Map.entry("ai-index-idx-security-attack-fingerprints", Set.of()),
                Map.entry(".ai-index-idx-security-triage-decisions", Set.of()),
                Map.entry("apm-sample-transactionsample", Set.of("read")),
                Map.entry("auditbeat-sample", Set.of("read")),
                Map.entry("endgame-sample", Set.of("read")),
                Map.entry("entities-latest-sample", Set.of()),
                Map.entry("filebeat-sample", Set.of("read")),
                Map.entry("logs-endpoint.events.file-sample", Set.of("read")),
                Map.entry("logs-endpoint.events.network-sample", Set.of("read")),
                Map.entry("logs-endpoint.events.process-sample", Set.of("read")),
                Map.entry("logs-endpoint.events.registry-sample", Set.of("read")),
                Map.entry("logs-endpoint.events.sample", Set.of("read")),
                Map.entry("logs-sample", Set.of("read")),
                Map.entry("metrics-endpoint.metadata_current_sample", Set.of("read")),
                Map.entry("packetbeat-sample", Set.of("read")),
                Map.entry("traces-apmsample", Set.of("read")),
                Map.entry("winlogbeat-sample", Set.of("read")),
                Map.entry("unrelated-index", Set.of()),
                Map.entry(".kibana", Set.of()),
                Map.entry(".alerts-observability.logs.alerts-default", Set.of())
            )
        ),
        Map.entry(
            "alertzero_rule_tuning",
            Map.ofEntries(
                Map.entry(".adhoc.alerts-security.attack.discovery.alerts-sample", Set.of()),
                Map.entry(".ai-index-idx-elastic-index", Set.of("view_index_metadata")),
                Map.entry(".alerts-security.alerts-sample", Set.of("index", "maintenance", "read", "view_index_metadata")),
                Map.entry(".alerts-security.attack.discovery.alerts-sample", Set.of()),
                Map.entry(".internal.adhoc.alerts-security.attack.discovery.alerts-sample", Set.of()),
                Map.entry(".internal.alerts-security.alerts-sample", Set.of("index", "maintenance", "read")),
                Map.entry(".internal.alerts-security.attack.discovery.alerts-sample", Set.of()),
                Map.entry(".internal.preview.alerts-security.alerts-sample", Set.of("read")),
                Map.entry(".kibana-elastic-ai-assistant-anonymization-fields-sample", Set.of()),
                Map.entry(".preview.alerts-security.alerts-sample", Set.of("read")),
                Map.entry("ai-index-idx-security-investigations", Set.of("auto_configure", "index", "read", "view_index_metadata")),
                Map.entry("ai-index-idx-security-attack-fingerprints", Set.of()),
                Map.entry(".ai-index-idx-security-triage-decisions", Set.of()),
                Map.entry("apm-sample-transactionsample", Set.of("read", "view_index_metadata")),
                Map.entry("auditbeat-sample", Set.of("read", "view_index_metadata")),
                Map.entry("endgame-sample", Set.of("read", "view_index_metadata")),
                Map.entry("entities-latest-sample", Set.of()),
                Map.entry("filebeat-sample", Set.of("read", "view_index_metadata")),
                Map.entry("logs-endpoint.events.file-sample", Set.of("read", "view_index_metadata")),
                Map.entry("logs-endpoint.events.network-sample", Set.of("read", "view_index_metadata")),
                Map.entry("logs-endpoint.events.process-sample", Set.of("read", "view_index_metadata")),
                Map.entry("logs-endpoint.events.registry-sample", Set.of("read", "view_index_metadata")),
                Map.entry("logs-endpoint.events.sample", Set.of("read", "view_index_metadata")),
                Map.entry("logs-sample", Set.of("read", "view_index_metadata")),
                Map.entry("metrics-endpoint.metadata_current_sample", Set.of()),
                Map.entry("packetbeat-sample", Set.of("read", "view_index_metadata")),
                Map.entry("traces-apmsample", Set.of("read", "view_index_metadata")),
                Map.entry("winlogbeat-sample", Set.of("read", "view_index_metadata")),
                Map.entry("unrelated-index", Set.of()),
                Map.entry(".kibana", Set.of()),
                Map.entry(".alerts-observability.logs.alerts-default", Set.of())
            )
        ),
        Map.entry(
            "alertzero_rule_coverage",
            Map.ofEntries(
                Map.entry(".adhoc.alerts-security.attack.discovery.alerts-sample", Set.of()),
                Map.entry(".ai-index-idx-elastic-index", Set.of("view_index_metadata")),
                Map.entry(".alerts-security.alerts-sample", Set.of()),
                Map.entry(".alerts-security.attack.discovery.alerts-sample", Set.of()),
                Map.entry(".internal.adhoc.alerts-security.attack.discovery.alerts-sample", Set.of()),
                Map.entry(".internal.alerts-security.alerts-sample", Set.of()),
                Map.entry(".internal.alerts-security.attack.discovery.alerts-sample", Set.of()),
                Map.entry(".internal.preview.alerts-security.alerts-sample", Set.of("read")),
                Map.entry(".kibana-elastic-ai-assistant-anonymization-fields-sample", Set.of()),
                Map.entry(".preview.alerts-security.alerts-sample", Set.of("read")),
                Map.entry("ai-index-idx-security-investigations", Set.of("auto_configure", "index", "read", "view_index_metadata")),
                Map.entry("ai-index-idx-security-attack-fingerprints", Set.of()),
                Map.entry(".ai-index-idx-security-triage-decisions", Set.of()),
                Map.entry("apm-sample-transactionsample", Set.of("read", "view_index_metadata")),
                Map.entry("auditbeat-sample", Set.of("read", "view_index_metadata")),
                Map.entry("endgame-sample", Set.of("read", "view_index_metadata")),
                Map.entry("entities-latest-sample", Set.of()),
                Map.entry("filebeat-sample", Set.of("read", "view_index_metadata")),
                Map.entry("logs-endpoint.events.file-sample", Set.of("read", "view_index_metadata")),
                Map.entry("logs-endpoint.events.network-sample", Set.of("read", "view_index_metadata")),
                Map.entry("logs-endpoint.events.process-sample", Set.of("read", "view_index_metadata")),
                Map.entry("logs-endpoint.events.registry-sample", Set.of("read", "view_index_metadata")),
                Map.entry("logs-endpoint.events.sample", Set.of("read", "view_index_metadata")),
                Map.entry("logs-sample", Set.of("read", "view_index_metadata")),
                Map.entry("metrics-endpoint.metadata_current_sample", Set.of()),
                Map.entry("packetbeat-sample", Set.of("read", "view_index_metadata")),
                Map.entry("traces-apmsample", Set.of("read", "view_index_metadata")),
                Map.entry("winlogbeat-sample", Set.of("read", "view_index_metadata")),
                Map.entry("unrelated-index", Set.of()),
                Map.entry(".kibana", Set.of()),
                Map.entry(".alerts-observability.logs.alerts-default", Set.of())
            )
        )
    );

    private static final Map<String, Set<String>> ALERTZERO_WORKER_FEATURE_PRIVILEGES = Map.ofEntries(
        Map.entry(
            "alertzero_alert_triage",
            Set.of(
                "feature_actions.read",
                "feature_agentBuilder.read",
                "feature_agenticInvestigations.investigations_all",
                "feature_agenticInvestigations.minimal_all",
                "feature_alertzero.all",
                "feature_contextEngine.all",
                "feature_proposals.all",
                "feature_securitySolutionAlertsV1.all",
                "feature_securitySolutionNotes.all",
                "feature_securitySolutionRulesV4.minimal_read",
                "feature_workflowsManagement.minimal_read",
                "feature_workflowsManagement.workflow_execute",
                "feature_workflowsManagement.workflow_execution_cancel",
                "feature_workflowsManagement.workflow_execution_read",
                "feature_workflowsManagement.workflow_execution_read_managed",
                "feature_workflowsManagement.workflow_read",
                "feature_workflowsManagement.workflow_read_managed"
            )
        ),
        Map.entry(
            "alertzero_attack_discovery",
            Set.of(
                "feature_actions.read",
                "feature_agentBuilder.read",
                "feature_agenticInvestigations.investigations_all",
                "feature_agenticInvestigations.minimal_all",
                "feature_alertzero.all",
                "feature_contextEngine.all",
                "feature_proposals.all",
                "feature_securitySolutionAlertsV1.all",
                "feature_securitySolutionAttackDiscovery.all",
                "feature_workflowsManagement.minimal_read",
                "feature_workflowsManagement.workflow_execute",
                "feature_workflowsManagement.workflow_execution_read",
                "feature_workflowsManagement.workflow_execution_read_managed",
                "feature_workflowsManagement.workflow_read",
                "feature_workflowsManagement.workflow_read_managed"
            )
        ),
        Map.entry(
            "alertzero_endpoint_analysis",
            Set.of(
                "feature_actions.read",
                "feature_agentBuilder.read",
                "feature_agenticInvestigations.investigations_all",
                "feature_agenticInvestigations.minimal_all",
                "feature_alertzero.all",
                "feature_contextEngine.all",
                "feature_proposals.all",
                "feature_securitySolutionAlertsV1.all",
                "feature_siemV5.actions_log_management_read",
                "feature_siemV5.host_isolation_all",
                "feature_siemV5.minimal_read",
                "feature_siemV5.process_operations_all"
            )
        ),
        Map.entry(
            "alertzero_threat_hunt",
            Set.of(
                "feature_actions.read",
                "feature_agentBuilder.read",
                "feature_agenticInvestigations.investigations_all",
                "feature_agenticInvestigations.minimal_all",
                "feature_alertzero.all",
                "feature_contextEngine.all",
                "feature_proposals.all",
                "feature_siemV5.actions_log_management_read",
                "feature_siemV5.host_isolation_all",
                "feature_siemV5.minimal_read",
                "feature_siemV5.process_operations_all"
            )
        ),
        Map.entry(
            "alertzero_rule_tuning",
            Set.of(
                "feature_actions.read",
                "feature_agentBuilder.read",
                "feature_agenticInvestigations.investigations_all",
                "feature_agenticInvestigations.minimal_all",
                "feature_alertzero.all",
                "feature_contextEngine.all",
                "feature_proposals.all",
                "feature_securitySolutionAlertsV1.all",
                "feature_securitySolutionRulesV4.read",
                "feature_workflowsManagement.read"
            )
        ),
        Map.entry(
            "alertzero_rule_coverage",
            Set.of(
                "feature_actions.read",
                "feature_agentBuilder.read",
                "feature_agenticInvestigations.investigations_all",
                "feature_agenticInvestigations.minimal_all",
                "feature_alertzero.all",
                "feature_contextEngine.all",
                "feature_fleet.read",
                "feature_proposals.all",
                "feature_securitySolutionRulesV4.all",
                "feature_workflowsManagement.read"
            )
        )
    );

    private static final Set<String> ALERTZERO_ALL_FEATURE_PRIVILEGES = Set.of(
        "feature_actions.read",
        "feature_agentBuilder.read",
        "feature_agenticInvestigations.all",
        "feature_agenticInvestigations.escalations_all",
        "feature_agenticInvestigations.escalations_read",
        "feature_agenticInvestigations.investigations_all",
        "feature_agenticInvestigations.minimal_all",
        "feature_agenticInvestigations.read",
        "feature_alertzero.all",
        "feature_alertzero.read",
        "feature_contextEngine.all",
        "feature_fleet.read",
        "feature_proposals.all",
        "feature_securitySolutionAlertsV1.all",
        "feature_securitySolutionAttackDiscovery.all",
        "feature_securitySolutionNotes.all",
        "feature_securitySolutionRulesV4.all",
        "feature_securitySolutionRulesV4.minimal_read",
        "feature_securitySolutionRulesV4.read",
        "feature_siemV5.actions_log_management_read",
        "feature_siemV5.all",
        "feature_siemV5.host_isolation_all",
        "feature_siemV5.minimal_read",
        "feature_siemV5.process_operations_all",
        "feature_workflowsManagement.minimal_read",
        "feature_workflowsManagement.read",
        "feature_workflowsManagement.workflow_execute",
        "feature_workflowsManagement.workflow_execution_cancel",
        "feature_workflowsManagement.workflow_execution_read",
        "feature_workflowsManagement.workflow_execution_read_managed",
        "feature_workflowsManagement.workflow_read",
        "feature_workflowsManagement.workflow_read_managed"
    );

    public void testIsReserved() {
        assertThat(ReservedRolesStore.isReserved("kibana_system"), is(true));
        assertThat(ReservedRolesStore.isReserved("superuser"), is(true));
        assertThat(ReservedRolesStore.isReserved("foobar"), is(false));
        assertThat(ReservedRolesStore.isReserved(SystemUser.ROLE_NAME), is(false));
        assertThat(ReservedRolesStore.isReserved(UsernamesField.ASYNC_SEARCH_ROLE), is(false));
        assertThat(ReservedRolesStore.isReserved(UsernamesField.SECURITY_PROFILE_ROLE), is(false));
        assertThat(ReservedRolesStore.isReserved(UsernamesField.XPACK_ROLE), is(false));
        assertThat(ReservedRolesStore.isReserved(UsernamesField.XPACK_SECURITY_ROLE), is(false));
        assertThat(ReservedRolesStore.isReserved("transport_client"), is(true));
        assertThat(ReservedRolesStore.isReserved("kibana_admin"), is(true));
        assertThat(ReservedRolesStore.isReserved("kibana_user"), is(true));
        assertThat(ReservedRolesStore.isReserved("inference_admin"), is(true));
        assertThat(ReservedRolesStore.isReserved("inference_user"), is(true));
        assertThat(ReservedRolesStore.isReserved("ingest_admin"), is(true));
        assertThat(ReservedRolesStore.isReserved("monitoring_user"), is(true));
        assertThat(ReservedRolesStore.isReserved("reporting_user"), is(true));
        assertThat(ReservedRolesStore.isReserved("machine_learning_user"), is(true));
        assertThat(ReservedRolesStore.isReserved("machine_learning_admin"), is(true));
        assertThat(ReservedRolesStore.isReserved("transform_user"), is(true));
        assertThat(ReservedRolesStore.isReserved("transform_admin"), is(true));
        assertThat(ReservedRolesStore.isReserved("watcher_user"), is(true));
        assertThat(ReservedRolesStore.isReserved("watcher_admin"), is(true));
        assertThat(ReservedRolesStore.isReserved("beats_admin"), is(true));
        assertThat(ReservedRolesStore.isReserved(UsernamesField.LOGSTASH_ROLE), is(true));
        assertThat(ReservedRolesStore.isReserved(UsernamesField.BEATS_ROLE), is(true));
        assertThat(ReservedRolesStore.isReserved(UsernamesField.APM_ROLE), is(true));
        assertThat(ReservedRolesStore.isReserved(RemoteMonitoringUser.COLLECTION_ROLE_NAME), is(true));
        assertThat(ReservedRolesStore.isReserved(RemoteMonitoringUser.INDEXING_ROLE_NAME), is(true));
        assertThat(ReservedRolesStore.isReserved("snapshot_user"), is(true));
        assertThat(ReservedRolesStore.isReserved("code_admin"), is(false));
        assertThat(ReservedRolesStore.isReserved("code_user"), is(false));
        assertThat(ReservedRolesStore.isReserved("viewer"), is(true));
        assertThat(ReservedRolesStore.isReserved("editor"), is(true));
        assertThat(ReservedRolesStore.isReserved("alertzero_alert_triage"), is(true));
        assertThat(ReservedRolesStore.isReserved("alertzero_attack_discovery"), is(true));
        assertThat(ReservedRolesStore.isReserved("alertzero_endpoint_analysis"), is(true));
        assertThat(ReservedRolesStore.isReserved("alertzero_threat_hunt"), is(true));
        assertThat(ReservedRolesStore.isReserved("alertzero_rule_tuning"), is(true));
        assertThat(ReservedRolesStore.isReserved("alertzero_rule_coverage"), is(true));
    }

    public void testSnapshotUserRole() {
        final TransportRequest request = mock(TransportRequest.class);
        final Authentication authentication = AuthenticationTestHelper.builder().build();

        RoleDescriptor roleDescriptor = ReservedRolesStore.roleDescriptor("snapshot_user");
        assertNotNull(roleDescriptor);
        assertThat(roleDescriptor.getMetadata(), hasEntry("_reserved", true));

        FieldPermissionsCache fieldPermissionsCache = new FieldPermissionsCache(Settings.EMPTY);
        Role snapshotUserRole = Role.buildFromRoleDescriptor(roleDescriptor, fieldPermissionsCache, RESTRICTED_INDICES);
        assertThat(snapshotUserRole.cluster().check(GetRepositoriesAction.NAME, request, authentication), is(true));
        assertThat(snapshotUserRole.cluster().check(TransportCreateSnapshotAction.TYPE.name(), request, authentication), is(true));
        assertThat(snapshotUserRole.cluster().check(TransportSnapshotsStatusAction.TYPE.name(), request, authentication), is(true));
        assertThat(snapshotUserRole.cluster().check(TransportGetSnapshotsAction.TYPE.name(), request, authentication), is(true));

        assertThat(snapshotUserRole.cluster().check(TransportPutRepositoryAction.TYPE.name(), request, authentication), is(false));
        assertThat(snapshotUserRole.cluster().check(GetIndexTemplatesAction.NAME, request, authentication), is(false));
        assertThat(snapshotUserRole.cluster().check(TransportDeleteIndexTemplateAction.TYPE.name(), request, authentication), is(false));
        assertThat(snapshotUserRole.cluster().check(PutPipelineTransportAction.TYPE.name(), request, authentication), is(false));
        assertThat(snapshotUserRole.cluster().check(GetPipelineAction.NAME, request, authentication), is(false));
        assertThat(snapshotUserRole.cluster().check(DeletePipelineTransportAction.TYPE.name(), request, authentication), is(false));
        assertThat(snapshotUserRole.cluster().check(TransportClusterRerouteAction.TYPE.name(), request, authentication), is(false));
        assertThat(snapshotUserRole.cluster().check(ClusterUpdateSettingsAction.NAME, request, authentication), is(false));
        assertThat(snapshotUserRole.cluster().check(MonitoringBulkAction.NAME, request, authentication), is(false));
        assertThat(snapshotUserRole.cluster().check(GetWatchAction.NAME, request, authentication), is(false));
        assertThat(snapshotUserRole.cluster().check(PutWatchAction.NAME, request, authentication), is(false));
        assertThat(snapshotUserRole.cluster().check(DeleteWatchAction.NAME, request, authentication), is(false));
        assertThat(snapshotUserRole.cluster().check(ExecuteWatchAction.NAME, request, authentication), is(false));
        assertThat(snapshotUserRole.cluster().check(AckWatchAction.NAME, request, authentication), is(false));
        assertThat(snapshotUserRole.cluster().check(ActivateWatchAction.NAME, request, authentication), is(false));
        assertThat(snapshotUserRole.cluster().check(WatcherServiceAction.NAME, request, authentication), is(false));
        assertThat(snapshotUserRole.cluster().check(DelegatePkiAuthenticationAction.NAME, request, authentication), is(false));

        assertThat(
            snapshotUserRole.indices()
                .allowedIndicesMatcher(TransportIndexAction.NAME)
                .test(mockIndexAbstraction(randomAlphaOfLengthBetween(8, 24))),
            is(false)
        );
        assertThat(
            snapshotUserRole.indices().allowedIndicesMatcher("indices:foo").test(mockIndexAbstraction(randomAlphaOfLengthBetween(8, 24))),
            is(false)
        );
        assertThat(
            snapshotUserRole.indices()
                .allowedIndicesMatcher(TransportGetAction.TYPE.name())
                .test(mockIndexAbstraction(randomAlphaOfLengthBetween(8, 24))),
            is(false)
        );
        assertThat(
            snapshotUserRole.indices()
                .allowedIndicesMatcher(TransportGetAction.TYPE.name())
                .test(mockIndexAbstraction(randomAlphaOfLengthBetween(8, 24))),
            is(false)
        );

        assertThat(
            snapshotUserRole.indices()
                .allowedIndicesMatcher(GetIndexAction.NAME)
                .test(mockIndexAbstraction(randomAlphaOfLengthBetween(8, 24))),
            is(true)
        );

        for (String index : TestRestrictedIndices.SAMPLE_RESTRICTED_NAMES) {
            // This test might cease to be true if we ever have non-security restricted names
            // but that depends on how users are supposed to perform snapshots of those new indices.
            assertThat(snapshotUserRole.indices().allowedIndicesMatcher(GetIndexAction.NAME).test(mockIndexAbstraction(index)), is(true));
        }
        assertThat(
            snapshotUserRole.indices()
                .allowedIndicesMatcher(GetIndexAction.NAME)
                .test(mockIndexAbstraction(XPackPlugin.ASYNC_RESULTS_INDEX + randomAlphaOfLengthBetween(0, 2))),
            is(true)
        );

        assertNoAccessAllowed(snapshotUserRole, TestRestrictedIndices.SAMPLE_RESTRICTED_NAMES);
        assertNoAccessAllowed(snapshotUserRole, XPackPlugin.ASYNC_RESULTS_INDEX + randomAlphaOfLengthBetween(0, 2));
    }

    public void testIngestAdminRole() {
        final TransportRequest request = mock(TransportRequest.class);
        final Authentication authentication = AuthenticationTestHelper.builder().build();

        RoleDescriptor roleDescriptor = ReservedRolesStore.roleDescriptor("ingest_admin");
        assertNotNull(roleDescriptor);
        assertThat(roleDescriptor.getMetadata(), hasEntry("_reserved", true));

        Role ingestAdminRole = Role.buildFromRoleDescriptor(roleDescriptor, new FieldPermissionsCache(Settings.EMPTY), RESTRICTED_INDICES);
        assertThat(ingestAdminRole.cluster().check(TransportPutIndexTemplateAction.TYPE.name(), request, authentication), is(true));
        assertThat(ingestAdminRole.cluster().check(GetIndexTemplatesAction.NAME, request, authentication), is(true));
        assertThat(ingestAdminRole.cluster().check(TransportDeleteIndexTemplateAction.TYPE.name(), request, authentication), is(true));
        assertThat(ingestAdminRole.cluster().check(PutPipelineTransportAction.TYPE.name(), request, authentication), is(true));
        assertThat(ingestAdminRole.cluster().check(GetPipelineAction.NAME, request, authentication), is(true));
        assertThat(ingestAdminRole.cluster().check(DeletePipelineTransportAction.TYPE.name(), request, authentication), is(true));
        assertThat(ingestAdminRole.cluster().check(TransportClusterRerouteAction.TYPE.name(), request, authentication), is(false));
        assertThat(ingestAdminRole.cluster().check(ClusterUpdateSettingsAction.NAME, request, authentication), is(false));
        assertThat(ingestAdminRole.cluster().check(MonitoringBulkAction.NAME, request, authentication), is(false));
        assertThat(ingestAdminRole.cluster().check(DelegatePkiAuthenticationAction.NAME, request, authentication), is(false));
        assertThat(ingestAdminRole.cluster().check(ActivateProfileAction.NAME, request, authentication), is(false));
        assertThat(ingestAdminRole.cluster().check(SuggestProfilesAction.NAME, request, authentication), is(false));
        assertThat(ingestAdminRole.cluster().check(UpdateProfileDataAction.NAME, request, authentication), is(false));
        assertThat(ingestAdminRole.cluster().check(GetProfilesAction.NAME, request, authentication), is(false));
        assertThat(ingestAdminRole.cluster().check(ProfileHasPrivilegesAction.NAME, request, authentication), is(false));

        assertThat(ingestAdminRole.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(mockIndexAbstraction("foo")), is(false));
        assertThat(
            ingestAdminRole.indices().allowedIndicesMatcher("indices:foo").test(mockIndexAbstraction(randomAlphaOfLengthBetween(8, 24))),
            is(false)
        );
        assertThat(
            ingestAdminRole.indices()
                .allowedIndicesMatcher(TransportGetAction.TYPE.name())
                .test(mockIndexAbstraction(randomAlphaOfLengthBetween(8, 24))),
            is(false)
        );

        assertNoAccessAllowed(ingestAdminRole, TestRestrictedIndices.SAMPLE_RESTRICTED_NAMES);
        assertNoAccessAllowed(ingestAdminRole, XPackPlugin.ASYNC_RESULTS_INDEX + randomAlphaOfLengthBetween(0, 2));
    }

    public void testKibanaSystemRole() {
        final TransportRequest request = mock(TransportRequest.class);
        final Authentication authentication = randomValueOtherThanMany(
            Authentication::isApiKey,  // cannot be API key for managing API keys
            () -> AuthenticationTestHelper.builder().build()
        );

        RoleDescriptor roleDescriptor = ReservedRolesStore.roleDescriptor("kibana_system");
        assertNotNull(roleDescriptor);
        assertThat(roleDescriptor.getMetadata(), hasEntry("_reserved", true));

        Role kibanaRole = Role.buildFromRoleDescriptor(roleDescriptor, new FieldPermissionsCache(Settings.EMPTY), RESTRICTED_INDICES);
        assertThat(kibanaRole.cluster().check(TransportClusterHealthAction.NAME, request, authentication), is(true));
        assertThat(kibanaRole.cluster().check(ClusterStateAction.NAME, request, authentication), is(true));
        assertThat(kibanaRole.cluster().check(TransportClusterStatsAction.TYPE.name(), request, authentication), is(true));
        assertThat(kibanaRole.cluster().check(TransportPutIndexTemplateAction.TYPE.name(), request, authentication), is(true));
        assertThat(kibanaRole.cluster().check(GetIndexTemplatesAction.NAME, request, authentication), is(true));
        assertThat(kibanaRole.cluster().check(TransportClusterRerouteAction.TYPE.name(), request, authentication), is(false));
        assertThat(kibanaRole.cluster().check(ClusterUpdateSettingsAction.NAME, request, authentication), is(false));
        assertThat(kibanaRole.cluster().check(MonitoringBulkAction.NAME, request, authentication), is(true));

        // Script
        assertTrue(kibanaRole.cluster().check("cluster:admin/script/put", request, authentication));
        assertTrue(kibanaRole.cluster().check("cluster:admin/script/get", request, authentication));

        // Inference
        assertTrue(kibanaRole.cluster().check("cluster:admin/xpack/inference/ccm/delete", request, authentication));
        assertTrue(kibanaRole.cluster().check("cluster:admin/xpack/inference/ccm/put", request, authentication));
        assertTrue(kibanaRole.cluster().check("cluster:admin/xpack/inference/get", request, authentication));
        assertTrue(kibanaRole.cluster().check("cluster:admin/xpack/inference/put", request, authentication));
        assertTrue(kibanaRole.cluster().check("cluster:admin/xpack/inference/delete", request, authentication));

        // Context Engine
        assertTrue(kibanaRole.cluster().check("cluster:admin/xpack/context_engine/memory/put", request, authentication));
        assertTrue(kibanaRole.cluster().check("cluster:admin/xpack/context_engine/memory/get", request, authentication));

        // Enrich
        assertThat(kibanaRole.cluster().check("cluster:admin/xpack/enrich/put", request, authentication), is(true));
        assertThat(kibanaRole.cluster().check("cluster:admin/xpack/enrich/execute", request, authentication), is(true));
        assertThat(kibanaRole.cluster().check("cluster:admin/xpack/enrich/get", request, authentication), is(true));
        assertThat(kibanaRole.cluster().check("cluster:admin/xpack/enrich/delete", request, authentication), is(true));
        assertThat(kibanaRole.cluster().check("cluster:admin/xpack/enrich/stats", request, authentication), is(true));

        // On-prem usage store: the totals are a cluster action, the write an index action on the store's index, and only that action
        assertTrue(kibanaRole.cluster().check("cluster:admin/xpack/metering/usage/totals", request, authentication));
        assertFalse(kibanaRole.cluster().check("indices:data/write/metering/usage", request, authentication));
        IndexAbstraction usageIndex = mockIndexAbstraction(".metering-usage");
        assertTrue(kibanaRole.indices().allowedIndicesMatcher("indices:data/write/metering/usage").test(usageIndex));
        assertFalse(kibanaRole.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(usageIndex));
        assertFalse(kibanaRole.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(usageIndex));
        assertFalse(kibanaRole.indices().allowedIndicesMatcher(TransportDeleteIndexAction.TYPE.name()).test(usageIndex));
        assertFalse(kibanaRole.indices().allowedIndicesMatcher("indices:data/write/metering/usage").test(mockIndexAbstraction("other")));

        // Project Routing
        assertTrue(kibanaRole.cluster().check("cluster:admin/project_routing/delete", request, authentication));
        assertTrue(kibanaRole.cluster().check("cluster:monitor/project_routing/get", request, authentication));

        // SAML and token
        assertThat(kibanaRole.cluster().check(SamlPrepareAuthenticationAction.NAME, request, authentication), is(true));
        assertThat(kibanaRole.cluster().check(SamlAuthenticateAction.NAME, request, authentication), is(true));
        assertThat(kibanaRole.cluster().check(InvalidateTokenAction.NAME, request, authentication), is(true));
        assertThat(kibanaRole.cluster().check(CreateTokenAction.NAME, request, authentication), is(true));

        // API keys
        assertThat(kibanaRole.cluster().check(InvalidateApiKeyAction.NAME, request, authentication), is(true));
        assertThat(kibanaRole.cluster().check(GrantApiKeyAction.NAME, request, authentication), is(true));
        assertThat(kibanaRole.cluster().check(CloneApiKeyAction.NAME, request, authentication), is(true));
        final CreateApiKeyRequest createApiKeyRequest = new CreateApiKeyRequest(randomAlphaOfLength(8), null, null);
        assertThat(kibanaRole.cluster().check(CreateApiKeyAction.NAME, createApiKeyRequest, authentication), is(true));
        // Can only get and query its own API keys
        assertThat(kibanaRole.cluster().check(GetApiKeyAction.NAME, GetApiKeyRequest.builder().build(), authentication), is(false));
        assertThat(
            kibanaRole.cluster().check(GetApiKeyAction.NAME, GetApiKeyRequest.builder().ownedByAuthenticatedUser().build(), authentication),
            is(true)
        );
        final QueryApiKeyRequest queryApiKeyRequest = new QueryApiKeyRequest();
        assertThat(kibanaRole.cluster().check(QueryApiKeyAction.NAME, queryApiKeyRequest, authentication), is(false));
        queryApiKeyRequest.setFilterForCurrentUser();
        assertThat(kibanaRole.cluster().check(QueryApiKeyAction.NAME, queryApiKeyRequest, authentication), is(true));

        // Service accounts: read only
        assertThat(kibanaRole.cluster().check(QueryServiceAccountAction.NAME, request, authentication), is(true));
        assertThat(kibanaRole.cluster().check(GetServiceAccountAction.NAME, request, authentication), is(true));
        // Token names are not needed to name an account
        assertThat(kibanaRole.cluster().check(GetServiceAccountCredentialsAction.NAME, request, authentication), is(false));
        assertThat(kibanaRole.cluster().check(GetServiceAccountNodesCredentialsAction.NAME, request, authentication), is(false));
        assertThat(kibanaRole.cluster().check(PutUserManagedServiceAccountAction.NAME, request, authentication), is(false));
        assertThat(kibanaRole.cluster().check(DeleteUserManagedServiceAccountAction.NAME, request, authentication), is(false));
        assertThat(kibanaRole.cluster().check(CreateServiceAccountTokenAction.NAME, request, authentication), is(false));
        assertThat(kibanaRole.cluster().check(DeleteServiceAccountTokenAction.NAME, request, authentication), is(false));
        assertThat(kibanaRole.cluster().check(CreateUserManagedServiceAccountTokenAction.NAME, request, authentication), is(false));
        assertThat(kibanaRole.cluster().check(DeleteUserManagedServiceAccountTokenAction.NAME, request, authentication), is(false));
        assertThat(kibanaRole.cluster().check(ClearSecurityCacheAction.NAME, request, authentication), is(false));
        assertThat(
            kibanaRole.cluster()
                .check("cluster:admin/xpack/security/service_account/" + randomAlphaOfLengthBetween(3, 8), request, authentication),
            is(false)
        );
        // The read grant is not a stand-in for read_security
        assertThat(kibanaRole.cluster().check(GetUsersAction.NAME, request, authentication), is(false));
        assertThat(kibanaRole.cluster().check(GetRolesAction.NAME, request, authentication), is(false));

        // ML
        assertRoleHasManageMl(kibanaRole);

        // Text Structure
        assertThat(kibanaRole.cluster().check(FindStructureAction.NAME, request, authentication), is(true));

        // Application Privileges
        DeletePrivilegesRequest deleteKibanaPrivileges = new DeletePrivilegesRequest("kibana-.kibana", new String[] { "all", "read" });
        DeletePrivilegesRequest deleteLogstashPrivileges = new DeletePrivilegesRequest("logstash", new String[] { "all", "read" });
        assertThat(kibanaRole.cluster().check(DeletePrivilegesAction.NAME, deleteKibanaPrivileges, authentication), is(true));
        assertThat(kibanaRole.cluster().check(DeletePrivilegesAction.NAME, deleteLogstashPrivileges, authentication), is(false));

        GetPrivilegesRequest getKibanaPrivileges = new GetPrivilegesRequest();
        getKibanaPrivileges.application("kibana-.kibana-sales");
        GetPrivilegesRequest getApmPrivileges = new GetPrivilegesRequest();
        getApmPrivileges.application("apm");
        assertThat(kibanaRole.cluster().check(GetPrivilegesAction.NAME, getKibanaPrivileges, authentication), is(true));
        assertThat(kibanaRole.cluster().check(GetPrivilegesAction.NAME, getApmPrivileges, authentication), is(false));

        PutPrivilegesRequest putKibanaPrivileges = new PutPrivilegesRequest();
        putKibanaPrivileges.setPrivileges(
            Collections.singletonList(
                new ApplicationPrivilegeDescriptor(
                    "kibana-.kibana-" + randomAlphaOfLengthBetween(2, 6),
                    "all",
                    Collections.emptySet(),
                    Collections.emptyMap()
                )
            )
        );
        PutPrivilegesRequest putSwiftypePrivileges = new PutPrivilegesRequest();
        putSwiftypePrivileges.setPrivileges(
            Collections.singletonList(
                new ApplicationPrivilegeDescriptor("swiftype-kibana", "all", Collections.emptySet(), Collections.emptyMap())
            )
        );
        assertThat(kibanaRole.cluster().check(PutPrivilegesAction.NAME, putKibanaPrivileges, authentication), is(true));
        assertThat(kibanaRole.cluster().check(PutPrivilegesAction.NAME, putSwiftypePrivileges, authentication), is(false));

        assertThat(kibanaRole.cluster().check(GetBuiltinPrivilegesAction.NAME, request, authentication), is(true));

        // User profile
        assertThat(kibanaRole.cluster().check(GetProfilesAction.NAME, request, authentication), is(true));
        assertThat(kibanaRole.cluster().check(ActivateProfileAction.NAME, request, authentication), is(true));
        assertThat(kibanaRole.cluster().check(SuggestProfilesAction.NAME, request, authentication), is(true));
        assertThat(kibanaRole.cluster().check(ProfileHasPrivilegesAction.NAME, request, authentication), is(true));
        UpdateProfileDataRequest updateProfileDataRequest = randomBoolean()
            ? new UpdateProfileDataRequest(
                randomAlphaOfLength(10),
                Map.of("kibana" + randomAlphaOfLengthBetween(0, 4), mock(Object.class)),
                Map.of(),
                randomFrom(-1L, randomLong()),
                randomFrom(-1L, randomLong()),
                randomFrom(WriteRequest.RefreshPolicy.values())
            )
            : new UpdateProfileDataRequest(
                randomAlphaOfLength(10),
                Map.of(),
                Map.of("kibana" + randomAlphaOfLengthBetween(0, 4), mock(Object.class)),
                randomFrom(-1L, randomLong()),
                randomFrom(-1L, randomLong()),
                randomFrom(WriteRequest.RefreshPolicy.values())
            );
        assertThat(kibanaRole.cluster().check(UpdateProfileDataAction.NAME, updateProfileDataRequest, authentication), is(true));
        updateProfileDataRequest = new UpdateProfileDataRequest(
            randomAlphaOfLength(10),
            Map.of("kibana" + randomAlphaOfLengthBetween(0, 4), mock(Object.class)),
            Map.of("kibana" + randomAlphaOfLengthBetween(0, 4), mock(Object.class)),
            randomFrom(-1L, randomLong()),
            randomFrom(-1L, randomLong()),
            randomFrom(WriteRequest.RefreshPolicy.values())
        );
        assertThat(kibanaRole.cluster().check(UpdateProfileDataAction.NAME, updateProfileDataRequest, authentication), is(true));
        updateProfileDataRequest = randomBoolean()
            ? new UpdateProfileDataRequest(
                randomAlphaOfLength(10),
                Map.of(randomValueOtherThan("kibana", () -> randomAlphaOfLengthBetween(0, 6)), mock(Object.class)),
                Map.of(),
                randomFrom(-1L, randomLong()),
                randomFrom(-1L, randomLong()),
                randomFrom(WriteRequest.RefreshPolicy.values())
            )
            : new UpdateProfileDataRequest(
                randomAlphaOfLength(10),
                Map.of(),
                Map.of(randomAlphaOfLengthBetween(0, 6), mock(Object.class)),
                randomFrom(-1L, randomLong()),
                randomFrom(-1L, randomLong()),
                randomFrom(WriteRequest.RefreshPolicy.values())
            );
        assertThat(kibanaRole.cluster().check(UpdateProfileDataAction.NAME, updateProfileDataRequest, authentication), is(false));
        updateProfileDataRequest = randomBoolean()
            ? new UpdateProfileDataRequest(
                randomAlphaOfLength(10),
                Map.of(
                    "kibana" + randomAlphaOfLengthBetween(0, 4),
                    mock(Object.class),
                    randomValueOtherThan("kibana", () -> randomAlphaOfLengthBetween(0, 6)),
                    mock(Object.class)
                ),
                Map.of("kibana" + randomAlphaOfLengthBetween(0, 4), mock(Object.class)),
                randomFrom(-1L, randomLong()),
                randomFrom(-1L, randomLong()),
                randomFrom(WriteRequest.RefreshPolicy.values())
            )
            : new UpdateProfileDataRequest(
                randomAlphaOfLength(10),
                Map.of("kibana" + randomAlphaOfLengthBetween(0, 4), mock(Object.class)),
                Map.of(
                    "kibana" + randomAlphaOfLengthBetween(0, 4),
                    mock(Object.class),
                    randomValueOtherThan("kibana", () -> randomAlphaOfLengthBetween(0, 6)),
                    mock(Object.class)
                ),
                randomFrom(-1L, randomLong()),
                randomFrom(-1L, randomLong()),
                randomFrom(WriteRequest.RefreshPolicy.values())
            );
        assertThat(kibanaRole.cluster().check(UpdateProfileDataAction.NAME, updateProfileDataRequest, authentication), is(false));

        // Everything else
        assertThat(kibanaRole.runAs().check(randomAlphaOfLengthBetween(1, 12)), is(false));
        assertThat(kibanaRole.cluster().check(DelegatePkiAuthenticationAction.NAME, request, authentication), is(true));

        assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(mockIndexAbstraction("foo")), is(false));
        assertThat(
            kibanaRole.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(mockIndexAbstraction(".reporting")),
            is(false)
        );
        assertThat(
            kibanaRole.indices().allowedIndicesMatcher("indices:foo").test(mockIndexAbstraction(randomAlphaOfLengthBetween(8, 24))),
            is(false)
        );

        Arrays.asList(
            ".kibana",
            ".kibana-devnull",
            ".reporting-" + randomAlphaOfLength(randomIntBetween(0, 13)),
            ".apm-agent-configuration",
            ".apm-custom-link",
            ".apm-source-map",
            ".evaluation-" + randomAlphaOfLength(randomIntBetween(0, 13)),
            ReservedRolesStore.CASES_ANALYTICS_INDEXES + randomAlphaOfLength(randomIntBetween(0, 13)),
            ReservedRolesStore.CASES_ANALYTICS_ALIASES + randomAlphaOfLength(randomIntBetween(0, 13)),
            ReservedRolesStore.ALERTS_LEGACY_INDEX + randomAlphaOfLength(randomIntBetween(0, 13)),
            ReservedRolesStore.ALERTS_LEGACY_INDEX_REINDEXED_V8 + randomAlphaOfLength(randomIntBetween(0, 13)),
            ReservedRolesStore.ALERTS_BACKING_INDEX + randomAlphaOfLength(randomIntBetween(0, 13)),
            ReservedRolesStore.ALERTS_BACKING_INDEX_REINDEXED + randomAlphaOfLength(randomIntBetween(0, 13)),
            ReservedRolesStore.ALERTS_INDEX_ALIAS + randomAlphaOfLength(randomIntBetween(0, 13)),
            ReservedRolesStore.ALERTING_V2_ALERT_INDEX_ALIAS + randomAlphaOfLength(randomIntBetween(0, 13)),
            ReservedRolesStore.ALERTING_V2_RULE_INDEX_ALIAS + randomAlphaOfLength(randomIntBetween(0, 13)),
            ReservedRolesStore.PREVIEW_ALERTS_INDEX_ALIAS + randomAlphaOfLength(randomIntBetween(0, 13)),
            ReservedRolesStore.PREVIEW_ALERTS_BACKING_INDEX + randomAlphaOfLength(randomIntBetween(0, 13)),
            ReservedRolesStore.PREVIEW_ALERTS_BACKING_INDEX_REINDEXED + randomAlphaOfLength(randomIntBetween(0, 13)),
            ReservedRolesStore.LISTS_INDEX + randomAlphaOfLength(randomIntBetween(0, 13)),
            ReservedRolesStore.LISTS_INDEX_REINDEXED_V8 + randomAlphaOfLength(randomIntBetween(0, 13)),
            ReservedRolesStore.LISTS_ITEMS_INDEX + randomAlphaOfLength(randomIntBetween(0, 13)),
            ReservedRolesStore.LISTS_ITEMS_INDEX_REINDEXED_V8 + randomAlphaOfLength(randomIntBetween(0, 13)),
            ".slo-observability." + randomAlphaOfLength(randomIntBetween(0, 13))
        ).forEach(index -> assertAllIndicesAccessAllowed(kibanaRole, index));

        assertReadWriteAndManage(kibanaRole, ".context-engine-" + randomAlphaOfLength(randomIntBetween(0, 13)));
        assertReadWriteAndManage(kibanaRole, ".contextengine-" + randomAlphaOfLength(randomIntBetween(0, 13)));

        // Alerting V2 views prefix: Kibana system user has create_view only
        Arrays.asList(ReservedRolesStore.ALERTING_V2_ALERT_VIEWS, ReservedRolesStore.ALERTING_V2_RULE_VIEWS).forEach(index -> {
            final IndexAbstraction indexAbstraction = mockIndexAbstraction(index);
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(EsqlViewActionNames.ESQL_PUT_VIEW_ACTION_NAME).test(indexAbstraction),
                is(true)
            );
        });

        // Nightshift source views: Kibana system user can create, update and delete them, nothing more, and only under the prefix
        final IndexAbstraction nightshiftView = mockIndexAbstraction(
            "$.nightshift.sources." + randomAlphaOfLength(randomIntBetween(1, 8)) + "." + randomAlphaOfLength(randomIntBetween(1, 8))
        );
        assertThat(
            kibanaRole.indices().allowedIndicesMatcher(EsqlViewActionNames.ESQL_PUT_VIEW_ACTION_NAME).test(nightshiftView),
            is(true)
        );
        assertThat(
            kibanaRole.indices().allowedIndicesMatcher(EsqlViewActionNames.ESQL_DELETE_VIEW_ACTION_NAME).test(nightshiftView),
            is(true)
        );
        final IndexAbstraction otherView = mockIndexAbstraction("$.nightshift." + randomAlphaOfLength(randomIntBetween(1, 8)));
        assertThat(kibanaRole.indices().allowedIndicesMatcher(EsqlViewActionNames.ESQL_PUT_VIEW_ACTION_NAME).test(otherView), is(false));
        assertThat(kibanaRole.indices().allowedIndicesMatcher(EsqlViewActionNames.ESQL_DELETE_VIEW_ACTION_NAME).test(otherView), is(false));

        Arrays.asList(
            ReservedRolesStore.ADHOC_ALERTS_INDEX_ALIAS + randomAlphaOfLength(randomIntBetween(0, 13)),
            ReservedRolesStore.ADHOC_ALERTS_BACKING_INDEX + randomAlphaOfLength(randomIntBetween(0, 13))
        ).forEach(index -> {
            final IndexAbstraction indexAbstraction = mockIndexAbstraction(index);
            assertThat(kibanaRole.indices().allowedIndicesMatcher(RolloverAction.NAME).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportCreateIndexAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportIndicesAliasesAction.NAME).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportPutMappingAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportAutoPutMappingAction.TYPE.name()).test(indexAbstraction),
                is(true)
            );
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportUpdateSettingsAction.TYPE.name()).test(indexAbstraction),
                is(true)
            );

            // Check view_index_metadata privilege
            assertViewIndexMetadata(kibanaRole, index);

            // Check read, write and maintenance privileges
            assertReadWriteDocsAndMaintenanceButNotDeleteIndexAllowed(kibanaRole, index + randomIntBetween(0, 5));
        });

        // read-only index access, including cross cluster
        Arrays.asList(".monitoring-" + randomAlphaOfLength(randomIntBetween(0, 13))).forEach((index) -> {
            logger.info("index name [{}]", index);
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:foo").test(mockIndexAbstraction(index)), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:bar").test(mockIndexAbstraction(index)), is(false));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportDeleteIndexAction.TYPE.name()).test(mockIndexAbstraction(index)),
                is(false)
            );
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportCreateIndexAction.TYPE.name()).test(mockIndexAbstraction(index)),
                is(false)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(mockIndexAbstraction(index)), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportDeleteAction.NAME).test(mockIndexAbstraction(index)), is(false));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportUpdateSettingsAction.TYPE.name()).test(mockIndexAbstraction(index)),
                is(false)
            );
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(mockIndexAbstraction(index)),
                is(true)
            );
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportMultiSearchAction.TYPE.name()).test(mockIndexAbstraction(index)),
                is(true)
            );
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportGetAction.TYPE.name()).test(mockIndexAbstraction(index)),
                is(true)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(READ_CROSS_CLUSTER_NAME).test(mockIndexAbstraction(index)), is(true));
        });

        // read-only index access, excluding cross cluster
        Arrays.asList(
            ".ml-anomalies-" + randomAlphaOfLength(randomIntBetween(0, 13)),
            ".ml-stats-" + randomAlphaOfLength(randomIntBetween(0, 13))
        ).forEach((index) -> {
            logger.trace("index name [{}]", index);
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:foo").test(mockIndexAbstraction(index)), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:bar").test(mockIndexAbstraction(index)), is(false));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportDeleteIndexAction.TYPE.name()).test(mockIndexAbstraction(index)),
                is(false)
            );
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportCreateIndexAction.TYPE.name()).test(mockIndexAbstraction(index)),
                is(false)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(mockIndexAbstraction(index)), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportDeleteAction.NAME).test(mockIndexAbstraction(index)), is(false));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportUpdateSettingsAction.TYPE.name()).test(mockIndexAbstraction(index)),
                is(false)
            );
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(mockIndexAbstraction(index)),
                is(true)
            );
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportMultiSearchAction.TYPE.name()).test(mockIndexAbstraction(index)),
                is(true)
            );
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportGetAction.TYPE.name()).test(mockIndexAbstraction(index)),
                is(true)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(READ_CROSS_CLUSTER_NAME).test(mockIndexAbstraction(index)), is(true));
        });

        // read/write index access, excluding cross cluster
        Arrays.asList(
            ".ml-annotations-" + randomAlphaOfLength(randomIntBetween(0, 13)),
            ".ml-notifications-" + randomAlphaOfLength(randomIntBetween(0, 13))
        ).forEach((index) -> {
            logger.trace("index name [{}]", index);
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:foo").test(mockIndexAbstraction(index)), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:bar").test(mockIndexAbstraction(index)), is(false));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportDeleteIndexAction.TYPE.name()).test(mockIndexAbstraction(index)),
                is(false)
            );
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportCreateIndexAction.TYPE.name()).test(mockIndexAbstraction(index)),
                is(false)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(mockIndexAbstraction(index)), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportDeleteAction.NAME).test(mockIndexAbstraction(index)), is(true));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportUpdateSettingsAction.TYPE.name()).test(mockIndexAbstraction(index)),
                is(false)
            );
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(mockIndexAbstraction(index)),
                is(true)
            );
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportMultiSearchAction.TYPE.name()).test(mockIndexAbstraction(index)),
                is(true)
            );
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportGetAction.TYPE.name()).test(mockIndexAbstraction(index)),
                is(true)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(READ_CROSS_CLUSTER_NAME).test(mockIndexAbstraction(index)), is(true));
        });

        // read-only indices for APM telemetry
        Arrays.asList("apm-" + randomAlphaOfLength(randomIntBetween(0, 13))).forEach((index) -> {
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:foo").test(mockIndexAbstraction(index)), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:bar").test(mockIndexAbstraction(index)), is(false));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportDeleteIndexAction.TYPE.name()).test(mockIndexAbstraction(index)),
                is(false)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(GetIndexAction.NAME).test(mockIndexAbstraction(index)), is(true));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportCreateIndexAction.TYPE.name()).test(mockIndexAbstraction(index)),
                is(false)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(mockIndexAbstraction(index)), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportDeleteAction.NAME).test(mockIndexAbstraction(index)), is(false));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportUpdateSettingsAction.TYPE.name()).test(mockIndexAbstraction(index)),
                is(false)
            );
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(mockIndexAbstraction(index)),
                is(true)
            );
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportMultiSearchAction.TYPE.name()).test(mockIndexAbstraction(index)),
                is(true)
            );
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportGetAction.TYPE.name()).test(mockIndexAbstraction(index)),
                is(true)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(READ_CROSS_CLUSTER_NAME).test(mockIndexAbstraction(index)), is(true));
        });

        // read-only indices for APM telemetry under Fleet
        Arrays.asList(
            "traces-apm-" + randomAlphaOfLength(randomIntBetween(0, 13)),
            "traces-apm." + randomAlphaOfLength(randomIntBetween(0, 13)),
            "logs-apm." + randomAlphaOfLength(randomIntBetween(0, 13)),
            "metrics-apm." + randomAlphaOfLength(randomIntBetween(0, 13))
        ).forEach((index) -> {
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:foo").test(mockIndexAbstraction(index)), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:bar").test(mockIndexAbstraction(index)), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(GetIndexAction.NAME).test(mockIndexAbstraction(index)), is(true));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportCreateIndexAction.TYPE.name()).test(mockIndexAbstraction(index)),
                is(false)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(mockIndexAbstraction(index)), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportDeleteAction.NAME).test(mockIndexAbstraction(index)), is(false));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(mockIndexAbstraction(index)),
                is(true)
            );
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportMultiSearchAction.TYPE.name()).test(mockIndexAbstraction(index)),
                is(true)
            );
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportGetAction.TYPE.name()).test(mockIndexAbstraction(index)),
                is(true)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(READ_CROSS_CLUSTER_NAME).test(mockIndexAbstraction(index)), is(true));
        });

        // read-only indices for Endpoint diagnostic information
        Arrays.asList(".logs-endpoint.diagnostic.collection-" + randomAlphaOfLength(randomIntBetween(0, 13))).forEach((index) -> {
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:foo").test(mockIndexAbstraction(index)), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:bar").test(mockIndexAbstraction(index)), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(GetIndexAction.NAME).test(mockIndexAbstraction(index)), is(true));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportCreateIndexAction.TYPE.name()).test(mockIndexAbstraction(index)),
                is(true)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(mockIndexAbstraction(index)), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportDeleteAction.NAME).test(mockIndexAbstraction(index)), is(false));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(mockIndexAbstraction(index)),
                is(true)
            );
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportMultiSearchAction.TYPE.name()).test(mockIndexAbstraction(index)),
                is(true)
            );
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportGetAction.TYPE.name()).test(mockIndexAbstraction(index)),
                is(true)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(READ_CROSS_CLUSTER_NAME).test(mockIndexAbstraction(index)), is(true));

            // Privileges needed for Fleet package upgrades
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportUpdateSettingsAction.TYPE.name()).test(mockIndexAbstraction(index)),
                is(true)
            );
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportPutMappingAction.TYPE.name()).test(mockIndexAbstraction(index)),
                is(true)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(RolloverAction.NAME).test(mockIndexAbstraction(index)), is(true));
            // Privileges needed for installing current ILM policy with delete action
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportDeleteIndexAction.TYPE.name()).test(mockIndexAbstraction(index)),
                is(true)
            );
        });

        // read-only indices for Endpoint events (to build timelines)
        Arrays.asList("logs-endpoint.events.process-default-" + randomAlphaOfLength(randomIntBetween(0, 13))).forEach((index) -> {
            final IndexAbstraction indexAbstraction = mockIndexAbstraction(index);
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:foo").test(indexAbstraction), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:bar").test(indexAbstraction), is(false));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportDeleteIndexAction.TYPE.name()).test(indexAbstraction),
                is(false)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(GetIndexAction.NAME).test(indexAbstraction), is(true));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportCreateIndexAction.TYPE.name()).test(indexAbstraction),
                is(false)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(indexAbstraction), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportDeleteAction.NAME).test(indexAbstraction), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportMultiSearchAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportGetAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(READ_CROSS_CLUSTER_NAME).test(indexAbstraction), is(true));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportUpdateSettingsAction.TYPE.name()).test(indexAbstraction),
                is(true)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportPutMappingAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(RolloverAction.NAME).test(indexAbstraction), is(true));
        });

        // read-only indices for Endpoint events (to build timelines)
        Arrays.asList("logs-endpoint.events.network-default-" + randomAlphaOfLength(randomIntBetween(0, 13))).forEach((index) -> {
            final IndexAbstraction indexAbstraction = mockIndexAbstraction(index);
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:foo").test(indexAbstraction), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:bar").test(indexAbstraction), is(false));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportDeleteIndexAction.TYPE.name()).test(indexAbstraction),
                is(false)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(GetIndexAction.NAME).test(indexAbstraction), is(true));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportCreateIndexAction.TYPE.name()).test(indexAbstraction),
                is(false)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(indexAbstraction), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportDeleteAction.NAME).test(indexAbstraction), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportMultiSearchAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportGetAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(READ_CROSS_CLUSTER_NAME).test(indexAbstraction), is(true));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportUpdateSettingsAction.TYPE.name()).test(indexAbstraction),
                is(true)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportPutMappingAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(RolloverAction.NAME).test(indexAbstraction), is(true));
        });

        Arrays.asList(
            ".fleet-agents",
            ".fleet-actions",
            ".fleet-enrollment-api-keys",
            ".fleet-policies",
            ".fleet-actions-results",
            ".fleet-servers",
            ".fleet-fileds"
        ).forEach(index -> assertAllIndicesAccessAllowed(kibanaRole, index));

        final IndexAbstraction dotFleetSecretsIndex = mockIndexAbstraction(".fleet-secrets");
        assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:foo").test(dotFleetSecretsIndex), is(false));
        assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:bar").test(dotFleetSecretsIndex), is(false));
        assertThat(kibanaRole.indices().allowedIndicesMatcher(GetIndexAction.NAME).test(dotFleetSecretsIndex), is(true));
        assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportCreateIndexAction.TYPE.name()).test(dotFleetSecretsIndex), is(true));
        assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(dotFleetSecretsIndex), is(true));
        assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportDeleteAction.NAME).test(dotFleetSecretsIndex), is(true));
        assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(dotFleetSecretsIndex), is(false));
        assertThat(
            kibanaRole.indices().allowedIndicesMatcher(TransportMultiSearchAction.TYPE.name()).test(dotFleetSecretsIndex),
            is(false)
        );
        assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportGetAction.TYPE.name()).test(dotFleetSecretsIndex), is(false));
        assertThat(
            kibanaRole.indices().allowedIndicesMatcher(TransportUpdateSettingsAction.TYPE.name()).test(dotFleetSecretsIndex),
            is(false)
        );

        assertThat(kibanaRole.cluster().check("cluster:admin/fleet/secrets/get", request, authentication), is(false));
        assertThat(kibanaRole.cluster().check("cluster:admin/fleet/secrets/post", request, authentication), is(true));
        assertThat(kibanaRole.cluster().check("cluster:admin/fleet/secrets/delete", request, authentication), is(true));

        // read-only indices for Fleet telemetry
        Arrays.asList("logs-elastic_agent-default", "logs-elastic_agent.fleet_server-default").forEach((index) -> {
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:foo").test(mockIndexAbstraction(index)), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:bar").test(mockIndexAbstraction(index)), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(GetIndexAction.NAME).test(mockIndexAbstraction(index)), is(true));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportCreateIndexAction.TYPE.name()).test(mockIndexAbstraction(index)),
                is(false)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(mockIndexAbstraction(index)), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportDeleteAction.NAME).test(mockIndexAbstraction(index)), is(false));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(mockIndexAbstraction(index)),
                is(true)
            );
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportMultiSearchAction.TYPE.name()).test(mockIndexAbstraction(index)),
                is(true)
            );
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportGetAction.TYPE.name()).test(mockIndexAbstraction(index)),
                is(true)
            );
        });

        // Kibana Security Solution EDR workflows team
        // - indexes in support of Elastic Defend Scripts library
        Arrays.asList(".endpoint-fleetfiles-script-meta", ".endpoint-fleetfiles-script-data").forEach((index) -> {
            final IndexAbstraction indexAbstraction = mockIndexAbstraction(index);
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:foo").test(indexAbstraction), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:bar").test(indexAbstraction), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportDeleteIndexAction.TYPE.name()).test(indexAbstraction), is(true));

            assertThat(kibanaRole.indices().allowedIndicesMatcher(GetIndexAction.NAME).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportCreateIndexAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportDeleteAction.NAME).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportMultiSearchAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportGetAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(READ_CROSS_CLUSTER_NAME).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:admin/refresh*").test(indexAbstraction), is(true));
        });

        // Kibana Security Solution EDR workflows team
        // - Index for response actions results
        Arrays.asList(".logs-endpoint.action.responses-" + randomAlphaOfLength(randomIntBetween(0, 13))).forEach((index) -> {
            final IndexAbstraction indexAbstraction = mockIndexAbstraction(index);
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:foo").test(indexAbstraction), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:bar").test(indexAbstraction), is(false));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportDeleteIndexAction.TYPE.name()).test(indexAbstraction),
                is(false)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(GetIndexAction.NAME).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportCreateIndexAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportDeleteAction.NAME).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportMultiSearchAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportGetAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(READ_CROSS_CLUSTER_NAME).test(indexAbstraction), is(true));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportUpdateSettingsAction.TYPE.name()).test(indexAbstraction),
                is(true)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportPutMappingAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(RolloverAction.NAME).test(indexAbstraction), is(true));
        });

        Arrays.asList(".logs-osquery_manager.action.responses-" + randomAlphaOfLength(randomIntBetween(0, 13))).forEach((index) -> {
            final IndexAbstraction indexAbstraction = mockIndexAbstraction(index);
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:foo").test(indexAbstraction), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:bar").test(indexAbstraction), is(false));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportDeleteIndexAction.TYPE.name()).test(indexAbstraction),
                is(false)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(GetIndexAction.NAME).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportCreateIndexAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportDeleteAction.NAME).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportMultiSearchAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportGetAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(READ_CROSS_CLUSTER_NAME).test(indexAbstraction), is(true));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportUpdateSettingsAction.TYPE.name()).test(indexAbstraction),
                is(true)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportPutMappingAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(RolloverAction.NAME).test(indexAbstraction), is(true));
        });

        Arrays.asList("logs-osquery_manager.action.responses-" + randomAlphaOfLength(randomIntBetween(0, 13))).forEach((index) -> {
            final IndexAbstraction indexAbstraction = mockIndexAbstraction(index);
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:foo").test(indexAbstraction), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:bar").test(indexAbstraction), is(false));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportDeleteIndexAction.TYPE.name()).test(indexAbstraction),
                is(false)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(GetIndexAction.NAME).test(indexAbstraction), is(true));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportCreateIndexAction.TYPE.name()).test(indexAbstraction),
                is(false)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(indexAbstraction), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportDeleteAction.NAME).test(indexAbstraction), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportMultiSearchAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportGetAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(READ_CROSS_CLUSTER_NAME).test(indexAbstraction), is(true));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportUpdateSettingsAction.TYPE.name()).test(indexAbstraction),
                is(true)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportPutMappingAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(RolloverAction.NAME).test(indexAbstraction), is(true));
        });

        Arrays.asList("logs-osquery_manager.result-" + randomAlphaOfLength(randomIntBetween(0, 13))).forEach((osqIndex) -> {
            final IndexAbstraction indexAbstraction = mockIndexAbstraction(osqIndex);
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:foo").test(indexAbstraction), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:bar").test(indexAbstraction), is(false));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportDeleteIndexAction.TYPE.name()).test(indexAbstraction),
                is(false)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(GetIndexAction.NAME).test(indexAbstraction), is(true));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportCreateIndexAction.TYPE.name()).test(indexAbstraction),
                is(false)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(indexAbstraction), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportDeleteAction.NAME).test(indexAbstraction), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportMultiSearchAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportGetAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(READ_CROSS_CLUSTER_NAME).test(indexAbstraction), is(true));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportUpdateSettingsAction.TYPE.name()).test(indexAbstraction),
                is(true)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportPutMappingAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(RolloverAction.NAME).test(indexAbstraction), is(true));
        });

        // Tests for third-party agent indices that `kibana_system` has only `read` access
        Arrays.asList(
            "logs-sentinel_one." + randomAlphaOfLength(randomIntBetween(0, 13)),
            "logs-crowdstrike." + randomAlphaOfLength(randomIntBetween(0, 13)),
            "logs-microsoft_defender_endpoint." + randomAlphaOfLength(randomIntBetween(0, 13)),
            "logs-m365_defender." + randomAlphaOfLength(randomIntBetween(0, 13))
        ).forEach((index) -> {
            final IndexAbstraction indexAbstraction = mockIndexAbstraction(index);
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:foo").test(indexAbstraction), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:bar").test(indexAbstraction), is(false));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportDeleteIndexAction.TYPE.name()).test(indexAbstraction),
                is(false)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(GetIndexAction.NAME).test(indexAbstraction), is(true));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportCreateIndexAction.TYPE.name()).test(indexAbstraction),
                is(false)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(indexAbstraction), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportDeleteAction.NAME).test(indexAbstraction), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportMultiSearchAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportGetAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(READ_CROSS_CLUSTER_NAME).test(indexAbstraction), is(true));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportUpdateSettingsAction.TYPE.name()).test(indexAbstraction),
                is(true)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportPutMappingAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(RolloverAction.NAME).test(indexAbstraction), is(true));
        });

        // Index for Endpoint specific actions
        Arrays.asList(".logs-endpoint.actions-" + randomAlphaOfLength(randomIntBetween(0, 13))).forEach((index) -> {
            final IndexAbstraction indexAbstraction = mockIndexAbstraction(index);
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:foo").test(indexAbstraction), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:bar").test(indexAbstraction), is(false));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportDeleteIndexAction.TYPE.name()).test(indexAbstraction),
                is(false)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(GetIndexAction.NAME).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportCreateIndexAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportDeleteAction.NAME).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportMultiSearchAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportGetAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(READ_CROSS_CLUSTER_NAME).test(indexAbstraction), is(true));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportUpdateSettingsAction.TYPE.name()).test(indexAbstraction),
                is(true)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportPutMappingAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(RolloverAction.NAME).test(indexAbstraction), is(true));
        });

        // read-only index for Endpoint specific heartbeats
        Arrays.asList(".logs-endpoint.heartbeat-" + randomAlphaOfLength(randomIntBetween(0, 13))).forEach((index) -> {
            final IndexAbstraction indexAbstraction = mockIndexAbstraction(index);
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:foo").test(indexAbstraction), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:bar").test(indexAbstraction), is(false));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportDeleteIndexAction.TYPE.name()).test(indexAbstraction),
                is(false)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(GetIndexAction.NAME).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportCreateIndexAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(indexAbstraction), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportDeleteAction.NAME).test(indexAbstraction), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportMultiSearchAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportGetAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(READ_CROSS_CLUSTER_NAME).test(indexAbstraction), is(true));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportUpdateSettingsAction.TYPE.name()).test(indexAbstraction),
                is(true)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportPutMappingAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(RolloverAction.NAME).test(indexAbstraction), is(true));
        });

        // index for Security Solution workflow insights
        Arrays.asList(".edr-workflow-insights-" + randomAlphaOfLength(randomIntBetween(0, 13))).forEach((index) -> {
            final IndexAbstraction indexAbstraction = mockIndexAbstraction(index);
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:foo").test(indexAbstraction), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:bar").test(indexAbstraction), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportDeleteIndexAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(GetIndexAction.NAME).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportCreateIndexAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportDeleteAction.NAME).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportMultiSearchAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportGetAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(READ_CROSS_CLUSTER_NAME).test(indexAbstraction), is(true));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportUpdateSettingsAction.TYPE.name()).test(indexAbstraction),
                is(true)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportPutMappingAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(RolloverAction.NAME).test(indexAbstraction), is(true));
        });

        // Significant events: kibana_system manages index plumbing and document access.
        Arrays.asList(".significant_events-" + randomAlphaOfLength(randomIntBetween(0, 13))).forEach((index) -> {
            final IndexAbstraction indexAbstraction = mockIndexAbstraction(index);

            // Plumbing: auto-configuration, index creation, rollover, mappings (manual + auto), settings,
            // and data stream lifecycle PUT.
            assertThat(kibanaRole.indices().allowedIndicesMatcher(AutoCreateAction.NAME).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportCreateIndexAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(RolloverAction.NAME).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportPutMappingAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportAutoPutMappingAction.TYPE.name()).test(indexAbstraction),
                is(true)
            );
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportUpdateSettingsAction.TYPE.name()).test(indexAbstraction),
                is(true)
            );
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher("indices:admin/data_stream/lifecycle/put").test(indexAbstraction),
                is(true)
            );

            // Metadata reads come from the global view_index_metadata + monitor grant on "*".
            assertViewIndexMetadata(kibanaRole, index);

            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportMultiSearchAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportGetAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(READ_CROSS_CLUSTER_NAME).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportBulkAction.NAME).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportDeleteAction.NAME).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportUpdateAction.NAME).test(indexAbstraction), is(true));

            // No destructive index lifecycle management.
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportDeleteIndexAction.TYPE.name()).test(indexAbstraction),
                is(false)
            );
        });

        // Nightshift detection engine: kibana_system manages the engine's own state index and signals data
        // stream, with the same grant as significant events.
        Arrays.asList(".nightshift-detection_engine-" + randomAlphaOfLength(randomIntBetween(0, 13))).forEach((index) -> {
            final IndexAbstraction indexAbstraction = mockIndexAbstraction(index);

            // Plumbing: auto-configuration, index creation, rollover, mappings (manual + auto), settings,
            // and data stream lifecycle PUT.
            assertThat(kibanaRole.indices().allowedIndicesMatcher(AutoCreateAction.NAME).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportCreateIndexAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(RolloverAction.NAME).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportPutMappingAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportAutoPutMappingAction.TYPE.name()).test(indexAbstraction),
                is(true)
            );
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportUpdateSettingsAction.TYPE.name()).test(indexAbstraction),
                is(true)
            );
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher("indices:admin/data_stream/lifecycle/put").test(indexAbstraction),
                is(true)
            );

            // Metadata reads come from the global view_index_metadata + monitor grant on "*".
            assertViewIndexMetadata(kibanaRole, index);

            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportMultiSearchAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportGetAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(READ_CROSS_CLUSTER_NAME).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportBulkAction.NAME).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportDeleteAction.NAME).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportUpdateAction.NAME).test(indexAbstraction), is(true));

            // No destructive index lifecycle management.
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportDeleteIndexAction.TYPE.name()).test(indexAbstraction),
                is(false)
            );
        });

        // Context Engine's SML storage: a regular (non-system) index that Kibana
        // creates and manages itself, including its alias.
        Arrays.asList(".ai-index-idx-elastic-index", ".ai-index-idx-elastic-index-" + randomAlphaOfLength(randomIntBetween(0, 13)))
            .forEach(index -> assertReadWriteAndManage(kibanaRole, index));

        // Context Engine AI index backing stores, read by the Kibana usage collector.
        Arrays.asList(
            "ai-index-idx-" + randomAlphaOfLength(randomIntBetween(1, 13)),
            "ai-index-ds-" + randomAlphaOfLength(randomIntBetween(1, 13)),
            ".ai-index-idx-" + randomAlphaOfLength(randomIntBetween(1, 13)),
            ".ai-index-ds-" + randomAlphaOfLength(randomIntBetween(1, 13))
        ).forEach(index -> assertOnlyReadAllowed(kibanaRole, index));

        // Context Engine feedback-loop signals: per-space, regular (non-system)
        // user indices that Kibana creates and manages via the storage adapter.
        assertReadWriteAndManage(kibanaRole, "context-engine-signals-" + randomAlphaOfLength(randomIntBetween(0, 13)));

        // Agent Builder OTLP telemetry (traces + logs from span events)
        Arrays.asList(
            "traces-agent_builder.otel-" + randomAlphaOfLength(randomIntBetween(0, 13)),
            "logs-agent_builder.otel-" + randomAlphaOfLength(randomIntBetween(0, 13))
        ).forEach(indexName -> {
            final IndexAbstraction indexAbstraction = mockIndexAbstraction(indexName);
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:foo").test(indexAbstraction), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:bar").test(indexAbstraction), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportDeleteAction.NAME).test(indexAbstraction), is(false));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportDeleteIndexAction.TYPE.name()).test(indexAbstraction),
                is(false)
            );
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportCreateIndexAction.TYPE.name()).test(indexAbstraction),
                is(false)
            );
            // Read access granted by broader patterns (logs-*, traces-*, traces-*.otel-*, logs-*.*)
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportGetAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(READ_CROSS_CLUSTER_NAME).test(indexAbstraction), is(true));
            // Write access (auto_configure + create_doc) from agent builder otel privileges
            assertThat(kibanaRole.indices().allowedIndicesMatcher(AutoCreateAction.NAME).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportBulkAction.NAME).test(indexAbstraction), is(true));
        });

        // Data telemetry reads mappings, metadata and stats of indices
        Arrays.asList(randomAlphaOfLengthBetween(8, 24), "packetbeat-*").forEach((index) -> {
            logger.info("index name [{}]", index);
            assertThat(kibanaRole.indices().allowedIndicesMatcher(IndicesStatsAction.NAME).test(mockIndexAbstraction(index)), is(true));
            assertViewIndexMetadata(kibanaRole, index);

            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:foo").test(mockIndexAbstraction(index)), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:bar").test(mockIndexAbstraction(index)), is(false));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportDeleteIndexAction.TYPE.name()).test(mockIndexAbstraction(index)),
                is(false)
            );
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportCreateIndexAction.TYPE.name()).test(mockIndexAbstraction(index)),
                is(false)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(mockIndexAbstraction(index)), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportDeleteAction.NAME).test(mockIndexAbstraction(index)), is(false));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportUpdateSettingsAction.TYPE.name()).test(mockIndexAbstraction(index)),
                is(false)
            );
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(mockIndexAbstraction(index)),
                is(false)
            );
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportMultiSearchAction.TYPE.name()).test(mockIndexAbstraction(index)),
                is(false)
            );
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportGetAction.TYPE.name()).test(mockIndexAbstraction(index)),
                is(false)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(READ_CROSS_CLUSTER_NAME).test(mockIndexAbstraction(index)), is(false));
        });

        // Data telemetry does not have access to system indices that aren't specified
        List.of(".watches", ".geoip_databases", ".logstash", ".snapshot-blob-cache").forEach((index) -> {
            logger.info("index name [{}]", index);
            assertThat(kibanaRole.indices().allowedIndicesMatcher(GetIndexAction.NAME).test(mockIndexAbstraction(index)), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(GetMappingsAction.NAME).test(mockIndexAbstraction(index)), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(IndicesStatsAction.NAME).test(mockIndexAbstraction(index)), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:foo").test(mockIndexAbstraction(index)), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:bar").test(mockIndexAbstraction(index)), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(READ_CROSS_CLUSTER_NAME).test(mockIndexAbstraction(index)), is(false));
        });

        // Data telemetry does not have access to security and async search
        TestRestrictedIndices.SAMPLE_RESTRICTED_NAMES.forEach((index) -> {
            logger.info("index name [{}]", index);
            assertThat(kibanaRole.indices().allowedIndicesMatcher(GetIndexAction.NAME).test(mockIndexAbstraction(index)), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(GetMappingsAction.NAME).test(mockIndexAbstraction(index)), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(IndicesStatsAction.NAME).test(mockIndexAbstraction(index)), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:foo").test(mockIndexAbstraction(index)), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:bar").test(mockIndexAbstraction(index)), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(READ_CROSS_CLUSTER_NAME).test(mockIndexAbstraction(index)), is(false));
        });

        // read-only datastream for Endpoint policy responses
        Arrays.asList("metrics-endpoint.policy-" + randomAlphaOfLength(randomIntBetween(0, 13))).forEach((index) -> {
            final IndexAbstraction indexAbstraction = mockIndexAbstraction(index);
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:foo").test(indexAbstraction), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:bar").test(indexAbstraction), is(false));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportDeleteIndexAction.TYPE.name()).test(indexAbstraction),
                is(false)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(GetIndexAction.NAME).test(indexAbstraction), is(true));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportCreateIndexAction.TYPE.name()).test(indexAbstraction),
                is(false)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(indexAbstraction), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportDeleteAction.NAME).test(indexAbstraction), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportMultiSearchAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportGetAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(READ_CROSS_CLUSTER_NAME).test(indexAbstraction), is(true));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportUpdateSettingsAction.TYPE.name()).test(indexAbstraction),
                is(true)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportPutMappingAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(RolloverAction.NAME).test(indexAbstraction), is(true));
        });

        // read-only datastream for Endpoint metrics
        Arrays.asList("metrics-endpoint.metrics-" + randomAlphaOfLength(randomIntBetween(0, 13))).forEach((index) -> {
            final IndexAbstraction indexAbstraction = mockIndexAbstraction(index);
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:foo").test(indexAbstraction), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:bar").test(indexAbstraction), is(false));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportDeleteIndexAction.TYPE.name()).test(indexAbstraction),
                is(false)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(GetIndexAction.NAME).test(indexAbstraction), is(true));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportCreateIndexAction.TYPE.name()).test(indexAbstraction),
                is(false)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(indexAbstraction), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportDeleteAction.NAME).test(indexAbstraction), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportMultiSearchAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportGetAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(READ_CROSS_CLUSTER_NAME).test(indexAbstraction), is(true));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportUpdateSettingsAction.TYPE.name()).test(indexAbstraction),
                is(true)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportPutMappingAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(RolloverAction.NAME).test(indexAbstraction), is(true));
        });

        // Beats management index
        final String index = ".management-beats";
        assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:foo").test(mockIndexAbstraction(index)), is(false));
        assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:bar").test(mockIndexAbstraction(index)), is(false));
        assertThat(
            kibanaRole.indices().allowedIndicesMatcher(TransportDeleteIndexAction.TYPE.name()).test(mockIndexAbstraction(index)),
            is(false)
        );
        assertThat(
            kibanaRole.indices().allowedIndicesMatcher(TransportCreateIndexAction.TYPE.name()).test(mockIndexAbstraction(index)),
            is(true)
        );
        assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(mockIndexAbstraction(index)), is(true));
        assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportDeleteAction.NAME).test(mockIndexAbstraction(index)), is(true));
        assertThat(
            kibanaRole.indices().allowedIndicesMatcher(TransportUpdateSettingsAction.TYPE.name()).test(mockIndexAbstraction(index)),
            is(false)
        );
        assertThat(
            kibanaRole.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(mockIndexAbstraction(index)),
            is(true)
        );
        assertThat(
            kibanaRole.indices().allowedIndicesMatcher(TransportMultiSearchAction.TYPE.name()).test(mockIndexAbstraction(index)),
            is(true)
        );
        assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportGetAction.TYPE.name()).test(mockIndexAbstraction(index)), is(true));
        assertThat(kibanaRole.indices().allowedIndicesMatcher(READ_CROSS_CLUSTER_NAME).test(mockIndexAbstraction(index)), is(true));

        assertNoAccessAllowed(kibanaRole, TestRestrictedIndices.SAMPLE_RESTRICTED_NAMES);
        assertNoAccessAllowed(kibanaRole, XPackPlugin.ASYNC_RESULTS_INDEX + randomAlphaOfLengthBetween(0, 2));

        // Fleet package upgrade
        // 1. Pipeline
        Arrays.asList(
            GetPipelineAction.NAME,
            PutPipelineTransportAction.TYPE.name(),
            DeletePipelineTransportAction.TYPE.name(),
            SimulatePipelineAction.NAME,
            "cluster:admin/ingest/pipeline/" + randomAlphaOfLengthBetween(3, 8)
        ).forEach(action -> assertThat(kibanaRole.cluster().check(action, request, authentication), is(true)));

        // 2. ILM
        Arrays.asList(
            ILMActions.START.name(),
            DeleteLifecycleAction.NAME,
            GetLifecycleAction.NAME,
            GetStatusAction.NAME,
            ILMActions.MOVE_TO_STEP.name(),
            ILMActions.PUT.name(),
            ILMActions.STOP.name(),
            "cluster:admin/ilm/" + randomAlphaOfLengthBetween(3, 8)
        ).forEach(action -> assertThat(kibanaRole.cluster().check(action, request, authentication), is(true)));

        // 3. Fleet data indices
        Arrays.asList(
            "logs-" + randomAlphaOfLengthBetween(3, 8),
            "metrics-" + randomAlphaOfLengthBetween(3, 8),
            "synthetics-" + randomAlphaOfLengthBetween(3, 8),
            "traces-" + randomAlphaOfLengthBetween(3, 8),
            // Hidden data indices for endpoint package
            ".logs-endpoint.action.responses-" + randomAlphaOfLengthBetween(3, 8),
            ".logs-endpoint.diagnostic.collection-" + randomAlphaOfLengthBetween(3, 8),
            ".logs-endpoint.actions-" + randomAlphaOfLengthBetween(3, 8),
            ".logs-endpoint.heartbeat-" + randomAlphaOfLengthBetween(3, 8),
            "profiling-" + randomAlphaOfLengthBetween(3, 8)
        ).forEach(indexName -> {
            logger.info("index name [{}]", indexName);
            final IndexAbstraction indexAbstraction = mockIndexAbstraction(indexName);
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportUpdateSettingsAction.TYPE.name()).test(indexAbstraction),
                is(true)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportPutMappingAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(RolloverAction.NAME).test(indexAbstraction), is(true));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher("indices:admin/data_stream/lifecycle/put").test(indexAbstraction),
                is(true)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:admin/forcemerge").test(indexAbstraction), is(true));

            // Implied by the overall view_index_metadata and monitor privilege
            assertViewIndexMetadata(kibanaRole, indexName);
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher("indices:monitor/" + randomAlphaOfLengthBetween(3, 8)).test(indexAbstraction),
                is(true)
            );

            final boolean isAlsoAutoCreateIndex = indexName.startsWith(".logs-endpoint.actions-")
                || indexName.startsWith(".logs-endpoint.action.responses-");

            final boolean isAlsoCreateIndex = indexName.startsWith(".logs-endpoint.actions-")
                || indexName.startsWith(".logs-endpoint.action.responses-")
                || indexName.startsWith(".logs-endpoint.diagnostic.collection-")
                || indexName.startsWith(".logs-endpoint.heartbeat-");

            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportCreateIndexAction.TYPE.name()).test(indexAbstraction),
                is(isAlsoCreateIndex)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(AutoCreateAction.NAME).test(indexAbstraction), is(isAlsoCreateIndex));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(CreateDataStreamAction.NAME).test(indexAbstraction),
                is(isAlsoCreateIndex)
            );
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(indexAbstraction),
                is(isAlsoAutoCreateIndex)
            );
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportDeleteAction.NAME).test(indexAbstraction),
                is(isAlsoAutoCreateIndex)
            );

            // Endpoint diagnostic and actions data streams also have read access, all others should not.
            final boolean isAlsoReadIndex = indexName.startsWith(".logs-endpoint.diagnostic.collection-")
                || indexName.startsWith(".logs-endpoint.actions-")
                || indexName.startsWith(".logs-endpoint.action.responses-")
                || indexName.startsWith(".logs-endpoint.heartbeat-")
                || indexName.startsWith(".logs-osquery_manager.actions-");
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportGetAction.TYPE.name()).test(indexAbstraction),
                is(isAlsoReadIndex)
            );
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(indexAbstraction),
                is(isAlsoReadIndex)
            );
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportMultiSearchAction.TYPE.name()).test(indexAbstraction),
                is(isAlsoReadIndex)
            );

            // Endpoint diagnostic, APM and Synthetics data streams also have an ILM policy with a delete action, all others should not.
            final boolean isAlsoIlmDeleteIndex = indexName.startsWith(".logs-endpoint.diagnostic.collection-")
                || indexName.startsWith("logs-apm-")
                || indexName.startsWith("logs-apm.")
                || indexName.startsWith("metrics-apm-")
                || indexName.startsWith("metrics-apm.")
                || indexName.startsWith("traces-apm-")
                || indexName.startsWith("traces-apm.")
                || indexName.startsWith("synthetics-http-*")
                || indexName.startsWith("synthetics-tcp-*")
                || indexName.startsWith("synthetics-icmp-*")
                || indexName.startsWith("synthetics-browser-*")
                || indexName.startsWith("synthetics-browser.network-*")
                || indexName.startsWith("synthetics-browser.screenshot-*")
                || indexName.startsWith("profiling-*");
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportDeleteIndexAction.TYPE.name()).test(indexAbstraction),
                is(isAlsoIlmDeleteIndex)
            );
        });

        // 4. Transform for endpoint package
        Arrays.asList(
            PreviewTransformAction.NAME,
            DeleteTransformAction.NAME,
            GetTransformAction.NAME,
            GetTransformStatsAction.NAME,
            PutTransformAction.NAME,
            StartTransformAction.NAME,
            StopTransformAction.NAME,
            UpdateTransformAction.NAME,
            ValidateTransformAction.NAME,
            "cluster:admin/data_frame/" + randomAlphaOfLengthBetween(3, 8),
            "cluster:monitor/data_frame/" + randomAlphaOfLengthBetween(3, 8),
            "cluster:admin/transform/" + randomAlphaOfLengthBetween(3, 8),
            "cluster:monitor/transform/" + randomAlphaOfLengthBetween(3, 8)
        ).forEach(action -> assertThat(kibanaRole.cluster().check(action, request, authentication), is(true)));

        Arrays.asList(
            "metrics-endpoint.metadata_current_default",
            ".metrics-endpoint.metadata_current_default",
            ".metrics-endpoint.metadata_united_default",
            "metrics-endpoint.metadata_current_default-" + Version.CURRENT,
            ".metrics-endpoint.metadata_current_default-" + Version.CURRENT,
            ".metrics-endpoint.metadata_united_default-" + Version.CURRENT
        ).forEach(indexName -> {
            logger.info("index name [{}]", indexName);
            final IndexAbstraction indexAbstraction = mockIndexAbstraction(indexName);
            // Allow indexing
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportGetAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportUpdateAction.NAME).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportBulkAction.NAME).test(indexAbstraction), is(true));
            // Allow create and delete index, modifying aliases, and updating index settings
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportCreateIndexAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(AutoCreateAction.NAME).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(CreateDataStreamAction.NAME).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportDeleteIndexAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(DeleteDataStreamAction.NAME).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(GetAliasesAction.NAME).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportIndicesAliasesAction.NAME).test(indexAbstraction), is(true));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportUpdateSettingsAction.TYPE.name()).test(indexAbstraction),
                is(true)
            );

            // Implied by the overall view_index_metadata and monitor privilege
            assertViewIndexMetadata(kibanaRole, indexName);
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher("indices:monitor/" + randomAlphaOfLengthBetween(3, 8)).test(indexAbstraction),
                is(true)
            );

            // Granted by bwc for index privilege
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportPutMappingAction.TYPE.name()).test(indexAbstraction),
                is(indexAbstraction.getType() != IndexAbstraction.Type.DATA_STREAM)
            );

            // Deny deleting documents and rollover
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportDeleteAction.NAME).test(indexAbstraction), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(RolloverAction.NAME).test(indexAbstraction), is(false));
        });

        // Test allow permissions on Threat Intel (ti*) dest indices created by latest transform : "create_index", "delete_index", "read",
        // "index", "delete", IndicesAliasesAction.NAME, UpdateSettingsAction.NAME
        Arrays.asList("logs-ti_recordedfuture_latest.threat", "logs-ti_anomali_latest.threatstream").forEach(indexName -> {
            final IndexAbstraction indexAbstraction = mockIndexAbstraction(indexName);
            // Allow search and indexing
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportGetAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportUpdateAction.NAME).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportBulkAction.NAME).test(indexAbstraction), is(true));
            // Allow create and delete index, modifying aliases, and updating index settings
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportCreateIndexAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportDeleteIndexAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(GetAliasesAction.NAME).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportIndicesAliasesAction.NAME).test(indexAbstraction), is(true));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportUpdateSettingsAction.TYPE.name()).test(indexAbstraction),
                is(true)
            );

            // Allow deleting documents
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportDeleteAction.NAME).test(indexAbstraction), is(true));

            // Implied by the overall view_index_metadata and monitor privilege
            assertViewIndexMetadata(kibanaRole, indexName);
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher("indices:monitor/" + randomAlphaOfLengthBetween(3, 8)).test(indexAbstraction),
                is(true)
            );
        });

        // Test allow permissions on Threat Intel (ti*) source indices required by latest transform : "read", "view_index_metadata",
        // IndicesAliasesAction.NAME, PutMappingAction.NAME, UpdateSettingsAction.NAME, "delete_index"
        Arrays.asList(
            "logs-ti_recordedfuture.threat-default",
            "logs-ti_anomali.threatstream-default",
            "logs-ti_recordedfuture.threat-default" + randomAlphaOfLength(randomIntBetween(0, 13)),
            "logs-ti_anomali.threatstream-default" + randomAlphaOfLength(randomIntBetween(0, 13))
        ).forEach(indexName -> {
            final IndexAbstraction indexAbstraction = mockIndexAbstraction(indexName);
            // Allow read-only
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:foo").test(indexAbstraction), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:bar").test(indexAbstraction), is(false));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportCreateIndexAction.TYPE.name()).test(indexAbstraction),
                is(false)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(indexAbstraction), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportDeleteAction.NAME).test(indexAbstraction), is(false));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportUpdateSettingsAction.TYPE.name()).test(indexAbstraction),
                is(true)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportPutMappingAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(RolloverAction.NAME).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportDeleteIndexAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportMultiSearchAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportGetAction.TYPE.name()).test(indexAbstraction), is(true));

            // Implied by the overall view_index_metadata and monitor privilege
            assertViewIndexMetadata(kibanaRole, indexName);
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher("indices:monitor/" + randomAlphaOfLengthBetween(3, 8)).test(indexAbstraction),
                is(true)
            );
        });

        Arrays.asList(
            ".logs-osquery_manager.actions-" + randomAlphaOfLength(randomIntBetween(0, 13)),
            ".logs-osquery_manager.action.responses-" + randomAlphaOfLength(randomIntBetween(0, 13))
        ).forEach(indexName -> {
            logger.info("index name [{}]", indexName);
            final IndexAbstraction indexAbstraction = mockIndexAbstraction(indexName);
            // Allow indexing
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportGetAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportUpdateAction.NAME).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportBulkAction.NAME).test(indexAbstraction), is(true));
            // Allow create and delete index
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportCreateIndexAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(AutoCreateAction.NAME).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(CreateDataStreamAction.NAME).test(indexAbstraction), is(true));

            // Implied by the overall view_index_metadata and monitor privilege
            assertViewIndexMetadata(kibanaRole, indexName);
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher("indices:monitor/" + randomAlphaOfLengthBetween(3, 8)).test(indexAbstraction),
                is(true)
            );
        });

        // read-only index for Osquery actions responses
        Arrays.asList("logs-osquery_manager.action.responses-" + randomAlphaOfLength(randomIntBetween(0, 13))).forEach((cspIndex) -> {
            final IndexAbstraction indexAbstraction = mockIndexAbstraction(cspIndex);
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:foo").test(indexAbstraction), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:bar").test(indexAbstraction), is(false));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportDeleteIndexAction.TYPE.name()).test(indexAbstraction),
                is(false)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(GetIndexAction.NAME).test(indexAbstraction), is(true));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportCreateIndexAction.TYPE.name()).test(indexAbstraction),
                is(false)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(indexAbstraction), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportDeleteAction.NAME).test(indexAbstraction), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportMultiSearchAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportGetAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(READ_CROSS_CLUSTER_NAME).test(indexAbstraction), is(true));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportUpdateSettingsAction.TYPE.name()).test(indexAbstraction),
                is(true)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportPutMappingAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(RolloverAction.NAME).test(indexAbstraction), is(true));
        });

        // read-only datastream for osquery_manager
        Arrays.asList("logs-osquery_manager.result-" + randomAlphaOfLength(randomIntBetween(0, 13))).forEach((osqIndex) -> {
            final IndexAbstraction indexAbstraction = mockIndexAbstraction(osqIndex);
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:foo").test(indexAbstraction), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:bar").test(indexAbstraction), is(false));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportDeleteIndexAction.TYPE.name()).test(indexAbstraction),
                is(false)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(GetIndexAction.NAME).test(indexAbstraction), is(true));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportCreateIndexAction.TYPE.name()).test(indexAbstraction),
                is(false)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(indexAbstraction), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportDeleteAction.NAME).test(indexAbstraction), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportMultiSearchAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportGetAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(READ_CROSS_CLUSTER_NAME).test(indexAbstraction), is(true));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportUpdateSettingsAction.TYPE.name()).test(indexAbstraction),
                is(true)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportPutMappingAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(RolloverAction.NAME).test(indexAbstraction), is(true));
        });

        // read-only datastream for csp indices
        Arrays.asList("logs-cloud_security_posture.findings-" + randomAlphaOfLength(randomIntBetween(0, 13))).forEach((cspIndex) -> {
            final IndexAbstraction indexAbstraction = mockIndexAbstraction(cspIndex);
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:foo").test(indexAbstraction), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:bar").test(indexAbstraction), is(false));
            // Ensure privileges necessary for ILM policies in Cloud Security Posture Package
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportDeleteIndexAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(GetIndexAction.NAME).test(indexAbstraction), is(true));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportCreateIndexAction.TYPE.name()).test(indexAbstraction),
                is(false)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(indexAbstraction), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportDeleteAction.NAME).test(indexAbstraction), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportMultiSearchAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportGetAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(READ_CROSS_CLUSTER_NAME).test(indexAbstraction), is(true));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportUpdateSettingsAction.TYPE.name()).test(indexAbstraction),
                is(true)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportPutMappingAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(RolloverAction.NAME).test(indexAbstraction), is(true));
        });

        Arrays.asList("logs-cloud_security_posture.vulnerabilities-" + randomAlphaOfLength(randomIntBetween(0, 13))).forEach((cspIndex) -> {
            final IndexAbstraction indexAbstraction = mockIndexAbstraction(cspIndex);
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:foo").test(indexAbstraction), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:bar").test(indexAbstraction), is(false));
            // Ensure privileges necessary for ILM policies in Cloud Security Posture Package
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportDeleteIndexAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportDeleteIndexAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(GetIndexAction.NAME).test(indexAbstraction), is(true));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportCreateIndexAction.TYPE.name()).test(indexAbstraction),
                is(false)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(indexAbstraction), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportDeleteAction.NAME).test(indexAbstraction), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportMultiSearchAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportGetAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(READ_CROSS_CLUSTER_NAME).test(indexAbstraction), is(true));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportUpdateSettingsAction.TYPE.name()).test(indexAbstraction),
                is(true)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportPutMappingAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(RolloverAction.NAME).test(indexAbstraction), is(true));
        });

        Arrays.asList(
            "logs-wiz.vulnerability-" + randomAlphaOfLength(randomIntBetween(0, 13)),
            "logs-wiz.cloud_configuration_finding-" + randomAlphaOfLength(randomIntBetween(0, 13)),
            "logs-wiz.cloud_configuration_finding_full_posture-" + randomAlphaOfLength(randomIntBetween(0, 13)),
            "logs-google_scc.finding-" + randomAlphaOfLength(randomIntBetween(0, 13)),
            "logs-aws.securityhub_findings-" + randomAlphaOfLength(randomIntBetween(0, 13)),
            "logs-aws.securityhub_findings_full_posture-" + randomAlphaOfLength(randomIntBetween(0, 13)),
            "logs-aws_securityhub.finding-" + randomAlphaOfLength(randomIntBetween(0, 13)),
            "logs-aws.inspector-" + randomAlphaOfLength(randomIntBetween(0, 13)),
            "logs-aws.config-" + randomAlphaOfLength(randomIntBetween(0, 13)),
            "logs-amazon_security_lake.findings-" + randomAlphaOfLength(randomIntBetween(0, 13)),
            "logs-qualys_vmdr.asset_host_detection-" + randomAlphaOfLength(randomIntBetween(0, 13)),
            "logs-tenable_sc.vulnerability-" + randomAlphaOfLength(randomIntBetween(0, 13)),
            "logs-tenable_io.vulnerability-" + randomAlphaOfLength(randomIntBetween(0, 13)),
            "logs-rapid7_insightvm.vulnerability-" + randomAlphaOfLength(randomIntBetween(0, 13)),
            "logs-rapid7_insightvm.asset_vulnerability-" + randomAlphaOfLength(randomIntBetween(0, 13)),
            "logs-carbon_black_cloud.asset_vulnerability_summary-" + randomAlphaOfLength(randomIntBetween(0, 13))
        ).forEach(indexName -> {
            final IndexAbstraction indexAbstraction = mockIndexAbstraction(indexName);
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:foo").test(indexAbstraction), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:bar").test(indexAbstraction), is(false));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportDeleteIndexAction.TYPE.name()).test(indexAbstraction),
                is(false)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(GetIndexAction.NAME).test(indexAbstraction), is(true));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportCreateIndexAction.TYPE.name()).test(indexAbstraction),
                is(false)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(indexAbstraction), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportDeleteAction.NAME).test(indexAbstraction), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportMultiSearchAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportGetAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(READ_CROSS_CLUSTER_NAME).test(indexAbstraction), is(true));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportUpdateSettingsAction.TYPE.name()).test(indexAbstraction),
                is(true)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportPutMappingAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(RolloverAction.NAME).test(indexAbstraction), is(true));
            // Implied by the overall view_index_metadata and monitor privilege
            assertViewIndexMetadata(kibanaRole, indexName);
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:monitor/").test(indexAbstraction), is(true));
        });

        Arrays.asList(
            "logs-m365_defender.vulnerability-" + randomAlphaOfLength(randomIntBetween(0, 13)),
            "logs-microsoft_defender_endpoint.vulnerability-" + randomAlphaOfLength(randomIntBetween(0, 13)),
            "logs-microsoft_defender_cloud.assessment-" + randomAlphaOfLength(randomIntBetween(0, 13)),
            "logs-prisma_cloud.misconfiguration-" + randomAlphaOfLength(randomIntBetween(0, 13)),
            "logs-prisma_cloud.vulnerability-" + randomAlphaOfLength(randomIntBetween(0, 13)),
            "logs-sentinel_one.application_risk-" + randomAlphaOfLength(randomIntBetween(0, 13))
        ).forEach(indexName -> {
            final IndexAbstraction indexAbstraction = mockIndexAbstraction(indexName);
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:foo").test(indexAbstraction), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:bar").test(indexAbstraction), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportDeleteIndexAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(GetIndexAction.NAME).test(indexAbstraction), is(true));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportCreateIndexAction.TYPE.name()).test(indexAbstraction),
                is(false)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(indexAbstraction), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportDeleteAction.NAME).test(indexAbstraction), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportMultiSearchAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportGetAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(READ_CROSS_CLUSTER_NAME).test(indexAbstraction), is(true));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportUpdateSettingsAction.TYPE.name()).test(indexAbstraction),
                is(true)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportPutMappingAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(RolloverAction.NAME).test(indexAbstraction), is(true));
            // Implied by the overall view_index_metadata and monitor privilege
            assertViewIndexMetadata(kibanaRole, indexName);
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:monitor/").test(indexAbstraction), is(true));

        });

        Arrays.asList(
            "logs-cloud_security_posture.findings_latest-default",
            "logs-cloud_security_posture.scores-default",
            "logs-cloud_security_posture.vulnerabilities_latest-default",
            "logs-cloud_security_posture.findings_latest-default-" + Version.CURRENT,
            "logs-cloud_security_posture.scores-default-" + Version.CURRENT,
            "logs-cloud_security_posture.vulnerabilities_latest-default" + Version.CURRENT,
            "security_solution-*.vulnerability_latest-" + Version.CURRENT,
            "security_solution-*.misconfiguration_latest-" + Version.CURRENT
        ).forEach(indexName -> {
            logger.info("index name [{}]", indexName);
            final IndexAbstraction indexAbstraction = mockIndexAbstraction(indexName);
            // Allow indexing
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportGetAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportUpdateAction.NAME).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportBulkAction.NAME).test(indexAbstraction), is(true));
            // Allow create and delete index, modifying aliases, and updating index settings
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportCreateIndexAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(AutoCreateAction.NAME).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(CreateDataStreamAction.NAME).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(GetAliasesAction.NAME).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportIndicesAliasesAction.NAME).test(indexAbstraction), is(true));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportUpdateSettingsAction.TYPE.name()).test(indexAbstraction),
                is(true)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportDeleteIndexAction.TYPE.name()).test(indexAbstraction), is(true));

            // Implied by the overall view_index_metadata and monitor privilege
            assertViewIndexMetadata(kibanaRole, indexName);
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher("indices:monitor/" + randomAlphaOfLengthBetween(3, 8)).test(indexAbstraction),
                is(true)
            );

        });

        // cloud_defend
        // read-only datastream for cloud_defend indices (for usageCollection)
        Arrays.asList(
            "logs-cloud_defend.file-" + randomAlphaOfLength(randomIntBetween(0, 13)),
            "logs-cloud_defend.process-" + randomAlphaOfLength(randomIntBetween(0, 13)),
            "logs-cloud_defend.alerts-" + randomAlphaOfLength(randomIntBetween(0, 13)),
            "metrics-cloud_defend.metrics-" + randomAlphaOfLength(randomIntBetween(0, 13))
        ).forEach((indexName) -> {
            final IndexAbstraction indexAbstraction = mockIndexAbstraction(indexName);
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:foo").test(indexAbstraction), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:bar").test(indexAbstraction), is(false));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportDeleteIndexAction.TYPE.name()).test(indexAbstraction),
                is(false)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(GetIndexAction.NAME).test(indexAbstraction), is(true));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportCreateIndexAction.TYPE.name()).test(indexAbstraction),
                is(false)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(indexAbstraction), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportDeleteAction.NAME).test(indexAbstraction), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportMultiSearchAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportGetAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(READ_CROSS_CLUSTER_NAME).test(indexAbstraction), is(true));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportUpdateSettingsAction.TYPE.name()).test(indexAbstraction),
                is(true)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportPutMappingAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(RolloverAction.NAME).test(indexAbstraction), is(true));
            assertViewIndexMetadata(kibanaRole, indexName);
        });

        // Ensure privileges necessary for ILM policies in APM & Endpoint packages
        Arrays.asList(
            ".logs-endpoint.diagnostic.collection-" + randomAlphaOfLengthBetween(3, 8),
            "logs-apm-" + randomAlphaOfLengthBetween(3, 8),
            "logs-apm." + randomAlphaOfLengthBetween(3, 8) + "-" + randomAlphaOfLengthBetween(3, 8),
            "metrics-apm-" + randomAlphaOfLengthBetween(3, 8),
            "metrics-apm." + randomAlphaOfLengthBetween(3, 8) + "-" + randomAlphaOfLengthBetween(3, 8),
            "traces-apm-" + randomAlphaOfLengthBetween(3, 8),
            "traces-apm." + randomAlphaOfLengthBetween(3, 8) + "-" + randomAlphaOfLengthBetween(3, 8),
            "synthetics-http-" + randomAlphaOfLengthBetween(3, 8),
            "synthetics-icmp-" + randomAlphaOfLengthBetween(3, 8),
            "synthetics-tcp-" + randomAlphaOfLengthBetween(3, 8),
            "synthetics-browser-" + randomAlphaOfLengthBetween(3, 8),
            "synthetics-browser.network-" + randomAlphaOfLengthBetween(3, 8),
            "synthetics-browser.screenshot-" + randomAlphaOfLengthBetween(3, 8)
        ).forEach(indexName -> {
            logger.info("index name [{}]", indexName);
            final IndexAbstraction indexAbstraction = mockIndexAbstraction(indexName);

            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportDeleteIndexAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(RolloverAction.NAME).test(indexAbstraction), is(true));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportUpdateSettingsAction.TYPE.name()).test(indexAbstraction),
                is(true)
            );
        });

        // Example transform package
        Arrays.asList("kibana_sample_data_ecommerce", "kibana_sample_data_ecommerce_transform" + randomInt()).forEach(indexName -> {
            final IndexAbstraction indexAbstraction = mockIndexAbstraction(indexName);
            // Allow search and indexing
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportGetAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportUpdateAction.NAME).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportBulkAction.NAME).test(indexAbstraction), is(true));
            // Allow create and delete index, modifying aliases, and updating index settings
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportCreateIndexAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportDeleteIndexAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(GetAliasesAction.NAME).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportIndicesAliasesAction.NAME).test(indexAbstraction), is(true));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportUpdateSettingsAction.TYPE.name()).test(indexAbstraction),
                is(true)
            );

            // Implied by the overall view_index_metadata and monitor privilege
            assertViewIndexMetadata(kibanaRole, indexName);
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher("indices:monitor/" + randomAlphaOfLengthBetween(3, 8)).test(indexAbstraction),
                is(true)
            );
        });

        Arrays.asList("risk-score.risk-score-" + randomAlphaOfLength(randomIntBetween(0, 13)))
            .forEach(indexName -> assertAllIndicesAccessAllowed(kibanaRole, indexName));

        Arrays.asList(".asset-criticality.asset-criticality-" + randomAlphaOfLength(randomIntBetween(0, 13))).forEach(indexName -> {
            final IndexAbstraction indexAbstraction = mockIndexAbstraction(indexName);
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportCreateIndexAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportUpdateAction.TYPE.name()).test(indexAbstraction), is(true));
            assertViewIndexMetadata(kibanaRole, indexName);
        });

        Arrays.asList(".entities.v1.latest.security_" + randomAlphaOfLength(randomIntBetween(0, 13))).forEach(indexName -> {
            final IndexAbstraction indexAbstraction = mockIndexAbstraction(indexName);
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportUpdateAction.TYPE.name()).test(indexAbstraction), is(true));
            assertViewIndexMetadata(kibanaRole, indexName);
        });

        Arrays.asList(
            ".entities.v2.metadata." + randomAlphaOfLength(randomIntBetween(1, 13)),
            ".entities.v2.metadata.security_" + randomAlphaOfLength(randomIntBetween(0, 13))
        ).forEach(indexName -> {
            final IndexAbstraction indexAbstraction = mockIndexAbstraction(indexName);
            assertThat(kibanaRole.indices().allowedIndicesMatcher(AutoCreateAction.NAME).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportCreateIndexAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(CreateDataStreamAction.NAME).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportBulkAction.NAME).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(indexAbstraction), is(true));
            // manage is required for ensureMetadataDataStreamMappings() putMapping / rollover
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportPutMappingAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportAutoPutMappingAction.TYPE.name()).test(indexAbstraction),
                is(true)
            );
            // delete_index is required to repair a plain index occupying the metadata data stream name
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportDeleteIndexAction.TYPE.name()).test(indexAbstraction), is(true));
            assertViewIndexMetadata(kibanaRole, indexName);
        });

        // Product aliases are not .entities.* names; ES authorizes aliases APIs against the alias name.
        Arrays.asList(
            "entities-latest-" + randomAlphaOfLength(randomIntBetween(1, 13)),
            "entities-updates-" + randomAlphaOfLength(randomIntBetween(1, 13)),
            "entities-metadata-" + randomAlphaOfLength(randomIntBetween(1, 13))
        ).forEach(indexName -> {
            final IndexAbstraction indexAbstraction = mockIndexAbstraction(indexName);
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportIndicesAliasesAction.NAME).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(GetAliasesAction.NAME).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(indexAbstraction), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportPutMappingAction.TYPE.name()).test(indexAbstraction), is(false));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportDeleteIndexAction.TYPE.name()).test(indexAbstraction),
                is(false)
            );
        });

        Arrays.asList("metrics-logstash." + randomAlphaOfLength(randomIntBetween(0, 13))).forEach((indexName) -> {
            final IndexAbstraction indexAbstraction = mockIndexAbstraction(indexName);
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:foo").test(indexAbstraction), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:bar").test(indexAbstraction), is(false));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportDeleteIndexAction.TYPE.name()).test(indexAbstraction),
                is(false)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(GetIndexAction.NAME).test(indexAbstraction), is(true));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportCreateIndexAction.TYPE.name()).test(indexAbstraction),
                is(false)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(indexAbstraction), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportDeleteAction.NAME).test(indexAbstraction), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportMultiSearchAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportGetAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(READ_CROSS_CLUSTER_NAME).test(indexAbstraction), is(true));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportUpdateSettingsAction.TYPE.name()).test(indexAbstraction),
                is(true)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportPutMappingAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(RolloverAction.NAME).test(indexAbstraction), is(true));
        });

        // Tests for third-party agent indices (ExtraHop, QualysGAV, SentinelOne, Island Browser, Cyera,
        // IRONSCALES, Axonius, JupiterOne, PingDirectory and XM Cyber) that
        // `kibana_system` has full management access to
        // This includes read, write, create, delete, and all ILM-related management actions.
        Arrays.asList(
            "logs-extrahop.investigation-" + randomAlphaOfLength(randomIntBetween(1, 10)),
            "logs-qualys_gav.asset-" + randomAlphaOfLength(randomIntBetween(1, 10)),
            "logs-sentinel_one.application-" + randomAlphaOfLength(randomIntBetween(1, 10)),
            "logs-sentinel_one.threat_event-" + randomAlphaOfLength(randomIntBetween(1, 10)),
            "logs-sentinel_one.unified_alert-" + randomAlphaOfLength(randomIntBetween(1, 10)),
            "logs-island_browser.user-" + randomAlphaOfLength(randomIntBetween(1, 10)),
            "logs-island_browser.device-" + randomAlphaOfLength(randomIntBetween(1, 10)),
            "logs-cyera.classification-" + randomAlphaOfLength(randomIntBetween(1, 10)),
            "logs-cyera.issue-" + randomAlphaOfLength(randomIntBetween(1, 10)),
            "logs-cyera.datastore-" + randomAlphaOfLength(randomIntBetween(1, 10)),
            "logs-ironscales.incident-" + randomAlphaOfLength(randomIntBetween(1, 10)),
            "logs-axonius.adapter-" + randomAlphaOfLength(randomIntBetween(1, 10)),
            "logs-axonius.alert_finding-" + randomAlphaOfLength(randomIntBetween(1, 10)),
            "logs-axonius.application-" + randomAlphaOfLength(randomIntBetween(1, 10)),
            "logs-axonius.compute-" + randomAlphaOfLength(randomIntBetween(1, 10)),
            "logs-axonius.exposure-" + randomAlphaOfLength(randomIntBetween(1, 10)),
            "logs-axonius.gateway-" + randomAlphaOfLength(randomIntBetween(1, 10)),
            "logs-axonius.identity-" + randomAlphaOfLength(randomIntBetween(1, 10)),
            "logs-axonius.incident-" + randomAlphaOfLength(randomIntBetween(1, 10)),
            "logs-axonius.network-" + randomAlphaOfLength(randomIntBetween(1, 10)),
            "logs-axonius.storage-" + randomAlphaOfLength(randomIntBetween(1, 10)),
            "logs-axonius.ticket-" + randomAlphaOfLength(randomIntBetween(1, 10)),
            "logs-axonius.user-" + randomAlphaOfLength(randomIntBetween(1, 10)),
            "logs-jupiter_one.risks_and_alerts-" + randomAlphaOfLength(randomIntBetween(1, 10)),
            "logs-ping_directory.user-" + randomAlphaOfLength(randomIntBetween(1, 10)),
            "logs-xm_cyber.device-" + randomAlphaOfLength(randomIntBetween(1, 10)),
            "logs-xm_cyber.product-" + randomAlphaOfLength(randomIntBetween(1, 10)),
            "logs-xm_cyber.vulnerability_instance-" + randomAlphaOfLength(randomIntBetween(1, 10))
        ).forEach((index_qualys_extra_hop) -> {
            final IndexAbstraction indexAbstraction = mockIndexAbstraction(index_qualys_extra_hop);

            // Assert Read Actions (Allowed by "read")
            assertThat(kibanaRole.indices().allowedIndicesMatcher(GetIndexAction.NAME).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportGetAction.TYPE.name()).test(indexAbstraction), is(true));

            // Assert Write & Delete Document Actions (Allowed by "write", "index", "delete")
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportDeleteAction.NAME).test(indexAbstraction), is(true));
            // The "update" action is also implicitly part of "write"
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportUpdateAction.NAME).test(indexAbstraction), is(true));

            // Assert Index Management Actions (Allowed by "create_index", "delete_index", and "manage")
            // Allowed by the explicit "create_index" privilege
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportCreateIndexAction.TYPE.name()).test(indexAbstraction), is(true));
            // Allowed by the explicit TransportDeleteIndexAction
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportDeleteIndexAction.TYPE.name()).test(indexAbstraction), is(true));

            // Allowed due to the "manage" privilege and explicit TransportAutoPutMappingAction
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportPutMappingAction.TYPE.name()).test(indexAbstraction), is(true));
            // Allowed due to the explicit TransportIndicesAliasesAction
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportIndicesAliasesAction.NAME).test(indexAbstraction), is(true));
            // Rollover requires 'manage' on the alias and 'create_index', both of which are granted.
            assertThat(kibanaRole.indices().allowedIndicesMatcher(RolloverAction.NAME).test(indexAbstraction), is(true));

            // Assert Denied Actions
            // This role should not have cross-cluster permissions on these indices
            assertThat(kibanaRole.indices().allowedIndicesMatcher(READ_CROSS_CLUSTER_NAME).test(indexAbstraction), is(true));

            // A check against a completely different index should fail
            final IndexAbstraction otherIndex = mockIndexAbstraction("some-unrelated-index");
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(otherIndex), is(false));
        });

        // logs-*.* indices have read-only access
        final IndexAbstraction logsStarDotStar = mockIndexAbstraction("logs-myintegration.dataset-default");
        assertThat(kibanaRole.indices().allowedIndicesMatcher(GetIndexAction.NAME).test(logsStarDotStar), is(true));
        assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(logsStarDotStar), is(true));
        assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportGetAction.TYPE.name()).test(logsStarDotStar), is(true));
        assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(logsStarDotStar), is(false));
        assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportDeleteAction.NAME).test(logsStarDotStar), is(false));
        assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportCreateIndexAction.TYPE.name()).test(logsStarDotStar), is(false));

        // traces-*.otel-* and metrics-*.otel-* indices have read-only access from the OTEL read grant,
        // plus additional index-management privileges inherited from the broader "traces-*" / "metrics-*" grants.
        Arrays.asList("traces-myintegration.otel-default", "metrics-myintegration.otel-default").forEach(indexName -> {
            final IndexAbstraction indexAbstraction = mockIndexAbstraction(indexName);
            assertThat(kibanaRole.indices().allowedIndicesMatcher(GetIndexAction.NAME).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportMultiSearchAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportGetAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(indexAbstraction), is(false));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportDeleteAction.NAME).test(indexAbstraction), is(false));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportCreateIndexAction.TYPE.name()).test(indexAbstraction),
                is(false)
            );

            // Additional privileges granted by the broader "traces-*" and "metrics-*" index patterns
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher(TransportUpdateSettingsAction.TYPE.name()).test(indexAbstraction),
                is(true)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher(TransportPutMappingAction.TYPE.name()).test(indexAbstraction), is(true));
            assertThat(kibanaRole.indices().allowedIndicesMatcher(RolloverAction.NAME).test(indexAbstraction), is(true));
            assertThat(
                kibanaRole.indices().allowedIndicesMatcher("indices:admin/data_stream/lifecycle/put").test(indexAbstraction),
                is(true)
            );
            assertThat(kibanaRole.indices().allowedIndicesMatcher("indices:admin/forcemerge").test(indexAbstraction), is(true));
        });
    }

    public void testKibanaAdminRole() {
        final TransportRequest request = mock(TransportRequest.class);
        final Authentication authentication = AuthenticationTestHelper.builder().build();

        RoleDescriptor roleDescriptor = ReservedRolesStore.roleDescriptor("kibana_admin");
        assertNotNull(roleDescriptor);
        assertThat(roleDescriptor.getMetadata(), hasEntry("_reserved", true));
        assertThat(roleDescriptor.getMetadata(), not(hasEntry("_deprecated", true)));

        final String allowedApplicationActionPattern = "example/custom/action/*";
        Role kibanaAdminRole = Role.buildFromRoleDescriptor(
            roleDescriptor,
            new FieldPermissionsCache(Settings.EMPTY),
            RESTRICTED_INDICES,
            List.of(new ApplicationPrivilegeDescriptor("kibana-.kibana", "all", Set.of(allowedApplicationActionPattern), Map.of()))
        );
        assertThat(kibanaAdminRole.cluster().check(TransportClusterHealthAction.NAME, request, authentication), is(false));
        assertThat(kibanaAdminRole.cluster().check(ClusterStateAction.NAME, request, authentication), is(false));
        assertThat(kibanaAdminRole.cluster().check(TransportClusterStatsAction.TYPE.name(), request, authentication), is(false));
        assertThat(kibanaAdminRole.cluster().check(TransportPutIndexTemplateAction.TYPE.name(), request, authentication), is(false));
        assertThat(kibanaAdminRole.cluster().check(TransportClusterRerouteAction.TYPE.name(), request, authentication), is(false));
        assertThat(kibanaAdminRole.cluster().check(ClusterUpdateSettingsAction.NAME, request, authentication), is(false));
        assertThat(kibanaAdminRole.cluster().check(MonitoringBulkAction.NAME, request, authentication), is(false));
        assertThat(kibanaAdminRole.cluster().check(DelegatePkiAuthenticationAction.NAME, request, authentication), is(false));

        assertThat(kibanaAdminRole.runAs().check(randomAlphaOfLengthBetween(1, 12)), is(false));

        assertThat(kibanaAdminRole.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(mockIndexAbstraction("foo")), is(false));
        assertThat(
            kibanaAdminRole.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(mockIndexAbstraction(".reporting")),
            is(false)
        );
        assertThat(
            kibanaAdminRole.indices().allowedIndicesMatcher("indices:foo").test(mockIndexAbstraction(randomAlphaOfLengthBetween(8, 24))),
            is(false)
        );

        final String randomApplication = "kibana-" + randomAlphaOfLengthBetween(8, 24);
        assertThat(
            kibanaAdminRole.application().grants(ApplicationPrivilegeTests.createPrivilege(randomApplication, "app-random", "all"), "*"),
            is(false)
        );

        final String application = "kibana-.kibana";
        assertThat(
            kibanaAdminRole.application().grants(ApplicationPrivilegeTests.createPrivilege(application, "app-foo", "foo"), "*"),
            is(false)
        );
        assertThat(
            kibanaAdminRole.application()
                .grants(ApplicationPrivilegeTests.createPrivilege(application, "app-all", allowedApplicationActionPattern), "*"),
            is(true)
        );

        final String applicationWithRandomIndex = "kibana-.kibana_" + randomAlphaOfLengthBetween(8, 24);
        assertThat(
            kibanaAdminRole.application()
                .grants(ApplicationPrivilegeTests.createPrivilege(applicationWithRandomIndex, "app-random-index", "all"), "*"),
            is(false)
        );

        assertNoAccessAllowed(kibanaAdminRole, TestRestrictedIndices.SAMPLE_RESTRICTED_NAMES);
    }

    public void testKibanaUserRole() {
        final TransportRequest request = mock(TransportRequest.class);
        final Authentication authentication = AuthenticationTestHelper.builder().build();

        RoleDescriptor roleDescriptor = ReservedRolesStore.roleDescriptor("kibana_user");
        assertNotNull(roleDescriptor);
        assertThat(roleDescriptor.getMetadata(), hasEntry("_reserved", true));
        assertThat(roleDescriptor.getMetadata(), hasEntry("_deprecated", true));

        final String allowedApplicationActionPattern = "example/custom/action/*";
        Role kibanaUserRole = Role.buildFromRoleDescriptor(
            roleDescriptor,
            new FieldPermissionsCache(Settings.EMPTY),
            RESTRICTED_INDICES,
            List.of(new ApplicationPrivilegeDescriptor("kibana-.kibana", "all", Set.of(allowedApplicationActionPattern), Map.of()))
        );
        assertThat(kibanaUserRole.cluster().check(TransportClusterHealthAction.NAME, request, authentication), is(false));
        assertThat(kibanaUserRole.cluster().check(ClusterStateAction.NAME, request, authentication), is(false));
        assertThat(kibanaUserRole.cluster().check(TransportClusterStatsAction.TYPE.name(), request, authentication), is(false));
        assertThat(kibanaUserRole.cluster().check(TransportPutIndexTemplateAction.TYPE.name(), request, authentication), is(false));
        assertThat(kibanaUserRole.cluster().check(TransportClusterRerouteAction.TYPE.name(), request, authentication), is(false));
        assertThat(kibanaUserRole.cluster().check(ClusterUpdateSettingsAction.NAME, request, authentication), is(false));
        assertThat(kibanaUserRole.cluster().check(MonitoringBulkAction.NAME, request, authentication), is(false));
        assertThat(kibanaUserRole.cluster().check(DelegatePkiAuthenticationAction.NAME, request, authentication), is(false));

        assertThat(kibanaUserRole.runAs().check(randomAlphaOfLengthBetween(1, 12)), is(false));

        assertThat(kibanaUserRole.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(mockIndexAbstraction("foo")), is(false));
        assertThat(
            kibanaUserRole.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(mockIndexAbstraction(".reporting")),
            is(false)
        );
        assertThat(
            kibanaUserRole.indices().allowedIndicesMatcher("indices:foo").test(mockIndexAbstraction(randomAlphaOfLengthBetween(8, 24))),
            is(false)
        );

        final String randomApplication = "kibana-" + randomAlphaOfLengthBetween(8, 24);
        assertThat(
            kibanaUserRole.application()
                .grants(ApplicationPrivilegeTests.createPrivilege(randomApplication, "app-random", allowedApplicationActionPattern), "*"),
            is(false)
        );

        final String application = "kibana-.kibana";
        assertThat(
            kibanaUserRole.application().grants(ApplicationPrivilegeTests.createPrivilege(application, "app-foo", "foo"), "*"),
            is(false)
        );
        assertThat(
            kibanaUserRole.application()
                .grants(ApplicationPrivilegeTests.createPrivilege(application, "app-all", allowedApplicationActionPattern), "*"),
            is(true)
        );

        final String applicationWithRandomIndex = "kibana-.kibana_" + randomAlphaOfLengthBetween(8, 24);
        assertThat(
            kibanaUserRole.application()
                .grants(
                    ApplicationPrivilegeTests.createPrivilege(
                        applicationWithRandomIndex,
                        "app-random-index",
                        allowedApplicationActionPattern
                    ),
                    "*"
                ),
            is(false)
        );

        assertNoAccessAllowed(kibanaUserRole, TestRestrictedIndices.SAMPLE_RESTRICTED_NAMES);
        assertNoAccessAllowed(kibanaUserRole, XPackPlugin.ASYNC_RESULTS_INDEX + randomAlphaOfLengthBetween(0, 2));
    }

    public void testMonitoringUserRole() {
        final TransportRequest request = mock(TransportRequest.class);
        final Authentication authentication = AuthenticationTestHelper.builder().build();

        RoleDescriptor roleDescriptor = ReservedRolesStore.roleDescriptor("monitoring_user");
        assertNotNull(roleDescriptor);
        assertThat(roleDescriptor.getMetadata(), hasEntry("_reserved", true));

        final String allowedApplicationActionPattern = "example/custom/action/*";
        final String kibanaApplicationWithRandomIndex = "kibana-" + randomFrom(randomAlphaOfLengthBetween(8, 24), ".kibana");
        Role monitoringUserRole = Role.buildFromRoleDescriptor(
            roleDescriptor,
            new FieldPermissionsCache(Settings.EMPTY),
            RESTRICTED_INDICES,
            List.of(
                new ApplicationPrivilegeDescriptor(
                    kibanaApplicationWithRandomIndex,
                    "reserved_monitoring",
                    Set.of(allowedApplicationActionPattern),
                    Map.of()
                )
            )
        );
        assertThat(monitoringUserRole.cluster().check(MainRestPlugin.MAIN_ACTION.name(), request, authentication), is(true));
        assertThat(monitoringUserRole.cluster().check(XPackInfoAction.NAME, request, authentication), is(true));
        assertThat(monitoringUserRole.cluster().check(TransportRemoteInfoAction.TYPE.name(), request, authentication), is(true));
        assertThat(monitoringUserRole.cluster().check(TransportClusterHealthAction.NAME, request, authentication), is(false));
        assertThat(monitoringUserRole.cluster().check(ClusterStateAction.NAME, request, authentication), is(false));
        assertThat(monitoringUserRole.cluster().check(TransportClusterStatsAction.TYPE.name(), request, authentication), is(false));
        assertThat(monitoringUserRole.cluster().check(TransportPutIndexTemplateAction.TYPE.name(), request, authentication), is(false));
        assertThat(monitoringUserRole.cluster().check(TransportClusterRerouteAction.TYPE.name(), request, authentication), is(false));
        assertThat(monitoringUserRole.cluster().check(ClusterUpdateSettingsAction.NAME, request, authentication), is(false));
        assertThat(monitoringUserRole.cluster().check(MonitoringBulkAction.NAME, request, authentication), is(false));
        assertThat(monitoringUserRole.cluster().check(DelegatePkiAuthenticationAction.NAME, request, authentication), is(false));
        assertThat(monitoringUserRole.cluster().check(ActivateProfileAction.NAME, request, authentication), is(false));
        assertThat(monitoringUserRole.cluster().check(SuggestProfilesAction.NAME, request, authentication), is(false));
        assertThat(monitoringUserRole.cluster().check(UpdateProfileDataAction.NAME, request, authentication), is(false));
        assertThat(monitoringUserRole.cluster().check(GetProfilesAction.NAME, request, authentication), is(false));
        assertThat(monitoringUserRole.cluster().check(ProfileHasPrivilegesAction.NAME, request, authentication), is(false));

        assertThat(monitoringUserRole.runAs().check(randomAlphaOfLengthBetween(1, 12)), is(false));

        assertThat(
            monitoringUserRole.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(mockIndexAbstraction("foo")),
            is(false)
        );
        assertThat(
            monitoringUserRole.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(mockIndexAbstraction(".reporting")),
            is(false)
        );
        assertThat(
            monitoringUserRole.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(mockIndexAbstraction(".kibana")),
            is(false)
        );
        assertThat(
            monitoringUserRole.indices().allowedIndicesMatcher("indices:foo").test(mockIndexAbstraction(randomAlphaOfLengthBetween(8, 24))),
            is(false)
        );
        assertThat(
            monitoringUserRole.indices().allowedIndicesMatcher(READ_CROSS_CLUSTER_NAME).test(mockIndexAbstraction("foo")),
            is(false)
        );
        assertThat(
            monitoringUserRole.indices().allowedIndicesMatcher(READ_CROSS_CLUSTER_NAME).test(mockIndexAbstraction(".reporting")),
            is(false)
        );
        assertThat(
            monitoringUserRole.indices().allowedIndicesMatcher(READ_CROSS_CLUSTER_NAME).test(mockIndexAbstraction(".kibana")),
            is(false)
        );

        final String index = ".monitoring-" + randomAlphaOfLength(randomIntBetween(0, 13));
        assertThat(monitoringUserRole.indices().allowedIndicesMatcher("indices:foo").test(mockIndexAbstraction(index)), is(false));
        assertThat(monitoringUserRole.indices().allowedIndicesMatcher("indices:bar").test(mockIndexAbstraction(index)), is(false));
        assertThat(
            monitoringUserRole.indices().allowedIndicesMatcher(TransportDeleteIndexAction.TYPE.name()).test(mockIndexAbstraction(index)),
            is(false)
        );
        assertThat(
            monitoringUserRole.indices().allowedIndicesMatcher(TransportCreateIndexAction.TYPE.name()).test(mockIndexAbstraction(index)),
            is(false)
        );
        assertThat(
            monitoringUserRole.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(mockIndexAbstraction(index)),
            is(false)
        );
        assertThat(
            monitoringUserRole.indices().allowedIndicesMatcher(TransportDeleteAction.NAME).test(mockIndexAbstraction(index)),
            is(false)
        );
        assertThat(
            monitoringUserRole.indices().allowedIndicesMatcher(TransportUpdateSettingsAction.TYPE.name()).test(mockIndexAbstraction(index)),
            is(false)
        );
        assertThat(
            monitoringUserRole.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(mockIndexAbstraction(index)),
            is(true)
        );
        assertThat(
            monitoringUserRole.indices().allowedIndicesMatcher(TransportGetAction.TYPE.name()).test(mockIndexAbstraction(index)),
            is(true)
        );
        assertThat(monitoringUserRole.indices().allowedIndicesMatcher(READ_CROSS_CLUSTER_NAME).test(mockIndexAbstraction(index)), is(true));

        assertNoAccessAllowed(monitoringUserRole, TestRestrictedIndices.SAMPLE_RESTRICTED_NAMES);
        assertNoAccessAllowed(monitoringUserRole, XPackPlugin.ASYNC_RESULTS_INDEX + randomAlphaOfLengthBetween(0, 2));

        assertThat(
            monitoringUserRole.application()
                .grants(ApplicationPrivilegeTests.createPrivilege(kibanaApplicationWithRandomIndex, "app-foo", "foo"), "*"),
            is(false)
        );
        assertThat(
            monitoringUserRole.application()
                .grants(
                    ApplicationPrivilegeTests.createPrivilege(
                        kibanaApplicationWithRandomIndex,
                        "app-reserved_monitoring",
                        allowedApplicationActionPattern
                    ),
                    "*"
                ),
            is(true)
        );

        final String otherApplication = "logstash-" + randomAlphaOfLengthBetween(8, 24);
        assertThat(
            monitoringUserRole.application().grants(ApplicationPrivilegeTests.createPrivilege(otherApplication, "app-foo", "foo"), "*"),
            is(false)
        );
        assertThat(
            monitoringUserRole.application()
                .grants(
                    ApplicationPrivilegeTests.createPrivilege(otherApplication, "app-reserved_monitoring", allowedApplicationActionPattern),
                    "*"
                ),
            is(false)
        );

        final String metricsPrefix = "metrics-";
        assertNoAccessAllowed(monitoringUserRole, metricsPrefix + "system.cpu-default");
        assertNoAccessAllowed(monitoringUserRole, metricsPrefix + "elastic_agent.filebeat-default");

        assertOnlyReadAllowed(monitoringUserRole, metricsPrefix + "elasticsearch");
        assertOnlyReadAllowed(monitoringUserRole, metricsPrefix + "elasticsearch.stack_monitoring.cluster_stats-default");
        assertOnlyReadAllowed(monitoringUserRole, metricsPrefix + "elasticsearch.ingest_pipeline-default");
        assertOnlyReadAllowed(monitoringUserRole, metricsPrefix + "kibana.stack_monitoring.stats-default");
        assertOnlyReadAllowed(monitoringUserRole, metricsPrefix + "logstash.stack_monitoring.node_stats-default");
        assertOnlyReadAllowed(monitoringUserRole, metricsPrefix + "beats.stack_monitoring.stats-default");
        assertOnlyReadAllowed(monitoringUserRole, metricsPrefix + "enterprisesearch.stack_monitoring.health-default");
    }

    public void testRemoteMonitoringAgentRole() {
        final TransportRequest request = mock(TransportRequest.class);
        final Authentication authentication = AuthenticationTestHelper.builder().build();

        RoleDescriptor roleDescriptor = ReservedRolesStore.roleDescriptor("remote_monitoring_agent");
        assertNotNull(roleDescriptor);
        assertThat(roleDescriptor.getMetadata(), hasEntry("_reserved", true));

        Role remoteMonitoringAgentRole = Role.buildFromRoleDescriptor(
            roleDescriptor,
            new FieldPermissionsCache(Settings.EMPTY),
            RESTRICTED_INDICES
        );
        assertThat(remoteMonitoringAgentRole.cluster().check(TransportClusterHealthAction.NAME, request, authentication), is(true));
        assertThat(remoteMonitoringAgentRole.cluster().check(ClusterStateAction.NAME, request, authentication), is(true));
        assertThat(remoteMonitoringAgentRole.cluster().check(TransportClusterStatsAction.TYPE.name(), request, authentication), is(true));
        assertThat(
            remoteMonitoringAgentRole.cluster().check(TransportPutIndexTemplateAction.TYPE.name(), request, authentication),
            is(true)
        );
        assertThat(
            remoteMonitoringAgentRole.cluster().check(TransportClusterRerouteAction.TYPE.name(), request, authentication),
            is(false)
        );
        assertThat(remoteMonitoringAgentRole.cluster().check(ClusterUpdateSettingsAction.NAME, request, authentication), is(false));
        assertThat(remoteMonitoringAgentRole.cluster().check(MonitoringBulkAction.NAME, request, authentication), is(false));
        assertThat(remoteMonitoringAgentRole.cluster().check(GetWatchAction.NAME, request, authentication), is(true));
        assertThat(remoteMonitoringAgentRole.cluster().check(PutWatchAction.NAME, request, authentication), is(true));
        assertThat(remoteMonitoringAgentRole.cluster().check(DeleteWatchAction.NAME, request, authentication), is(true));
        assertThat(remoteMonitoringAgentRole.cluster().check(ExecuteWatchAction.NAME, request, authentication), is(false));
        assertThat(remoteMonitoringAgentRole.cluster().check(AckWatchAction.NAME, request, authentication), is(false));
        assertThat(remoteMonitoringAgentRole.cluster().check(ActivateWatchAction.NAME, request, authentication), is(false));
        assertThat(remoteMonitoringAgentRole.cluster().check(WatcherServiceAction.NAME, request, authentication), is(false));
        assertThat(remoteMonitoringAgentRole.cluster().check(DelegatePkiAuthenticationAction.NAME, request, authentication), is(false));
        assertThat(remoteMonitoringAgentRole.cluster().check(ActivateProfileAction.NAME, request, authentication), is(false));
        assertThat(remoteMonitoringAgentRole.cluster().check(SuggestProfilesAction.NAME, request, authentication), is(false));
        assertThat(remoteMonitoringAgentRole.cluster().check(UpdateProfileDataAction.NAME, request, authentication), is(false));
        assertThat(remoteMonitoringAgentRole.cluster().check(GetProfilesAction.NAME, request, authentication), is(false));
        assertThat(remoteMonitoringAgentRole.cluster().check(ProfileHasPrivilegesAction.NAME, request, authentication), is(false));
        // ILM
        assertThat(remoteMonitoringAgentRole.cluster().check(GetLifecycleAction.NAME, request, authentication), is(true));
        assertThat(remoteMonitoringAgentRole.cluster().check(ILMActions.PUT.name(), request, authentication), is(true));

        // we get this from the cluster:monitor privilege
        assertThat(remoteMonitoringAgentRole.cluster().check(WatcherStatsAction.NAME, request, authentication), is(true));

        assertThat(remoteMonitoringAgentRole.runAs().check(randomAlphaOfLengthBetween(1, 12)), is(false));

        assertThat(
            remoteMonitoringAgentRole.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(mockIndexAbstraction("foo")),
            is(false)
        );
        assertThat(
            remoteMonitoringAgentRole.indices()
                .allowedIndicesMatcher(TransportSearchAction.TYPE.name())
                .test(mockIndexAbstraction(".reporting")),
            is(false)
        );
        assertThat(
            remoteMonitoringAgentRole.indices()
                .allowedIndicesMatcher(TransportSearchAction.TYPE.name())
                .test(mockIndexAbstraction(".kibana")),
            is(false)
        );
        assertThat(
            remoteMonitoringAgentRole.indices()
                .allowedIndicesMatcher("indices:foo")
                .test(mockIndexAbstraction(randomAlphaOfLengthBetween(8, 24))),
            is(false)
        );

        final String monitoringIndex = ".monitoring-" + randomAlphaOfLength(randomIntBetween(0, 13));
        assertThat(
            remoteMonitoringAgentRole.indices().allowedIndicesMatcher("indices:foo").test(mockIndexAbstraction(monitoringIndex)),
            is(true)
        );
        assertThat(
            remoteMonitoringAgentRole.indices().allowedIndicesMatcher("indices:bar").test(mockIndexAbstraction(monitoringIndex)),
            is(true)
        );
        assertThat(
            remoteMonitoringAgentRole.indices()
                .allowedIndicesMatcher(TransportDeleteIndexAction.TYPE.name())
                .test(mockIndexAbstraction(monitoringIndex)),
            is(true)
        );
        assertThat(
            remoteMonitoringAgentRole.indices()
                .allowedIndicesMatcher(TransportCreateIndexAction.TYPE.name())
                .test(mockIndexAbstraction(monitoringIndex)),
            is(true)
        );
        assertThat(
            remoteMonitoringAgentRole.indices()
                .allowedIndicesMatcher(TransportIndexAction.NAME)
                .test(mockIndexAbstraction(monitoringIndex)),
            is(true)
        );
        assertThat(
            remoteMonitoringAgentRole.indices()
                .allowedIndicesMatcher(TransportDeleteAction.NAME)
                .test(mockIndexAbstraction(monitoringIndex)),
            is(true)
        );
        assertThat(
            remoteMonitoringAgentRole.indices()
                .allowedIndicesMatcher(TransportUpdateSettingsAction.TYPE.name())
                .test(mockIndexAbstraction(monitoringIndex)),
            is(true)
        );
        assertThat(
            remoteMonitoringAgentRole.indices()
                .allowedIndicesMatcher(TransportSearchAction.TYPE.name())
                .test(mockIndexAbstraction(monitoringIndex)),
            is(true)
        );
        assertThat(
            remoteMonitoringAgentRole.indices()
                .allowedIndicesMatcher(TransportGetAction.TYPE.name())
                .test(mockIndexAbstraction(monitoringIndex)),
            is(true)
        );
        assertThat(
            remoteMonitoringAgentRole.indices().allowedIndicesMatcher(GetIndexAction.NAME).test(mockIndexAbstraction(monitoringIndex)),
            is(true)
        );

        final String metricbeatIndex = "metricbeat-" + randomAlphaOfLength(randomIntBetween(0, 13));
        assertThat(
            remoteMonitoringAgentRole.indices().allowedIndicesMatcher("indices:foo").test(mockIndexAbstraction(metricbeatIndex)),
            is(false)
        );
        assertThat(
            remoteMonitoringAgentRole.indices().allowedIndicesMatcher("indices:bar").test(mockIndexAbstraction(metricbeatIndex)),
            is(false)
        );
        assertThat(
            remoteMonitoringAgentRole.indices()
                .allowedIndicesMatcher(TransportDeleteIndexAction.TYPE.name())
                .test(mockIndexAbstraction(metricbeatIndex)),
            is(false)
        );
        assertThat(
            remoteMonitoringAgentRole.indices()
                .allowedIndicesMatcher(TransportCreateIndexAction.TYPE.name())
                .test(mockIndexAbstraction(metricbeatIndex)),
            is(true)
        );
        assertThat(
            remoteMonitoringAgentRole.indices()
                .allowedIndicesMatcher(TransportIndexAction.NAME)
                .test(mockIndexAbstraction(metricbeatIndex)),
            is(true)
        );
        assertThat(
            remoteMonitoringAgentRole.indices().allowedIndicesMatcher(GetIndexAction.NAME).test(mockIndexAbstraction(metricbeatIndex)),
            is(true)
        );
        assertThat(
            remoteMonitoringAgentRole.indices().allowedIndicesMatcher(GetAliasesAction.NAME).test(mockIndexAbstraction(metricbeatIndex)),
            is(true)
        );
        assertThat(
            remoteMonitoringAgentRole.indices()
                .allowedIndicesMatcher(TransportIndicesAliasesAction.NAME)
                .test(mockIndexAbstraction(metricbeatIndex)),
            is(true)
        );
        assertThat(
            remoteMonitoringAgentRole.indices().allowedIndicesMatcher(RolloverAction.NAME).test(mockIndexAbstraction(metricbeatIndex)),
            is(true)
        );
        assertThat(
            remoteMonitoringAgentRole.indices()
                .allowedIndicesMatcher(IndicesSegmentsAction.NAME)
                .test(mockIndexAbstraction(metricbeatIndex)),
            is(false)
        );
        assertThat(
            remoteMonitoringAgentRole.indices()
                .allowedIndicesMatcher(RemoveIndexLifecyclePolicyAction.NAME)
                .test(mockIndexAbstraction(metricbeatIndex)),
            is(false)
        );
        assertThat(
            remoteMonitoringAgentRole.indices()
                .allowedIndicesMatcher(TransportDeleteAction.NAME)
                .test(mockIndexAbstraction(metricbeatIndex)),
            is(false)
        );
        assertThat(
            remoteMonitoringAgentRole.indices()
                .allowedIndicesMatcher(TransportUpdateSettingsAction.TYPE.name())
                .test(mockIndexAbstraction(metricbeatIndex)),
            is(false)
        );
        assertThat(
            remoteMonitoringAgentRole.indices()
                .allowedIndicesMatcher(TransportSearchAction.TYPE.name())
                .test(mockIndexAbstraction(metricbeatIndex)),
            is(false)
        );
        assertThat(
            remoteMonitoringAgentRole.indices()
                .allowedIndicesMatcher(TransportGetAction.TYPE.name())
                .test(mockIndexAbstraction(metricbeatIndex)),
            is(false)
        );

        assertNoAccessAllowed(remoteMonitoringAgentRole, TestRestrictedIndices.SAMPLE_RESTRICTED_NAMES);
        assertNoAccessAllowed(remoteMonitoringAgentRole, XPackPlugin.ASYNC_RESULTS_INDEX + randomAlphaOfLengthBetween(0, 2));
    }

    public void testRemoteMonitoringCollectorRole() {
        final TransportRequest request = mock(TransportRequest.class);
        final Authentication authentication = AuthenticationTestHelper.builder().build();

        RoleDescriptor roleDescriptor = ReservedRolesStore.roleDescriptor("remote_monitoring_collector");
        assertNotNull(roleDescriptor);
        assertThat(roleDescriptor.getMetadata(), hasEntry("_reserved", true));

        Role remoteMonitoringCollectorRole = Role.buildFromRoleDescriptor(
            roleDescriptor,
            new FieldPermissionsCache(Settings.EMPTY),
            RESTRICTED_INDICES
        );
        assertThat(remoteMonitoringCollectorRole.cluster().check(TransportClusterHealthAction.NAME, request, authentication), is(true));
        assertThat(remoteMonitoringCollectorRole.cluster().check(ClusterStateAction.NAME, request, authentication), is(true));
        assertThat(
            remoteMonitoringCollectorRole.cluster().check(TransportClusterStatsAction.TYPE.name(), request, authentication),
            is(true)
        );
        assertThat(remoteMonitoringCollectorRole.cluster().check(GetIndexTemplatesAction.NAME, request, authentication), is(true));
        assertThat(
            remoteMonitoringCollectorRole.cluster().check(TransportPutIndexTemplateAction.TYPE.name(), request, authentication),
            is(false)
        );
        assertThat(
            remoteMonitoringCollectorRole.cluster().check(TransportDeleteIndexTemplateAction.TYPE.name(), request, authentication),
            is(false)
        );
        assertThat(
            remoteMonitoringCollectorRole.cluster().check(TransportClusterRerouteAction.TYPE.name(), request, authentication),
            is(false)
        );
        assertThat(remoteMonitoringCollectorRole.cluster().check(ClusterUpdateSettingsAction.NAME, request, authentication), is(false));
        assertThat(remoteMonitoringCollectorRole.cluster().check(MonitoringBulkAction.NAME, request, authentication), is(false));
        assertThat(remoteMonitoringCollectorRole.cluster().check(DelegatePkiAuthenticationAction.NAME, request, authentication), is(false));

        assertThat(remoteMonitoringCollectorRole.runAs().check(randomAlphaOfLengthBetween(1, 12)), is(false));

        assertThat(
            remoteMonitoringCollectorRole.indices().allowedIndicesMatcher(RecoveryAction.NAME).test(mockIndexAbstraction("foo")),
            is(true)
        );
        assertThat(
            remoteMonitoringCollectorRole.indices()
                .allowedIndicesMatcher(TransportSearchAction.TYPE.name())
                .test(mockIndexAbstraction("foo")),
            is(false)
        );
        assertThat(
            remoteMonitoringCollectorRole.indices()
                .allowedIndicesMatcher(TransportSearchAction.TYPE.name())
                .test(mockIndexAbstraction(".reporting")),
            is(false)
        );
        assertThat(
            remoteMonitoringCollectorRole.indices()
                .allowedIndicesMatcher(TransportSearchAction.TYPE.name())
                .test(mockIndexAbstraction(".kibana")),
            is(true)
        );
        assertThat(
            remoteMonitoringCollectorRole.indices()
                .allowedIndicesMatcher(TransportGetAction.TYPE.name())
                .test(mockIndexAbstraction(".kibana")),
            is(true)
        );
        assertThat(
            remoteMonitoringCollectorRole.indices()
                .allowedIndicesMatcher("indices:foo")
                .test(mockIndexAbstraction(randomAlphaOfLengthBetween(8, 24))),
            is(false)
        );

        Arrays.asList(
            ".monitoring-" + randomAlphaOfLength(randomIntBetween(0, 13)),
            "metricbeat-" + randomAlphaOfLength(randomIntBetween(0, 13))
        ).forEach((index) -> {
            logger.info("index name [{}]", index);
            assertThat(
                remoteMonitoringCollectorRole.indices().allowedIndicesMatcher("indices:foo").test(mockIndexAbstraction(index)),
                is(false)
            );
            assertThat(
                remoteMonitoringCollectorRole.indices().allowedIndicesMatcher("indices:bar").test(mockIndexAbstraction(index)),
                is(false)
            );
            assertThat(
                remoteMonitoringCollectorRole.indices()
                    .allowedIndicesMatcher(TransportDeleteIndexAction.TYPE.name())
                    .test(mockIndexAbstraction(index)),
                is(false)
            );
            assertThat(
                remoteMonitoringCollectorRole.indices()
                    .allowedIndicesMatcher(TransportCreateIndexAction.TYPE.name())
                    .test(mockIndexAbstraction(index)),
                is(false)
            );
            assertThat(
                remoteMonitoringCollectorRole.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(mockIndexAbstraction(index)),
                is(false)
            );
            assertThat(
                remoteMonitoringCollectorRole.indices().allowedIndicesMatcher(GetIndexAction.NAME).test(mockIndexAbstraction(index)),
                is(false)
            );
            assertThat(
                remoteMonitoringCollectorRole.indices().allowedIndicesMatcher(GetAliasesAction.NAME).test(mockIndexAbstraction(index)),
                is(false)
            );
            assertThat(
                remoteMonitoringCollectorRole.indices()
                    .allowedIndicesMatcher(RemoveIndexLifecyclePolicyAction.NAME)
                    .test(mockIndexAbstraction(index)),
                is(false)
            );
            assertThat(
                remoteMonitoringCollectorRole.indices().allowedIndicesMatcher(TransportDeleteAction.NAME).test(mockIndexAbstraction(index)),
                is(false)
            );
            assertThat(
                remoteMonitoringCollectorRole.indices()
                    .allowedIndicesMatcher(TransportUpdateSettingsAction.TYPE.name())
                    .test(mockIndexAbstraction(index)),
                is(false)
            );
            assertThat(
                remoteMonitoringCollectorRole.indices()
                    .allowedIndicesMatcher(TransportSearchAction.TYPE.name())
                    .test(mockIndexAbstraction(index)),
                is(false)
            );
            assertThat(
                remoteMonitoringCollectorRole.indices()
                    .allowedIndicesMatcher(TransportGetAction.TYPE.name())
                    .test(mockIndexAbstraction(index)),
                is(false)
            );
            assertThat(
                remoteMonitoringCollectorRole.indices().allowedIndicesMatcher(GetIndexAction.NAME).test(mockIndexAbstraction(index)),
                is(false)
            );
        });

        // These tests might need to change if we add new non-security restricted indices that the monitoring user isn't supposed to see
        // (but ideally, the monitoring user should see all indices).
        assertThat(
            remoteMonitoringCollectorRole.indices()
                .allowedIndicesMatcher(GetSettingsAction.NAME)
                .test(mockIndexAbstraction(randomFrom(TestRestrictedIndices.SAMPLE_RESTRICTED_NAMES))),
            is(true)
        );
        assertThat(
            remoteMonitoringCollectorRole.indices()
                .allowedIndicesMatcher(GetSettingsAction.NAME)
                .test(mockIndexAbstraction(XPackPlugin.ASYNC_RESULTS_INDEX + randomAlphaOfLengthBetween(0, 2))),
            is(true)
        );
        assertThat(
            remoteMonitoringCollectorRole.indices()
                .allowedIndicesMatcher(TransportIndicesShardStoresAction.TYPE.name())
                .test(mockIndexAbstraction(randomFrom(TestRestrictedIndices.SAMPLE_RESTRICTED_NAMES))),
            is(true)
        );
        assertThat(
            remoteMonitoringCollectorRole.indices()
                .allowedIndicesMatcher(TransportIndicesShardStoresAction.TYPE.name())
                .test(mockIndexAbstraction(XPackPlugin.ASYNC_RESULTS_INDEX + randomAlphaOfLengthBetween(0, 2))),
            is(true)
        );
        assertThat(
            remoteMonitoringCollectorRole.indices()
                .allowedIndicesMatcher(RecoveryAction.NAME)
                .test(mockIndexAbstraction(randomFrom(TestRestrictedIndices.SAMPLE_RESTRICTED_NAMES))),
            is(true)
        );
        assertThat(
            remoteMonitoringCollectorRole.indices()
                .allowedIndicesMatcher(RecoveryAction.NAME)
                .test(mockIndexAbstraction(XPackPlugin.ASYNC_RESULTS_INDEX + randomAlphaOfLengthBetween(0, 2))),
            is(true)
        );
        assertThat(
            remoteMonitoringCollectorRole.indices()
                .allowedIndicesMatcher(IndicesStatsAction.NAME)
                .test(mockIndexAbstraction(randomFrom(TestRestrictedIndices.SAMPLE_RESTRICTED_NAMES))),
            is(true)
        );
        assertThat(
            remoteMonitoringCollectorRole.indices()
                .allowedIndicesMatcher(IndicesStatsAction.NAME)
                .test(mockIndexAbstraction(XPackPlugin.ASYNC_RESULTS_INDEX + randomAlphaOfLengthBetween(0, 2))),
            is(true)
        );
        assertThat(
            remoteMonitoringCollectorRole.indices()
                .allowedIndicesMatcher(IndicesSegmentsAction.NAME)
                .test(mockIndexAbstraction(randomFrom(TestRestrictedIndices.SAMPLE_RESTRICTED_NAMES))),
            is(true)
        );
        assertThat(
            remoteMonitoringCollectorRole.indices()
                .allowedIndicesMatcher(IndicesSegmentsAction.NAME)
                .test(mockIndexAbstraction(XPackPlugin.ASYNC_RESULTS_INDEX + randomAlphaOfLengthBetween(0, 2))),
            is(true)
        );

        assertThat(
            remoteMonitoringCollectorRole.indices()
                .allowedIndicesMatcher(TransportSearchAction.TYPE.name())
                .test(mockIndexAbstraction(randomFrom(TestRestrictedIndices.SAMPLE_RESTRICTED_NAMES))),
            is(false)
        );
        assertThat(
            remoteMonitoringCollectorRole.indices()
                .allowedIndicesMatcher(TransportSearchAction.TYPE.name())
                .test(mockIndexAbstraction(XPackPlugin.ASYNC_RESULTS_INDEX + randomAlphaOfLengthBetween(0, 2))),
            is(false)
        );
        assertThat(
            remoteMonitoringCollectorRole.indices()
                .allowedIndicesMatcher(TransportGetAction.TYPE.name())
                .test(mockIndexAbstraction(randomFrom(TestRestrictedIndices.SAMPLE_RESTRICTED_NAMES))),
            is(false)
        );
        assertThat(
            remoteMonitoringCollectorRole.indices()
                .allowedIndicesMatcher(TransportGetAction.TYPE.name())
                .test(mockIndexAbstraction(XPackPlugin.ASYNC_RESULTS_INDEX + randomAlphaOfLengthBetween(0, 2))),
            is(false)
        );
        assertThat(
            remoteMonitoringCollectorRole.indices()
                .allowedIndicesMatcher(TransportDeleteAction.NAME)
                .test(mockIndexAbstraction(randomFrom(TestRestrictedIndices.SAMPLE_RESTRICTED_NAMES))),
            is(false)
        );
        assertThat(
            remoteMonitoringCollectorRole.indices()
                .allowedIndicesMatcher(TransportDeleteAction.NAME)
                .test(mockIndexAbstraction(XPackPlugin.ASYNC_RESULTS_INDEX + randomAlphaOfLengthBetween(0, 2))),
            is(false)
        );
        assertThat(
            remoteMonitoringCollectorRole.indices()
                .allowedIndicesMatcher(TransportIndexAction.NAME)
                .test(mockIndexAbstraction(randomFrom(TestRestrictedIndices.SAMPLE_RESTRICTED_NAMES))),
            is(false)
        );
        assertThat(
            remoteMonitoringCollectorRole.indices()
                .allowedIndicesMatcher(TransportIndexAction.NAME)
                .test(mockIndexAbstraction(XPackPlugin.ASYNC_RESULTS_INDEX + randomAlphaOfLengthBetween(0, 2))),
            is(false)
        );

        assertMonitoringOnRestrictedIndices(remoteMonitoringCollectorRole);

        assertNoAccessAllowed(remoteMonitoringCollectorRole, TestRestrictedIndices.SAMPLE_RESTRICTED_NAMES);
        assertNoAccessAllowed(remoteMonitoringCollectorRole, XPackPlugin.ASYNC_RESULTS_INDEX + randomAlphaOfLengthBetween(0, 2));
    }

    private void assertMonitoringOnRestrictedIndices(Role role) {
        final Settings indexSettings = Settings.builder().put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current()).build();
        final String internalSecurityIndex = randomFrom(
            TestRestrictedIndices.INTERNAL_SECURITY_MAIN_INDEX_6,
            TestRestrictedIndices.INTERNAL_SECURITY_MAIN_INDEX_7
        );
        final ProjectMetadata projectMetadata = ProjectMetadata.builder(randomProjectIdOrDefault())
            .put(
                new IndexMetadata.Builder(internalSecurityIndex).settings(indexSettings)
                    .numberOfShards(1)
                    .numberOfReplicas(0)
                    .putAlias(new AliasMetadata.Builder(TestRestrictedIndices.SECURITY_MAIN_ALIAS).build())
                    .build(),
                true
            )
            .build();
        final FieldPermissionsCache fieldPermissionsCache = new FieldPermissionsCache(Settings.EMPTY);
        final List<String> indexMonitoringActionNamesList = Arrays.asList(
            IndicesStatsAction.NAME,
            IndicesSegmentsAction.NAME,
            GetSettingsAction.NAME,
            TransportIndicesShardStoresAction.TYPE.name(),
            RecoveryAction.NAME
        );
        for (final String indexMonitoringActionName : indexMonitoringActionNamesList) {
            String asyncSearchIndex = XPackPlugin.ASYNC_RESULTS_INDEX + randomAlphaOfLengthBetween(0, 2);
            final IndicesAccessControl iac = role.indices()
                .authorize(
                    indexMonitoringActionName,
                    Sets.newHashSet(internalSecurityIndex, TestRestrictedIndices.SECURITY_MAIN_ALIAS, asyncSearchIndex),
                    projectMetadata,
                    fieldPermissionsCache
                );
            assertThat(iac.hasIndexPermissions(internalSecurityIndex), is(true));
            assertThat(iac.hasIndexPermissions(TestRestrictedIndices.SECURITY_MAIN_ALIAS), is(true));
            assertThat(iac.hasIndexPermissions(asyncSearchIndex), is(true));
        }
    }

    public void testReportingUserRole() {
        final TransportRequest request = mock(TransportRequest.class);
        final Authentication authentication = AuthenticationTestHelper.builder().build();

        RoleDescriptor roleDescriptor = ReservedRolesStore.roleDescriptor("reporting_user");
        assertNotNull(roleDescriptor);
        assertThat(roleDescriptor.getMetadata(), hasEntry("_reserved", true));
        assertThat(roleDescriptor.getMetadata(), hasEntry("_deprecated", true));

        final String applicationName = "kibana-.kibana";

        final Set<String> applicationPrivilegeNames = Set.of("reserved_reporting_user");

        final Set<String> allowedApplicationActionPatterns = Set.of(
            "login:",
            "app:discover",
            "app:canvas",
            "app:kibana",
            "ui:catalogue/canvas",
            "ui:navLinks/canvas",
            "ui:catalogue/discover",
            "ui:navLinks/discover",
            "ui:navLinks/kibana",
            "saved_object:index-pattern/*",
            "saved_object:search/*",
            "saved_object:query/*",
            "saved_object:config/*",
            "saved_object:config/get",
            "saved_object:config/find",
            "saved_object:config-global/*",
            "saved_object:telemetry/*",
            "saved_object:canvas-workpad/*",
            "saved_object:canvas-element/*",
            "saved_object:url/*",
            "ui:discover/show"
        );

        final List<ApplicationPrivilegeDescriptor> applicationPrivilegeDescriptors = new ArrayList<>();
        for (String appPrivilegeName : applicationPrivilegeNames) {
            applicationPrivilegeDescriptors.add(
                new ApplicationPrivilegeDescriptor(applicationName, appPrivilegeName, allowedApplicationActionPatterns, Map.of())
            );
        }

        Role reportingUserRole = Role.buildFromRoleDescriptor(
            roleDescriptor,
            new FieldPermissionsCache(Settings.EMPTY),
            RESTRICTED_INDICES,
            applicationPrivilegeDescriptors
        );
        assertThat(reportingUserRole.cluster().check(TransportClusterHealthAction.NAME, request, authentication), is(false));
        assertThat(reportingUserRole.cluster().check(ClusterStateAction.NAME, request, authentication), is(false));
        assertThat(reportingUserRole.cluster().check(TransportClusterStatsAction.TYPE.name(), request, authentication), is(false));
        assertThat(reportingUserRole.cluster().check(TransportPutIndexTemplateAction.TYPE.name(), request, authentication), is(false));
        assertThat(reportingUserRole.cluster().check(TransportClusterRerouteAction.TYPE.name(), request, authentication), is(false));
        assertThat(reportingUserRole.cluster().check(ClusterUpdateSettingsAction.NAME, request, authentication), is(false));
        assertThat(reportingUserRole.cluster().check(MonitoringBulkAction.NAME, request, authentication), is(false));
        assertThat(reportingUserRole.cluster().check(DelegatePkiAuthenticationAction.NAME, request, authentication), is(false));

        assertThat(reportingUserRole.runAs().check(randomAlphaOfLengthBetween(1, 12)), is(false));

        assertThat(
            reportingUserRole.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(mockIndexAbstraction("foo")),
            is(false)
        );
        assertThat(
            reportingUserRole.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(mockIndexAbstraction(".reporting")),
            is(false)
        );
        assertThat(
            reportingUserRole.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(mockIndexAbstraction(".kibana")),
            is(false)
        );
        assertThat(
            reportingUserRole.indices().allowedIndicesMatcher("indices:foo").test(mockIndexAbstraction(randomAlphaOfLengthBetween(8, 24))),
            is(false)
        );

        final String index = ".reporting-" + randomAlphaOfLength(randomIntBetween(0, 13));
        assertThat(reportingUserRole.indices().allowedIndicesMatcher("indices:foo").test(mockIndexAbstraction(index)), is(false));
        assertThat(reportingUserRole.indices().allowedIndicesMatcher("indices:bar").test(mockIndexAbstraction(index)), is(false));
        assertThat(
            reportingUserRole.indices().allowedIndicesMatcher(TransportDeleteIndexAction.TYPE.name()).test(mockIndexAbstraction(index)),
            is(false)
        );
        assertThat(
            reportingUserRole.indices().allowedIndicesMatcher(TransportCreateIndexAction.TYPE.name()).test(mockIndexAbstraction(index)),
            is(false)
        );
        assertThat(
            reportingUserRole.indices().allowedIndicesMatcher(TransportUpdateSettingsAction.TYPE.name()).test(mockIndexAbstraction(index)),
            is(false)
        );
        assertThat(
            reportingUserRole.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(mockIndexAbstraction(index)),
            is(false)
        );
        assertThat(
            reportingUserRole.indices().allowedIndicesMatcher(TransportGetAction.TYPE.name()).test(mockIndexAbstraction(index)),
            is(false)
        );
        assertThat(
            reportingUserRole.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(mockIndexAbstraction(index)),
            is(false)
        );
        assertThat(
            reportingUserRole.indices().allowedIndicesMatcher(TransportUpdateAction.NAME).test(mockIndexAbstraction(index)),
            is(false)
        );
        assertThat(
            reportingUserRole.indices().allowedIndicesMatcher(TransportDeleteAction.NAME).test(mockIndexAbstraction(index)),
            is(false)
        );
        assertThat(
            reportingUserRole.indices().allowedIndicesMatcher(TransportBulkAction.NAME).test(mockIndexAbstraction(index)),
            is(false)
        );

        assertNoAccessAllowed(reportingUserRole, TestRestrictedIndices.SAMPLE_RESTRICTED_NAMES);
        assertNoAccessAllowed(reportingUserRole, XPackPlugin.ASYNC_RESULTS_INDEX + randomAlphaOfLengthBetween(0, 2));

        applicationPrivilegeNames.forEach(appPrivilege -> {
            assertThat(
                reportingUserRole.application()
                    .grants(
                        ApplicationPrivilegeTests.createPrivilege(
                            applicationName,
                            appPrivilege,
                            allowedApplicationActionPatterns.toArray(new String[0])
                        ),
                        "*"
                    ),
                is(true)
            );
        });
        assertThat(
            reportingUserRole.application()
                .grants(
                    ApplicationPrivilegeTests.createPrivilege(
                        "kibana-.*",
                        "feature_random.minimal_read",
                        allowedApplicationActionPatterns.toArray(new String[0])
                    ),
                    "*"
                ),
            is(false)
        );
    }

    public void testSuperuserRole() {
        final TransportRequest request = mock(TransportRequest.class);
        final Authentication authentication = AuthenticationTestHelper.builder().build();

        RoleDescriptor roleDescriptor = ReservedRolesStore.roleDescriptor("superuser");
        assertNotNull(roleDescriptor);
        assertThat(roleDescriptor.getMetadata(), hasEntry("_reserved", true));

        Role superuserRole = Role.buildFromRoleDescriptor(roleDescriptor, new FieldPermissionsCache(Settings.EMPTY), RESTRICTED_INDICES);
        assertThat(superuserRole.cluster().check(TransportClusterHealthAction.NAME, request, authentication), is(true));
        assertThat(superuserRole.cluster().check(ClusterUpdateSettingsAction.NAME, request, authentication), is(true));
        assertThat(superuserRole.cluster().check(PutUserAction.NAME, request, authentication), is(true));
        assertThat(superuserRole.cluster().check(PutRoleAction.NAME, request, authentication), is(true));
        assertThat(superuserRole.cluster().check(TransportPutIndexTemplateAction.TYPE.name(), request, authentication), is(true));
        assertThat(superuserRole.cluster().check(DelegatePkiAuthenticationAction.NAME, request, authentication), is(true));
        assertThat(superuserRole.cluster().check("internal:admin/foo", request, authentication), is(false));
        assertThat(
            superuserRole.cluster().check(UpdateProfileDataAction.NAME, mock(UpdateProfileDataRequest.class), authentication),
            is(true)
        );
        assertThat(superuserRole.cluster().check(GetProfilesAction.NAME, mock(UpdateProfileDataRequest.class), authentication), is(true));
        assertThat(superuserRole.cluster().check(SuggestProfilesAction.NAME, mock(SuggestProfilesRequest.class), authentication), is(true));
        assertThat(superuserRole.cluster().check(ActivateProfileAction.NAME, mock(ActivateProfileRequest.class), authentication), is(true));

        final Settings indexSettings = Settings.builder().put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current()).build();
        final String internalSecurityIndex = randomFrom(
            TestRestrictedIndices.INTERNAL_SECURITY_MAIN_INDEX_6,
            TestRestrictedIndices.INTERNAL_SECURITY_MAIN_INDEX_7
        );
        final var metadata = ProjectMetadata.builder(randomProjectIdOrDefault())
            .put(new IndexMetadata.Builder("a1").settings(indexSettings).numberOfShards(1).numberOfReplicas(0).build(), true)
            .put(new IndexMetadata.Builder("a2").settings(indexSettings).numberOfShards(1).numberOfReplicas(0).build(), true)
            .put(new IndexMetadata.Builder("aaaaaa").settings(indexSettings).numberOfShards(1).numberOfReplicas(0).build(), true)
            .put(new IndexMetadata.Builder("bbbbb").settings(indexSettings).numberOfShards(1).numberOfReplicas(0).build(), true)
            .put(
                new IndexMetadata.Builder("b").settings(indexSettings)
                    .numberOfShards(1)
                    .numberOfReplicas(0)
                    .putAlias(new AliasMetadata.Builder("ab").build())
                    .putAlias(new AliasMetadata.Builder("ba").build())
                    .build(),
                true
            )
            .put(
                new IndexMetadata.Builder(internalSecurityIndex).settings(indexSettings)
                    .numberOfShards(1)
                    .numberOfReplicas(0)
                    .putAlias(new AliasMetadata.Builder(TestRestrictedIndices.SECURITY_MAIN_ALIAS).build())
                    .build(),
                true
            )
            .build();

        FieldPermissionsCache fieldPermissionsCache = new FieldPermissionsCache(Settings.EMPTY);
        IndicesAccessControl iac = superuserRole.indices()
            .authorize(TransportSearchAction.TYPE.name(), Sets.newHashSet("a1", "ba"), metadata, fieldPermissionsCache);
        assertThat(iac.hasIndexPermissions("a1"), is(true));
        assertThat(iac.hasIndexPermissions("b"), is(true));
        iac = superuserRole.indices()
            .authorize(TransportDeleteIndexAction.TYPE.name(), Sets.newHashSet("a1", "ba"), metadata, fieldPermissionsCache);
        assertThat(iac.hasIndexPermissions("a1"), is(true));
        assertThat(iac.hasIndexPermissions("b"), is(true));
        iac = superuserRole.indices().authorize(TransportIndexAction.NAME, Sets.newHashSet("a2", "ba"), metadata, fieldPermissionsCache);
        assertThat(iac.hasIndexPermissions("a2"), is(true));
        assertThat(iac.hasIndexPermissions("b"), is(true));
        iac = superuserRole.indices()
            .authorize(TransportUpdateSettingsAction.TYPE.name(), Sets.newHashSet("aaaaaa", "ba"), metadata, fieldPermissionsCache);
        assertThat(iac.hasIndexPermissions("aaaaaa"), is(true));
        assertThat(iac.hasIndexPermissions("b"), is(true));

        // Read security indices => allowed
        iac = superuserRole.indices()
            .authorize(
                randomFrom(TransportSearchAction.TYPE.name(), GetIndexAction.NAME),
                Sets.newHashSet(TestRestrictedIndices.SECURITY_MAIN_ALIAS),
                metadata,
                fieldPermissionsCache
            );
        assertThat("For " + iac, iac.hasIndexPermissions(TestRestrictedIndices.SECURITY_MAIN_ALIAS), is(true));
        assertThat("For " + iac, iac.hasIndexPermissions(internalSecurityIndex), is(true));

        // Write security indices => denied
        iac = superuserRole.indices()
            .authorize(
                randomFrom(TransportIndexAction.NAME, TransportDeleteIndexAction.TYPE.name()),
                Sets.newHashSet(TestRestrictedIndices.SECURITY_MAIN_ALIAS),
                metadata,
                fieldPermissionsCache
            );
        assertThat("For " + iac, iac.hasIndexPermissions(TestRestrictedIndices.SECURITY_MAIN_ALIAS), is(false));
        assertThat("For " + iac, iac.hasIndexPermissions(internalSecurityIndex), is(false));

        assertTrue(superuserRole.indices().check(TransportSearchAction.TYPE.name()));
        assertFalse(superuserRole.indices().check("unknown"));

        assertThat(superuserRole.runAs().check(randomAlphaOfLengthBetween(1, 30)), is(true));

        // Read security indices => allowed
        assertThat(
            superuserRole.indices()
                .allowedIndicesMatcher(randomFrom(TransportGetAction.TYPE.name(), IndicesStatsAction.NAME))
                .test(mockIndexAbstraction(TestRestrictedIndices.SECURITY_MAIN_ALIAS)),
            is(true)
        );
        assertThat(
            superuserRole.indices()
                .allowedIndicesMatcher(randomFrom(TransportGetAction.TYPE.name(), IndicesStatsAction.NAME))
                .test(mockIndexAbstraction(internalSecurityIndex)),
            is(true)
        );

        // Write security indices => denied
        assertThat(
            superuserRole.indices()
                .allowedIndicesMatcher(randomFrom(TransportIndexAction.NAME, TransportDeleteIndexAction.TYPE.name()))
                .test(mockIndexAbstraction(TestRestrictedIndices.SECURITY_MAIN_ALIAS)),
            is(false)
        );
        assertThat(
            superuserRole.indices()
                .allowedIndicesMatcher(randomFrom(TransportIndexAction.NAME, TransportDeleteIndexAction.TYPE.name()))
                .test(mockIndexAbstraction(internalSecurityIndex)),
            is(false)
        );
        assertThat(
            superuserRole.remoteCluster().collapseAndRemoveUnsupportedPrivileges("*", TransportVersion.current()),
            equalTo(RemoteClusterPermissions.getSupportedRemoteClusterPermissions().toArray(new String[0]))
        );
    }

    public void testLogstashSystemRole() {
        final TransportRequest request = mock(TransportRequest.class);
        final Authentication authentication = AuthenticationTestHelper.builder().build();

        RoleDescriptor roleDescriptor = ReservedRolesStore.roleDescriptor("logstash_system");
        assertNotNull(roleDescriptor);
        assertThat(roleDescriptor.getMetadata(), hasEntry("_reserved", true));

        Role logstashSystemRole = Role.buildFromRoleDescriptor(
            roleDescriptor,
            new FieldPermissionsCache(Settings.EMPTY),
            RESTRICTED_INDICES
        );
        assertThat(logstashSystemRole.cluster().check(TransportClusterHealthAction.NAME, request, authentication), is(true));
        assertThat(logstashSystemRole.cluster().check(ClusterStateAction.NAME, request, authentication), is(true));
        assertThat(logstashSystemRole.cluster().check(TransportClusterStatsAction.TYPE.name(), request, authentication), is(true));
        assertThat(logstashSystemRole.cluster().check(TransportPutIndexTemplateAction.TYPE.name(), request, authentication), is(false));
        assertThat(logstashSystemRole.cluster().check(TransportClusterRerouteAction.TYPE.name(), request, authentication), is(false));
        assertThat(logstashSystemRole.cluster().check(ClusterUpdateSettingsAction.NAME, request, authentication), is(false));
        assertThat(logstashSystemRole.cluster().check(DelegatePkiAuthenticationAction.NAME, request, authentication), is(false));
        assertThat(logstashSystemRole.cluster().check(MonitoringBulkAction.NAME, request, authentication), is(true));

        assertThat(logstashSystemRole.runAs().check(randomAlphaOfLengthBetween(1, 30)), is(false));

        assertThat(
            logstashSystemRole.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(mockIndexAbstraction("foo")),
            is(false)
        );
        assertThat(
            logstashSystemRole.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(mockIndexAbstraction(".reporting")),
            is(false)
        );
        assertThat(
            logstashSystemRole.indices().allowedIndicesMatcher("indices:foo").test(mockIndexAbstraction(randomAlphaOfLengthBetween(8, 24))),
            is(false)
        );

        assertNoAccessAllowed(logstashSystemRole, TestRestrictedIndices.SAMPLE_RESTRICTED_NAMES);
        assertNoAccessAllowed(logstashSystemRole, XPackPlugin.ASYNC_RESULTS_INDEX + randomAlphaOfLengthBetween(0, 2));
    }

    public void testBeatsAdminRole() {
        final TransportRequest request = mock(TransportRequest.class);
        final Authentication authentication = AuthenticationTestHelper.builder().build();

        final RoleDescriptor roleDescriptor = ReservedRolesStore.roleDescriptor("beats_admin");
        assertNotNull(roleDescriptor);
        assertThat(roleDescriptor.getMetadata(), hasEntry("_reserved", true));

        final Role beatsAdminRole = Role.buildFromRoleDescriptor(
            roleDescriptor,
            new FieldPermissionsCache(Settings.EMPTY),
            RESTRICTED_INDICES
        );
        assertThat(beatsAdminRole.cluster().check(TransportClusterHealthAction.NAME, request, authentication), is(false));
        assertThat(beatsAdminRole.cluster().check(ClusterStateAction.NAME, request, authentication), is(false));
        assertThat(beatsAdminRole.cluster().check(TransportClusterStatsAction.TYPE.name(), request, authentication), is(false));
        assertThat(beatsAdminRole.cluster().check(TransportPutIndexTemplateAction.TYPE.name(), request, authentication), is(false));
        assertThat(beatsAdminRole.cluster().check(TransportClusterRerouteAction.TYPE.name(), request, authentication), is(false));
        assertThat(beatsAdminRole.cluster().check(ClusterUpdateSettingsAction.NAME, request, authentication), is(false));
        assertThat(beatsAdminRole.cluster().check(MonitoringBulkAction.NAME, request, authentication), is(false));
        assertThat(beatsAdminRole.cluster().check(DelegatePkiAuthenticationAction.NAME, request, authentication), is(false));
        assertThat(beatsAdminRole.cluster().check(ActivateProfileAction.NAME, request, authentication), is(false));
        assertThat(beatsAdminRole.cluster().check(SuggestProfilesAction.NAME, request, authentication), is(false));
        assertThat(beatsAdminRole.cluster().check(UpdateProfileDataAction.NAME, request, authentication), is(false));
        assertThat(beatsAdminRole.cluster().check(GetProfilesAction.NAME, request, authentication), is(false));
        assertThat(beatsAdminRole.cluster().check(ProfileHasPrivilegesAction.NAME, request, authentication), is(false));

        assertThat(beatsAdminRole.runAs().check(randomAlphaOfLengthBetween(1, 30)), is(false));

        assertThat(
            beatsAdminRole.indices().allowedIndicesMatcher("indices:foo").test(mockIndexAbstraction(randomAlphaOfLengthBetween(8, 24))),
            is(false)
        );

        final String index = ".management-beats";
        logger.info("index name [{}]", index);
        assertThat(beatsAdminRole.indices().allowedIndicesMatcher("indices:foo").test(mockIndexAbstraction(index)), is(true));
        assertThat(beatsAdminRole.indices().allowedIndicesMatcher("indices:bar").test(mockIndexAbstraction(index)), is(true));
        assertThat(
            beatsAdminRole.indices().allowedIndicesMatcher(TransportDeleteIndexAction.TYPE.name()).test(mockIndexAbstraction(index)),
            is(true)
        );
        assertThat(
            beatsAdminRole.indices().allowedIndicesMatcher(TransportCreateIndexAction.TYPE.name()).test(mockIndexAbstraction(index)),
            is(true)
        );
        assertThat(beatsAdminRole.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(mockIndexAbstraction(index)), is(true));
        assertThat(beatsAdminRole.indices().allowedIndicesMatcher(TransportDeleteAction.NAME).test(mockIndexAbstraction(index)), is(true));
        assertThat(
            beatsAdminRole.indices().allowedIndicesMatcher(TransportUpdateSettingsAction.TYPE.name()).test(mockIndexAbstraction(index)),
            is(true)
        );
        assertThat(
            beatsAdminRole.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(mockIndexAbstraction(index)),
            is(true)
        );
        assertThat(
            beatsAdminRole.indices().allowedIndicesMatcher(TransportMultiSearchAction.TYPE.name()).test(mockIndexAbstraction(index)),
            is(true)
        );
        assertThat(
            beatsAdminRole.indices().allowedIndicesMatcher(TransportGetAction.TYPE.name()).test(mockIndexAbstraction(index)),
            is(true)
        );

        assertNoAccessAllowed(beatsAdminRole, TestRestrictedIndices.SAMPLE_RESTRICTED_NAMES);
        assertNoAccessAllowed(beatsAdminRole, XPackPlugin.ASYNC_RESULTS_INDEX + randomAlphaOfLengthBetween(0, 2));
    }

    public void testBeatsSystemRole() {
        final TransportRequest request = mock(TransportRequest.class);
        final Authentication authentication = AuthenticationTestHelper.builder().build();

        RoleDescriptor roleDescriptor = ReservedRolesStore.roleDescriptor(UsernamesField.BEATS_ROLE);
        assertNotNull(roleDescriptor);
        assertThat(roleDescriptor.getMetadata(), hasEntry("_reserved", true));

        Role beatsSystemRole = Role.buildFromRoleDescriptor(roleDescriptor, new FieldPermissionsCache(Settings.EMPTY), RESTRICTED_INDICES);
        assertThat(beatsSystemRole.cluster().check(TransportClusterHealthAction.NAME, request, authentication), is(true));
        assertThat(beatsSystemRole.cluster().check(ClusterStateAction.NAME, request, authentication), is(true));
        assertThat(beatsSystemRole.cluster().check(TransportClusterStatsAction.TYPE.name(), request, authentication), is(true));
        assertThat(beatsSystemRole.cluster().check(TransportPutIndexTemplateAction.TYPE.name(), request, authentication), is(false));
        assertThat(beatsSystemRole.cluster().check(TransportClusterRerouteAction.TYPE.name(), request, authentication), is(false));
        assertThat(beatsSystemRole.cluster().check(ClusterUpdateSettingsAction.NAME, request, authentication), is(false));
        assertThat(beatsSystemRole.cluster().check(DelegatePkiAuthenticationAction.NAME, request, authentication), is(false));
        assertThat(beatsSystemRole.cluster().check(MonitoringBulkAction.NAME, request, authentication), is(true));
        assertThat(beatsSystemRole.cluster().check(ActivateProfileAction.NAME, request, authentication), is(false));
        assertThat(beatsSystemRole.cluster().check(SuggestProfilesAction.NAME, request, authentication), is(false));
        assertThat(beatsSystemRole.cluster().check(UpdateProfileDataAction.NAME, request, authentication), is(false));
        assertThat(beatsSystemRole.cluster().check(GetProfilesAction.NAME, request, authentication), is(false));
        assertThat(beatsSystemRole.cluster().check(ProfileHasPrivilegesAction.NAME, request, authentication), is(false));

        assertThat(beatsSystemRole.runAs().check(randomAlphaOfLengthBetween(1, 30)), is(false));

        final String index = ".monitoring-beats-" + randomIntBetween(0, 5);
        logger.info("beats monitoring index name [{}]", index);
        assertThat(beatsSystemRole.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(mockIndexAbstraction("foo")), is(false));
        assertThat(
            beatsSystemRole.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(mockIndexAbstraction(".reporting")),
            is(false)
        );
        assertThat(
            beatsSystemRole.indices().allowedIndicesMatcher("indices:foo").test(mockIndexAbstraction(randomAlphaOfLengthBetween(8, 24))),
            is(false)
        );
        assertThat(
            beatsSystemRole.indices().allowedIndicesMatcher(TransportCreateIndexAction.TYPE.name()).test(mockIndexAbstraction(index)),
            is(true)
        );
        assertThat(beatsSystemRole.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(mockIndexAbstraction(index)), is(true));
        assertThat(
            beatsSystemRole.indices().allowedIndicesMatcher(TransportDeleteAction.NAME).test(mockIndexAbstraction(index)),
            is(false)
        );
        assertThat(beatsSystemRole.indices().allowedIndicesMatcher(TransportBulkAction.NAME).test(mockIndexAbstraction(index)), is(true));

        assertNoAccessAllowed(beatsSystemRole, TestRestrictedIndices.SAMPLE_RESTRICTED_NAMES);
        assertNoAccessAllowed(beatsSystemRole, XPackPlugin.ASYNC_RESULTS_INDEX + randomAlphaOfLengthBetween(0, 2));
    }

    public void testAPMSystemRole() {
        final TransportRequest request = mock(TransportRequest.class);
        final Authentication authentication = AuthenticationTestHelper.builder().build();

        RoleDescriptor roleDescriptor = ReservedRolesStore.roleDescriptor(UsernamesField.APM_ROLE);
        assertNotNull(roleDescriptor);
        assertThat(roleDescriptor.getMetadata(), hasEntry("_reserved", true));

        Role APMSystemRole = Role.buildFromRoleDescriptor(roleDescriptor, new FieldPermissionsCache(Settings.EMPTY), RESTRICTED_INDICES);
        assertThat(APMSystemRole.cluster().check(TransportClusterHealthAction.NAME, request, authentication), is(true));
        assertThat(APMSystemRole.cluster().check(ClusterStateAction.NAME, request, authentication), is(true));
        assertThat(APMSystemRole.cluster().check(TransportClusterStatsAction.TYPE.name(), request, authentication), is(true));
        assertThat(APMSystemRole.cluster().check(TransportPutIndexTemplateAction.TYPE.name(), request, authentication), is(false));
        assertThat(APMSystemRole.cluster().check(TransportClusterRerouteAction.TYPE.name(), request, authentication), is(false));
        assertThat(APMSystemRole.cluster().check(ClusterUpdateSettingsAction.NAME, request, authentication), is(false));
        assertThat(APMSystemRole.cluster().check(DelegatePkiAuthenticationAction.NAME, request, authentication), is(false));
        assertThat(APMSystemRole.cluster().check(MonitoringBulkAction.NAME, request, authentication), is(true));

        assertThat(APMSystemRole.runAs().check(randomAlphaOfLengthBetween(1, 30)), is(false));

        assertThat(APMSystemRole.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(mockIndexAbstraction("foo")), is(false));
        assertThat(
            APMSystemRole.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(mockIndexAbstraction(".reporting")),
            is(false)
        );
        assertThat(
            APMSystemRole.indices().allowedIndicesMatcher("indices:foo").test(mockIndexAbstraction(randomAlphaOfLengthBetween(8, 24))),
            is(false)
        );

        final String index = ".monitoring-beats-" + randomIntBetween(10, 15);
        logger.info("APM beats monitoring index name [{}]", index);

        assertThat(
            APMSystemRole.indices().allowedIndicesMatcher(TransportCreateIndexAction.TYPE.name()).test(mockIndexAbstraction(index)),
            is(true)
        );
        assertThat(
            APMSystemRole.indices().allowedIndicesMatcher("indices:data/write/index:op_type/create").test(mockIndexAbstraction(index)),
            is(true)
        );
        assertThat(APMSystemRole.indices().allowedIndicesMatcher(TransportDeleteAction.NAME).test(mockIndexAbstraction(index)), is(false));
        assertThat(APMSystemRole.indices().allowedIndicesMatcher(TransportBulkAction.NAME).test(mockIndexAbstraction(index)), is(true));

        assertThat(
            APMSystemRole.indices().allowedIndicesMatcher("indices:data/write/index:op_type/index").test(mockIndexAbstraction(index)),
            is(false)
        );
        assertThat(
            APMSystemRole.indices()
                .allowedIndicesMatcher("indices:data/write/index:op_type/" + randomAlphaOfLengthBetween(3, 5))
                .test(mockIndexAbstraction(index)),
            is(false)
        );

        assertNoAccessAllowed(APMSystemRole, TestRestrictedIndices.SAMPLE_RESTRICTED_NAMES);
        assertNoAccessAllowed(APMSystemRole, XPackPlugin.ASYNC_RESULTS_INDEX + randomAlphaOfLengthBetween(0, 2));
    }

    public void testMachineLearningAdminRole() {
        final TransportRequest request = mock(TransportRequest.class);
        final Authentication authentication = AuthenticationTestHelper.builder().build();

        RoleDescriptor roleDescriptor = ReservedRolesStore.roleDescriptor("machine_learning_admin");
        assertNotNull(roleDescriptor);
        assertThat(roleDescriptor.getMetadata(), hasEntry("_reserved", true));

        final String allowedApplicationActionPattern = "example/custom/action/*";
        final String kibanaApplicationWithRandomIndex = "kibana-" + randomFrom(randomAlphaOfLengthBetween(8, 24), ".kibana");
        Role role = Role.buildFromRoleDescriptor(
            roleDescriptor,
            new FieldPermissionsCache(Settings.EMPTY),
            RESTRICTED_INDICES,
            List.of(
                new ApplicationPrivilegeDescriptor(
                    kibanaApplicationWithRandomIndex,
                    "reserved_ml_admin",
                    Set.of(allowedApplicationActionPattern),
                    Map.of()
                )
            )
        );
        assertRoleHasManageMl(role);
        assertThat(role.cluster().check(DelegatePkiAuthenticationAction.NAME, request, authentication), is(false));

        assertThat(role.runAs().check(randomAlphaOfLengthBetween(1, 30)), is(false));

        assertNoAccessAllowed(role, "foo");
        assertNoAccessAllowed(role, MlConfigIndex.indexName()); // internal use only
        assertOnlyReadAllowed(role, MlMetaIndex.indexName());
        assertOnlyReadAllowed(role, AnomalyDetectorsIndexFields.STATE_INDEX_PREFIX);
        assertOnlyReadAllowed(role, AnomalyDetectorsIndexFields.RESULTS_INDEX_PREFIX + AnomalyDetectorsIndexFields.RESULTS_INDEX_DEFAULT);
        assertOnlyReadAllowed(role, NotificationsIndex.NOTIFICATIONS_INDEX);
        assertReadWriteDocsButNotDeleteIndexAllowed(role, AnnotationIndex.LATEST_INDEX_NAME);

        assertNoAccessAllowed(role, TestRestrictedIndices.SAMPLE_RESTRICTED_NAMES);
        assertNoAccessAllowed(role, XPackPlugin.ASYNC_RESULTS_INDEX + randomAlphaOfLengthBetween(0, 2));

        assertThat(
            role.application().grants(ApplicationPrivilegeTests.createPrivilege(kibanaApplicationWithRandomIndex, "app-foo", "foo"), "*"),
            is(false)
        );
        assertThat(
            role.application()
                .grants(
                    ApplicationPrivilegeTests.createPrivilege(
                        kibanaApplicationWithRandomIndex,
                        "app-reserved_ml",
                        allowedApplicationActionPattern
                    ),
                    "*"
                ),
            is(true)
        );

        final String otherApplication = "logstash-" + randomAlphaOfLengthBetween(8, 24);
        assertThat(
            role.application().grants(ApplicationPrivilegeTests.createPrivilege(otherApplication, "app-foo", "foo"), "*"),
            is(false)
        );
        assertThat(
            role.application()
                .grants(
                    ApplicationPrivilegeTests.createPrivilege(otherApplication, "app-reserved_ml", allowedApplicationActionPattern),
                    "*"
                ),
            is(false)
        );
    }

    private void assertRoleHasManageMl(Role role) {
        final TransportRequest request = mock(TransportRequest.class);
        final Authentication authentication = AuthenticationTestHelper.builder().build();

        assertThat(role.cluster().check(CloseJobAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(DeleteCalendarAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(DeleteCalendarEventAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(DeleteDatafeedAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(DeleteExpiredDataAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(DeleteFilterAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(DeleteForecastAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(DeleteJobAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(DeleteModelSnapshotAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(DeleteTrainedModelAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(EstimateModelMemoryAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(EvaluateDataFrameAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(ExplainDataFrameAnalyticsAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(FinalizeJobExecutionAction.NAME, request, authentication), is(false)); // internal use only
        assertThat(role.cluster().check(FlushJobAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(ForecastJobAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(GetBucketsAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(GetCalendarEventsAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(GetCalendarsAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(GetCategoriesAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(GetDatafeedsAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(GetDatafeedsStatsAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(GetDataFrameAnalyticsAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(GetDataFrameAnalyticsStatsAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(GetFiltersAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(GetInfluencersAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(GetJobsAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(GetJobsStatsAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(GetModelSnapshotsAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(GetOverallBucketsAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(GetRecordsAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(GetTrainedModelsAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(GetTrainedModelsStatsAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(InferModelAction.EXTERNAL_NAME, request, authentication), is(true));
        assertThat(role.cluster().check(InferModelAction.NAME, request, authentication), is(false)); // internal use only
        assertThat(role.cluster().check(IsolateDatafeedAction.NAME, request, authentication), is(false)); // internal use only
        assertThat(role.cluster().check(KillProcessAction.NAME, request, authentication), is(false)); // internal use only
        assertThat(role.cluster().check(MlInfoAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(OpenJobAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(PersistJobAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(PostCalendarEventsAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(PostDataAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(PreviewDatafeedAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(PutCalendarAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(PutDatafeedAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(PutDataFrameAnalyticsAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(PutFilterAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(PutJobAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(PutTrainedModelAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(RevertModelSnapshotAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(SetUpgradeModeAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(StartDatafeedAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(StartDataFrameAnalyticsAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(StopDatafeedAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(StopDataFrameAnalyticsAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(UpdateCalendarJobAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(UpdateDatafeedAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(UpdateFilterAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(UpdateJobAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(UpdateModelSnapshotAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(UpdateProcessAction.NAME, request, authentication), is(false)); // internal use only
        assertThat(role.cluster().check(ValidateDetectorAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(ValidateJobConfigAction.NAME, request, authentication), is(true));
    }

    public void testMachineLearningUserRole() {
        final TransportRequest request = mock(TransportRequest.class);
        final Authentication authentication = AuthenticationTestHelper.builder().build();

        RoleDescriptor roleDescriptor = ReservedRolesStore.roleDescriptor("machine_learning_user");
        assertNotNull(roleDescriptor);
        assertThat(roleDescriptor.getMetadata(), hasEntry("_reserved", true));

        final String allowedApplicationActionPattern = "example/custom/action/*";
        final String kibanaApplicationWithRandomIndex = "kibana-" + randomFrom(randomAlphaOfLengthBetween(8, 24), ".kibana");
        Role role = Role.buildFromRoleDescriptor(
            roleDescriptor,
            new FieldPermissionsCache(Settings.EMPTY),
            RESTRICTED_INDICES,
            List.of(
                new ApplicationPrivilegeDescriptor(
                    kibanaApplicationWithRandomIndex,
                    "reserved_ml_user",
                    Set.of(allowedApplicationActionPattern),
                    Map.of()
                )
            )
        );
        assertThat(role.cluster().check(CloseJobAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(DeleteCalendarAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(DeleteCalendarEventAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(DeleteDatafeedAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(DeleteExpiredDataAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(DeleteFilterAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(DeleteForecastAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(DeleteJobAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(DeleteModelSnapshotAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(FinalizeJobExecutionAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(FlushJobAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(ForecastJobAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(GetBucketsAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(GetCalendarEventsAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(GetCalendarsAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(GetCategoriesAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(GetDatafeedsAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(GetDatafeedsStatsAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(GetFiltersAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(GetInfluencersAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(GetJobsAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(GetJobsStatsAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(GetModelSnapshotsAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(GetOverallBucketsAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(GetRecordsAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(IsolateDatafeedAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(KillProcessAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(MlInfoAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(OpenJobAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(PersistJobAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(PostCalendarEventsAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(PostDataAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(PreviewDatafeedAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(PutCalendarAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(PutDatafeedAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(PutFilterAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(PutJobAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(RevertModelSnapshotAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(SetUpgradeModeAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(StartDatafeedAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(StopDatafeedAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(UpdateCalendarJobAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(UpdateDatafeedAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(UpdateFilterAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(UpdateJobAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(UpdateModelSnapshotAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(UpdateProcessAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(ValidateDetectorAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(ValidateJobConfigAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(DelegatePkiAuthenticationAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(ActivateProfileAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(SuggestProfilesAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(UpdateProfileDataAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(GetProfilesAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(ProfileHasPrivilegesAction.NAME, request, authentication), is(false));

        assertThat(role.runAs().check(randomAlphaOfLengthBetween(1, 30)), is(false));

        assertNoAccessAllowed(role, "foo");
        assertNoAccessAllowed(role, MlConfigIndex.indexName());
        assertNoAccessAllowed(role, MlMetaIndex.indexName());
        assertNoAccessAllowed(role, AnomalyDetectorsIndexFields.STATE_INDEX_PREFIX);
        assertOnlyReadAllowed(role, AnomalyDetectorsIndexFields.RESULTS_INDEX_PREFIX + AnomalyDetectorsIndexFields.RESULTS_INDEX_DEFAULT);
        assertOnlyReadAllowed(role, NotificationsIndex.NOTIFICATIONS_INDEX);
        assertReadWriteDocsButNotDeleteIndexAllowed(role, AnnotationIndex.LATEST_INDEX_NAME);

        assertNoAccessAllowed(role, TestRestrictedIndices.SAMPLE_RESTRICTED_NAMES);
        assertNoAccessAllowed(role, XPackPlugin.ASYNC_RESULTS_INDEX + randomAlphaOfLengthBetween(0, 2));

        assertThat(
            role.application().grants(ApplicationPrivilegeTests.createPrivilege(kibanaApplicationWithRandomIndex, "app-foo", "foo"), "*"),
            is(false)
        );
        assertThat(
            role.application()
                .grants(
                    ApplicationPrivilegeTests.createPrivilege(
                        kibanaApplicationWithRandomIndex,
                        "app-reserved_ml",
                        allowedApplicationActionPattern
                    ),
                    "*"
                ),
            is(true)
        );

        final String otherApplication = "logstash-" + randomAlphaOfLengthBetween(8, 24);
        assertThat(
            role.application().grants(ApplicationPrivilegeTests.createPrivilege(otherApplication, "app-foo", "foo"), "*"),
            is(false)
        );
        assertThat(
            role.application()
                .grants(
                    ApplicationPrivilegeTests.createPrivilege(otherApplication, "app-reserved_ml", allowedApplicationActionPattern),
                    "*"
                ),
            is(false)
        );
    }

    public void testTransformAdminRole() {
        final TransportRequest request = mock(TransportRequest.class);
        final Authentication authentication = AuthenticationTestHelper.builder().build();

        RoleDescriptor roleDescriptor = ReservedRolesStore.roleDescriptor("transform_admin");

        assertNotNull(roleDescriptor);
        assertThat(roleDescriptor.getMetadata(), hasEntry("_reserved", true));
        assertThat(roleDescriptor.getMetadata(), not(hasEntry("_deprecated", true)));

        final String allowedApplicationActionPattern = "example/custom/action/*";
        final String kibanaApplicationWithRandomIndex = "kibana-" + randomFrom(randomAlphaOfLengthBetween(8, 24), ".kibana");
        List<ApplicationPrivilegeDescriptor> lookup = List.of();
        Role role = Role.buildFromRoleDescriptor(roleDescriptor, new FieldPermissionsCache(Settings.EMPTY), RESTRICTED_INDICES, lookup);
        assertThat(role.cluster().check(DeleteTransformAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(GetTransformAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(GetTransformStatsAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(PreviewTransformAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(PutTransformAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(StartTransformAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(StopTransformAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(SetTransformUpgradeModeAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(DelegatePkiAuthenticationAction.NAME, request, authentication), is(false));

        assertThat(role.runAs().check(randomAlphaOfLengthBetween(1, 30)), is(false));

        assertOnlyReadAllowed(role, TransformInternalIndexConstants.AUDIT_INDEX_READ_ALIAS);
        assertOnlyReadAllowed(role, TransformInternalIndexConstants.AUDIT_INDEX_PATTERN);
        assertOnlyReadAllowed(role, TransformInternalIndexConstants.AUDIT_INDEX_PATTERN_DEPRECATED);
        assertNoAccessAllowed(role, "foo");
        assertNoAccessAllowed(role, TransformInternalIndexConstants.LATEST_INDEX_NAME); // internal use only

        assertNoAccessAllowed(role, TestRestrictedIndices.SAMPLE_RESTRICTED_NAMES);
        assertNoAccessAllowed(role, XPackPlugin.ASYNC_RESULTS_INDEX + randomAlphaOfLengthBetween(0, 2));

        assertThat(
            role.application().grants(ApplicationPrivilegeTests.createPrivilege(kibanaApplicationWithRandomIndex, "app-foo", "foo"), "*"),
            is(false)
        );

        final String otherApplication = "logstash-" + randomAlphaOfLengthBetween(8, 24);
        assertThat(
            role.application().grants(ApplicationPrivilegeTests.createPrivilege(otherApplication, "app-foo", "foo"), "*"),
            is(false)
        );
    }

    public void testTransformUserRole() {
        final TransportRequest request = mock(TransportRequest.class);
        final Authentication authentication = AuthenticationTestHelper.builder().build();

        RoleDescriptor roleDescriptor = ReservedRolesStore.roleDescriptor("transform_user");

        assertNotNull(roleDescriptor);
        assertThat(roleDescriptor.getMetadata(), hasEntry("_reserved", true));
        assertThat(roleDescriptor.getMetadata(), not(hasEntry("_deprecated", true)));

        final String allowedApplicationActionPattern = "example/custom/action/*";
        final String kibanaApplicationWithRandomIndex = "kibana-" + randomFrom(randomAlphaOfLengthBetween(8, 24), ".kibana");
        List<ApplicationPrivilegeDescriptor> lookup = List.of();
        Role role = Role.buildFromRoleDescriptor(roleDescriptor, new FieldPermissionsCache(Settings.EMPTY), RESTRICTED_INDICES, lookup);
        assertThat(role.cluster().check(DeleteTransformAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(GetTransformAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(GetTransformStatsAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(PreviewTransformAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(PutTransformAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(StartTransformAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(StopTransformAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(SetTransformUpgradeModeAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(DelegatePkiAuthenticationAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(ActivateProfileAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(SuggestProfilesAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(UpdateProfileDataAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(GetProfilesAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(ProfileHasPrivilegesAction.NAME, request, authentication), is(false));

        assertThat(role.runAs().check(randomAlphaOfLengthBetween(1, 30)), is(false));

        assertOnlyReadAllowed(role, TransformInternalIndexConstants.AUDIT_INDEX_READ_ALIAS);
        assertOnlyReadAllowed(role, TransformInternalIndexConstants.AUDIT_INDEX_PATTERN);
        assertOnlyReadAllowed(role, TransformInternalIndexConstants.AUDIT_INDEX_PATTERN_DEPRECATED);
        assertNoAccessAllowed(role, "foo");
        assertNoAccessAllowed(role, TransformInternalIndexConstants.LATEST_INDEX_NAME);

        assertNoAccessAllowed(role, TestRestrictedIndices.SAMPLE_RESTRICTED_NAMES);
        assertNoAccessAllowed(role, XPackPlugin.ASYNC_RESULTS_INDEX + randomAlphaOfLengthBetween(0, 2));

        assertThat(
            role.application().grants(ApplicationPrivilegeTests.createPrivilege(kibanaApplicationWithRandomIndex, "app-foo", "foo"), "*"),
            is(false)
        );

        final String otherApplication = "logstash-" + randomAlphaOfLengthBetween(8, 24);
        assertThat(
            role.application().grants(ApplicationPrivilegeTests.createPrivilege(otherApplication, "app-foo", "foo"), "*"),
            is(false)
        );
    }

    public void testWatcherAdminRole() {
        final TransportRequest request = mock(TransportRequest.class);
        final Authentication authentication = AuthenticationTestHelper.builder().build();

        RoleDescriptor roleDescriptor = ReservedRolesStore.roleDescriptor("watcher_admin");
        assertNotNull(roleDescriptor);
        assertThat(roleDescriptor.getMetadata(), hasEntry("_reserved", true));

        Role role = Role.buildFromRoleDescriptor(roleDescriptor, new FieldPermissionsCache(Settings.EMPTY), RESTRICTED_INDICES);
        assertThat(role.cluster().check(PutWatchAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(GetWatchAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(DeleteWatchAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(ExecuteWatchAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(AckWatchAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(ActivateWatchAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(WatcherServiceAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(WatcherStatsAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(DelegatePkiAuthenticationAction.NAME, request, authentication), is(false));

        assertThat(role.runAs().check(randomAlphaOfLengthBetween(1, 30)), is(false));

        assertThat(role.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(mockIndexAbstraction("foo")), is(false));

        for (String index : new String[] { Watch.INDEX, HistoryStoreField.DATA_STREAM, TriggeredWatchStoreField.INDEX_NAME }) {
            assertOnlyReadAllowed(role, index);
        }

        assertNoAccessAllowed(role, TestRestrictedIndices.SAMPLE_RESTRICTED_NAMES);
        assertNoAccessAllowed(role, XPackPlugin.ASYNC_RESULTS_INDEX + randomAlphaOfLengthBetween(0, 2));
    }

    public void testWatcherUserRole() {
        final TransportRequest request = mock(TransportRequest.class);
        final Authentication authentication = AuthenticationTestHelper.builder().build();

        RoleDescriptor roleDescriptor = ReservedRolesStore.roleDescriptor("watcher_user");
        assertNotNull(roleDescriptor);
        assertThat(roleDescriptor.getMetadata(), hasEntry("_reserved", true));

        Role role = Role.buildFromRoleDescriptor(roleDescriptor, new FieldPermissionsCache(Settings.EMPTY), RESTRICTED_INDICES);
        assertThat(role.cluster().check(PutWatchAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(GetWatchAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(DeleteWatchAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(ExecuteWatchAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(AckWatchAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(ActivateWatchAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(WatcherServiceAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(WatcherStatsAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(DelegatePkiAuthenticationAction.NAME, request, authentication), is(false));

        assertThat(role.runAs().check(randomAlphaOfLengthBetween(1, 30)), is(false));

        assertThat(role.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(mockIndexAbstraction("foo")), is(false));
        assertThat(
            role.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(mockIndexAbstraction(TriggeredWatchStoreField.INDEX_NAME)),
            is(false)
        );

        for (String index : new String[] { Watch.INDEX, HistoryStoreField.DATA_STREAM }) {
            assertOnlyReadAllowed(role, index);
        }

        assertNoAccessAllowed(role, TestRestrictedIndices.SAMPLE_RESTRICTED_NAMES);
        assertNoAccessAllowed(role, XPackPlugin.ASYNC_RESULTS_INDEX + randomAlphaOfLengthBetween(0, 2));
    }

    public void testPredefinedViewerRole() {
        final TransportRequest request = mock(TransportRequest.class);
        final Authentication authentication = AuthenticationTestHelper.builder().build();

        RoleDescriptor roleDescriptor = ReservedRolesStore.roleDescriptor("viewer");
        assertNotNull(roleDescriptor);
        assertThat(roleDescriptor.getMetadata(), hasEntry("_reserved", true));

        final String allowedApplicationActionPattern = "example/custom/action/*";
        Role role = Role.buildFromRoleDescriptor(
            roleDescriptor,
            new FieldPermissionsCache(Settings.EMPTY),
            RESTRICTED_INDICES,
            List.of(new ApplicationPrivilegeDescriptor("kibana-.kibana", "read", Set.of(allowedApplicationActionPattern), Map.of()))
        );
        // Only monitor_inference cluster privilege
        assertThat(role.cluster().check(TransportClusterHealthAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(ClusterStateAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(TransportClusterStatsAction.TYPE.name(), request, authentication), is(false));
        assertThat(role.cluster().check(TransportPutIndexTemplateAction.TYPE.name(), request, authentication), is(false));
        assertThat(role.cluster().check(TransportClusterRerouteAction.TYPE.name(), request, authentication), is(false));
        assertThat(role.cluster().check(ClusterUpdateSettingsAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(MonitoringBulkAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(DelegatePkiAuthenticationAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(ActivateProfileAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(SuggestProfilesAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(UpdateProfileDataAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(GetProfilesAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(ProfileHasPrivilegesAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(GetInferenceModelAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(PutInferenceModelAction.NAME, request, authentication), is(false));
        // Check index privileges
        assertOnlyReadAllowed(role, "observability-annotations");
        assertOnlyReadAllowed(role, "logs-" + randomIntBetween(0, 5));
        assertOnlyReadAllowed(role, "metrics-" + randomIntBetween(0, 5));
        assertOnlyReadAllowed(role, "synthetics-" + randomIntBetween(0, 5));
        assertOnlyReadAllowed(role, "apm-" + randomIntBetween(0, 5));
        assertOnlyReadAllowed(role, "traces-apm." + randomIntBetween(0, 5));
        assertOnlyReadAllowed(role, "filebeat-" + randomIntBetween(0, 5));
        assertOnlyReadAllowed(role, "metricbeat-" + randomIntBetween(0, 5));
        assertOnlyReadAllowed(role, "heardbeat-" + randomIntBetween(0, 5));
        assertOnlyReadAllowed(role, "kibana_sample_data_-" + randomIntBetween(0, 5));
        assertOnlyReadAllowed(role, ".siem-signals-" + randomIntBetween(0, 5));
        assertOnlyReadAllowed(role, ".alerts-" + randomIntBetween(0, 5));
        assertOnlyReadAllowed(role, ".preview.alerts-" + randomIntBetween(0, 5));
        assertOnlyReadAllowed(role, ".lists-" + randomIntBetween(0, 5));
        assertOnlyReadAllowed(role, ".items-" + randomIntBetween(0, 5));
        assertOnlyReadAllowed(role, ".threat-intel-indicators-" + randomAlphaOfLengthBetween(1, 8));
        // The bare index carries every space at every confidence level. Only the filtered
        // per-space aliases are granted, so the trailing hyphen in the pattern is load-bearing.
        assertNoAccessAllowed(role, ".threat-intel-indicators");
        assertOnlyReadAllowed(role, "apm-" + randomIntBetween(0, 5) + "-transaction-" + randomIntBetween(0, 5));
        assertOnlyReadAllowed(role, "logs-" + randomIntBetween(0, 5));
        assertOnlyReadAllowed(role, "auditbeat-" + randomIntBetween(0, 5));
        assertOnlyReadAllowed(role, "filebeat-" + randomIntBetween(0, 5));
        assertOnlyReadAllowed(role, "packetbeat-" + randomIntBetween(0, 5));
        assertOnlyReadAllowed(role, "winlogbeat-" + randomIntBetween(0, 5));
        assertOnlyReadAllowed(role, "endgame-" + randomIntBetween(0, 5));
        assertOnlyReadAllowed(role, "profiling-" + randomIntBetween(0, 5));
        assertOnlyReadAllowed(role, ".profiling-" + randomIntBetween(0, 5));
        assertOnlyReadAllowed(role, randomAlphaOfLength(5));

        assertOnlyReadAllowed(role, ".entities.v1.latest.security_" + randomIntBetween(0, 5));
        assertOnlyReadAllowed(role, ".entities.v2.latest." + randomAlphaOfLengthBetween(1, 8));
        assertOnlyReadAllowed(role, ".entities.v2.latest.security_" + randomIntBetween(0, 5));
        assertOnlyReadAllowed(role, ".entities.v2.updates." + randomAlphaOfLengthBetween(1, 8));
        assertOnlyReadAllowed(role, ".entities.v2.updates.security_" + randomIntBetween(0, 5));
        assertOnlyReadAllowed(role, ".entities.v2.metadata." + randomAlphaOfLengthBetween(1, 8));
        assertOnlyReadAllowed(role, ".entities.v2.metadata.security_" + randomIntBetween(0, 5));
        assertOnlyReadAllowed(role, ".entities.v2.system.events." + randomAlphaOfLengthBetween(1, 8));
        assertOnlyReadAllowed(role, ".entities.v2.system.extraction_runs." + randomAlphaOfLengthBetween(1, 8));
        assertOnlyReadAllowed(role, ".asset-criticality.asset-criticality-" + randomIntBetween(0, 5));
        assertOnlyReadAllowed(role, ".entity_analytics.monitoring" + randomIntBetween(0, 5));
        assertOnlyReadAllowed(role, ".entity_analytics.entity-leads" + randomIntBetween(0, 5));
        assertOnlyReadAllowed(role, ".entity_analytics.watchlists." + randomIntBetween(0, 5));

        assertOnlyReadAllowed(role, ".slo-observability." + randomIntBetween(0, 5));
        assertViewIndexMetadata(role, ".slo-observability." + randomIntBetween(0, 5));

        assertOnlyReadAllowed(role, ".evaluation-" + randomAlphaOfLength(randomIntBetween(0, 13)));
        assertViewIndexMetadata(role, ".evaluation-" + randomAlphaOfLength(randomIntBetween(0, 13)));

        assertNoAccessAllowed(role, TestRestrictedIndices.SAMPLE_RESTRICTED_NAMES);
        assertNoAccessAllowed(role, "." + randomAlphaOfLengthBetween(6, 10));
        assertNoAccessAllowed(role, "ilm-history-" + randomIntBetween(0, 5));

        // read_view_metadata is granted on Stack indices; put/delete view are not
        final IndexAbstraction stackIndexForViewer = mockIndexAbstraction("logs-" + randomIntBetween(0, 5));
        assertThat(role.indices().allowedIndicesMatcher(EsqlViewActionNames.ESQL_GET_VIEW_ACTION_NAME).test(stackIndexForViewer), is(true));
        assertThat(
            role.indices().allowedIndicesMatcher(EsqlViewActionNames.ESQL_PUT_VIEW_ACTION_NAME).test(stackIndexForViewer),
            is(false)
        );
        assertThat(
            role.indices().allowedIndicesMatcher(EsqlViewActionNames.ESQL_DELETE_VIEW_ACTION_NAME).test(stackIndexForViewer),
            is(false)
        );

        // Check application privileges
        assertThat(
            role.application()
                .grants(ApplicationPrivilegeTests.createPrivilege("kibana-.kibana", "kibana-read", allowedApplicationActionPattern), "*"),
            is(true)
        );
        assertThat(
            role.application().grants(ApplicationPrivilegeTests.createPrivilege("kibana-.kibana", "kibana-all", "all"), "*"),
            is(false)
        );

        assertThat(role.runAs().check(randomAlphaOfLengthBetween(1, 20)), is(false));
    }

    public void testPredefinedEditorRole() {
        final TransportRequest request = mock(TransportRequest.class);
        final Authentication authentication = AuthenticationTestHelper.builder().build();

        RoleDescriptor roleDescriptor = ReservedRolesStore.roleDescriptor("editor");
        assertNotNull(roleDescriptor);
        assertThat(roleDescriptor.getMetadata(), hasEntry("_reserved", true));

        final String allowedApplicationActionPattern = "example/custom/action/*";
        Role role = Role.buildFromRoleDescriptor(
            roleDescriptor,
            new FieldPermissionsCache(Settings.EMPTY),
            RESTRICTED_INDICES,
            List.of(new ApplicationPrivilegeDescriptor("kibana-.kibana", "all", Set.of(allowedApplicationActionPattern), Map.of()))
        );

        // Only monitor_inference cluster privilege
        assertThat(role.cluster().check(TransportClusterHealthAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(ClusterStateAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(TransportClusterStatsAction.TYPE.name(), request, authentication), is(false));
        assertThat(role.cluster().check(TransportPutIndexTemplateAction.TYPE.name(), request, authentication), is(false));
        assertThat(role.cluster().check(TransportClusterRerouteAction.TYPE.name(), request, authentication), is(false));
        assertThat(role.cluster().check(ClusterUpdateSettingsAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(MonitoringBulkAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(DelegatePkiAuthenticationAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(ActivateProfileAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(SuggestProfilesAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(UpdateProfileDataAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(GetProfilesAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(ProfileHasPrivilegesAction.NAME, request, authentication), is(false));
        assertThat(role.cluster().check(GetInferenceModelAction.NAME, request, authentication), is(true));
        assertThat(role.cluster().check(PutInferenceModelAction.NAME, request, authentication), is(false));

        // Check index privileges
        assertOnlyReadAllowed(role, "logs-" + randomIntBetween(0, 5));
        assertOnlyReadAllowed(role, "metrics-" + randomIntBetween(0, 5));
        assertOnlyReadAllowed(role, "synthetics-" + randomIntBetween(0, 5));
        assertOnlyReadAllowed(role, "apm-" + randomIntBetween(0, 5));
        assertOnlyReadAllowed(role, "traces-apm." + randomIntBetween(0, 5));
        assertOnlyReadAllowed(role, "filebeat-" + randomIntBetween(0, 5));
        assertOnlyReadAllowed(role, "metricbeat-" + randomIntBetween(0, 5));
        assertOnlyReadAllowed(role, "heardbeat-" + randomIntBetween(0, 5));
        assertOnlyReadAllowed(role, "kibana_sample_data_-" + randomIntBetween(0, 5));
        assertOnlyReadAllowed(role, "apm-" + randomIntBetween(0, 5) + "-transaction-" + randomIntBetween(0, 5));
        assertOnlyReadAllowed(role, "logs-" + randomIntBetween(0, 5));
        assertOnlyReadAllowed(role, "auditbeat-" + randomIntBetween(0, 5));
        assertOnlyReadAllowed(role, "filebeat-" + randomIntBetween(0, 5));
        assertOnlyReadAllowed(role, "packetbeat-" + randomIntBetween(0, 5));
        assertOnlyReadAllowed(role, "winlogbeat-" + randomIntBetween(0, 5));
        assertOnlyReadAllowed(role, "endgame-" + randomIntBetween(0, 5));
        assertOnlyReadAllowed(role, "profiling-" + randomIntBetween(0, 5));
        assertOnlyReadAllowed(role, ".profiling-" + randomIntBetween(0, 5));
        assertOnlyReadAllowed(role, ".entities.v1.latest.security_" + randomIntBetween(0, 5));
        assertOnlyReadAllowed(role, ".entities.v2.latest." + randomAlphaOfLengthBetween(1, 8));
        assertOnlyReadAllowed(role, ".entities.v2.latest.security_" + randomIntBetween(0, 5));
        assertOnlyReadAllowed(role, ".entities.v2.updates." + randomAlphaOfLengthBetween(1, 8));
        assertOnlyReadAllowed(role, ".entities.v2.updates.security_" + randomIntBetween(0, 5));
        assertOnlyReadAllowed(role, ".entities.v2.metadata." + randomAlphaOfLengthBetween(1, 8));
        assertOnlyReadAllowed(role, ".entities.v2.metadata.security_" + randomIntBetween(0, 5));
        assertOnlyReadAllowed(role, ".entities.v2.system.events." + randomAlphaOfLengthBetween(1, 8));
        assertOnlyReadAllowed(role, ".entities.v2.system.extraction_runs." + randomAlphaOfLengthBetween(1, 8));
        assertOnlyReadAllowed(role, ".entity_analytics.monitoring" + randomIntBetween(0, 5));
        assertOnlyReadAllowed(role, ".entity_analytics.entity-leads" + randomIntBetween(0, 5));
        assertOnlyReadAllowed(role, ".entity_analytics.watchlists." + randomIntBetween(0, 5));
        assertOnlyReadAllowed(role, randomAlphaOfLength(5));

        assertReadWriteDocsAndMaintenanceButNotDeleteIndexAllowed(role, ".siem-signals-" + randomIntBetween(0, 5));
        assertReadWriteDocsAndMaintenanceButNotDeleteIndexAllowed(role, ".lists-" + randomIntBetween(0, 5));
        assertReadWriteDocsAndMaintenanceButNotDeleteIndexAllowed(role, ".items-" + randomIntBetween(0, 5));
        assertOnlyReadAllowed(role, ".threat-intel-indicators-" + randomAlphaOfLengthBetween(1, 8));
        assertNoAccessAllowed(role, ".threat-intel-indicators");
        assertReadWriteDocsButNotDeleteIndexAllowed(role, "observability-annotations");
        assertReadWriteDocsAndMaintenanceButNotDeleteIndexAllowed(role, ".alerts-" + randomIntBetween(0, 5));
        assertReadWriteDocsAndMaintenanceButNotDeleteIndexAllowed(role, ".internal.alerts-" + randomIntBetween(0, 5));
        assertReadWriteDocsAndMaintenanceButNotDeleteIndexAllowed(role, ".preview.alerts-" + randomIntBetween(0, 5));
        assertReadWriteDocsAndMaintenanceButNotDeleteIndexAllowed(role, ".internal.preview.alerts-" + randomIntBetween(0, 5));
        assertReadWriteDocsAndMaintenanceButNotDeleteIndexAllowed(role, ".asset-criticality.asset-criticality-" + randomIntBetween(0, 5));

        assertViewIndexMetadata(role, ".slo-observability." + randomIntBetween(0, 5));
        assertReadWriteAndManage(role, ".slo-observability." + randomIntBetween(0, 5));

        assertViewIndexMetadata(role, ".evaluation-" + randomAlphaOfLength(randomIntBetween(0, 13)));
        assertReadWriteDocsButNotDeleteIndexAllowed(role, ".evaluation-" + randomAlphaOfLength(randomIntBetween(0, 13)));

        assertNoAccessAllowed(role, TestRestrictedIndices.SAMPLE_RESTRICTED_NAMES);
        assertNoAccessAllowed(role, "." + randomAlphaOfLengthBetween(6, 10));
        assertNoAccessAllowed(role, "ilm-history-" + randomIntBetween(0, 5));

        // read_view_metadata is granted on Stack indices; put/delete view are not
        final IndexAbstraction stackIndexForEditor = mockIndexAbstraction("logs-" + randomIntBetween(0, 5));
        assertThat(role.indices().allowedIndicesMatcher(EsqlViewActionNames.ESQL_GET_VIEW_ACTION_NAME).test(stackIndexForEditor), is(true));
        assertThat(
            role.indices().allowedIndicesMatcher(EsqlViewActionNames.ESQL_PUT_VIEW_ACTION_NAME).test(stackIndexForEditor),
            is(false)
        );
        assertThat(
            role.indices().allowedIndicesMatcher(EsqlViewActionNames.ESQL_DELETE_VIEW_ACTION_NAME).test(stackIndexForEditor),
            is(false)
        );

        // Check application privileges
        assertThat(
            role.application()
                .grants(ApplicationPrivilegeTests.createPrivilege("kibana-.kibana", "kibana-all", allowedApplicationActionPattern), "*"),
            is(true)
        );

        assertThat(role.runAs().check(randomAlphaOfLengthBetween(1, 20)), is(false));
    }

    public void testRemoteIndicesPrivilegesForSuperuserRole() {
        final RoleDescriptor superuserRoleDescriptor = ReservedRolesStore.roleDescriptor("superuser");
        final Role superuserRole = Role.buildFromRoleDescriptor(
            superuserRoleDescriptor,
            new FieldPermissionsCache(Settings.EMPTY),
            RESTRICTED_INDICES
        );

        assertThat(superuserRoleDescriptor.hasRemoteIndicesPrivileges(), is(true));
        assertThat(
            Arrays.stream(superuserRoleDescriptor.getRemoteIndicesPrivileges())
                .map(RoleDescriptor.RemoteIndicesPrivileges::indicesPrivileges)
                .toArray(RoleDescriptor.IndicesPrivileges[]::new),
            equalTo(superuserRoleDescriptor.getIndicesPrivileges())
        );
        final List<RemoteIndicesPermission.RemoteIndicesGroup> remoteIndicesGroups = superuserRole.remoteIndices().remoteIndicesGroups();
        assertThat(remoteIndicesGroups.size(), equalTo(1));
        assertThat(remoteIndicesGroups.get(0).remoteClusterAliasMatcher().isTotal(), is(true));
    }

    public void testRemoteIndicesPrivileges() {
        final List<String> rolesWithRemoteIndicesPrivileges = new ArrayList<>();

        for (RoleDescriptor roleDescriptor : ReservedRolesStore.roleDescriptors()) {
            if (roleDescriptor.getName().equals("superuser")) {
                continue;  // superuser is tested separately
            }
            final Role role = Role.buildFromRoleDescriptor(roleDescriptor, new FieldPermissionsCache(Settings.EMPTY), RESTRICTED_INDICES);

            // The assumption here is that any read_cross_cluster indices privileges should be paired with
            // a corresponding remote indices privileges
            final var readCrossClusterIndicesPrivileges = Arrays.stream(roleDescriptor.getIndicesPrivileges())
                .filter(ip -> Arrays.asList(ip.getPrivileges()).contains("read_cross_cluster"))
                .toArray(RoleDescriptor.IndicesPrivileges[]::new);
            if (readCrossClusterIndicesPrivileges.length == 0) {
                assertThat(roleDescriptor.hasRemoteIndicesPrivileges(), is(false));
            } else {
                assertThat(roleDescriptor.hasRemoteIndicesPrivileges(), is(true));
                assertThat(
                    Arrays.stream(roleDescriptor.getRemoteIndicesPrivileges())
                        .map(RoleDescriptor.RemoteIndicesPrivileges::indicesPrivileges)
                        .toList(),
                    containsInAnyOrder(readCrossClusterIndicesPrivileges)
                );
                rolesWithRemoteIndicesPrivileges.add(roleDescriptor.getName());
            }
        }

        assertThat(
            rolesWithRemoteIndicesPrivileges,
            containsInAnyOrder(
                "kibana_system",
                "monitoring_user",
                "alertzero_threat_hunt",
                "alertzero_rule_tuning",
                "alertzero_rule_coverage",
                "alertzero_attack_discovery"
            )
        );
    }

    public void testAlertZeroThreatHuntRoleRemoteIndices() {
        final Role role = alertZeroRole("alertzero_threat_hunt");
        final List<String> samples = List.of(
            "apm-sample-transactionsample",
            "auditbeat-sample",
            "endgame-sample",
            "filebeat-sample",
            "logs-sample",
            "packetbeat-sample",
            "traces-apmsample",
            "winlogbeat-sample",
            "metrics-endpoint.metadata_current_sample"
        );
        for (String index : samples) {
            assertRemoteAllowed(role, index, TransportSearchAction.TYPE.name(), true);
            assertRemoteAllowed(role, index, ResolveIndexAction.NAME, true);
            assertRemoteAllowed(role, index, TransportIndexAction.NAME, false);
            assertRemoteAllowed(role, index, TransportDeleteIndexAction.TYPE.name(), false);
        }
        assertRemoteAllowed(role, "unrelated-sample", TransportSearchAction.TYPE.name(), false);
    }

    public void testAlertZeroRuleWorkerRolesRemoteIndices() {
        final List<String> samples = List.of(
            "apm-sample-transactionsample",
            "auditbeat-sample",
            "endgame-sample",
            "filebeat-sample",
            "logs-sample",
            "packetbeat-sample",
            "traces-apmsample",
            "winlogbeat-sample"
        );
        for (String roleName : List.of("alertzero_rule_tuning", "alertzero_rule_coverage")) {
            final Role role = alertZeroRole(roleName);
            for (String index : samples) {
                assertRemoteAllowed(role, index, TransportSearchAction.TYPE.name(), true);
                assertRemoteAllowed(role, index, ResolveIndexAction.NAME, true);
                assertRemoteAllowed(role, index, GetIndexAction.NAME, true);
                assertRemoteAllowed(role, index, TransportIndexAction.NAME, false);
                assertRemoteAllowed(role, index, TransportDeleteIndexAction.TYPE.name(), false);
            }
            // alerts are always written to the local cluster
            assertRemoteAllowed(role, ".alerts-security.alerts-default", TransportSearchAction.TYPE.name(), false);
            assertRemoteAllowed(role, ".preview.alerts-security.alerts-default", TransportSearchAction.TYPE.name(), false);
        }
    }

    public void testAlertZeroAttackDiscoveryRoleRemoteIndices() {
        final Role role = alertZeroRole("alertzero_attack_discovery");
        assertRemoteAllowed(role, "logs-endpoint.events.process-sample", TransportSearchAction.TYPE.name(), true);
        assertRemoteAllowed(role, "logs-endpoint.events.sample", TransportSearchAction.TYPE.name(), true);
        assertRemoteAllowed(role, "logs-endpoint.events.process-sample", ResolveIndexAction.NAME, true);
        assertRemoteAllowed(role, "logs-endpoint.events.process-sample", TransportIndexAction.NAME, false);
        assertRemoteAllowed(role, "logs-endpoint.events.process-sample", TransportDeleteIndexAction.TYPE.name(), false);
        // The data view's other streams, and the entity store, stay local.
        assertRemoteAllowed(role, "logs-sample", TransportSearchAction.TYPE.name(), false);
        assertRemoteAllowed(role, "entities-latest-sample", TransportSearchAction.TYPE.name(), false);
        assertRemoteAllowed(role, ".alerts-security.alerts-default", TransportSearchAction.TYPE.name(), false);
        // Attack Discovery alerts are written on this cluster.
        assertRemoteAllowed(role, ".alerts-security.attack.discovery.alerts-default", TransportSearchAction.TYPE.name(), false);
    }

    public void testAlertZeroWorkerRolesWithoutRemoteIndices() {
        for (String roleName : List.of("alertzero_alert_triage", "alertzero_endpoint_analysis")) {
            final RoleDescriptor roleDescriptor = ReservedRolesStore.roleDescriptor(roleName);
            assertNotNull(roleDescriptor);
            assertThat(roleName, roleDescriptor.hasRemoteIndicesPrivileges(), is(false));
        }
    }

    private static Role alertZeroRole(String roleName) {
        final RoleDescriptor roleDescriptor = ReservedRolesStore.roleDescriptor(roleName);
        assertNotNull(roleDescriptor);
        assertThat(roleDescriptor.hasRemoteIndicesPrivileges(), is(true));
        final Role role = Role.buildFromRoleDescriptor(roleDescriptor, new FieldPermissionsCache(Settings.EMPTY), RESTRICTED_INDICES);
        final List<RemoteIndicesPermission.RemoteIndicesGroup> groups = role.remoteIndices().remoteIndicesGroups();
        assertThat(roleName, groups.stream().allMatch(g -> g.checkRemoteClusterAlias(randomAlphaOfLengthBetween(3, 10))), is(true));
        return role;
    }

    private static void assertRemoteAllowed(Role role, String index, String action, boolean expected) {
        final boolean allowed = role.remoteIndices()
            .forCluster(randomAlphaOfLengthBetween(3, 10))
            .remoteIndicesGroups()
            .stream()
            .flatMap(g -> g.indicesPermissionGroups().stream())
            .anyMatch(g -> StringMatcher.of(g.indices()).test(index) && g.privilege().predicate().test(action));
        assertThat(action + " on remote " + index, allowed, is(expected));
    }

    /**
     * Verifies that kibana_system remote_indices grants cover the Elastic Defend endpoint patterns needed
     * when agents use a Fleet remote Elasticsearch output (CCS read-back via RCS 2.0 API-key auth).
     */
    public void testKibanaSystemRoleRemoteEndpointIndices() {
        final RoleDescriptor roleDescriptor = ReservedRolesStore.roleDescriptor("kibana_system");
        assertNotNull(roleDescriptor);
        assertThat(roleDescriptor.hasRemoteIndicesPrivileges(), is(true));

        final Set<String> remotePatterns = Arrays.stream(roleDescriptor.getRemoteIndicesPrivileges())
            .map(RoleDescriptor.RemoteIndicesPrivileges::indicesPrivileges)
            .flatMap(ip -> Arrays.stream(ip.getIndices()))
            .collect(Collectors.toSet());

        // Positive: all 6 Defend endpoint patterns must have remote read privileges.
        // Representative concrete names that each pattern must cover are listed in comments.
        assertThat(remotePatterns, hasItem(".logs-endpoint.action.responses-*"));  // .logs-endpoint.action.responses-default
        assertThat(remotePatterns, hasItem(".fleet-actions-results*"));             // .fleet-actions-results
        assertThat(remotePatterns, hasItem("metrics-endpoint.metadata_current_*")); // metrics-endpoint.metadata_current_default
        assertThat(remotePatterns, hasItem(".metrics-endpoint.metadata_united_default*")); // .metrics-endpoint.metadata_united_default
        assertThat(remotePatterns, hasItem("metrics-endpoint.policy-*"));           // metrics-endpoint.policy-default
        assertThat(remotePatterns, hasItem("logs-endpoint.events.*"));              // logs-endpoint.events.process-default

        // Negative: actions and heartbeat excluded for architectural reasons;
        // endpoint alerts may contain user data — Kibana intentionally reads them as the current user, not kibana_system.
        assertThat(remotePatterns, not(hasItem(".logs-endpoint.actions-*")));
        assertThat(remotePatterns, not(hasItem(".logs-endpoint.heartbeat-*")));
        assertThat(remotePatterns, not(hasItem("logs-endpoint.alerts-*")));

        // Verify each Defend remote entry carries read and read_cross_cluster privileges.
        final Set<String> defendPatterns = Set.of(
            ".logs-endpoint.action.responses-*",
            ".fleet-actions-results*",
            "metrics-endpoint.metadata_current_*",
            ".metrics-endpoint.metadata_united_default*",
            "metrics-endpoint.policy-*",
            "logs-endpoint.events.*"
        );
        Arrays.stream(roleDescriptor.getRemoteIndicesPrivileges())
            .map(RoleDescriptor.RemoteIndicesPrivileges::indicesPrivileges)
            .filter(ip -> Arrays.stream(ip.getIndices()).anyMatch(defendPatterns::contains))
            .forEach(ip -> {
                final List<String> privs = Arrays.asList(ip.getPrivileges());
                assertThat("Expected 'read' on remote Defend entry " + Arrays.toString(ip.getIndices()), privs, hasItem("read"));
                assertThat(
                    "Expected 'read_cross_cluster' on remote Defend entry " + Arrays.toString(ip.getIndices()),
                    privs,
                    hasItem("read_cross_cluster")
                );
            });

        // Of the Defend remote entries, only metrics-endpoint.metadata_current_* carries view_index_metadata, which the
        // endpoint.metadata_united transform needs to checkpoint its cross-cluster source on the remote.
        // The search assertions keep the checkpoint assertions from passing on names no pattern covers.
        final Role role = Role.buildFromRoleDescriptor(roleDescriptor, new FieldPermissionsCache(Settings.EMPTY), RESTRICTED_INDICES);
        assertRemoteAllowed(role, "metrics-endpoint.metadata_current_default", TransportSearchAction.TYPE.name(), true);
        assertRemoteAllowed(role, "metrics-endpoint.metadata_current_default", GetCheckpointAction.NAME, true);
        for (String index : List.of(
            ".logs-endpoint.action.responses-default",
            ".fleet-actions-results",
            ".metrics-endpoint.metadata_united_default",
            "metrics-endpoint.policy-default",
            "logs-endpoint.events.process-default"
        )) {
            assertRemoteAllowed(role, index, TransportSearchAction.TYPE.name(), true);
            assertRemoteAllowed(role, index, GetCheckpointAction.NAME, false);
        }
    }

    public void testAlertZeroWorkerRoles() {
        final TransportRequest request = mock(TransportRequest.class);
        final Authentication authentication = AuthenticationTestHelper.builder().build();
        final String applicationName = "kibana-.kibana";
        // One action per feature privilege, so a grant can only come from that exact privilege.
        final List<ApplicationPrivilegeDescriptor> applicationPrivilegeDescriptors = ALERTZERO_ALL_FEATURE_PRIVILEGES.stream()
            .map(privilege -> new ApplicationPrivilegeDescriptor(applicationName, privilege, Set.of("action:" + privilege), Map.of()))
            .toList();

        assertThat(ALERTZERO_WORKER_FEATURE_PRIVILEGES.size(), is(6));
        for (String roleName : ALERTZERO_WORKER_FEATURE_PRIVILEGES.keySet()) {
            assertThat(ReservedRolesStore.isReserved(roleName), is(true));
            final RoleDescriptor roleDescriptor = ReservedRolesStore.roleDescriptor(roleName);
            assertNotNull(roleDescriptor);
            assertThat(roleDescriptor.getMetadata(), hasEntry("_reserved", true));
            assertThat(roleDescriptor.getDescription(), containsString("AlertZero"));
            assertThat(roleDescriptor.getRunAs().length, is(0));

            final Role role = Role.buildFromRoleDescriptor(
                roleDescriptor,
                new FieldPermissionsCache(Settings.EMPTY),
                RESTRICTED_INDICES,
                applicationPrivilegeDescriptors
            );

            // Only monitor_inference cluster privilege
            assertThat(role.cluster().check(GetInferenceModelAction.NAME, request, authentication), is(true));
            assertThat(role.cluster().check(PutInferenceModelAction.NAME, request, authentication), is(false));
            assertThat(role.cluster().check(PutRoleAction.NAME, request, authentication), is(false));
            assertThat(role.cluster().check(TransportClusterHealthAction.NAME, request, authentication), is(false));
            assertFalse(role.runAs().check(randomAlphaOfLengthBetween(1, 30)));

            // Index privileges
            ALERTZERO_WORKER_INDEX_PRIVILEGES.get(roleName).forEach((index, privileges) -> {
                final IndexAbstraction indexAbstraction = mockIndexAbstraction(index);
                final String reason = roleName + " on " + index;
                assertThat(
                    reason,
                    role.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(indexAbstraction),
                    is(privileges.contains("read"))
                );
                assertThat(
                    reason,
                    role.indices().allowedIndicesMatcher(TransportOpenPointInTimeAction.TYPE.name()).test(indexAbstraction),
                    is(privileges.contains("read"))
                );
                assertThat(
                    reason,
                    role.indices().allowedIndicesMatcher(GetMappingsAction.NAME).test(indexAbstraction),
                    is(privileges.contains("view_index_metadata"))
                );
                assertThat(
                    reason,
                    role.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(indexAbstraction),
                    is(privileges.contains("index"))
                );
                assertThat(
                    reason,
                    role.indices().allowedIndicesMatcher("indices:admin/refresh").test(indexAbstraction),
                    is(privileges.contains("maintenance"))
                );
                assertThat(
                    reason,
                    role.indices().allowedIndicesMatcher(AutoCreateAction.NAME).test(indexAbstraction),
                    is(privileges.contains("auto_configure"))
                );
                assertThat(reason, role.indices().allowedIndicesMatcher(TransportDeleteAction.NAME).test(indexAbstraction), is(false));
                assertThat(
                    reason,
                    role.indices().allowedIndicesMatcher(TransportDeleteIndexAction.TYPE.name()).test(indexAbstraction),
                    is(false)
                );
                assertThat(
                    reason,
                    role.indices().allowedIndicesMatcher(TransportUpdateSettingsAction.TYPE.name()).test(indexAbstraction),
                    is(false)
                );
            });
            assertNoAccessAllowed(role, TestRestrictedIndices.SAMPLE_RESTRICTED_NAMES);
            assertNoAccessAllowed(role, XPackPlugin.ASYNC_RESULTS_INDEX + randomAlphaOfLengthBetween(0, 2));

            // Kibana feature privileges, in every space
            final String space = "space:" + randomAlphaOfLengthBetween(1, 8);
            for (String privilege : ALERTZERO_ALL_FEATURE_PRIVILEGES) {
                assertThat(
                    roleName + " " + privilege,
                    role.application()
                        .grants(ApplicationPrivilegeTests.createPrivilege(applicationName, privilege, "action:" + privilege), space),
                    is(ALERTZERO_WORKER_FEATURE_PRIVILEGES.get(roleName).contains(privilege))
                );
            }
        }
    }

    /**
     * Ensures that all reserved roles are self-documented with a brief description.
     */
    public void testAllReservedRolesHaveDescription() {
        for (RoleDescriptor role : ReservedRolesStore.roleDescriptors()) {
            assertThat("reserved role [" + role.getName() + "] must have description", role.hasDescription(), is(true));
        }
    }

    private void assertAllIndicesAccessAllowed(Role role, String index) {
        logger.info("index name [{}]", index);
        assertThat(role.indices().allowedIndicesMatcher("indices:foo").test(mockIndexAbstraction(index)), is(true));
        assertThat(role.indices().allowedIndicesMatcher("indices:bar").test(mockIndexAbstraction(index)), is(true));
        assertThat(
            role.indices().allowedIndicesMatcher(TransportDeleteIndexAction.TYPE.name()).test(mockIndexAbstraction(index)),
            is(true)
        );
        assertThat(role.indices().allowedIndicesMatcher(GetIndexAction.NAME).test(mockIndexAbstraction(index)), is(true));
        assertThat(
            role.indices().allowedIndicesMatcher(TransportCreateIndexAction.TYPE.name()).test(mockIndexAbstraction(index)),
            is(true)
        );
        assertThat(role.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(mockIndexAbstraction(index)), is(true));
        assertThat(role.indices().allowedIndicesMatcher(TransportDeleteAction.NAME).test(mockIndexAbstraction(index)), is(true));
        assertThat(
            role.indices().allowedIndicesMatcher(TransportUpdateSettingsAction.TYPE.name()).test(mockIndexAbstraction(index)),
            is(true)
        );
        assertThat(role.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(mockIndexAbstraction(index)), is(true));
        assertThat(
            role.indices().allowedIndicesMatcher(TransportMultiSearchAction.TYPE.name()).test(mockIndexAbstraction(index)),
            is(true)
        );
        assertThat(role.indices().allowedIndicesMatcher(TransportGetAction.TYPE.name()).test(mockIndexAbstraction(index)), is(true));
        // inherits from 'all'
        assertThat(role.indices().allowedIndicesMatcher(READ_CROSS_CLUSTER_NAME).test(mockIndexAbstraction(index)), is(true));
    }

    private void assertReadWriteDocsAndMaintenanceButNotDeleteIndexAllowed(Role role, String index) {
        assertThat(
            role.indices().allowedIndicesMatcher(TransportDeleteIndexAction.TYPE.name()).test(mockIndexAbstraction(index)),
            is(false)
        );
        assertThat(role.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(mockIndexAbstraction(index)), is(true));
        assertThat(role.indices().allowedIndicesMatcher(TransportGetAction.TYPE.name()).test(mockIndexAbstraction(index)), is(true));
        assertThat(role.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(mockIndexAbstraction(index)), is(true));
        assertThat(role.indices().allowedIndicesMatcher(TransportUpdateAction.NAME).test(mockIndexAbstraction(index)), is(true));
        assertThat(role.indices().allowedIndicesMatcher(TransportDeleteAction.NAME).test(mockIndexAbstraction(index)), is(true));
        assertThat(role.indices().allowedIndicesMatcher(TransportBulkAction.NAME).test(mockIndexAbstraction(index)), is(true));
        assertThat(role.indices().allowedIndicesMatcher("indices:admin/refresh*").test(mockIndexAbstraction(index)), is(true));
        assertThat(role.indices().allowedIndicesMatcher("indices:admin/flush*").test(mockIndexAbstraction(index)), is(true));
        assertThat(role.indices().allowedIndicesMatcher("indices:admin/synced_flush").test(mockIndexAbstraction(index)), is(true));
        assertThat(role.indices().allowedIndicesMatcher("indices:admin/forcemerge*").test(mockIndexAbstraction(index)), is(true));
    }

    private void assertReadWriteDocsButNotDeleteIndexAllowed(Role role, String index) {
        assertThat(
            role.indices().allowedIndicesMatcher(TransportDeleteIndexAction.TYPE.name()).test(mockIndexAbstraction(index)),
            is(false)
        );

        assertThat(role.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(mockIndexAbstraction(index)), is(true));
        assertThat(role.indices().allowedIndicesMatcher(TransportGetAction.TYPE.name()).test(mockIndexAbstraction(index)), is(true));
        assertThat(role.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(mockIndexAbstraction(index)), is(true));
        assertThat(role.indices().allowedIndicesMatcher(TransportUpdateAction.NAME).test(mockIndexAbstraction(index)), is(true));
        assertThat(role.indices().allowedIndicesMatcher(TransportDeleteAction.NAME).test(mockIndexAbstraction(index)), is(true));
        assertThat(role.indices().allowedIndicesMatcher(TransportBulkAction.NAME).test(mockIndexAbstraction(index)), is(true));
    }

    private void assertReadWriteAndManage(Role role, String index) {
        assertThat(
            role.indices().allowedIndicesMatcher(TransportDeleteIndexAction.TYPE.name()).test(mockIndexAbstraction(index)),
            is(true)
        );
        assertThat(
            role.indices().allowedIndicesMatcher(TransportFieldCapabilitiesAction.NAME + "*").test(mockIndexAbstraction(index)),
            is(true)
        );
        assertThat(
            role.indices().allowedIndicesMatcher(TransportCreateIndexAction.TYPE.name()).test(mockIndexAbstraction(index)),
            is(true)
        );
        assertThat(
            role.indices().allowedIndicesMatcher(TransportUpdateSettingsAction.TYPE.name()).test(mockIndexAbstraction(index)),
            is(true)
        );
        assertThat(role.indices().allowedIndicesMatcher(GetRollupIndexCapsAction.NAME + "*").test(mockIndexAbstraction(index)), is(true));
        assertThat(role.indices().allowedIndicesMatcher("indices:admin/*").test(mockIndexAbstraction(index)), is(true));
        assertThat(role.indices().allowedIndicesMatcher("indices:monitor/*").test(mockIndexAbstraction(index)), is(true));
        assertThat(
            role.indices().allowedIndicesMatcher(TransportAutoPutMappingAction.TYPE.name()).test(mockIndexAbstraction(index)),
            is(true)
        );
        assertThat(role.indices().allowedIndicesMatcher(AutoCreateAction.NAME).test(mockIndexAbstraction(index)), is(true));

        assertThat(role.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(mockIndexAbstraction(index)), is(true));
        assertThat(role.indices().allowedIndicesMatcher(TransportGetAction.TYPE.name()).test(mockIndexAbstraction(index)), is(true));
        assertThat(role.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(mockIndexAbstraction(index)), is(true));
        assertThat(role.indices().allowedIndicesMatcher(TransportUpdateAction.NAME).test(mockIndexAbstraction(index)), is(true));
        assertThat(role.indices().allowedIndicesMatcher(TransportDeleteAction.NAME).test(mockIndexAbstraction(index)), is(true));
        assertThat(role.indices().allowedIndicesMatcher(TransportBulkAction.NAME).test(mockIndexAbstraction(index)), is(true));
    }

    private void assertOnlyReadAllowed(Role role, String index) {
        assertThat(
            role.indices().allowedIndicesMatcher(TransportDeleteIndexAction.TYPE.name()).test(mockIndexAbstraction(index)),
            is(false)
        );
        assertThat(
            role.indices().allowedIndicesMatcher(TransportCreateIndexAction.TYPE.name()).test(mockIndexAbstraction(index)),
            is(false)
        );
        assertThat(
            role.indices().allowedIndicesMatcher(TransportUpdateSettingsAction.TYPE.name()).test(mockIndexAbstraction(index)),
            is(false)
        );
        assertThat(role.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(mockIndexAbstraction(index)), is(true));
        assertThat(role.indices().allowedIndicesMatcher(TransportGetAction.TYPE.name()).test(mockIndexAbstraction(index)), is(true));
        assertThat(role.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(mockIndexAbstraction(index)), is(false));
        assertThat(role.indices().allowedIndicesMatcher(TransportUpdateAction.NAME).test(mockIndexAbstraction(index)), is(false));
        assertThat(role.indices().allowedIndicesMatcher(TransportDeleteAction.NAME).test(mockIndexAbstraction(index)), is(false));
        assertThat(role.indices().allowedIndicesMatcher(TransportBulkAction.NAME).test(mockIndexAbstraction(index)), is(false));

        assertNoAccessAllowed(role, TestRestrictedIndices.SAMPLE_RESTRICTED_NAMES);
        assertNoAccessAllowed(role, XPackPlugin.ASYNC_RESULTS_INDEX + randomAlphaOfLengthBetween(0, 2));
    }

    private void assertViewIndexMetadata(Role role, String index) {
        Arrays.asList(
            GetAliasesAction.NAME,
            GetIndexAction.NAME,
            GetFieldMappingsAction.NAME + "*",
            GetMappingsAction.NAME,
            TransportClusterSearchShardsAction.TYPE.name(),
            TransportSearchShardsAction.TYPE.name(),
            ValidateQueryAction.NAME + "*",
            GetSettingsAction.NAME,
            ExplainLifecycleAction.NAME,
            GetDataStreamAction.NAME,
            ResolveIndexAction.NAME,
            TransportFieldCapabilitiesAction.NAME + "*",
            GetRollupIndexCapsAction.NAME + "*"
        ).forEach(action -> assertThat(role.indices().allowedIndicesMatcher(action).test(mockIndexAbstraction(index)), is(true)));
    }

    private void assertNoAccessAllowed(Role role, Collection<String> indices) {
        for (String index : indices) {
            assertNoAccessAllowed(role, index);
        }
    }

    private void assertNoAccessAllowed(Role role, String index) {
        assertThat(
            role.indices().allowedIndicesMatcher(TransportDeleteIndexAction.TYPE.name()).test(mockIndexAbstraction(index)),
            is(false)
        );
        assertThat(
            role.indices().allowedIndicesMatcher(TransportCreateIndexAction.TYPE.name()).test(mockIndexAbstraction(index)),
            is(false)
        );
        assertThat(
            role.indices().allowedIndicesMatcher(TransportUpdateSettingsAction.TYPE.name()).test(mockIndexAbstraction(index)),
            is(false)
        );
        assertThat(role.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(mockIndexAbstraction(index)), is(false));
        assertThat(role.indices().allowedIndicesMatcher(TransportGetAction.TYPE.name()).test(mockIndexAbstraction(index)), is(false));
        assertThat(role.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(mockIndexAbstraction(index)), is(false));
        assertThat(role.indices().allowedIndicesMatcher(TransportUpdateAction.NAME).test(mockIndexAbstraction(index)), is(false));
        assertThat(role.indices().allowedIndicesMatcher(TransportDeleteAction.NAME).test(mockIndexAbstraction(index)), is(false));
        assertThat(role.indices().allowedIndicesMatcher(TransportBulkAction.NAME).test(mockIndexAbstraction(index)), is(false));
    }

    public void testLogstashAdminRole() {
        final TransportRequest request = mock(TransportRequest.class);
        final Authentication authentication = AuthenticationTestHelper.builder().build();

        RoleDescriptor roleDescriptor = ReservedRolesStore.roleDescriptor("logstash_admin");
        assertNotNull(roleDescriptor);
        assertThat(roleDescriptor.getMetadata(), hasEntry("_reserved", true));

        Role logstashAdminRole = Role.buildFromRoleDescriptor(
            roleDescriptor,
            new FieldPermissionsCache(Settings.EMPTY),
            RESTRICTED_INDICES
        );
        assertThat(logstashAdminRole.cluster().check(TransportClusterHealthAction.NAME, request, authentication), is(false));
        assertThat(logstashAdminRole.cluster().check(TransportPutIndexTemplateAction.TYPE.name(), request, authentication), is(false));
        assertThat(logstashAdminRole.cluster().check(TransportClusterRerouteAction.TYPE.name(), request, authentication), is(false));
        assertThat(logstashAdminRole.cluster().check(ClusterUpdateSettingsAction.NAME, request, authentication), is(false));
        assertThat(logstashAdminRole.cluster().check(DelegatePkiAuthenticationAction.NAME, request, authentication), is(false));

        assertThat(logstashAdminRole.cluster().check("cluster:admin/logstash/pipeline/delete", request, authentication), is(true));
        assertThat(logstashAdminRole.cluster().check("cluster:admin/logstash/pipeline/get", request, authentication), is(true));
        assertThat(logstashAdminRole.cluster().check("cluster:admin/logstash/pipeline/put", request, authentication), is(true));

        assertThat(logstashAdminRole.runAs().check(randomAlphaOfLengthBetween(1, 30)), is(false));

        assertThat(
            logstashAdminRole.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(mockIndexAbstraction("foo")),
            is(false)
        );
        assertThat(
            logstashAdminRole.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(mockIndexAbstraction(".reporting")),
            is(false)
        );
        assertThat(
            logstashAdminRole.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(mockIndexAbstraction(".logstash")),
            is(true)
        );
        assertThat(
            logstashAdminRole.indices().allowedIndicesMatcher("indices:foo").test(mockIndexAbstraction(randomAlphaOfLengthBetween(8, 24))),
            is(false)
        );

        final String index = ".logstash-" + randomIntBetween(0, 5);

        assertThat(
            logstashAdminRole.indices().allowedIndicesMatcher(TransportDeleteAction.NAME).test(mockIndexAbstraction(index)),
            is(true)
        );
        assertThat(
            logstashAdminRole.indices().allowedIndicesMatcher(TransportDeleteIndexAction.TYPE.name()).test(mockIndexAbstraction(index)),
            is(true)
        );
        assertThat(
            logstashAdminRole.indices().allowedIndicesMatcher(TransportCreateIndexAction.TYPE.name()).test(mockIndexAbstraction(index)),
            is(true)
        );
        assertThat(
            logstashAdminRole.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(mockIndexAbstraction(index)),
            is(true)
        );
        assertThat(
            logstashAdminRole.indices().allowedIndicesMatcher(TransportGetAction.TYPE.name()).test(mockIndexAbstraction(index)),
            is(true)
        );
        assertThat(
            logstashAdminRole.indices().allowedIndicesMatcher(TransportSearchAction.TYPE.name()).test(mockIndexAbstraction(index)),
            is(true)
        );
        assertThat(
            logstashAdminRole.indices().allowedIndicesMatcher(TransportMultiSearchAction.TYPE.name()).test(mockIndexAbstraction(index)),
            is(true)
        );
        assertThat(
            logstashAdminRole.indices().allowedIndicesMatcher(TransportUpdateSettingsAction.TYPE.name()).test(mockIndexAbstraction(index)),
            is(true)
        );
    }

    public void testIncludeReservedRolesSetting() {
        // default value
        final List<String> defaultIncludes = INCLUDED_RESERVED_ROLES_SETTING.get(Settings.EMPTY);
        assertThat(defaultIncludes, containsInAnyOrder(ReservedRolesStore.names().toArray(String[]::new)));

        // must include superuser
        final String[] includedRolesWithoutSuperuser = randomArray(
            0,
            8,
            String[]::new,
            () -> randomValueOtherThanMany(name -> name.equals("superuser"), () -> randomFrom(ReservedRolesStore.names()))
        );
        final IllegalArgumentException e1 = expectThrows(
            IllegalArgumentException.class,
            () -> INCLUDED_RESERVED_ROLES_SETTING.get(
                Settings.builder().putList("xpack.security.reserved_roles.include", includedRolesWithoutSuperuser).build()
            )
        );
        assertThat(e1.getMessage(), containsString("the [superuser] reserved role must be included"));

        // all roles names must be known
        final List<String> includedRoles = new ArrayList<>();
        includedRoles.add("superuser");
        IntStream.range(0, randomIntBetween(0, 3)).forEach(ignore -> includedRoles.add(randomFrom(ReservedRolesStore.names())));
        IntStream.range(0, randomIntBetween(1, 3))
            .forEach(
                ignore -> includedRoles.add(
                    randomValueOtherThanMany(name -> ReservedRolesStore.names().contains(name), () -> randomAlphaOfLengthBetween(5, 20))
                )
            );
        final IllegalArgumentException e2 = expectThrows(
            IllegalArgumentException.class,
            () -> INCLUDED_RESERVED_ROLES_SETTING.get(
                Settings.builder().putList("xpack.security.reserved_roles.include", includedRoles).build()
            )
        );
        assertThat(e2.getMessage(), containsString("unknown reserved roles to include"));
    }

    public void testIncludeReservedRoles() {
        final Set<String> allRoleNames = ReservedRolesStore.names();
        final Set<String> includedRoles = new HashSet<>();
        includedRoles.add("superuser");
        IntStream.range(0, randomIntBetween(0, 3)).forEach(ignore -> includedRoles.add(randomFrom(allRoleNames)));

        final var reservedRolesStore = new ReservedRolesStore(includedRoles);
        for (String roleName : allRoleNames) {
            final PlainActionFuture<RoleRetrievalResult> future = new PlainActionFuture<>();
            if (includedRoles.contains(roleName)) {
                assertThat(ReservedRolesStore.isReserved(roleName), is(true));
                assertThat(ReservedRolesStore.names(), hasItem(roleName));

                reservedRolesStore.accept(Set.of(roleName), future);
                final RoleRetrievalResult roleRetrievalResult = future.actionGet();
                assertThat(roleRetrievalResult.isSuccess(), is(true));
                assertThat(roleRetrievalResult.getDescriptors().stream().map(RoleDescriptor::getName).toList(), contains(roleName));

                assertThat(ReservedRolesStore.roleDescriptor(roleName), notNullValue());
            } else {
                assertThat(ReservedRolesStore.isReserved(roleName), is(false));
                assertThat(ReservedRolesStore.names(), not(hasItem(roleName)));

                reservedRolesStore.accept(Set.of(roleName), future);
                final RoleRetrievalResult roleRetrievalResult = future.actionGet();
                assertThat(roleRetrievalResult.isSuccess(), is(true));
                assertThat(roleRetrievalResult.getDescriptors(), emptyIterable());

                assertThat(ReservedRolesStore.roleDescriptor(roleName), nullValue());
            }
        }

        assertThat(
            ReservedRolesStore.roleDescriptors().stream().map(RoleDescriptor::getName).collect(Collectors.toUnmodifiableSet()),
            equalTo(includedRoles)
        );
    }

    public void testEnrichUserRole() {
        final TransportRequest request = mock(TransportRequest.class);
        final Authentication authentication = AuthenticationTestHelper.builder().build();

        RoleDescriptor roleDescriptor = ReservedRolesStore.roleDescriptor("enrich_user");
        assertNotNull(roleDescriptor);
        assertThat(roleDescriptor.getMetadata(), hasEntry("_reserved", true));

        Role role = Role.buildFromRoleDescriptor(roleDescriptor, new FieldPermissionsCache(Settings.EMPTY), RESTRICTED_INDICES);
        assertTrue(role.cluster().check("cluster:admin/xpack/enrich/put", request, authentication));
        assertTrue(role.cluster().check("cluster:admin/xpack/enrich/execute", request, authentication));
        assertTrue(role.cluster().check("cluster:admin/xpack/enrich/esql/resolve", request, authentication));
        assertTrue(role.cluster().check("cluster:admin/xpack/enrich/esql/lookup", request, authentication));
        assertFalse(role.runAs().check(randomAlphaOfLengthBetween(1, 30)));
        assertFalse(role.indices().allowedIndicesMatcher(TransportIndexAction.NAME).test(mockIndexAbstraction("foo")));
        assertOnlyReadAllowed(role, ".enrich-foo");
    }

    public void testInferenceAdminRole() {
        final TransportRequest request = mock(TransportRequest.class);
        final Authentication authentication = AuthenticationTestHelper.builder().build();

        RoleDescriptor roleDescriptor = ReservedRolesStore.roleDescriptor("inference_admin");
        assertNotNull(roleDescriptor);
        assertThat(roleDescriptor.getMetadata(), hasEntry("_reserved", true));

        Role role = Role.buildFromRoleDescriptor(roleDescriptor, new FieldPermissionsCache(Settings.EMPTY), RESTRICTED_INDICES);
        assertTrue(role.cluster().check("cluster:monitor/xpack/inference/post", request, authentication));
        assertTrue(role.cluster().check("cluster:monitor/xpack/inference/get", request, authentication));
        assertTrue(role.cluster().check("cluster:admin/xpack/inference/put", request, authentication));
        assertTrue(role.cluster().check("cluster:admin/xpack/inference/delete", request, authentication));
        assertTrue(role.cluster().check("cluster:monitor/xpack/ml/trained_models/deployment/infer", request, authentication));
        assertTrue(role.cluster().check("cluster:admin/xpack/ml/trained_models/deployment/start", request, authentication));
        assertTrue(role.cluster().check("cluster:admin/xpack/ml/trained_models/deployment/stop", request, authentication));
        assertFalse(role.runAs().check(randomAlphaOfLengthBetween(1, 30)));
        assertNoAccessAllowed(role, ".inference");
    }

    public void testInferenceUserRole() {
        final TransportRequest request = mock(TransportRequest.class);
        final Authentication authentication = AuthenticationTestHelper.builder().build();

        RoleDescriptor roleDescriptor = ReservedRolesStore.roleDescriptor("inference_user");
        assertNotNull(roleDescriptor);
        assertThat(roleDescriptor.getMetadata(), hasEntry("_reserved", true));

        Role role = Role.buildFromRoleDescriptor(roleDescriptor, new FieldPermissionsCache(Settings.EMPTY), RESTRICTED_INDICES);
        assertTrue(role.cluster().check("cluster:monitor/xpack/inference/post", request, authentication));
        assertTrue(role.cluster().check("cluster:monitor/xpack/inference/get", request, authentication));
        assertFalse(role.cluster().check("cluster:admin/xpack/inference/put", request, authentication));
        assertFalse(role.cluster().check("cluster:admin/xpack/inference/delete", request, authentication));
        assertTrue(role.cluster().check("cluster:monitor/xpack/ml/trained_models/deployment/infer", request, authentication));
        assertFalse(role.cluster().check("cluster:admin/xpack/ml/trained_models/deployment/start", request, authentication));
        assertFalse(role.cluster().check("cluster:admin/xpack/ml/trained_models/deployment/stop", request, authentication));
        assertFalse(role.runAs().check(randomAlphaOfLengthBetween(1, 30)));
        assertNoAccessAllowed(role, ".inference");
    }

    private IndexAbstraction mockIndexAbstraction(String name) {
        IndexAbstraction mock = mock(IndexAbstraction.class);
        when(mock.getName()).thenReturn(name);
        when(mock.getType()).thenReturn(
            randomFrom(IndexAbstraction.Type.CONCRETE_INDEX, IndexAbstraction.Type.ALIAS, IndexAbstraction.Type.DATA_STREAM)
        );
        return mock;
    }
}
