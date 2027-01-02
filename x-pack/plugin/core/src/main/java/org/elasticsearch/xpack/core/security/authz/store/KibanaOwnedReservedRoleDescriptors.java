/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.core.security.authz.store;

import org.elasticsearch.action.admin.indices.alias.TransportIndicesAliasesAction;
import org.elasticsearch.action.admin.indices.alias.get.GetAliasesAction;
import org.elasticsearch.action.admin.indices.delete.TransportDeleteIndexAction;
import org.elasticsearch.action.admin.indices.mapping.put.TransportAutoPutMappingAction;
import org.elasticsearch.action.admin.indices.mapping.put.TransportPutMappingAction;
import org.elasticsearch.action.admin.indices.rollover.RolloverAction;
import org.elasticsearch.action.admin.indices.settings.put.TransportUpdateSettingsAction;
import org.elasticsearch.common.util.ArrayUtils;
import org.elasticsearch.xpack.core.monitoring.action.MonitoringBulkAction;
import org.elasticsearch.xpack.core.security.action.apikey.InvalidateApiKeyAction;
import org.elasticsearch.xpack.core.security.action.privilege.GetBuiltinPrivilegesAction;
import org.elasticsearch.xpack.core.security.action.profile.ActivateProfileAction;
import org.elasticsearch.xpack.core.security.action.profile.GetProfilesAction;
import org.elasticsearch.xpack.core.security.action.profile.SuggestProfilesAction;
import org.elasticsearch.xpack.core.security.action.service.GetServiceAccountAction;
import org.elasticsearch.xpack.core.security.action.service.QueryServiceAccountAction;
import org.elasticsearch.xpack.core.security.action.user.ProfileHasPrivilegesAction;
import org.elasticsearch.xpack.core.security.authz.RoleDescriptor;
import org.elasticsearch.xpack.core.security.authz.permission.RemoteClusterPermissionGroup;
import org.elasticsearch.xpack.core.security.authz.permission.RemoteClusterPermissions;
import org.elasticsearch.xpack.core.security.authz.privilege.ClusterPrivilegeResolver;
import org.elasticsearch.xpack.core.security.authz.privilege.ConfigurableClusterPrivilege;
import org.elasticsearch.xpack.core.security.authz.privilege.ConfigurableClusterPrivileges;
import org.elasticsearch.xpack.core.security.support.MetadataUtils;

import java.util.Map;
import java.util.Set;

import static org.elasticsearch.xpack.core.security.authz.store.ReservedRolesStore.getRemoteIndicesReadPrivileges;

/**
 * This exists in a separate file so it can be assigned to the Kibana security
 * team in the CODEOWNERS file
 */
class KibanaOwnedReservedRoleDescriptors {

    // package-private to expose to ReservedRoleStore
    static RoleDescriptor kibanaAdminUser(String name, Map<String, Object> metadata) {
        return new RoleDescriptor(
            name,
            null,
            null,
            new RoleDescriptor.ApplicationResourcePrivileges[] {
                RoleDescriptor.ApplicationResourcePrivileges.builder()
                    .application("kibana-.kibana")
                    .resources("*")
                    .privileges("all")
                    .build() },
            null,
            null,
            metadata,
            null,
            null,
            null,
            null,
            "Grants access to all features in Kibana."
        );
    }

    // package-private to expose to ReservedRoleStore
    static RoleDescriptor kibanaSystem(String name) {
        return new RoleDescriptor(
            name,
            new String[] {
                "monitor",
                "manage_index_templates",
                // manage_inference required for Kibana's inference plugin to setup an ELSER endpoint.
                "manage_inference",
                MonitoringBulkAction.NAME,
                "manage_saml",
                "manage_token",
                "manage_oidc",
                // For SLO to install enrich policy
                "manage_enrich",
                // For Fleet package upgrade
                "manage_pipeline",
                "manage_ilm",
                // For connectors telemetry
                "monitor_connector",
                // For the endpoint package that ships a transform
                "manage_transform",
                InvalidateApiKeyAction.NAME,
                "grant_api_key",
                "clone_api_key",
                "manage_own_api_key",
                GetBuiltinPrivilegesAction.NAME,
                "delegate_pki",
                GetProfilesAction.NAME,
                ActivateProfileAction.NAME,
                SuggestProfilesAction.NAME,
                ProfileHasPrivilegesAction.NAME,
                // To show the service account a workload runs as to users who can see the workload but cannot read
                // security. Read-only actions are named individually because "read_security" also covers users, roles,
                // API keys and service account tokens, and "manage_service_account" also covers creating and deleting
                // tokens.
                QueryServiceAccountAction.NAME,
                GetServiceAccountAction.NAME,
                "write_fleet_secrets",
                // To facilitate ML UI functionality being controlled using Kibana security
                // privileges
                "manage_ml",
                // The symbolic constant for this one is in SecurityActionMapper, so not
                // accessible from X-Pack core
                "cluster:admin/analyze",
                "cluster:admin/script/put",
                "cluster:admin/script/get",
                // To allow Kibana to delete project routing expressions.
                "cluster:admin/project_routing/delete",
                // To allow Kibana to read project routing expressions.
                // Already covered by "monitor"; granted explicitly to record the dependency.
                "cluster:monitor/project_routing/get",
                // To facilitate using the file uploader functionality
                "monitor_text_structure",
                // To cancel tasks and delete async searches
                "cancel_task",
                // To toggle logs streams activation
                "cluster:admin/streams/logs/toggle",
                // To read the totals of the on-prem usage store
                "cluster:admin/xpack/metering/usage/totals" },
            new RoleDescriptor.IndicesPrivileges[] {
                // System indices defined in KibanaPlugin
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices(".kibana*", ".reindexed-v8-kibana*", ".reporting-*", ".chat-*", ".workflows-*")
                    .privileges("all")
                    .allowRestrictedIndices(true)
                    .build(),
                // Context Engine system indices defined in ContextEnginePlugin
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices(".context-engine-*", ".contextengine-*")
                    .privileges("read", "write", "manage")
                    .allowRestrictedIndices(true)
                    .build(),
                // Feature flags system indices defined in KibanaPlugin. Kibana creates and manages them.
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices(".feature-flags*")
                    .privileges("all")
                    .allowRestrictedIndices(true)
                    .build(),
                RoleDescriptor.IndicesPrivileges.builder().indices(".monitoring-*").privileges("read", "read_cross_cluster").build(),
                RoleDescriptor.IndicesPrivileges.builder().indices(".management-beats").privileges("create_index", "read", "write").build(),
                // To facilitate ML UI functionality being controlled using Kibana security
                // privileges
                RoleDescriptor.IndicesPrivileges.builder().indices(".ml-anomalies*", ".ml-stats-*").privileges("read").build(),
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices(".ml-annotations*", ".ml-notifications*")
                    .privileges("read", "write")
                    .build(),
                // And the reindexed indices from v7
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices(".reindexed-v8-ml-annotations*", ".reindexed-v8-ml-notifications*")
                    .privileges("read", "write")
                    .build(),

                // APM agent configuration - system index defined in KibanaPlugin
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices(".apm-agent-configuration")
                    .privileges("all")
                    .allowRestrictedIndices(true)
                    .build(),

                // APM custom link index creation - system index defined in KibanaPlugin
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices(".apm-custom-link")
                    .privileges("all")
                    .allowRestrictedIndices(true)
                    .build(),

                // APM source map index creation - system index defined in KibanaPlugin
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices(".apm-source-map")
                    .privileges("all")
                    .allowRestrictedIndices(true)
                    .build(),

                // APM telemetry queries APM indices in kibana task runner
                RoleDescriptor.IndicesPrivileges.builder().indices("apm-*").privileges("read", "read_cross_cluster").build(),
                RoleDescriptor.IndicesPrivileges.builder().indices("logs-apm.*").privileges("read", "read_cross_cluster").build(),
                RoleDescriptor.IndicesPrivileges.builder().indices("metrics-apm.*").privileges("read", "read_cross_cluster").build(),
                RoleDescriptor.IndicesPrivileges.builder().indices("traces-apm.*").privileges("read", "read_cross_cluster").build(),
                RoleDescriptor.IndicesPrivileges.builder().indices("traces-apm-*").privileges("read", "read_cross_cluster").build(),

                // Logstash telemetry queries of kibana task runner to access Logstash metric
                // indices
                RoleDescriptor.IndicesPrivileges.builder().indices("metrics-logstash.*").privileges("read").build(),

                // Data telemetry reads mappings, metadata and stats of indices
                RoleDescriptor.IndicesPrivileges.builder().indices("*").privileges("view_index_metadata", "monitor").build(),
                // Endpoint diagnostic information. Kibana reads from these indices to send
                // telemetry and also creates the index when policies are first created
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices(".logs-endpoint.diagnostic.collection-*")
                    .privileges("read", "create_index")
                    .build(),
                // To write usage to the on-prem usage store.
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices(".metering-usage")
                    .privileges("indices:data/write/metering/usage")
                    .allowRestrictedIndices(true)
                    .build(),
                // Fleet secrets. Kibana can only write to this index.
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices(".fleet-secrets*")
                    .privileges("write", "delete", "create_index")
                    .allowRestrictedIndices(true)
                    .build(),
                // Integrations knowledge base: Fleet creates, manages, and uses this index to store knowledge base documents to be consumed
                // by AI assistants to support integrations
                // assistants.
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices(".integration_knowledge*")
                    .privileges("read", "write", "create_index")
                    .allowRestrictedIndices(true)
                    .build(),
                // Other Fleet indices. Kibana reads and writes to these indices to manage
                // Elastic Agents.
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices(".fleet-actions*")
                    .privileges("all")
                    .allowRestrictedIndices(true)
                    .build(),
                RoleDescriptor.IndicesPrivileges.builder().indices(".fleet-agents*").privileges("all").allowRestrictedIndices(true).build(),
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices(".fleet-artifacts*")
                    .privileges("all")
                    .allowRestrictedIndices(true)
                    .build(),
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices(".fleet-enrollment-api-keys*")
                    .privileges("all")
                    .allowRestrictedIndices(true)
                    .build(),
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices(".fleet-policies*")
                    .privileges("all")
                    .allowRestrictedIndices(true)
                    .build(),
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices(".fleet-policies-leader*")
                    .privileges("all")
                    .allowRestrictedIndices(true)
                    .build(),
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices(".fleet-servers*")
                    .privileges("all")
                    .allowRestrictedIndices(true)
                    .build(),
                RoleDescriptor.IndicesPrivileges.builder().indices(".fleet-fileds*").privileges("all").allowRestrictedIndices(true).build(),
                // 8.9 BWC
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices(".fleet-file-data-*")
                    .privileges("all")
                    .allowRestrictedIndices(true)
                    .build(),
                RoleDescriptor.IndicesPrivileges.builder().indices(".fleet-files-*").privileges("all").allowRestrictedIndices(true).build(),
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices(".fleet-filedelivery-data-*")
                    .privileges("all")
                    .allowRestrictedIndices(true)
                    .build(),
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices(".fleet-filedelivery-meta-*")
                    .privileges("all")
                    .allowRestrictedIndices(true)
                    .build(),
                // Fleet writes to this datastream for Agent status alerting feature
                RoleDescriptor.IndicesPrivileges.builder().indices("logs-elastic_agent.status_change-*").privileges("all").build(),
                // Fleet telemetry queries Agent Logs indices in kibana task runner
                RoleDescriptor.IndicesPrivileges.builder().indices("logs-elastic_agent*").privileges("read").build(),
                // Fleet publishes Agent metrics in kibana task runner
                RoleDescriptor.IndicesPrivileges.builder().indices("metrics-fleet_server*").privileges("all").build(),
                // Fleet reads output health from this index pattern
                RoleDescriptor.IndicesPrivileges.builder().indices("logs-fleet_server*").privileges("read", "delete_index").build(),
                // Fleet creates and writes this index for sync integrations feature
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices("fleet-synced-integrations", "fleet-synced-integrations-ccr*")
                    .privileges("create_index", "manage", "read", "write")
                    .build(),
                // Legacy "Alerts as data" used in Security Solution.
                // Kibana user creates these indices; reads / writes to them.
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices(ReservedRolesStore.ALERTS_LEGACY_INDEX, ReservedRolesStore.ALERTS_LEGACY_INDEX_REINDEXED_V8)
                    .privileges("all")
                    .build(),
                // Used in Security Solution for value lists.
                // Kibana user creates these indices; reads / writes to them.
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices(
                        ReservedRolesStore.LISTS_INDEX,
                        ReservedRolesStore.LISTS_ITEMS_INDEX,
                        ReservedRolesStore.LISTS_INDEX_REINDEXED_V8,
                        ReservedRolesStore.LISTS_ITEMS_INDEX_REINDEXED_V8
                    )
                    .privileges("all")
                    .build(),
                // Used in Security Solution for the threat intel supply pipeline.
                // Kibana user creates this index, reads / writes to it, and maintains the
                // per-space filtered aliases that Indicator Match rules read.
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices(ReservedRolesStore.THREAT_INTEL_INDICATORS_INDEX)
                    .privileges("all")
                    .build(),
                // "Alerts as data" internal backing indices used in Security Solution,
                // Observability, etc.
                // Kibana system user creates these indices; reads / writes to them via the
                // aliases (see below).
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices(ReservedRolesStore.ALERTS_BACKING_INDEX, ReservedRolesStore.ALERTS_BACKING_INDEX_REINDEXED)
                    .privileges("all")
                    .build(),
                // "Alerting V2" views prefix
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices(ReservedRolesStore.ALERTING_V2_ALERT_VIEWS, ReservedRolesStore.ALERTING_V2_RULE_VIEWS)
                    .privileges("create_view")
                    .build(),
                // Nightshift source views. Kibana creates, updates and deletes them as the Kibana system user, so end users
                // need no write privileges on them and cannot let a view drift from its saved object. Reads run as the user.
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices(ReservedRolesStore.NIGHTSHIFT_SOURCE_VIEWS)
                    .privileges("create_view", "delete_view")
                    .build(),
                // "Alerts as data" public index aliases used in Security Solution,
                // Observability, etc.
                // Kibana system user uses them to read / write alerts.
                RoleDescriptor.IndicesPrivileges.builder().indices(ReservedRolesStore.ALERTS_INDEX_ALIAS).privileges("all").build(),
                // "Cases as data" analytics indexes and aliases
                RoleDescriptor.IndicesPrivileges.builder().indices(ReservedRolesStore.CASES_ANALYTICS_INDEXES).privileges("all").build(),
                RoleDescriptor.IndicesPrivileges.builder().indices(ReservedRolesStore.CASES_ANALYTICS_ALIASES).privileges("all").build(),
                // "Alerting V2" indexes
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices(ReservedRolesStore.ALERTING_V2_ALERT_INDEX_ALIAS)
                    .privileges("all")
                    .build(),
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices(ReservedRolesStore.ALERTING_V2_RULE_INDEX_ALIAS)
                    .privileges("all")
                    .build(),
                // "Alerts as data" public index alias used in Security Solution
                // Kibana system user uses them to read / write alerts.
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices(ReservedRolesStore.ADHOC_ALERTS_BACKING_INDEX, ReservedRolesStore.ADHOC_ALERTS_INDEX_ALIAS)
                    .privileges(
                        "create_index",
                        "read",
                        "write",
                        "view_index_metadata",
                        "maintenance",
                        RolloverAction.NAME,
                        TransportIndicesAliasesAction.NAME,
                        TransportPutMappingAction.TYPE.name(),
                        TransportAutoPutMappingAction.TYPE.name(),
                        TransportUpdateSettingsAction.TYPE.name()
                    )
                    .build(),
                // "Alerts as data" public index alias used in Security Solution
                // Kibana system user uses them to read / write alerts.
                RoleDescriptor.IndicesPrivileges.builder().indices(ReservedRolesStore.PREVIEW_ALERTS_INDEX_ALIAS).privileges("all").build(),
                // "Alerts as data" internal backing indices used in Security Solution
                // Kibana system user creates these indices; reads / writes to them via the
                // aliases (see below).
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices(ReservedRolesStore.PREVIEW_ALERTS_BACKING_INDEX, ReservedRolesStore.PREVIEW_ALERTS_BACKING_INDEX_REINDEXED)
                    .privileges("all")
                    .build(),
                // Endpoint / Fleet policy responses. Kibana requires read access to send
                // telemetry
                RoleDescriptor.IndicesPrivileges.builder().indices("metrics-endpoint.policy-*").privileges("read").build(),
                // Endpoint metrics. Kibana requires read access to send telemetry
                RoleDescriptor.IndicesPrivileges.builder().indices("metrics-endpoint.metrics-*").privileges("read").build(),
                // Endpoint events. Kibana reads endpoint alert lineage for building and sending
                // telemetry
                RoleDescriptor.IndicesPrivileges.builder().indices("logs-endpoint.events.*").privileges("read").build(),
                // Elastic Defend remote output: cross-cluster read for response-action results,
                // agent action results, endpoint metadata, policy, and event indices.
                // These privileges enable kibana_system (and the elastic/kibana service account,
                // which reuses this descriptor) to read those indices from a remote data cluster
                // via CCS when agents use a Fleet remote Elasticsearch output.
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices(".logs-endpoint.action.responses-*")
                    .privileges("read", "read_cross_cluster")
                    .build(),
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices(".fleet-actions-results*")
                    .privileges("read", "read_cross_cluster")
                    .allowRestrictedIndices(true)
                    .build(),
                // Mirrors the remote_indices entry below (testRemoteIndicesPrivileges pairs them);
                // view_index_metadata adds nothing locally, where "*" already grants it.
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices("metrics-endpoint.metadata_current_*")
                    .privileges("read", "read_cross_cluster", "view_index_metadata")
                    .build(),
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices(".metrics-endpoint.metadata_united_default*")
                    .privileges("read", "read_cross_cluster")
                    .build(),
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices("metrics-endpoint.policy-*")
                    .privileges("read", "read_cross_cluster")
                    .build(),
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices("logs-endpoint.events.*")
                    .privileges("read", "read_cross_cluster")
                    .build(),
                // Fleet package install and upgrade
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices(
                        "logs-*",
                        "synthetics-*",
                        "traces-*",
                        "/metrics-.*&~(metrics-endpoint\\.metadata_current_default.*)/",
                        ".logs-endpoint.action.responses-*",
                        ".logs-endpoint.diagnostic.collection-*",
                        ".logs-endpoint.actions-*",
                        ".logs-endpoint.heartbeat-*",
                        ".logs-osquery_manager.actions-*",
                        ".logs-osquery_manager.action.responses-*",
                        "logs-osquery_manager.action.responses-*",
                        "logs-osquery_manager.result-*",
                        "profiling-*"
                    )
                    .privileges(
                        TransportUpdateSettingsAction.TYPE.name(),
                        TransportPutMappingAction.TYPE.name(),
                        RolloverAction.NAME,
                        "indices:admin/data_stream/lifecycle/put",
                        "indices:admin/forcemerge*"
                    )
                    .build(),
                // Kibana logs streams
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices("logs", "logs.*", "$.logs", "$.logs.*")
                    .privileges("read", "manage")
                    .build(),
                // Read access for all log data streams with a dot-separated namespace
                // (e.g. logs-<integration>.<dataset>)
                RoleDescriptor.IndicesPrivileges.builder().indices("logs-*.*").privileges("read").build(),
                // Read access for all OTEL metrics/traces data
                RoleDescriptor.IndicesPrivileges.builder().indices("traces-*.otel-*", "metrics-*.otel-*").privileges("read").build(),
                // Kibana Security Solution EDR workflows team
                // - `.endpoint-fleetfiles-*`:
                // indexes are used internally within Kibana in support of Elastic Defend scripts library.
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices(".endpoint-fleetfiles-*")
                    .privileges("auto_configure", "read", "write", "delete", "create_index", "manage")
                    .build(),

                // Kibana Security Solution EDR workflows team
                // 1.`.logs-endpoint.action.responses-*`:
                // Endpoint specific action responses. Kibana reads and writes (for third party agents)
                // to the index to display action responses to the user. `create_index`: is necessary
                // in order to ensure that the DOT datastream index is created by Kibana in order to
                // avoid errors on the Elastic Defend side when streaming documents to it.
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices(".logs-endpoint.action.responses-*")
                    .privileges("auto_configure", "read", "write", "create_index")
                    .build(),
                // Endpoint specific actions. Kibana reads and writes to this index to track new
                // actions and display them.
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices(".logs-endpoint.actions-*")
                    .privileges("auto_configure", "read", "write", "create_index")
                    .build(),
                // Legacy Osquery manager specific action responses. Kibana reads from these to
                // display responses to the user.
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices(".logs-osquery_manager.action.responses-*")
                    .privileges("auto_configure", "create_index", "read", "index", "delete")
                    .build(),
                // Osquery manager specific action responses. Kibana reads from these to display
                // responses to the user.
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices("logs-osquery_manager.action.responses-*")
                    .privileges("read", "view_index_metadata")
                    .build(),
                // Osquery manager specific actions. Kibana reads and writes to this index to
                // track new actions and display them.
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices(".logs-osquery_manager.actions-*")
                    .privileges("auto_configure", "create_index", "read", "index", "write", "delete")
                    .build(),
                // Osquery manager specific results. Kibana reads from these to display results to the user.
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices("logs-osquery_manager.result-*")
                    .privileges("read", "view_index_metadata")
                    .build(),

                // Third party agent (that use non-Elastic Defend integrations) info logs
                // indices.
                // Kibana reads from these to display agent status/info to the user.
                // These are indices that filebeat writes to, and the data in these indices are
                // ingested by Fleet integrations
                // in order to provide support for response actions related to malicious events
                // for such agents.
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices("logs-sentinel_one.*", "logs-crowdstrike.*", "logs-microsoft_defender_endpoint.*", "logs-m365_defender.*")
                    .privileges("read")
                    .build(),
                // For ILM policy for APM, Endpoint, & Synthetics packages that have delete
                // action
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices(
                        ".logs-endpoint.diagnostic.collection-*",
                        "logs-apm-*",
                        "logs-apm.*-*",
                        "logs-cloud_security_posture.findings-*",
                        "logs-cloud_security_posture.vulnerabilities-*",
                        "metrics-apm-*",
                        "metrics-apm.*-*",
                        "traces-apm-*",
                        "traces-apm.*-*",
                        "synthetics-http-*",
                        "synthetics-icmp-*",
                        "synthetics-tcp-*",
                        "synthetics-browser-*",
                        "synthetics-browser.network-*",
                        "synthetics-browser.screenshot-*"
                    )
                    .privileges(TransportDeleteIndexAction.TYPE.name())
                    .build(),
                // For src/dest indices of the Endpoint package that ships a transform
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices("metrics-endpoint.metadata*")
                    .privileges("read", "view_index_metadata")
                    .build(),
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices(
                        "metrics-endpoint.metadata_current_default*",
                        ".metrics-endpoint.metadata_current_default*",
                        ".metrics-endpoint.metadata_united_default*"
                    )
                    .privileges(
                        "create_index",
                        "delete_index",
                        "read",
                        "index",
                        TransportIndicesAliasesAction.NAME,
                        TransportUpdateSettingsAction.TYPE.name()
                    )
                    .build(),
                // For destination indices of the Threat Intel (ti_*) packages that ships a
                // transform for supporting IOC expiration
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices("logs-ti_*_latest.*")
                    .privileges(
                        "create_index",
                        "delete_index",
                        "read",
                        "index",
                        "delete",
                        "manage",
                        TransportIndicesAliasesAction.NAME,
                        TransportUpdateSettingsAction.TYPE.name()
                    )
                    .build(),
                // For source indices of the Threat Intel (ti_*) packages that ships a transform
                // for supporting IOC expiration
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices("logs-ti_*.*-*")
                    .privileges(
                        // Require "delete_index" to perform ILM policy actions
                        TransportDeleteIndexAction.TYPE.name(),
                        // Require "read" and "view_index_metadata" for transform
                        "read",
                        "view_index_metadata"
                    )
                    .build(),
                // For src/dest indices of the example transform package
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices("kibana_sample_data_*")
                    .privileges(
                        "create_index",
                        "delete_index",
                        "read",
                        "index",
                        "view_index_metadata",
                        TransportIndicesAliasesAction.NAME,
                        TransportUpdateSettingsAction.TYPE.name()
                    )
                    .build(),
                // For source indices of the Cloud Security Posture packages that ships a
                // transform
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices("logs-cloud_security_posture.findings-*", "logs-cloud_security_posture.vulnerabilities-*")
                    .privileges("read", "view_index_metadata")
                    .build(),
                // For destination indices of the Cloud Security Posture packages that ships a
                // transform
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices(
                        "logs-cloud_security_posture.findings_latest-default*",
                        "logs-cloud_security_posture.vulnerabilities_latest-default*"
                    )
                    .privileges(
                        "create_index",
                        "read",
                        "index",
                        "delete",

                        // Require "delete_index" to perform ILM policy actions
                        TransportDeleteIndexAction.TYPE.name(),
                        "manage",
                        TransportIndicesAliasesAction.NAME,
                        TransportUpdateSettingsAction.TYPE.name()
                    )
                    .build(),
                // For destination indices of the Cloud Security Posture packages that ships a
                // transform (specific for scores indexes, as of 9.0.0 score indices will need to have auto_put priviliges)
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices("logs-cloud_security_posture.scores-default*")
                    .privileges(
                        "create_index",
                        "read",
                        "index",
                        "delete",
                        // Require "delete_index" to perform ILM policy actions
                        TransportDeleteIndexAction.TYPE.name(),
                        TransportIndicesAliasesAction.NAME,
                        TransportUpdateSettingsAction.TYPE.name(),
                        TransportAutoPutMappingAction.TYPE.name()
                    )
                    .build(),
                // For source indices of the Cloud Detection & Response (CDR) packages that ships a
                // transform
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices(
                        "logs-wiz.vulnerability-*",
                        "logs-wiz.cloud_configuration_finding-*",
                        "logs-wiz.cloud_configuration_finding_full_posture-*",
                        "logs-google_scc.finding-*",
                        "logs-aws.securityhub_findings-*",
                        "logs-aws.securityhub_findings_full_posture-*",
                        "logs-aws_securityhub.finding-*",
                        "logs-aws.inspector-*",
                        "logs-aws.config-*",
                        "logs-amazon_security_lake.findings-*",
                        "logs-qualys_vmdr.asset_host_detection-*",
                        "logs-tenable_sc.vulnerability-*",
                        "logs-tenable_io.vulnerability-*",
                        "logs-rapid7_insightvm.vulnerability-*",
                        "logs-rapid7_insightvm.asset_vulnerability-*",
                        "logs-carbon_black_cloud.asset_vulnerability_summary-*"
                    )
                    .privileges("read", "view_index_metadata")
                    .build(),
                // For source indices of the Cloud Detection & Response (CDR) packages
                // that ships a transform and has ILM policy
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices(
                        "logs-m365_defender.vulnerability-*",
                        "logs-microsoft_defender_endpoint.vulnerability-*",
                        "logs-microsoft_defender_cloud.assessment-*",
                        "logs-prisma_cloud.misconfiguration-*",
                        "logs-prisma_cloud.vulnerability-*",
                        "logs-sentinel_one.application_risk-*"
                    )
                    .privileges(
                        "read",
                        "view_index_metadata",
                        // Require "delete_index" to perform ILM policy actions
                        TransportDeleteIndexAction.TYPE.name()
                    )
                    .build(),
                // For ExtraHop, QualysGAV, SentinelOne, Island Browser, Cyera, IRONSCALES, Axonius,
                // JupiterOne, PingDirectory and XM Cyber specific actions.
                // Kibana reads, writes and manages this index
                // for configured ILM policies.
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices(
                        "logs-extrahop.investigation-*",
                        "logs-qualys_gav.asset-*",
                        "logs-sentinel_one.application-*",
                        "logs-sentinel_one.threat_event-*",
                        "logs-sentinel_one.unified_alert-*",
                        "logs-island_browser.user-*",
                        "logs-island_browser.device-*",
                        "logs-cyera.classification-*",
                        "logs-cyera.issue-*",
                        "logs-cyera.datastore-*",
                        "logs-ironscales.incident-*",
                        "logs-axonius.adapter-*",
                        "logs-axonius.alert_finding-*",
                        "logs-axonius.application-*",
                        "logs-axonius.compute-*",
                        "logs-axonius.exposure-*",
                        "logs-axonius.gateway-*",
                        "logs-axonius.identity-*",
                        "logs-axonius.incident-*",
                        "logs-axonius.network-*",
                        "logs-axonius.storage-*",
                        "logs-axonius.ticket-*",
                        "logs-axonius.user-*",
                        "logs-jupiter_one.risks_and_alerts-*",
                        "logs-ping_directory.user-*",
                        "logs-xm_cyber.device-*",
                        "logs-xm_cyber.product-*",
                        "logs-xm_cyber.vulnerability_instance-*"
                    )
                    .privileges(
                        "manage",
                        "create_index",
                        "read",
                        "index",
                        "write",
                        "delete",
                        // Require "delete_index" to perform ILM policy actions
                        TransportDeleteIndexAction.TYPE.name(),
                        TransportIndicesAliasesAction.NAME,
                        TransportAutoPutMappingAction.TYPE.name()
                    )
                    .build(),
                // For alias indices of the Cloud Detection & Response (CDR) packages that ships a
                // transform
                RoleDescriptor.IndicesPrivileges.builder()
                    // manage privilege required by the index alias
                    .indices("security_solution-*.vulnerability_latest", "security_solution-*.misconfiguration_latest")
                    .privileges("manage", "read", TransportIndicesAliasesAction.NAME, TransportUpdateSettingsAction.TYPE.name())
                    .build(),
                // For destination indices of the Cloud Detection & Response (CDR) packages that ships a
                // transform
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices("security_solution-*.vulnerability_latest-*", "security_solution-*.misconfiguration_latest-*")
                    .privileges(
                        "create_index",
                        "index",
                        "manage",
                        "read",
                        "delete",
                        TransportIndicesAliasesAction.NAME,
                        TransportUpdateSettingsAction.TYPE.name()
                    )
                    .build(),
                // security entity analytics indices
                RoleDescriptor.IndicesPrivileges.builder().indices("risk-score.risk-*").privileges("all").build(),
                RoleDescriptor.IndicesPrivileges.builder().indices(".entity_analytics.*").privileges("all").build(),
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices(".asset-criticality.asset-criticality-*")
                    .privileges("create_index", "manage", "read", "write")
                    .build(),
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices(".entities.*")
                    .privileges("auto_configure", "create_index", "delete_index", "manage", "read", "write")
                    .build(),
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices(".entities.*history*")
                    .privileges("create_index", "manage", "read", "write")
                    .build(),
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices(".entities.*updates*")
                    .privileges("create_index", "manage", "read", "write")
                    .build(),
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices(".entities.*reset*")
                    .privileges("create_index", "manage", "read", "write")
                    .build(),
                // Product aliases (entities-latest-{space}, etc.) are not .entities.* names.
                // ES authorizes indices:admin/aliases against the alias name as well as the
                // concrete index, so the upgrade migration cannot retarget
                // entities-latest-{space} with only manage on .entities.*.
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices("entities-latest-*", "entities-updates-*", "entities-metadata-*")
                    .privileges(TransportIndicesAliasesAction.NAME, GetAliasesAction.NAME)
                    .build(),
                // For cloud_defend usageCollection
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices("logs-cloud_defend.*", "metrics-cloud_defend.*")
                    .privileges("read", "view_index_metadata")
                    .build(),
                // SLO observability solution internal indices
                // Kibana system user uses them to read / write slo data.
                RoleDescriptor.IndicesPrivileges.builder().indices(".slo-observability.*").privileges("all").build(),
                // Evaluations indices
                RoleDescriptor.IndicesPrivileges.builder().indices(".evaluation-*").privileges("all").build(),
                // Endpoint heartbeat. Kibana reads from these to determine metering/billing for
                // endpoints.
                RoleDescriptor.IndicesPrivileges.builder().indices(".logs-endpoint.heartbeat-*").privileges("read", "create_index").build(),
                // Security Solution workflows insights. Kibana creates, manages, and uses these
                // to provide users with insights on potential configuration improvements
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices(".edr-workflow-insights-*")
                    .privileges(
                        "create_index",
                        "auto_configure",
                        "manage",
                        "read",
                        "write",
                        "delete",
                        TransportUpdateSettingsAction.TYPE.name(),
                        TransportPutMappingAction.TYPE.name(),
                        RolloverAction.NAME
                    )
                    .build(),
                // For connectors telemetry. Will be removed once we switched to connectors API
                RoleDescriptor.IndicesPrivileges.builder().indices(".elastic-connectors*").privileges("read").build(),
                // Context Engine's SML storage. A regular (non-system) index that Kibana
                // creates and manages itself at startup, including its alias.
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices(".ai-index-idx-elastic-index", ".ai-index-idx-elastic-index-*")
                    .privileges("all")
                    .build(),
                // Context Engine AI index backing stores, read by the Kibana usage collector.
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices("ai-index-idx-*", "ai-index-ds-*", ".ai-index-idx-*", ".ai-index-ds-*")
                    .privileges("read")
                    .build(),
                // Context Engine feedback-loop signals. Per-space, regular (non-system)
                // user indices that Kibana creates and manages via the storage adapter
                // (one index per Kibana space: context-engine-signals-<space>).
                RoleDescriptor.IndicesPrivileges.builder().indices("context-engine-signals-*").privileges("all").build(),
                // Significant events. Kibana system user manages index plumbing and document access.
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices(".significant_events-*")
                    .privileges(
                        "auto_configure",
                        "create_index",
                        "read",
                        "write",
                        RolloverAction.NAME,
                        TransportPutMappingAction.TYPE.name(),
                        TransportAutoPutMappingAction.TYPE.name(),
                        TransportUpdateSettingsAction.TYPE.name(),
                        "indices:admin/data_stream/lifecycle/put"
                    )
                    .build(),
                // Nightshift detection engine. Kibana system user manages the engine's own state index and
                // signals data stream, which hold no customer data.
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices(".nightshift-detection_engine-*")
                    .privileges(
                        "auto_configure",
                        "create_index",
                        "read",
                        "write",
                        RolloverAction.NAME,
                        TransportPutMappingAction.TYPE.name(),
                        TransportAutoPutMappingAction.TYPE.name(),
                        TransportUpdateSettingsAction.TYPE.name(),
                        "indices:admin/data_stream/lifecycle/put"
                    )
                    .build(),
                // For Agent Builder OTLP telemetry. Kibana ships OpenTelemetry spans
                // via the /_otlp/v1/traces endpoint; span events are extracted by
                // ES as log records into the logs data stream.
                RoleDescriptor.IndicesPrivileges.builder()
                    .indices("traces-agent_builder.otel-*", "logs-agent_builder.otel-*")
                    .privileges("auto_configure", "create_doc")
                    .build() },
            null,
            new ConfigurableClusterPrivilege[] {
                new ConfigurableClusterPrivileges.ManageApplicationPrivileges(Set.of("kibana-*")),
                new ConfigurableClusterPrivileges.WriteProfileDataPrivileges(Set.of("kibana*")) },
            null,
            MetadataUtils.DEFAULT_RESERVED_METADATA,
            null,
            new RoleDescriptor.RemoteIndicesPrivileges[] {
                getRemoteIndicesReadPrivileges(".monitoring-*"),
                getRemoteIndicesReadPrivileges("apm-*"),
                getRemoteIndicesReadPrivileges("logs-apm.*"),
                getRemoteIndicesReadPrivileges("metrics-apm.*"),
                getRemoteIndicesReadPrivileges("traces-apm.*"),
                getRemoteIndicesReadPrivileges("traces-apm-*"),
                // Elastic Defend remote output: grants cross-cluster read for response-action
                // results, agent action results, endpoint metadata, policy, and event
                // indices on the remote data cluster. Intentionally excludes
                // .logs-endpoint.actions-* (local managing-cluster only) and
                // .logs-endpoint.heartbeat-* (not read over CCS).
                getRemoteIndicesReadPrivileges(".logs-endpoint.action.responses-*"),
                new RoleDescriptor.RemoteIndicesPrivileges(
                    RoleDescriptor.IndicesPrivileges.builder()
                        .indices(".fleet-actions-results*")
                        .privileges("read", "read_cross_cluster")
                        .allowRestrictedIndices(true)
                        .build(),
                    "*"
                ),
                // view_index_metadata grants indices:monitor/transform/checkpoint, which the
                // endpoint.metadata_united transform runs against its cross-cluster source.
                new RoleDescriptor.RemoteIndicesPrivileges(
                    RoleDescriptor.IndicesPrivileges.builder()
                        .indices("metrics-endpoint.metadata_current_*")
                        .privileges("read", "read_cross_cluster", "view_index_metadata")
                        .build(),
                    "*"
                ),
                getRemoteIndicesReadPrivileges(".metrics-endpoint.metadata_united_default*"),
                getRemoteIndicesReadPrivileges("metrics-endpoint.policy-*"),
                getRemoteIndicesReadPrivileges("logs-endpoint.events.*") },
            new RemoteClusterPermissions().addGroup(
                new RemoteClusterPermissionGroup(
                    RemoteClusterPermissions.getSupportedRemoteClusterPermissions()
                        .stream()
                        .filter(s -> s.equals(ClusterPrivilegeResolver.MONITOR_STATS.name()))
                        .toArray(String[]::new),
                    new String[] { "*" }
                )
            ),
            null,
            "Grants access necessary for the Kibana system user to read from and write to the Kibana indices, "
                + "manage index templates and tokens, and check the availability of the Elasticsearch cluster. "
                + "It also permits activating, searching, and retrieving user profiles, "
                + "as well as updating user profile data for the kibana-* namespace. "
                + "Additionally, this role grants read access to the .monitoring-* indices "
                + "and read and write access to the .reporting-* indices. "
                + "Note: This role should not be assigned to users as the granted permissions may change between releases."
        );
    }

    /*
     * Roles for the service accounts of AlertZero workers (Kibana Security Solution). Kibana defines no role of its own:
     * outside Serverless it looks these up by name (getWorkerRoleName in
     * x-pack/solutions/security/packages/kbn-alertzero-common/worker_roles.ts in Kibana), and on Serverless it uses the
     * _alertzero_<worker> predefined roles from elasticsearch-controller. Each role covers the worker, its child
     * workflows and the actions it can run without a human approver, in all spaces.
     */
    private static final String[] ALERTZERO_WORKER_CLUSTER_PRIVILEGES = { "monitor_inference" };

    private static final RoleDescriptor.IndicesPrivileges[] ALERTZERO_WORKER_COMMON_INDICES = {
        RoleDescriptor.IndicesPrivileges.builder()
            .indices("ai-index-idx-security-investigations")
            .privileges("read", "view_index_metadata", "index", "auto_configure")
            .build(),
        RoleDescriptor.IndicesPrivileges.builder().indices(".ai-index-idx-elastic-index").privileges("view_index_metadata").build() };

    private static final String[] ALERTZERO_WORKER_COMMON_FEATURE_PRIVILEGES = {
        "feature_alertzero.all",
        "feature_agenticInvestigations.minimal_all",
        "feature_agenticInvestigations.investigations_all",
        "feature_agentBuilder.read",
        "feature_contextEngine.all",
        "feature_proposals.all",
        "feature_actions.read" };

    // package-private to expose to ReservedRoleStore
    static RoleDescriptor alertZeroAlertTriage(String name) {
        return alertZeroWorker(
            name,
            "Alert Triage",
            new String[] {
                "feature_workflowsManagement.minimal_read",
                "feature_workflowsManagement.workflow_read",
                "feature_workflowsManagement.workflow_read_managed",
                "feature_workflowsManagement.workflow_execution_read",
                "feature_workflowsManagement.workflow_execution_read_managed",
                "feature_workflowsManagement.workflow_execute",
                "feature_workflowsManagement.workflow_execution_cancel",
                "feature_securitySolutionRulesV4.minimal_read",
                "feature_securitySolutionNotes.all",
                "feature_securitySolutionAlertsV1.all" },
            RoleDescriptor.IndicesPrivileges.builder()
                .indices(".alerts-security.alerts-*")
                .privileges("read", "index", "maintenance")
                .build(),
            RoleDescriptor.IndicesPrivileges.builder()
                .indices(".internal.alerts-security.alerts-*")
                .privileges("index", "maintenance")
                .build(),
            RoleDescriptor.IndicesPrivileges.builder()
                .indices(".ai-index-idx-security-triage-decisions")
                .privileges("read", "index", "auto_configure")
                .build()
        );
    }

    // package-private to expose to ReservedRoleStore
    static RoleDescriptor alertZeroAttackDiscovery(String name) {
        // Split from entities-latest-*: a remote twin is rejected unless the local entry also has read_cross_cluster.
        final RoleDescriptor.IndicesPrivileges endpointEvents = RoleDescriptor.IndicesPrivileges.builder()
            .indices("logs-endpoint.events.*")
            .privileges("read", "read_cross_cluster")
            .build();
        return alertZeroWorker(
            name,
            "Attack Discovery",
            new String[] {
                "feature_workflowsManagement.minimal_read",
                "feature_workflowsManagement.workflow_read",
                "feature_workflowsManagement.workflow_read_managed",
                "feature_workflowsManagement.workflow_execution_read",
                "feature_workflowsManagement.workflow_execution_read_managed",
                "feature_workflowsManagement.workflow_execute",
                "feature_securitySolutionAttackDiscovery.all",
                "feature_securitySolutionAlertsV1.all" },
            new RoleDescriptor.RemoteIndicesPrivileges[] { new RoleDescriptor.RemoteIndicesPrivileges(endpointEvents, "*") },
            RoleDescriptor.IndicesPrivileges.builder()
                .indices(".alerts-security.attack.discovery.alerts-*", ".adhoc.alerts-security.attack.discovery.alerts-*")
                .privileges("read", "view_index_metadata", "index", "maintenance")
                .build(),
            RoleDescriptor.IndicesPrivileges.builder()
                .indices(".internal.alerts-security.attack.discovery.alerts-*", ".internal.adhoc.alerts-security.attack.discovery.alerts-*")
                .privileges("index", "maintenance")
                .build(),
            RoleDescriptor.IndicesPrivileges.builder()
                .indices(".alerts-security.alerts-*")
                .privileges("read", "view_index_metadata", "index", "maintenance")
                .build(),
            RoleDescriptor.IndicesPrivileges.builder()
                .indices(".internal.alerts-security.alerts-*")
                .privileges("index", "maintenance")
                .build(),
            RoleDescriptor.IndicesPrivileges.builder()
                .indices("ai-index-idx-security-attack-fingerprints")
                .privileges("read", "view_index_metadata", "index", "auto_configure")
                .build(),
            RoleDescriptor.IndicesPrivileges.builder()
                .indices(".kibana-elastic-ai-assistant-anonymization-fields-*")
                .privileges("read")
                .build(),
            endpointEvents,
            RoleDescriptor.IndicesPrivileges.builder().indices("entities-latest-*").privileges("read").build(),
            RoleDescriptor.IndicesPrivileges.builder()
                .indices(
                    "apm-*-transaction*",
                    "auditbeat-*",
                    "endgame-*",
                    "filebeat-*",
                    "logs-*",
                    "packetbeat-*",
                    "traces-apm*",
                    "winlogbeat-*"
                )
                .privileges("read")
                .build()
        );
    }

    // package-private to expose to ReservedRoleStore
    static RoleDescriptor alertZeroEndpointAnalysis(String name) {
        return alertZeroWorker(
            name,
            "Endpoint analysis",
            new String[] {
                "feature_siemV5.minimal_read",
                "feature_siemV5.host_isolation_all",
                "feature_siemV5.process_operations_all",
                "feature_siemV5.actions_log_management_read",
                "feature_securitySolutionAlertsV1.all" },
            RoleDescriptor.IndicesPrivileges.builder()
                .indices(".alerts-security.attack.discovery.alerts-*", ".adhoc.alerts-security.attack.discovery.alerts-*")
                .privileges("read", "view_index_metadata", "index", "maintenance")
                .build(),
            RoleDescriptor.IndicesPrivileges.builder()
                .indices(".internal.alerts-security.attack.discovery.alerts-*", ".internal.adhoc.alerts-security.attack.discovery.alerts-*")
                .privileges("index", "maintenance")
                .build(),
            RoleDescriptor.IndicesPrivileges.builder()
                .indices(".alerts-security.alerts-*")
                .privileges("read", "view_index_metadata", "index", "maintenance")
                .build(),
            RoleDescriptor.IndicesPrivileges.builder()
                .indices(".internal.alerts-security.alerts-*")
                .privileges("index", "maintenance")
                .build(),
            RoleDescriptor.IndicesPrivileges.builder()
                .indices(
                    "logs-endpoint.events.process-*",
                    "logs-endpoint.events.network-*",
                    "logs-endpoint.events.file-*",
                    "logs-endpoint.events.registry-*"
                )
                .privileges("read", "view_index_metadata")
                .build()
        );
    }

    // package-private to expose to ReservedRoleStore
    static RoleDescriptor alertZeroThreatHunt(String name) {
        final RoleDescriptor.IndicesPrivileges telemetry = RoleDescriptor.IndicesPrivileges.builder()
            .indices(
                "apm-*-transaction*",
                "auditbeat-*",
                "endgame-*",
                "filebeat-*",
                "logs-*",
                "packetbeat-*",
                "traces-apm*",
                "winlogbeat-*"
            )
            .privileges("read", "read_cross_cluster")
            .build();
        final RoleDescriptor.IndicesPrivileges endpointMetadata = RoleDescriptor.IndicesPrivileges.builder()
            .indices("metrics-endpoint.metadata_current_*")
            .privileges("read", "read_cross_cluster")
            .build();
        return alertZeroWorker(
            name,
            "Continuous Threat Hunt",
            new String[] {
                "feature_siemV5.minimal_read",
                "feature_siemV5.host_isolation_all",
                "feature_siemV5.process_operations_all",
                "feature_siemV5.actions_log_management_read" },
            new RoleDescriptor.RemoteIndicesPrivileges[] {
                new RoleDescriptor.RemoteIndicesPrivileges(telemetry, "*"),
                new RoleDescriptor.RemoteIndicesPrivileges(endpointMetadata, "*") },
            telemetry,
            endpointMetadata
        );
    }

    // package-private to expose to ReservedRoleStore
    static RoleDescriptor alertZeroRuleTuning(String name) {
        final RoleDescriptor.IndicesPrivileges telemetry = RoleDescriptor.IndicesPrivileges.builder()
            .indices(
                "apm-*-transaction*",
                "auditbeat-*",
                "endgame-*",
                "filebeat-*",
                "logs-*",
                "packetbeat-*",
                "traces-apm*",
                "winlogbeat-*"
            )
            .privileges("read", "view_index_metadata", "read_cross_cluster")
            .build();
        return alertZeroWorker(
            name,
            "Rule Tuning",
            new String[] {
                "feature_workflowsManagement.read",
                "feature_securitySolutionRulesV4.read",
                "feature_securitySolutionAlertsV1.all" },
            new RoleDescriptor.RemoteIndicesPrivileges[] { new RoleDescriptor.RemoteIndicesPrivileges(telemetry, "*") },
            RoleDescriptor.IndicesPrivileges.builder()
                .indices(".alerts-security.alerts-*")
                .privileges("read", "index", "maintenance", "view_index_metadata")
                .build(),
            RoleDescriptor.IndicesPrivileges.builder()
                .indices(".internal.alerts-security.alerts-*")
                // read: ES|QL opens a point in time on the concrete index for multi-pass queries (INLINE STATS)
                .privileges("read", "index", "maintenance")
                .build(),
            RoleDescriptor.IndicesPrivileges.builder()
                .indices(".preview.alerts-security.alerts-*", ".internal.preview.alerts-security.alerts-*")
                .privileges("read")
                .build(),
            telemetry
        );
    }

    // package-private to expose to ReservedRoleStore
    static RoleDescriptor alertZeroRuleCoverage(String name) {
        final RoleDescriptor.IndicesPrivileges telemetry = RoleDescriptor.IndicesPrivileges.builder()
            .indices(
                "apm-*-transaction*",
                "auditbeat-*",
                "endgame-*",
                "filebeat-*",
                "logs-*",
                "packetbeat-*",
                "traces-apm*",
                "winlogbeat-*"
            )
            .privileges("read", "view_index_metadata", "read_cross_cluster")
            .build();
        return alertZeroWorker(
            name,
            "Rule Coverage",
            new String[] { "feature_workflowsManagement.read", "feature_securitySolutionRulesV4.all", "feature_fleet.read" },
            new RoleDescriptor.RemoteIndicesPrivileges[] { new RoleDescriptor.RemoteIndicesPrivileges(telemetry, "*") },
            RoleDescriptor.IndicesPrivileges.builder()
                .indices(".preview.alerts-security.alerts-*", ".internal.preview.alerts-security.alerts-*")
                .privileges("read")
                .build(),
            telemetry
        );
    }

    private static RoleDescriptor alertZeroWorker(
        String name,
        String workerName,
        String[] featurePrivileges,
        RoleDescriptor.IndicesPrivileges... indices
    ) {
        return alertZeroWorker(name, workerName, featurePrivileges, null, indices);
    }

    private static RoleDescriptor alertZeroWorker(
        String name,
        String workerName,
        String[] featurePrivileges,
        RoleDescriptor.RemoteIndicesPrivileges[] remoteIndices,
        RoleDescriptor.IndicesPrivileges... indices
    ) {
        return new RoleDescriptor(
            name,
            ALERTZERO_WORKER_CLUSTER_PRIVILEGES,
            ArrayUtils.concat(ALERTZERO_WORKER_COMMON_INDICES, indices),
            new RoleDescriptor.ApplicationResourcePrivileges[] {
                RoleDescriptor.ApplicationResourcePrivileges.builder()
                    .application("kibana-.kibana")
                    .resources("*")
                    .privileges(ArrayUtils.concat(ALERTZERO_WORKER_COMMON_FEATURE_PRIVILEGES, featurePrivileges))
                    .build() },
            null,
            null,
            MetadataUtils.DEFAULT_RESERVED_METADATA,
            null,
            remoteIndices,
            null,
            null,
            "Grants the privileges required by the service account of the AlertZero "
                + workerName
                + " worker, in all Kibana spaces. Assign this role only to that service account."
        );
    }
}
