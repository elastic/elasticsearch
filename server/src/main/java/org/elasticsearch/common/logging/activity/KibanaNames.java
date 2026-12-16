/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.common.logging.activity;

import org.elasticsearch.core.Nullable;

import java.util.Collection;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * The names of the outermost and innermost Kibana contexts that {@link QueryMetrics} records. Any client can write a Kibana
 * context, so other names are recorded as {@link #OTHER}, and a family of names, such as task types, as its prefix followed by
 * {@code *}.
 */
final class KibanaNames {

    static final String OTHER = "other";

    private KibanaNames() {}

    private static final Set<String> APPS = Set.of(
        // platform
        "error",
        "status",
        "kibana",
        "r",
        "short_url_redirect",
        "interactiveSetup",
        "home",
        "kibanaOverview",
        "discover",
        "dashboards",
        "visualize",
        "lens",
        "maps",
        "graph",
        "canvas",
        "management",
        "dev_tools",
        "monitoring",
        "rules",
        "ml",
        "aiops",
        "data_visualizer",
        "transform",
        "osquery",
        "streams",
        "workflows",
        "agent_builder",
        "context_engine",
        "evals",
        "inbox",
        "automaticImport",
        "elasticRamen",
        "cloud_connect",
        "screenshotting",
        "reportingRedirect",
        "fleet",
        "integrations",
        "ingestManager",
        "ingestHub",
        "onboarding",
        "space_selector",
        "security_account",
        "security_login",
        "security_logout",
        "security_logged_out",
        "security_capture_url",
        "security_access_agreement",
        "security_overwritten_session",
        "security_reset_session",
        "security_unauthenticated",
        // security
        "securitySolutionUI",
        "siem",
        "alertzero",
        // observability
        "observability-overview",
        "observabilityOnboarding",
        "observabilityAIAssistant",
        "observabilityAlerting",
        "observability-logs-explorer",
        "observability-log-explorer",
        "logs",
        "metrics",
        "apm",
        "synthetics",
        "uptime",
        "slo",
        "ux",
        "profiling",
        "exploratory-view",
        "digital_experience",
        "entityInventoryApp",
        "nightshift",
        "nightshiftDetectionDebug",
        "clientApps",
        // search
        "searchHomepage",
        "searchGettingStarted",
        "searchSynonyms",
        "searchQueryRules",
        "serverlessHomeRedirect",
        "serverlessWebCrawlers",
        "enterpriseSearch",
        "enterpriseSearchContent",
        "enterpriseSearchApplications",
        "enterpriseSearchAnalytics",
        "enterpriseSearchRedirect",
        "elasticsearchIndexManagement",
        "vectordb"
    );

    private static final Set<String> LENS_VISUALIZATIONS = Set.of(
        "lnsXY",
        "lnsPie",
        "lnsDatatable",
        "lnsMetric",
        "lnsLegacyMetric",
        "lnsGauge",
        "lnsHeatmap",
        "lnsTagcloud",
        "lnsChoropleth"
    );

    private static final Set<String> RULE_TYPES = Set.of(
        ".es-query",
        ".index-threshold",
        ".geo-containment",
        "transform_health",
        "attack-discovery",
        "datasetQuality.degradedDocs",
        "apm.anomaly",
        "apm.error_rate",
        "apm.transaction_duration",
        "apm.transaction_error_rate",
        "logs.alert.document.count",
        "metrics.alert.inventory.threshold",
        "metrics.alert.threshold",
        "monitoring_alert_cluster_health",
        "monitoring_alert_license_expiration",
        "monitoring_alert_cpu_usage",
        "monitoring_alert_missing_monitoring_data",
        "monitoring_alert_disk_usage",
        "monitoring_alert_thread_pool_search_rejections",
        "monitoring_alert_thread_pool_write_rejections",
        "monitoring_alert_jvm_memory_usage",
        "monitoring_alert_nodes_changed",
        "monitoring_alert_logstash_version_mismatch",
        "monitoring_alert_kibana_version_mismatch",
        "monitoring_alert_elasticsearch_version_mismatch",
        "monitoring_ccr_read_exceptions",
        "monitoring_shard_size",
        "observability.rules.custom_threshold",
        "slo.rules.burnRate",
        "siem.eqlRule",
        "siem.esqlRule",
        "siem.indicatorRule",
        "siem.mlRule",
        "siem.newTermsRule",
        "siem.notifications",
        "siem.queryRule",
        "siem.savedQueryRule",
        "siem.thresholdRule",
        "xpack.ml.anomaly_detection_alert",
        "xpack.ml.anomaly_detection_jobs_health",
        "xpack.synthetics.alerts.monitorStatus",
        "xpack.synthetics.alerts.tls",
        "xpack.uptime.alerts.durationAnomaly",
        "xpack.uptime.alerts.monitorStatus",
        "xpack.uptime.alerts.tls",
        "xpack.uptime.alerts.tlsCertificate"
    );

    private static final Set<String> AGG_BASED_VISUALIZATIONS = Set.of(
        "area",
        "line",
        "histogram",
        "horizontal_bar",
        "pie",
        "metric",
        "table",
        "tagcloud",
        "gauge",
        "goal",
        "heatmap",
        "markdown",
        "input_control_vis",
        "metrics",
        "timelion",
        "vega",
        "region_map",
        "tile_map"
    );

    /** The task type families of the Kibana plugins, as {@code run <family>:}. */
    private static final List<String> TASK_FAMILIES = Stream.of(
        "alerting",
        "alerting_v2",
        "actions",
        "fleet",
        "entity_store",
        "security",
        "slo",
        "osquery",
        "cai",
        "digital_experience",
        "endpoint",
        "Synthetics",
        "ProductDocBase",
        "task_manager",
        "workflow",
        "report",
        "agent-builder"
    ).map(family -> "run " + family + ":").toList();

    private static final List<String> ENTITY_ANALYTICS = List.of("entity_analytics:");

    /** Apps, embeddables shown on their own, and background work. */
    static final Set<String> CONTEXTS = union(
        List.of(
            APPS,
            LENS_VISUALIZATIONS,
            Set.of(
                // Types of contexts without a name.
                "application",
                "dashboard",
                "lens",
                // Contexts that set their own name.
                "change_point_summary_series",
                "traces_latency_map",
                "infra_logs",
                "Change point detection",
                "Anomaly detection alert preview chart",
                "taskStore",
                "collector.fetch"
            )
        )
    );

    /** Panels, controls and the work they run, as {@code type:name}. */
    static final Set<String> LEAVES = union(
        List.of(
            LENS_VISUALIZATIONS.stream().map(name -> "lens:" + name).toList(),
            AGG_BASED_VISUALIZATIONS.stream().map(name -> "agg_based:" + name).toList(),
            RULE_TYPES.stream().map(type -> "alert:execute " + type).toList(),
            APPS.stream().map(app -> "dashboard:" + app).toList(),
            APPS.stream().map(app -> "application:" + app).toList(),
            Set.of(
                "lens",
                "vega:Vega",
                "control:optionsList",
                "discover_session:discover",
                "maps:maps",
                "server:maps",
                "visualization:ml_anomaly_swimlane",
                "visualization:ml_anomaly_charts",
                "visualization:ml_single_metric_viewer",
                "visualization:field_statistics_table",
                "visualization:esql_field_statistics_table",
                "usage_collection:collector.fetch",
                "task manager:taskStore",
                "dashboard",
                "cases",
                "agent_builder",
                "observability_exploratory_view",
                "aiops_change_point_detection_chart",
                "aiops_change_point_detection_chart:Change point detection",
                "ml_overall_alert_preview_chart",
                "ml_overall_alert_preview_chart:Anomaly detection alert preview chart",
                "discover",
                "discover:change_point_summary_series",
                "discover:traces_latency_map",
                "infra_logs"
            )
        )
    );

    /** The name of the outermost context to record: the name, or the type if it has none. */
    static String context(KibanaExecutionContext.Context root) {
        return contextName(root.name() == null ? root.type() : root.name());
    }

    /** The name of the innermost context to record, as {@code type:name}. */
    static String leaf(KibanaExecutionContext.Context leaf) {
        if (leaf.type() == null || leaf.name() == null) {
            return leafName(leaf.type() == null ? leaf.name() : leaf.type());
        }
        return leafName(leaf.type() + ":" + leaf.name());
    }

    /** The outermost context name to record: the name, its family or {@link #OTHER}. */
    static String contextName(@Nullable String name) {
        return known(name, CONTEXTS, TASK_FAMILIES);
    }

    /** The innermost context name to record: the name, its family or {@link #OTHER}. */
    static String leafName(@Nullable String name) {
        if (name != null && name.startsWith("security_solution:")) {
            String family = known(name.substring("security_solution:".length()), Set.of(), ENTITY_ANALYTICS);
            return family.equals(OTHER) ? OTHER : "security_solution:" + family;
        }
        return known(name, LEAVES, TASK_FAMILIES.stream().map(family -> "task manager:" + family).toList());
    }

    private static String known(@Nullable String name, Set<String> names, List<String> families) {
        if (name == null) {
            return OTHER;
        }
        if (names.contains(name)) {
            return name;
        }
        for (String family : families) {
            if (name.startsWith(family)) {
                return family + "*";
            }
        }
        return OTHER;
    }

    private static Set<String> union(List<Collection<String>> sets) {
        return sets.stream().flatMap(Collection::stream).collect(Collectors.toUnmodifiableSet());
    }
}
