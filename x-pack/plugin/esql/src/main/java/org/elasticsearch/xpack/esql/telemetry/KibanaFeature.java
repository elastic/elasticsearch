/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.telemetry;

import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.tasks.Task;

import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * The Kibana feature that sent an ES|QL query, as told by the execution context Kibana writes into the {@code X-Opaque-Id} header.
 * Only queries from Kibana have a feature. The result is always one of the closed values below, so no part of the header (request
 * ids, saved object ids, rule ids) can reach a counter, and a header that cannot be read never throws.
 * <p>
 * A person starts {@link #DISCOVER}, {@link #DASHBOARDS}, {@link #LENS}, {@link #MAPS}, {@link #CANVAS} and {@link #DEV_TOOLS}.
 * Kibana runs {@link #STACK_RULE}, {@link #SECURITY_RULE}, {@link #OBSERVABILITY_RULE}, {@link #ALERTING_V2}, {@link #ENTITY_STORE},
 * {@link #REPORTING} and {@link #OTHER_TASK_MANAGER} in the background, as Task Manager tasks. {@link #AGENT_BUILDER} is both: a
 * person chatting in the Agent Builder app, and the Task Manager tasks that run an agent and its tools. {@link #OTHER_KIBANA} is
 * everything else, including rules of a type that is not listed here.
 * <p>
 * Kibana sends {@code <requestId>;kibana:<node>[;<child node>...]}, where each node is {@code type:name:id}. The feature comes from
 * the root node, the first one after {@code ;kibana:}. A background task has {@code task manager} as the root's type and the task
 * type in its name. Interactive features have {@code application} or {@code dashboard} as the root's type and the app in its name.
 * <p>
 * Some callers cannot be told apart: PDF and PNG reports render a dashboard in a browser and look like a person viewing it, and
 * Lens and Vega panels count as the app that hosts them. Console in Dev Tools sends the queries a person types without an
 * {@code X-elastic-product-origin} header, so they are not from Kibana as far as this class is concerned, and {@link #DEV_TOOLS}
 * holds only the requests Console makes for itself.
 */
public enum KibanaFeature {
    DISCOVER,
    DASHBOARDS,
    LENS,
    MAPS,
    CANVAS,
    DEV_TOOLS,
    STACK_RULE,
    SECURITY_RULE,
    OBSERVABILITY_RULE,
    ALERTING_V2,
    ENTITY_STORE,
    REPORTING,
    AGENT_BUILDER,
    OTHER_TASK_MANAGER,
    OTHER_KIBANA;

    private static final int MAX_NODE_LENGTH = 1024;

    private static final String CONTEXT_PREFIX = "kibana:";
    private static final String CONTEXT_MARKER = ";" + CONTEXT_PREFIX;
    private static final char NODE_SEPARATOR = ';';
    private static final char PART_SEPARATOR = ':';

    private static final String APPLICATION = "application:";
    private static final String DASHBOARD = "dashboard:";
    private static final String TASK_MANAGER = "task manager:";
    private static final String TASK_RUN = "run ";

    private static final String RULE_TASK = "alerting:";
    private static final String ALERTING_V2_TASK = "alerting_v2:";
    private static final String ENTITY_STORE_TASK = "entity_store:";
    private static final String REPORTING_TASK = "report:";
    private static final String AGENT_BUILDER_TASK = "agent-builder:";

    private static final Map<String, KibanaFeature> APPS = Map.of(
        "discover",
        DISCOVER,
        "dashboards",
        DASHBOARDS,
        "lens",
        LENS,
        "maps",
        MAPS,
        "canvas",
        CANVAS,
        "dev_tools",
        DEV_TOOLS,
        "agent_builder",
        AGENT_BUILDER
    );

    /**
     * Mirrors {@code STACK_RULE_TYPE_IDS} in Kibana's {@code kbn-rule-data-utils}.
     */
    private static final Set<String> STACK_RULE_TYPES = Set.of(
        ".es-query",
        ".index-threshold",
        ".geo-containment",
        "transform_health",
        "xpack.ml.anomaly_detection_alert"
    );
    /**
     * Mirrors the rule types of Kibana's {@code kbn-securitysolution-rules}, and Attack Discovery.
     */
    private static final Set<String> SECURITY_RULE_TYPES = Set.of(
        "siem.esqlRule",
        "siem.queryRule",
        "siem.savedQueryRule",
        "siem.eqlRule",
        "siem.thresholdRule",
        "siem.newTermsRule",
        "siem.indicatorRule",
        "siem.mlRule",
        "attack-discovery"
    );
    /**
     * Mirrors {@code OBSERVABILITY_RULE_TYPE_IDS} in Kibana's {@code kbn-rule-data-utils}, and the Dataset Quality rule.
     */
    private static final Set<String> OBSERVABILITY_RULE_TYPES = Set.of(
        "observability.rules.custom_threshold",
        "slo.rules.burnRate",
        "apm.error_rate",
        "apm.transaction_error_rate",
        "apm.transaction_duration",
        "apm.anomaly",
        "logs.alert.document.count",
        "metrics.alert.threshold",
        "metrics.alert.inventory.threshold",
        "xpack.uptime.alerts.monitorStatus",
        "xpack.uptime.alerts.tls",
        "xpack.uptime.alerts.tlsCertificate",
        "xpack.uptime.alerts.durationAnomaly",
        "xpack.synthetics.alerts.monitorStatus",
        "xpack.synthetics.alerts.tls",
        "datasetQuality.degradedDocs"
    );

    /**
     * The feature of the request whose context is {@code threadContext}. A {@code null} context, which some callers and mocks
     * supply, has no header and so maps to {@link #OTHER_KIBANA}.
     */
    public static KibanaFeature of(@Nullable ThreadContext threadContext) {
        return fromOpaqueId(threadContext == null ? null : threadContext.getHeader(Task.X_OPAQUE_ID_HTTP_HEADER));
    }

    /**
     * Maps an {@code X-Opaque-Id} value to its feature. A value without a Kibana execution context maps to {@link #OTHER_KIBANA}.
     */
    public static KibanaFeature fromOpaqueId(@Nullable String opaqueId) {
        if (opaqueId == null) {
            return OTHER_KIBANA;
        }
        int rootStart = contextStart(opaqueId);
        if (rootStart < 0) {
            return OTHER_KIBANA;
        }
        String root = decodeAscii(opaqueId, rootStart, nodeEnd(opaqueId, rootStart));
        if (root.startsWith(TASK_MANAGER)) {
            return ofTask(root.substring(TASK_MANAGER.length()));
        }
        if (root.startsWith(APPLICATION)) {
            return ofApp(part(root, APPLICATION.length()));
        }
        if (root.startsWith(DASHBOARD)) {
            return ofApp(part(root, DASHBOARD.length()));
        }
        return OTHER_KIBANA;
    }

    @Override
    public String toString() {
        return name().toLowerCase(Locale.ROOT);
    }

    /**
     * The start of the root node. A request id taken from the caller's own {@code X-Opaque-Id} can itself contain the marker, and
     * Kibana encodes the context's parts, so the real context starts after the last marker.
     */
    private static int contextStart(String opaqueId) {
        int marker = opaqueId.lastIndexOf(CONTEXT_MARKER);
        if (marker >= 0) {
            return marker + CONTEXT_MARKER.length();
        }
        return opaqueId.startsWith(CONTEXT_PREFIX) ? CONTEXT_PREFIX.length() : -1;
    }

    private static int nodeEnd(String opaqueId, int start) {
        int end = opaqueId.indexOf(NODE_SEPARATOR, start);
        return end < 0 ? opaqueId.length() : end;
    }

    private static KibanaFeature ofApp(String app) {
        return APPS.getOrDefault(app, OTHER_KIBANA);
    }

    private static KibanaFeature ofTask(String task) {
        if (task.startsWith(TASK_RUN) == false) {
            return OTHER_TASK_MANAGER;
        }
        String taskType = task.substring(TASK_RUN.length());
        if (taskType.startsWith(ALERTING_V2_TASK)) {
            return ALERTING_V2;
        }
        if (taskType.startsWith(ENTITY_STORE_TASK)) {
            return ENTITY_STORE;
        }
        if (taskType.startsWith(REPORTING_TASK)) {
            return REPORTING;
        }
        if (taskType.startsWith(AGENT_BUILDER_TASK)) {
            return AGENT_BUILDER;
        }
        if (taskType.startsWith(RULE_TASK)) {
            return ofRuleType(part(taskType, RULE_TASK.length()));
        }
        return OTHER_TASK_MANAGER;
    }

    /**
     * A rule type that is not listed counts as {@link #OTHER_KIBANA}, never as a rule of another family.
     */
    private static KibanaFeature ofRuleType(String ruleType) {
        if (STACK_RULE_TYPES.contains(ruleType)) {
            return STACK_RULE;
        }
        if (SECURITY_RULE_TYPES.contains(ruleType)) {
            return SECURITY_RULE;
        }
        if (OBSERVABILITY_RULE_TYPES.contains(ruleType)) {
            return OBSERVABILITY_RULE;
        }
        return OTHER_KIBANA;
    }

    private static String part(String node, int start) {
        int end = node.indexOf(PART_SEPARATOR, start);
        return node.substring(start, end < 0 ? node.length() : end);
    }

    /**
     * Decodes {@code %XX} escapes of ASCII characters in at most {@link #MAX_NODE_LENGTH} characters of {@code s} from
     * {@code start}. Every name this class matches is ASCII, so other escapes, malformed ones and escapes cut off by Kibana's
     * length limit are kept as they are rather than rejected.
     */
    private static String decodeAscii(String s, int start, int end) {
        int limit = Math.min(end, start + MAX_NODE_LENGTH);
        StringBuilder decoded = new StringBuilder(limit - start);
        int i = start;
        while (i < limit) {
            char c = s.charAt(i);
            if (c == '%' && i + 2 < limit) {
                int hi = hexValue(s.charAt(i + 1));
                int lo = hexValue(s.charAt(i + 2));
                if (hi >= 0 && hi < 8 && lo >= 0) {
                    decoded.append((char) ((hi << 4) | lo));
                    i += 3;
                    continue;
                }
            }
            decoded.append(c);
            i++;
        }
        return decoded.toString();
    }

    private static int hexValue(char c) {
        if (c >= '0' && c <= '9') {
            return c - '0';
        }
        if (c >= 'A' && c <= 'F') {
            return c - 'A' + 10;
        }
        if (c >= 'a' && c <= 'f') {
            return c - 'a' + 10;
        }
        return -1;
    }
}
