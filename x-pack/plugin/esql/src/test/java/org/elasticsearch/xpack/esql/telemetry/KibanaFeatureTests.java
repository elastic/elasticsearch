/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.telemetry;

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.test.ESTestCase;

import java.util.Arrays;
import java.util.List;

import static org.hamcrest.Matchers.equalTo;

/**
 * Headers reconstructed from the {@code X-Opaque-Id} values that production Kibana sent with ES|QL queries, with the request id
 * Kibana puts in front of them.
 */
public class KibanaFeatureTests extends ESTestCase {

    private static final String REQUEST_ID = "7ILKRePsQYSo7SYXe0UjRg";

    public void testClosedList() {
        assertThat(
            Arrays.stream(KibanaFeature.values()).map(KibanaFeature::toString).toList(),
            equalTo(
                List.of(
                    "discover",
                    "dashboards",
                    "lens",
                    "maps",
                    "canvas",
                    "dev_tools",
                    "stack_rule",
                    "security_rule",
                    "observability_rule",
                    "alerting_v2",
                    "entity_store",
                    "reporting",
                    "agent_builder",
                    "other_task_manager",
                    "other_kibana"
                )
            )
        );
    }

    public void testDiscover() {
        assertFeature(KibanaFeature.DISCOVER, "application:discover:new;application:discover:new");
        assertFeature(KibanaFeature.DISCOVER, "application:discover:new;application:discover:new;lens:lnsXY:unifiedHistogramLensComponent");
    }

    public void testDashboards() {
        assertFeature(KibanaFeature.DASHBOARDS, "dashboard:dashboards:new;dashboard:dashboards:new;lens:lnsXY:volume-by-month-2026");
        assertFeature(KibanaFeature.DASHBOARDS, "application:dashboards:a9653552-15bf-4714-950d-1fd2d5cc2582");
        assertFeature(
            KibanaFeature.DASHBOARDS,
            "dashboard:dashboards:0823aebe-b650-4dc0-8abd-077b6c4684bd;dashboard:dashboards:0823aebe-b650-4dc0-8abd-077b6c4684bd;"
                + "agg_based:vega:new"
        );
    }

    public void testOtherInteractiveApps() {
        assertFeature(KibanaFeature.LENS, "application:lens:new");
        assertFeature(KibanaFeature.LENS, "application:lens:caec5f6d-66b5-4d6d-bdc8-e6ca0028b072");
        assertFeature(KibanaFeature.LENS, "application:lens:new;application:lens:new");
        assertFeature(KibanaFeature.LENS, "application:lens:new;application:lens:new;agg_based:vega:new");
        assertFeature(KibanaFeature.MAPS, "application:maps:new;application:maps:new");
        assertFeature(KibanaFeature.CANVAS, "application:canvas:workpad-1");
        assertFeature(KibanaFeature.DEV_TOOLS, "application:dev_tools:;application:dev_tools:");
    }

    public void testAppsThatAreNotListed() {
        assertFeature(KibanaFeature.OTHER_KIBANA, "application:securitySolutionUI:;application:securitySolutionUI:");
        assertFeature(KibanaFeature.OTHER_KIBANA, "application:streams:;application:streams:");
        assertFeature(KibanaFeature.OTHER_KIBANA, "application:management:");
        assertFeature(KibanaFeature.OTHER_KIBANA, "dashboard:aiops:log_rate_analysis;lens:lnsXY:e0104b76-4a94-4d15-8225-07192583c2e3");
        assertFeature(KibanaFeature.OTHER_KIBANA, "usage_collection:collector.fetch:context_engine");
    }

    public void testAgentBuilder() {
        assertFeature(KibanaFeature.AGENT_BUILDER, "application:agent_builder:;application:agent_builder:");
        assertFeature(KibanaFeature.AGENT_BUILDER, "dashboard:agent_builder:;dashboard:agent_builder:;lens:lnsMetric:unique-cves");
        assertFeature(KibanaFeature.AGENT_BUILDER, "task%20manager:run%20agent-builder%3Arun-agent:abc");
    }

    public void testAgentBuilderBackgroundWorkThatRunsNoTools() {
        assertFeature(
            KibanaFeature.OTHER_TASK_MANAGER,
            "task%20manager:run%20agent_builder_sml%3Asml_crawler:agent_builder_sml%3Asml_crawler%3Asignificant_event"
        );
        assertFeature(KibanaFeature.OTHER_TASK_MANAGER, "task%20manager:run%20agent-builderx%3Arun-agent:abc");
        assertFeature(KibanaFeature.OTHER_TASK_MANAGER, "task%20manager:run%20my-agent-builder%3Arun-agent:abc");
    }

    public void testAlertingV2() {
        assertFeature(KibanaFeature.ALERTING_V2, "task%20manager:run%20alerting_v2%3Adispatcher:alerting_v2%3Adispatcher%3A1.0.0");
        assertFeature(
            KibanaFeature.ALERTING_V2,
            "task%20manager:run%20alerting_v2%3Arule_executor:alerting_v2%3Arule_executor%3Adefault%3Aplatform-ch03"
        );
    }

    public void testEntityStore() {
        assertFeature(
            KibanaFeature.ENTITY_STORE,
            "task%20manager:run%20entity_store%3Av2%3Aextract_entity_task%3Ahost:entity_store%3Av2%3Aextract_entity_task%3Ahost%3Adefault;"
                + "security_solution:entity_analytics:entity_analytics%3Aentity_store_extract_task%3Ahost"
        );
        assertFeature(
            KibanaFeature.ENTITY_STORE,
            "task%20manager:run%20entity_store%3Av2%3Aentity_maintainer_task%3Aautomated-resolution:automated-resolution%3Adefault"
        );
        assertFeature(KibanaFeature.ENTITY_STORE, "task%20manager:run%20entity_store%3Av2%3Astatus_report_task:x");
    }

    public void testReporting() {
        assertFeature(KibanaFeature.REPORTING, "task%20manager:run%20report%3Aexecute:abc");
        assertFeature(KibanaFeature.REPORTING, "task%20manager:run%20report%3Aexecute-scheduled:abc");
    }

    public void testRules() {
        assertFeature(
            KibanaFeature.STACK_RULE,
            "task%20manager:run%20alerting%3A.es-query:3b78fc93-e147-47d6-9761-f6d00c4e2438;"
                + "alert:execute%20.es-query:3b78fc93-e147-47d6-9761-f6d00c4e2438"
        );
        assertFeature(
            KibanaFeature.SECURITY_RULE,
            "task%20manager:run%20alerting%3Asiem.esqlRule:dd9cf0ee-ff5a-450d-b4e6-355e81123301;"
                + "alert:execute%20siem.esqlRule:dd9cf0ee-ff5a-450d-b4e6-355e81123301"
        );
        assertFeature(KibanaFeature.OBSERVABILITY_RULE, "task%20manager:run%20alerting%3Aslo.rules.burnRate:abc");
        assertFeature(KibanaFeature.OBSERVABILITY_RULE, "task%20manager:run%20alerting%3Aobservability.rules.custom_threshold:abc");
    }

    public void testRuleTypeThatIsNotListedIsNotAStackRule() {
        assertFeature(KibanaFeature.OTHER_KIBANA, "task%20manager:run%20alerting%3Aexample.new-rule-type:abc");
        assertFeature(KibanaFeature.OTHER_KIBANA, "task%20manager:run%20alerting%3A:abc");
        assertFeature(KibanaFeature.OTHER_KIBANA, "task%20manager:run%20alerting%3Asiem:abc");
        assertFeature(KibanaFeature.OTHER_KIBANA, "task%20manager:run%20alerting%3Asiem.:abc");
    }

    public void testBackfillIsAnOtherTaskManagerTask() {
        assertFeature(KibanaFeature.OTHER_TASK_MANAGER, "task%20manager:run%20ad_hoc_run-backfill:bd9add93-3070-426e-b784-64fb5b547ccc");
        assertFeature(
            KibanaFeature.OTHER_TASK_MANAGER,
            "task%20manager:run%20ad_hoc_run-backfill:83cf10a7-e85c-4492-ab07-1451fbe48508;"
                + "alert:execute%20siem.esqlRule:bf9572a2-d98e-49a8-a286-58eac10abafb"
        );
    }

    public void testRuleExecutionIsNotARoot() {
        assertFeature(KibanaFeature.OTHER_KIBANA, "alert:execute%20.es-query:abc");
        assertFeature(KibanaFeature.OTHER_KIBANA, "alert:execute%20siem.esqlRule:abc");
    }

    public void testOtherTaskManagerTasks() {
        assertFeature(
            KibanaFeature.OTHER_TASK_MANAGER,
            "task%20manager:run%20workflow%3Ascheduled:workflow%3Arca-correlator-shadow%3Ascheduled"
        );
        assertFeature(KibanaFeature.OTHER_TASK_MANAGER, "task%20manager:run%20workflow%3Arun:x");
        assertFeature(KibanaFeature.OTHER_TASK_MANAGER, "task%20manager:run%20digital_experience%3Asessions-summaries:x");
        assertFeature(KibanaFeature.OTHER_TASK_MANAGER, "task%20manager:taskStore:get-doc-versions");
        assertFeature(KibanaFeature.OTHER_KIBANA, "task%20manager");
    }

    public void testTaskTypeMustStartWithTheKnownPrefix() {
        assertFeature(KibanaFeature.OTHER_TASK_MANAGER, "task%20manager:run%20xalerting_v2%3Adispatcher:x");
        assertFeature(KibanaFeature.OTHER_TASK_MANAGER, "task%20manager:run%20my_entity_store%3Av2:x");
        assertFeature(KibanaFeature.OTHER_TASK_MANAGER, "task%20manager:run%20reports:x");
    }

    public void testNoKibanaContext() {
        assertThat(KibanaFeature.fromOpaqueId(null), equalTo(KibanaFeature.OTHER_KIBANA));
        assertThat(KibanaFeature.fromOpaqueId(""), equalTo(KibanaFeature.OTHER_KIBANA));
        assertThat(KibanaFeature.fromOpaqueId(REQUEST_ID), equalTo(KibanaFeature.OTHER_KIBANA));
        assertThat(KibanaFeature.fromOpaqueId("my-pipeline-run-42"), equalTo(KibanaFeature.OTHER_KIBANA));
        assertThat(KibanaFeature.fromOpaqueId(REQUEST_ID + ";kibana"), equalTo(KibanaFeature.OTHER_KIBANA));
        assertThat(KibanaFeature.fromOpaqueId(REQUEST_ID + ";kibana:"), equalTo(KibanaFeature.OTHER_KIBANA));
    }

    public void testContextWithoutRequestId() {
        assertThat(KibanaFeature.fromOpaqueId("kibana:application:discover:new"), equalTo(KibanaFeature.DISCOVER));
    }

    public void testRequestIdThatContainsTheMarkerIsNotTheContext() {
        String spoofed = "x;kibana:application:discover:new;" + REQUEST_ID;
        assertThat(KibanaFeature.fromOpaqueId(spoofed + ";kibana:application:maps:new"), equalTo(KibanaFeature.MAPS));
        assertThat(
            KibanaFeature.fromOpaqueId(spoofed + ";kibana:task%20manager:run%20alerting_v2%3Adispatcher"),
            equalTo(KibanaFeature.ALERTING_V2)
        );
    }

    public void testEscapesAreCaseInsensitiveAndOptional() {
        assertFeature(KibanaFeature.ALERTING_V2, "task manager:run alerting_v2:dispatcher");
        assertFeature(KibanaFeature.STACK_RULE, "task%20manager:run%20alerting%3a.es-query:x");
    }

    public void testMalformedEscapesAreKept() {
        assertFeature(KibanaFeature.OTHER_KIBANA, "application:disc%zzover:new");
        assertFeature(KibanaFeature.OTHER_KIBANA, "application:discover%");
        assertFeature(KibanaFeature.OTHER_KIBANA, "application:discover%3");
        assertFeature(KibanaFeature.OTHER_KIBANA, "application:%E2%82%AC:new");
        assertFeature(KibanaFeature.OTHER_KIBANA, "application:%c0%af:new");
    }

    public void testContextCutByKibanasLengthLimit() {
        String header = REQUEST_ID + ";kibana:task%20manager:run%20alerting%3Asiem.esqlRule:abc;alert:execute%20siem.es";
        assertThat(KibanaFeature.fromOpaqueId(header), equalTo(KibanaFeature.SECURITY_RULE));
        assertThat(
            KibanaFeature.fromOpaqueId(header.substring(0, header.indexOf("siem.esqlRule") + 4)),
            equalTo(KibanaFeature.OTHER_KIBANA)
        );
        assertThat(
            KibanaFeature.fromOpaqueId(REQUEST_ID + ";kibana:task%20manager:run%20alerting_v2%3Adis"),
            equalTo(KibanaFeature.ALERTING_V2)
        );
    }

    public void testLongHeadersAreBounded() {
        String filler = "a".repeat(10_000);
        assertThat(KibanaFeature.fromOpaqueId(REQUEST_ID + ";kibana:application:discover:" + filler), equalTo(KibanaFeature.DISCOVER));
        assertThat(KibanaFeature.fromOpaqueId(REQUEST_ID + ";kibana:application:" + filler), equalTo(KibanaFeature.OTHER_KIBANA));
        assertThat(KibanaFeature.fromOpaqueId(REQUEST_ID + ";kibana:" + "%41".repeat(10_000)), equalTo(KibanaFeature.OTHER_KIBANA));
        assertThat(KibanaFeature.fromOpaqueId(";kibana:".repeat(10_000)), equalTo(KibanaFeature.OTHER_KIBANA));
    }

    public void testNeverThrows() {
        List<String> pieces = List.of(
            ";",
            ":",
            "%",
            "%3",
            "%3A",
            "kibana",
            ";kibana:",
            "task%20manager",
            "run%20",
            "alerting%3A",
            "application:"
        );
        for (int i = 0; i < 1000; i++) {
            String header = String.join(
                "",
                randomList(
                    0,
                    10,
                    () -> randomBoolean() ? randomFrom(pieces) : randomBoolean() ? randomUnicodeOfLength(3) : randomAlphaOfLength(3)
                )
            );
            assertNotNull(header, KibanaFeature.fromOpaqueId(header));
        }
    }

    public void testFromThreadContext() {
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        assertThat(KibanaFeature.of(threadContext), equalTo(KibanaFeature.OTHER_KIBANA));
        assertThat(KibanaFeature.of(null), equalTo(KibanaFeature.OTHER_KIBANA));
        threadContext.putHeader(Task.X_OPAQUE_ID_HTTP_HEADER, REQUEST_ID + ";kibana:application:lens:new");
        assertThat(KibanaFeature.of(threadContext), equalTo(KibanaFeature.LENS));
    }

    private static void assertFeature(KibanaFeature expected, String context) {
        String withRequestId = REQUEST_ID + ";kibana:" + context;
        assertThat(withRequestId, KibanaFeature.fromOpaqueId(withRequestId), equalTo(expected));
    }
}
