/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.apmdata;

import org.elasticsearch.client.Request;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.test.cluster.ElasticsearchCluster;
import org.elasticsearch.test.rest.ESRestTestCase;
import org.elasticsearch.test.rest.ObjectPath;
import org.junit.ClassRule;

import java.io.IOException;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;

public class ApmTemplateIT extends ESRestTestCase {

    private static final String TEMPLATE_NAME = "traces-apm@template";

    @ClassRule
    public static ElasticsearchCluster cluster = ElasticsearchCluster.local()
        .module("constant-keyword")
        .module("counted-keyword")
        .module("data-streams")
        .module("ingest-common")
        .module("ip-location")
        .module("ingest-ip-location")
        .module("user-agent")
        .module("lang-mustache")
        .module("mapper-extras")
        .module("wildcard")
        .module("x-pack-analytics")
        .module("x-pack-apm-data")
        .module("x-pack-aggregate-metric")
        .module("x-pack-ilm")
        .module("x-pack-stack")
        .setting("ingest.geoip.downloader.enabled", "false")
        .build();

    @Override
    protected String getTestRestCluster() {
        return cluster.getHttpAddresses();
    }

    @SuppressWarnings("unchecked")
    public void testTemplateReinstallation() throws Exception {
        assertIndexTemplateExists(TEMPLATE_NAME);
        // Delete the template
        assertAcknowledged(client().performRequest(new Request("DELETE", "/_index_template/" + TEMPLATE_NAME)));
        // Ensure it should be reinstalled
        assertIndexTemplateExists(TEMPLATE_NAME);
    }

    public void testDataStreamRolloverOnTemplateInstallation() throws Exception {
        String dataStream = "traces-apm-testing";
        Request lowPriorityTemplate = new Request("PUT", "/_index_template/traces-low-prio");
        lowPriorityTemplate.setJsonEntity("""
            {
              "data_stream": {},
              "index_patterns": ["traces-*"],
              "priority": 1
            }
            """);
        assertAcknowledged(client().performRequest(lowPriorityTemplate));

        // Disable the apm-data registry and delete the traces-apm@template index template so traces-low-prio takes effect.
        updateClusterSettings(Settings.builder().put("xpack.apm_data.registry.enabled", false).build());
        assertAcknowledged(client().performRequest(new Request("DELETE", "/_index_template/" + TEMPLATE_NAME)));
        assertAcknowledged(client().performRequest(new Request("PUT", "/_data_stream/" + dataStream)));
        assertThat(getDataStream(dataStream).evaluate("data_streams.0.template"), equalTo("traces-low-prio"));

        // Re-enable the registry, after which traces-apm@template is recreated and triggers a lazy rollover of the data stream.
        updateClusterSettings(Settings.builder().put("xpack.apm_data.registry.enabled", true).build());
        assertIndexTemplateExists(TEMPLATE_NAME);
        assertBusy(() -> {
            ObjectPath response = getDataStream(dataStream);
            assertThat(response.evaluate("data_streams"), hasSize(1));
            assertThat(response.evaluate("data_streams.0.template"), equalTo(TEMPLATE_NAME));
            assertThat(response.evaluate("data_streams.0.rollover_on_write"), equalTo(true));
        });
    }

    private ObjectPath getDataStream(String name) throws IOException {
        Response response = client().performRequest(new Request("GET", "/_data_stream/" + name));
        return ObjectPath.createFromResponse(response);
    }

    @SuppressWarnings("unchecked")
    private void assertIndexTemplateExists(String templateName) throws Exception {
        assertBusy(() -> {
            try {
                Map<String, Object> response = entityAsMap(client().performRequest(new Request("GET", "/_index_template/" + templateName)));
                List<Map<String, Object>> templates = (List<Map<String, Object>>) response.get("index_templates");
                assertThat(templates, hasSize(1));
                assertThat(templates.getFirst().containsKey("name"), equalTo(true));
            } catch (ResponseException e) {
                // We only convert the 404 to an assertion error so assertBusy will retry
                if (e.getResponse().getStatusLine().getStatusCode() == 404) {
                    fail("[" + templateName + "] should have been installed.");
                } else {
                    throw e;
                }
            }
        });
    }

}
