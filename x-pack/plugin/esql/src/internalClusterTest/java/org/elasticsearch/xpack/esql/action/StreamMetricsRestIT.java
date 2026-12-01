/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.apache.http.util.EntityUtils;
import org.elasticsearch.Build;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.Response;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.plugins.PluginsService;
import org.elasticsearch.telemetry.Measurement;
import org.elasticsearch.telemetry.TestTelemetryPlugin;
import org.elasticsearch.xpack.esql.telemetry.StreamMetrics;
import org.junit.Before;
import org.junit.BeforeClass;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.StreamSupport;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;

/**
 * Drains a real {@code POST /_query/stream} response over HTTP and checks what the node's meter registry recorded. The unit tests
 * build the listener with their own registry and close the response themselves, so they cannot tell whether the REST handler is given
 * the node's meter, or whether the HTTP layer releasing the response is what records the metrics.
 */
public class StreamMetricsRestIT extends AbstractEsqlIntegTestCase {

    private static final String INDEX = "stream_metrics_source";

    @BeforeClass
    public static void disableForReleaseBuilds() {
        assumeTrue("ES|QL streaming is not available in release builds yet", Build.current().isSnapshot());
    }

    @Override
    protected boolean addMockHttpTransport() {
        return false; // enable http
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return CollectionUtils.appendToCopy(super.nodePlugins(), TestTelemetryPlugin.class);
    }

    @Before
    public void resetMeters() {
        telemetryPlugins().forEach(TestTelemetryPlugin::resetMeter);
    }

    public void testCompletedResponseRecordsOnceInNodeMeterRegistry() throws Exception {
        int docCount = randomIntBetween(1, 20);
        assertAcked(prepareCreate(INDEX).setMapping("value", "type=long"));
        for (int i = 0; i < docCount; i++) {
            client().prepareIndex(INDEX).setSource("value", i).get();
        }
        refresh(INDEX);
        ensureGreen(INDEX);
        telemetryPlugins().forEach(TestTelemetryPlugin::resetMeter);

        Request request = new Request("POST", "/_query/stream");
        request.setJsonEntity("{\"query\":\"FROM " + INDEX + " | LIMIT " + docCount + "\"}");
        Response response = getRestClient().performRequest(request);
        String body = EntityUtils.toString(response.getEntity());
        List<String> lines = body.lines().filter(line -> line.isBlank() == false).toList();
        assertThat("columns line, every row and the last line", lines, hasSize(docCount + 2));

        // The recording runs when the HTTP layer releases the response, which can be just after the client has read the last byte.
        assertBusy(() -> {
            List<Measurement> counts = measurements(p -> p.getLongCounterMeasurement(StreamMetrics.REQUESTS_TOTAL));
            assertThat(counts, hasSize(1));
            assertThat(counts.getFirst().getLong(), equalTo(1L));
            assertThat(
                counts.getFirst().attributes(),
                equalTo(
                    Map.of(
                        StreamMetrics.STORE,
                        "none",
                        StreamMetrics.TERMINATION,
                        StreamMetrics.Termination.COMPLETED.toString(),
                        StreamMetrics.MAX_ROWS_SET,
                        false,
                        StreamMetrics.MAX_BYTES_SET,
                        false
                    )
                )
            );

            Map<String, Object> attributes = Map.of(
                StreamMetrics.STORE,
                "none",
                StreamMetrics.TERMINATION,
                StreamMetrics.Termination.COMPLETED.toString()
            );
            List<Measurement> rows = measurements(p -> p.getLongHistogramMeasurement(StreamMetrics.ROWS_SENT_HISTOGRAM));
            assertThat(rows, hasSize(1));
            assertThat(rows.getFirst().getLong(), equalTo((long) docCount));
            assertThat(rows.getFirst().attributes(), equalTo(attributes));
            assertThat(measurements(p -> p.getLongHistogramMeasurement(StreamMetrics.RESPONSE_DURATION_HISTOGRAM)), hasSize(1));
            assertThat(measurements(p -> p.getLongHistogramMeasurement(StreamMetrics.BYTES_SENT_HISTOGRAM)), hasSize(1));
        });
    }

    private List<Measurement> measurements(Function<TestTelemetryPlugin, List<Measurement>> instrument) {
        return telemetryPlugins().stream().flatMap(p -> instrument.apply(p).stream()).toList();
    }

    private List<TestTelemetryPlugin> telemetryPlugins() {
        return StreamSupport.stream(internalCluster().getInstances(PluginsService.class).spliterator(), false)
            .flatMap(ps -> ps.filterPlugins(TestTelemetryPlugin.class))
            .toList();
    }
}
