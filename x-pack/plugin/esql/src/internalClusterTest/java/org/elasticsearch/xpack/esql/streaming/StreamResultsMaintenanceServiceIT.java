/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.streaming;

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.plugins.PluginsService;
import org.elasticsearch.telemetry.Measurement;
import org.elasticsearch.telemetry.TestTelemetryPlugin;
import org.elasticsearch.xpack.esql.telemetry.StreamMetrics;
import org.junit.BeforeClass;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.stream.StreamSupport;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;

/** The nodes run {@link StreamResultsMaintenanceService} every second, and the test starts no run. */
public class StreamResultsMaintenanceServiceIT extends AbstractStoredStreamIntegTestCase {

    @BeforeClass
    public static void requireStoredResults() {
        assumeTrue("the interval is only a setting where results are stored", EsqlStreamResultsIndexDescriptor.FEATURE_FLAG.isEnabled());
    }

    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        return Settings.builder()
            .put(super.nodeSettings(nodeOrdinal, otherSettings))
            .put(StreamResultsMaintenanceService.STREAM_RESULTS_CLEANUP_INTERVAL_SETTING.getKey(), "1s")
            .build();
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        List<Class<? extends Plugin>> plugins = new ArrayList<>(super.nodePlugins());
        // the meter registry of each node records what the service of the plugin counts
        plugins.add(TestTelemetryPlugin.class);
        return plugins;
    }

    @Override
    protected boolean needsMaintenanceServices() {
        return true;
    }

    public void testExpiredStreamsAreRemoved() throws Exception {
        // the nodes, and with them their counters, are shared with the other runs of this test
        long deletedBefore = countedByTheNodes(StreamMetrics.REAPER_DELETED_TOTAL);
        long sweptBefore = countedByTheNodes(StreamMetrics.REAPER_SWEPT_TOTAL);
        String live = completedStream(between(1, 5));
        String expired = completedStream(between(0, 5));
        String tombstoned = completedStream(between(0, 5));
        // its query still runs
        Writer running = createStream(streamId(randomNonNegativeLong())).append(1);

        setExpiration(running.id, 0);
        setExpiration(expired, System.currentTimeMillis() - 1);
        setExpiration(tombstoned, 0);

        String withoutMetadata = completedStream(2);
        storeClient().prepareDelete(EsqlStreamResultsIndexDescriptor.INDEX, withoutMetadata).setRouting(withoutMetadata).get();

        // a search can ask a replica that does not have the last delete yet
        assertBusy(() -> {
            for (String id : List.of(expired, tombstoned, running.id, withoutMetadata)) {
                assertThat(metadata(id), nullValue());
                assertThat(storedDocuments(id), equalTo(0L));
            }
        });

        assertThat(metadata(live), notNullValue());
        assertThat(pageExists(live, 0), is(true));

        // the expired, the tombstoned and the running one. A run counts once it has ended, so after its streams are gone
        assertBusy(() -> {
            assertThat(countedByTheNodes(StreamMetrics.REAPER_DELETED_TOTAL) - deletedBefore, equalTo(3L));
            assertThat(countedByTheNodes(StreamMetrics.REAPER_SWEPT_TOTAL) - sweptBefore, equalTo(1L));
        });
    }

    /** The sum of what a counter recorded on every node. Only the node with the primary of shard 0 runs the reaper. */
    private static long countedByTheNodes(String counter) {
        return StreamSupport.stream(internalCluster().getInstances(PluginsService.class).spliterator(), false)
            .flatMap(plugins -> plugins.filterPlugins(TestTelemetryPlugin.class))
            .flatMap(plugin -> plugin.getLongCounterMeasurement(counter).stream())
            .mapToLong(Measurement::getLong)
            .sum();
    }
}
