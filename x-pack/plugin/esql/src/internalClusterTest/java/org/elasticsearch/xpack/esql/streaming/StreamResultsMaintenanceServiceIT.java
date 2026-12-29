/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.streaming;

import org.elasticsearch.common.UUIDs;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.plugins.PluginsService;
import org.elasticsearch.reindex.ReindexPlugin;
import org.elasticsearch.tasks.TaskId;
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
        // without the delete by query, the test would not notice a running stream that is removed too early
        List<Class<? extends Plugin>> plugins = new ArrayList<>(super.nodePlugins());
        plugins.add(ReindexPlugin.class);
        // the meter registry of each node records what the service of the plugin counts
        plugins.add(TestTelemetryPlugin.class);
        return plugins;
    }

    public void testExpiredStreamsAreRemoved() throws Exception {
        // the nodes, and with them their counters, are shared with the other runs of this test
        long deletedBefore = countedByTheNodes(StreamMetrics.REAPER_DELETED_TOTAL);
        String live = completedStream(between(1, 5));
        String expired = completedStream(between(0, 5));
        String tombstoned = completedStream(between(0, 5));
        // its node is in the cluster
        Writer running = createStream(streamId(randomNonNegativeLong())).append(1);
        // its node is not in the cluster, but the wait is much longer than this test
        String nodeThatLeft = UUIDs.randomBase64UUID(random());
        Writer abandoned = createStream(new StreamId(new TaskId(nodeThatLeft, randomNonNegativeLong()), UUIDs.randomBase64UUID(random())))
            .append(1)
            .append(1);

        setExpiration(running.id, 0);
        setExpiration(abandoned.id, 0);
        setExpiration(expired, System.currentTimeMillis() - 1);
        setExpiration(tombstoned, 0);

        // a search can ask a replica that does not have the last delete yet
        assertBusy(() -> {
            assertThat(metadata(expired), nullValue());
            assertThat(metadata(tombstoned), nullValue());
            assertThat(storedDocuments(expired), equalTo(0L));
            assertThat(storedDocuments(tombstoned), equalTo(0L));
        });

        assertThat(metadata(live), notNullValue());
        assertThat(pageExists(live, 0), is(true));
        assertThat(metadata(running.id), notNullValue());
        assertThat(pageExists(running.id, 0), is(true));

        // with a final status the running stream is removed as well
        running.cancel();
        assertBusy(() -> {
            assertThat(metadata(running.id), nullValue());
            assertThat(storedDocuments(running.id), equalTo(0L));
        });

        // the expired, the tombstoned and the cancelled stream. A run counts once it has ended, so after its streams are gone
        assertBusy(() -> assertThat(countedByTheNodes(StreamMetrics.REAPER_DELETED_TOTAL) - deletedBefore, equalTo(3L)));

        // several runs a second apart have found the abandoned stream by now
        assertThat("the metadata and two pages", storedDocuments(abandoned.id), equalTo(3L));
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
