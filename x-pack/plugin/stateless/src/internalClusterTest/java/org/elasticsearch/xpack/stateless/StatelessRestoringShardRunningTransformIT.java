/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless;

import org.elasticsearch.action.bulk.BulkRequestBuilder;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.health.HealthStatus;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.snapshots.ShardRestoringException;
import org.elasticsearch.xpack.core.transform.action.GetTransformStatsAction;
import org.elasticsearch.xpack.core.transform.action.PutTransformAction;
import org.elasticsearch.xpack.core.transform.action.ScheduleNowTransformAction;
import org.elasticsearch.xpack.core.transform.action.StartTransformAction;
import org.elasticsearch.xpack.core.transform.action.StopTransformAction;
import org.elasticsearch.xpack.core.transform.transforms.DestConfig;
import org.elasticsearch.xpack.core.transform.transforms.QueryConfig;
import org.elasticsearch.xpack.core.transform.transforms.SettingsConfig;
import org.elasticsearch.xpack.core.transform.transforms.SourceConfig;
import org.elasticsearch.xpack.core.transform.transforms.TimeSyncConfig;
import org.elasticsearch.xpack.core.transform.transforms.TransformConfig;
import org.elasticsearch.xpack.core.transform.transforms.TransformHealthIssue;
import org.elasticsearch.xpack.core.transform.transforms.TransformStats;
import org.elasticsearch.xpack.core.transform.transforms.latest.LatestConfig;

import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertHitCount;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertNoFailures;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.oneOf;

/**
 * A continuous transform that is running when its source index is restored over, on a stateless cluster. The transform searches the
 * source with a query on every run, so a run that is made while the restore is going on meets the restoring shard.
 *
 * <p>The transform's frequency is far longer than the test, so that it never runs on its own, and the test makes each run itself with
 * {@link ScheduleNowTransformAction}. A transform that ran on its timer could have a run part-way through when the restore starts,
 * which can fail in other ways than the ones tested here, and would have the test depend on how the timer and the restore line up.
 *
 * <p>A restore that asks for its shards to be reported makes the search fail with {@link ShardRestoringException}, which the transform
 * waits out: it says in its health that it is waiting for the restore, and the runs that fail meanwhile are not counted against its
 * failure retries, so it does not fail however long the restore takes. A restore that does not ask leaves the search failing with the
 * missing shards failure it always had, which the transform counts and retries as it always did. Either way the transform picks up again
 * once the restore is over.
 */
public class StatelessRestoringShardRunningTransformIT extends AbstractStatelessTransformRestoringShardIT {

    private static final String TRANSFORM_ID = "running-transform";
    private static final String DEST_INDEX = "running-transform-dest";
    private static final String INDEXER_FAILED = "transform_indexer_failed";
    private static final String WAITING_FOR_RESTORE = "transform_waiting_for_restore";
    /**
     * The failure retries of the transform that waits for a reported restore: few enough that the test can watch it wait for longer
     * than they would allow.
     */
    private static final int FAILURE_RETRIES = 1;

    /**
     * Asserts that the transform is still running, retrying and not failed. It reports {@code INDEXING} for as long as one of its runs
     * is in progress, so a poll can see either state.
     */
    private static void assertStillRunning(TransformStats stats) {
        assertThat(stats.getState(), oneOf(TransformStats.State.STARTED, TransformStats.State.INDEXING));
    }

    private static TransformStats stats() {
        return client().execute(
            GetTransformStatsAction.INSTANCE,
            new GetTransformStatsAction.Request(TRANSFORM_ID, TEST_REQUEST_TIMEOUT, false)
        ).actionGet(TEST_REQUEST_TIMEOUT).getTransformsStats().get(0);
    }

    /**
     * Asks the transform to run now. It ignores this while a run is going on or finishing off, which stats do not show, so a test asks
     * again on every attempt at whatever it is waiting for the run to do.
     */
    private static void triggerTransform() {
        client().execute(ScheduleNowTransformAction.INSTANCE, new ScheduleNowTransformAction.Request(TRANSFORM_ID, TEST_REQUEST_TIMEOUT))
            .actionGet(TEST_REQUEST_TIMEOUT);
    }

    private static long lastCheckpoint() {
        return stats().getCheckpointingInfo().getLast().getCheckpoint();
    }

    /**
     * The health issue of the given type that the transform is reporting, or {@code null} if it is reporting none.
     */
    private static TransformHealthIssue issue(TransformStats stats, String type) {
        final List<TransformHealthIssue> issues = stats.getHealth().getIssues();
        if (issues == null) {
            return null;
        }
        return issues.stream().filter(issue -> type.equals(issue.getType())).findFirst().orElse(null);
    }

    /**
     * Sets up a continuous transform that has run once over {@link #RESTORED_INDEX}, which it reads with a query rather than a match-all
     * so that its search is not one that skips the shards. It is left idle, and does not run again until the test makes it.
     *
     * @param numFailureRetries the failure retries of the transform, or {@code null} for the default
     */
    private void startRunningTransform(@Nullable Integer numFailureRetries) throws Exception {
        startMasterOnlyNode();
        startIndexNodes(1);
        startSearchNode();
        assertAcked(
            prepareCreate(RESTORED_INDEX).setSettings(indexSettings(1, 1))
                .setMapping("field", "type=keyword", "value", "type=long", "timestamp", "type=date")
        );
        ensureGreen(RESTORED_INDEX);
        // one bulk request: indexing the documents one request at a time took most of the test's run time
        final BulkRequestBuilder bulk = client().prepareBulk();
        for (int i = 0; i < 100; i++) {
            bulk.add(
                prepareIndex(RESTORED_INDEX).setId("a" + i)
                    .setSource("field", "key" + (i % 10), "value", i, "timestamp", System.currentTimeMillis())
            );
        }
        assertNoFailures(bulk.get());
        flush(RESTORED_INDEX);
        createRepository(REPO, "mock");
        createSnapshot(REPO, SNAPSHOT, List.of(RESTORED_INDEX), List.of());

        final TransformConfig.Builder config = TransformConfig.builder()
            .setId(TRANSFORM_ID)
            .setSource(
                new SourceConfig(
                    new String[] { RESTORED_INDEX },
                    new QueryConfig(Map.of("range", Map.of("value", Map.of("gte", 0))), QueryBuilders.rangeQuery("value").gte(0)),
                    Map.of(),
                    null
                )
            )
            .setDest(new DestConfig(DEST_INDEX, null, null))
            .setLatestConfig(new LatestConfig(List.of("field"), "timestamp"))
            .setSyncConfig(new TimeSyncConfig("timestamp", TimeValue.timeValueSeconds(1)))
            // the longest there is: the transform is not to run on its own
            .setFrequency(TimeValue.timeValueHours(1));
        if (numFailureRetries != null) {
            config.setSettings(new SettingsConfig.Builder().setNumFailureRetries(numFailureRetries).build());
        }
        client().execute(PutTransformAction.INSTANCE, new PutTransformAction.Request(config.build(), false, TEST_REQUEST_TIMEOUT))
            .actionGet(TEST_REQUEST_TIMEOUT);
        client().execute(StartTransformAction.INSTANCE, new StartTransformAction.Request(TRANSFORM_ID, null, TEST_REQUEST_TIMEOUT))
            .actionGet(TEST_REQUEST_TIMEOUT);
        assertBusy(() -> {
            final TransformStats stats = stats();
            assertTrue(
                "the transform should have completed its first checkpoint",
                stats.getCheckpointingInfo().getLast().getCheckpoint() >= 1
            );
            assertThat("the transform should be idle", stats.getState(), equalTo(TransformStats.State.STARTED));
        }, 30, TimeUnit.SECONDS);
    }

    private void runWhileRestoredOver(boolean reportShardRestoring) throws Exception {
        startRunningTransform(reportShardRestoring ? FAILURE_RETRIES : null);
        try {
            whileRestoringOverExistingIndex(reportShardRestoring, restoreUuid -> {
                if (reportShardRestoring) {
                    // every run meets the restoring shard and is a wait for the restore, which the transform says in its health. It
                    // goes on waiting for more runs than its failure retries would let it fail for, and none of them is counted
                    assertBusy(() -> {
                        triggerTransform();
                        final TransformStats stats = stats();
                        final TransformHealthIssue waiting = issue(stats, WAITING_FOR_RESTORE);
                        assertNotNull("the transform should be reporting that it is waiting for a restore", waiting);
                        assertThat(waiting.getDetails(), containsString("is currently being restored from a snapshot"));
                        assertThat(waiting.getCount(), greaterThan(FAILURE_RETRIES + 2));
                        assertNull("waiting for a restore should not be counted as a failure", issue(stats, INDEXER_FAILED));
                        assertThat(stats.getHealth().getStatus(), equalTo(HealthStatus.YELLOW));
                        assertStillRunning(stats);
                    }, 30, TimeUnit.SECONDS);
                } else {
                    // the run meets the restoring shard, and the transform reports the failure it always did
                    final TransformStats[] failed = new TransformStats[1];
                    assertBusy(() -> {
                        triggerTransform();
                        failed[0] = stats();
                        assertNotNull("the transform should be reporting an indexer failure", issue(failed[0], INDEXER_FAILED));
                    }, 30, TimeUnit.SECONDS);
                    final String failure = issue(failed[0], INDEXER_FAILED).getDetails();
                    assertThat(failure, containsString("Search rejected due to missing shards"));
                    assertThat(failure, not(containsString(ShardRestoringException.class.getName())));
                    assertNull("the restore does not report its shards", issue(failed[0], WAITING_FOR_RESTORE));
                    // it retries rather than failing
                    assertStillRunning(failed[0]);
                }
            });

            // once the restore is over the transform carries on: it picks up a document written after the restore. The checkpoint to
            // get past is read before the document is written, as a checkpoint that already has the document is the last there will be
            final long checkpoint = lastCheckpoint();
            prepareIndex(RESTORED_INDEX).setId("new")
                .setSource("field", "key-new", "value", 1, "timestamp", System.currentTimeMillis())
                .get();
            refresh(RESTORED_INDEX);
            assertBusy(() -> {
                // made on every attempt: a run that comes too soon after the document for the transform's sync delay finds nothing new
                triggerTransform();
                final TransformStats stats = stats();
                assertStillRunning(stats);
                assertNull("the indexer failure should have cleared", issue(stats, INDEXER_FAILED));
                assertNull("the wait for the restore should be over", issue(stats, WAITING_FOR_RESTORE));
                assertThat(stats.getCheckpointingInfo().getLast().getCheckpoint(), greaterThan(checkpoint));
                // the checkpoint alone could be one that was already running, so check that the document got through; the destination
                // maps the key as text, so the exact match is on its keyword sub-field
                assertHitCount(prepareSearch(DEST_INDEX).setQuery(QueryBuilders.termQuery("field.keyword", "key-new")), 1L);
            }, 30, TimeUnit.SECONDS);
        } finally {
            // a failure to stop must not mask the assertion failure that got us here
            try {
                client().execute(
                    StopTransformAction.INSTANCE,
                    new StopTransformAction.Request(TRANSFORM_ID, false, true, TEST_REQUEST_TIMEOUT, true, false)
                ).actionGet(TEST_REQUEST_TIMEOUT);
            } catch (Exception e) {
                logger.warn("failed to stop the transform during cleanup", e);
            }
        }
    }

    public void testRunningTransformKeepsGoingWhenTheRestoreReportsItsShards() throws Exception {
        runWhileRestoredOver(true);
    }

    public void testRunningTransformKeepsGoingWhenTheRestoreDoesNotReportItsShards() throws Exception {
        runWhileRestoredOver(false);
    }
}
