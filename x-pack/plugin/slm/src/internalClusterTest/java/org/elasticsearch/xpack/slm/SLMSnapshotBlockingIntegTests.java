/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.slm;

import org.apache.logging.log4j.Level;
import org.elasticsearch.action.ActionFuture;
import org.elasticsearch.action.admin.cluster.health.ClusterHealthResponse;
import org.elasticsearch.action.admin.cluster.reroute.ClusterRerouteUtils;
import org.elasticsearch.action.admin.cluster.snapshots.get.GetSnapshotsResponse;
import org.elasticsearch.action.admin.cluster.snapshots.restore.RestoreSnapshotRequest;
import org.elasticsearch.action.admin.cluster.snapshots.restore.RestoreSnapshotResponse;
import org.elasticsearch.action.admin.cluster.snapshots.restore.TransportRestoreSnapshotAction;
import org.elasticsearch.action.admin.cluster.snapshots.status.SnapshotStatus;
import org.elasticsearch.action.admin.cluster.snapshots.status.SnapshotsStatusResponse;
import org.elasticsearch.action.support.master.AcknowledgedResponse;
import org.elasticsearch.cluster.SnapshotsInProgress;
import org.elasticsearch.cluster.coordination.Coordinator;
import org.elasticsearch.cluster.health.ClusterHealthStatus;
import org.elasticsearch.cluster.routing.UnassignedInfo;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.Priority;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.datastreams.DataStreamsPlugin;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.snapshots.AbstractSnapshotIntegTestCase;
import org.elasticsearch.snapshots.ConcurrentSnapshotExecutionException;
import org.elasticsearch.snapshots.SnapshotInfo;
import org.elasticsearch.snapshots.SnapshotMissingException;
import org.elasticsearch.snapshots.SnapshotState;
import org.elasticsearch.snapshots.SnapshotsService;
import org.elasticsearch.snapshots.mockstore.MockRepository;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.xpack.core.LocalStateCompositeXPackPlugin;
import org.elasticsearch.xpack.core.ilm.LifecycleSettings;
import org.elasticsearch.xpack.core.slm.SnapshotInvocationRecord;
import org.elasticsearch.xpack.core.slm.SnapshotLifecyclePolicy;
import org.elasticsearch.xpack.core.slm.SnapshotLifecyclePolicyItem;
import org.elasticsearch.xpack.core.slm.SnapshotRetentionConfiguration;
import org.elasticsearch.xpack.core.slm.action.ExecuteSnapshotLifecycleAction;
import org.elasticsearch.xpack.core.slm.action.ExecuteSnapshotRetentionAction;
import org.elasticsearch.xpack.core.slm.action.GetSnapshotLifecycleAction;
import org.elasticsearch.xpack.core.slm.action.PutSnapshotLifecycleAction;
import org.elasticsearch.xpack.ilm.IndexLifecycle;
import org.junit.After;
import org.junit.Before;

import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertNoTimeout;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertResponse;
import static org.hamcrest.Matchers.anyOf;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;

/**
 * Tests for Snapshot Lifecycle Management that require a slow or blocked snapshot repo (using {@link MockRepository}
 */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST, numDataNodes = 0)
public class SLMSnapshotBlockingIntegTests extends AbstractSnapshotIntegTestCase {
    private static final String NEVER_EXECUTE_CRON_SCHEDULE = "* * * 31 FEB ? *";

    static final String REPO = "my-repo";
    List<String> masterNodeNames = null;
    List<String> dataNodeNames = null;

    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        return Settings.builder()
            .put(super.nodeSettings(nodeOrdinal, otherSettings))
            .put(LifecycleSettings.LIFECYCLE_HISTORY_INDEX_ENABLED, false)
            .build();
    }

    @Before
    public void ensureClusterNodes() {
        logger.info("--> starting enough nodes to ensure we have enough to safely stop for tests");
        masterNodeNames = internalCluster().startMasterOnlyNodes(2);
        dataNodeNames = internalCluster().startDataOnlyNodes(2);
        ensureGreen();
        // A history write that is still buffered when the test ends can recreate .slm-history-* after the cluster is wiped
        setSlmHistoryEnabled(false);
    }

    @After
    public void cleanUp() throws Exception {
        awaitNoMoreRunningOperations();
    }

    private static void setSlmHistoryEnabled(boolean enabled) {
        updateClusterSettings(Settings.builder().put(LifecycleSettings.SLM_HISTORY_INDEX_ENABLED_SETTING.getKey(), enabled));
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return Arrays.asList(
            MockRepository.Plugin.class,
            LocalStateCompositeXPackPlugin.class,
            IndexLifecycle.class,
            SnapshotLifecycle.class,
            DataStreamsPlugin.class
        );
    }

    public void testSnapshotInProgress() throws Exception {
        final String indexName = "test";
        final String policyName = "test-policy";
        int docCount = 20;
        for (int i = 0; i < docCount; i++) {
            index(indexName, i + "", Collections.singletonMap("foo", "bar"));
        }
        createRepository(REPO, "mock");

        logger.info("--> creating policy {}", policyName);
        createSnapshotPolicy(policyName, "snap", NEVER_EXECUTE_CRON_SCHEDULE, REPO, indexName, true);

        logger.info("--> blocking master from completing snapshot");
        blockMasterFromFinalizingSnapshotOnIndexFile(REPO);

        logger.info("--> executing snapshot lifecycle");
        final String snapshotName = executePolicy(policyName);

        // Check that the executed snapshot shows up in the SLM output
        assertBusy(() -> {
            GetSnapshotLifecycleAction.Response getResp = client().execute(
                GetSnapshotLifecycleAction.INSTANCE,
                new GetSnapshotLifecycleAction.Request(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT, policyName)
            ).get();
            logger.info("--> checking for in progress snapshot...");

            assertThat(getResp.getPolicies().size(), greaterThan(0));
            SnapshotLifecyclePolicyItem item = getResp.getPolicies().get(0);
            assertNotNull(item.getSnapshotInProgress());
            SnapshotLifecyclePolicyItem.SnapshotInProgress inProgress = item.getSnapshotInProgress();
            assertThat(inProgress.getSnapshotId().getName(), equalTo(snapshotName));
            assertThat(inProgress.getStartTime(), greaterThan(0L));
            assertThat(
                inProgress.getState(),
                anyOf(equalTo(SnapshotsInProgress.State.STARTED), equalTo(SnapshotsInProgress.State.SUCCESS))
            );
            assertNull(inProgress.getFailure());
        });

        logger.info("--> unblocking snapshots");
        unblockNode(REPO, internalCluster().getMasterName());

        // Cancel/delete the snapshot
        try {
            clusterAdmin().prepareDeleteSnapshot(TEST_REQUEST_TIMEOUT, REPO, snapshotName).get();
        } catch (SnapshotMissingException e) {
            // ignore
        }
    }

    public void testRetentionWhileSnapshotInProgress() throws Exception {
        setSlmHistoryEnabled(true);
        final String indexName = "test";
        final String policyId = "slm-policy";
        int docCount = 20;
        for (int i = 0; i < docCount; i++) {
            index(indexName, null, Collections.singletonMap("foo", "bar"));
        }
        createRepository(REPO, "mock");

        logger.info("--> creating policy {}", policyId);
        createSnapshotPolicy(
            policyId,
            "snap",
            NEVER_EXECUTE_CRON_SCHEDULE,
            REPO,
            indexName,
            true,
            false,
            new SnapshotRetentionConfiguration(TimeValue.timeValueSeconds(0), null, null)
        );

        // Create a snapshot and wait for it to be complete (need something that can be deleted)
        final String completedSnapshotName = executePolicy(policyId);
        logger.info("--> kicked off snapshot {}", completedSnapshotName);
        assertBusy(() -> {
            try {
                SnapshotsStatusResponse s = getSnapshotStatus(completedSnapshotName);
                assertThat("expected a snapshot but none were returned", s.getSnapshots().size(), equalTo(1));
                SnapshotStatus status = s.getSnapshots().get(0);
                logger.info("--> waiting for snapshot {} to be completed, got: {}", completedSnapshotName, status.getState());
                assertThat(status.getState(), equalTo(SnapshotsInProgress.State.SUCCESS));
            } catch (SnapshotMissingException e) {
                logger.error("expected a snapshot but it was missing", e);
                fail("expected a snapshot with name " + completedSnapshotName + " but it does not exist");
            }
        });

        awaitNoMoreRunningOperations(randomFrom(dataNodeNames));

        logger.info("--> indexing more docs to force new segment files");
        for (int i = 0; i < docCount; i++) {
            index(indexName, null, Collections.singletonMap("foo", "bar"));
        }
        refresh(indexName);

        try {
            // Take another snapshot, but before doing that, block it from completing
            logger.info("--> blocking data nodes from completing snapshot");
            blockAllDataNodes(REPO);
            logger.info("--> blocked data nodes, executing policy");
            final String secondSnapName = executePolicy(policyId);
            logger.info("--> executed policy, got snapname [{}]", secondSnapName);

            // Check that the executed snapshot shows up in the SLM output as in_progress
            logger.info("--> Waiting for at least one data node to hit the block");
            waitForBlockOnAnyDataNode(REPO);
            assertBusy(() -> {
                logger.info("--> at least one data node has hit the block");
                GetSnapshotLifecycleAction.Response getResp = client().execute(
                    GetSnapshotLifecycleAction.INSTANCE,
                    new GetSnapshotLifecycleAction.Request(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT, policyId)
                ).get();
                logger.info("--> checking for in progress snapshot...");

                assertThat(getResp.getPolicies().size(), greaterThan(0));
                SnapshotLifecyclePolicyItem item = getResp.getPolicies().get(0);
                assertNotNull(item.getSnapshotInProgress());
                SnapshotLifecyclePolicyItem.SnapshotInProgress inProgress = item.getSnapshotInProgress();
                assertThat(inProgress.getSnapshotId().getName(), equalTo(secondSnapName));
                assertThat(inProgress.getStartTime(), greaterThan(0L));
                assertThat(
                    inProgress.getState(),
                    anyOf(equalTo(SnapshotsInProgress.State.INIT), equalTo(SnapshotsInProgress.State.STARTED))
                );
                assertNull(inProgress.getFailure());
            }, 60, TimeUnit.SECONDS);

            // Run retention
            logger.info("--> triggering retention");
            assertTrue(
                client().execute(
                    ExecuteSnapshotRetentionAction.INSTANCE,
                    new ExecuteSnapshotRetentionAction.Request(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT)
                ).get().isAcknowledged()
            );

            // Retention picks the snapshots to delete asynchronously. Wait until it has queued the deletion of the
            // completed snapshot, so it can't also pick the second snapshot once that one is unblocked and completes.
            awaitNDeletionsInProgress(1);

            logger.info("--> unblocking snapshots");
            unblockNode(REPO, internalCluster().getMasterName());
            unblockAllDataNodes(REPO);

            // Check that the snapshot created by the policy has been removed by retention
            assertBusy(() -> {
                // Trigger a cluster state update so that it re-checks for a snapshot in progress
                ClusterRerouteUtils.reroute(client());
                logger.info("--> waiting for snapshot to be deleted");
                try {
                    SnapshotsStatusResponse s = getSnapshotStatus(completedSnapshotName);
                    assertNull("expected no snapshot but one was returned", s.getSnapshots().get(0));
                } catch (SnapshotMissingException e) {
                    // Great, we wanted it to be deleted!
                }
            });

            // Cancel the ongoing snapshot (or just delete it if it finished)
            assertBusy(() -> {
                try {
                    logger.info("--> cancelling snapshot {}", secondSnapName);
                    clusterAdmin().prepareDeleteSnapshot(TEST_REQUEST_TIMEOUT, REPO, secondSnapName).get();
                } catch (ConcurrentSnapshotExecutionException e) {
                    logger.info("--> attempted to stop second snapshot", e);
                    // just wait and retry
                    fail("attempted to stop second snapshot but a snapshot or delete was in progress");
                }
            });

            // Wait for .slm-history* to exist and its shards to be assigned before searching
            assertBusy(() -> {
                ClusterHealthResponse health = clusterAdmin().prepareHealth(TEST_REQUEST_TIMEOUT, ".slm-history*").get();
                assertThat(health.getIndices().size(), greaterThan(0));
                assertThat(health.getUnassignedShards(), equalTo(0));
            });

            // Assert that the history document has been written for taking the snapshot and deleting it
            assertBusy(
                () -> assertResponse(
                    prepareSearch(".slm-history*").setQuery(QueryBuilders.matchQuery("snapshot_name", completedSnapshotName)),
                    resp -> {
                        logger.info(
                            "--> checking history written for {}, got: {}",
                            completedSnapshotName,
                            Strings.arrayToCommaDelimitedString(resp.getHits().getHits())
                        );
                        assertThat(resp.getHits().getTotalHits().value(), equalTo(2L));
                    }
                )
            );

            // The second snapshot also writes one creation record, as a success or a failure. Wait for it so that
            // no history write is still buffered when the cluster is wiped.
            assertBusy(
                () -> assertResponse(
                    prepareSearch(".slm-history*").setQuery(QueryBuilders.termQuery("snapshot_name", secondSnapName)),
                    resp -> assertThat(resp.getHits().getTotalHits().value(), equalTo(1L))
                )
            );
        } finally {
            unblockNode(REPO, internalCluster().getMasterName());
            unblockAllDataNodes(REPO);
        }
    }

    public void testBasicFailureRetention() throws Exception {
        testUnsuccessfulSnapshotRetention(false);
    }

    public void testBasicPartialRetention() throws Exception {
        testUnsuccessfulSnapshotRetention(true);
    }

    public void testRetentionWithMultipleRepositories() throws Exception {
        disableRepoConsistencyCheck("test leaves behind an empty repository");
        final String secondRepo = "other-repo";
        createRepository(secondRepo, "fs");
        final String policyId = "some-policy-id";
        createSnapshotPolicy(
            policyId,
            "snap",
            NEVER_EXECUTE_CRON_SCHEDULE,
            secondRepo,
            "*",
            true,
            true,
            new SnapshotRetentionConfiguration(null, 1, 2)
        );
        logger.info("-->  start snapshot");
        client().execute(
            ExecuteSnapshotLifecycleAction.INSTANCE,
            new ExecuteSnapshotLifecycleAction.Request(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT, policyId)
        ).get();
        testUnsuccessfulSnapshotRetention(randomBoolean());
    }

    /** Verifies that losing mastership while an SLM snapshot is running can notify its failure listener from a state applier. */
    public void testSnapshotFailureOnMasterStepDown() throws Exception {
        final String indexName = "test";
        final String policyName = "test-policy";
        indexRandomDocs(indexName, 20);
        createRepository(REPO, "mock");
        createSnapshotPolicy(policyName, "snap", NEVER_EXECUTE_CRON_SCHEDULE, REPO, indexName, true);

        blockAllDataNodes(REPO);
        try {
            final String snapshotName = executePolicy(policyName);
            waitForBlockOnAnyDataNode(REPO);
            final String initialMaster = internalCluster().getMasterName();
            final long initialTerm = internalCluster().getInstance(ClusterService.class, initialMaster).state().term();

            // The data node blocks as soon as it applies the cluster state that adds the snapshot, which can happen before the master has
            // finished publishing that state and registered SnapshotsService's finalization listener. The master failure triggered by
            // startInitialJoin() occurs on the applier thread which can also precede the registration of the listener. If so, the listener
            // is registered and then can be completed successfully by the re-elected master. Here we wait until that publication and its
            // completion callbacks are done, so the listener is always registered before startInitialJoin() is called below.
            assertNoTimeout(client(initialMaster).admin().cluster().prepareHealth(TEST_REQUEST_TIMEOUT).setWaitForEvents(Priority.LANGUID));

            // Keep the snapshot out of finalization so SnapshotsService fails its listener immediately on losing mastership.
            // Step down without stopping the node so its state applier notifies SLM's pending completion listener.
            MockLog.awaitLogger(
                () -> internalCluster().getInstance(Coordinator.class, initialMaster).startInitialJoin(),
                SnapshotLifecycleTask.class,
                new MockLog.SeenEventExpectation(
                    "SLM handles the snapshot failure after stepping down",
                    SnapshotLifecycleTask.class.getCanonicalName(),
                    Level.WARN,
                    "failed to create snapshot for snapshot lifecycle policy [" + policyName + "]"
                )
            );

            awaitClusterState(initialMaster, state -> state.term() > initialTerm && state.nodes().getMasterNode() != null);
            ensureStableCluster(masterNodeNames.size() + dataNodeNames.size());
            unblockAllDataNodes(REPO);
            awaitNoMoreRunningOperations();
            assertSnapshotSuccessful(snapshotName);
        } finally {
            unblockAllDataNodes(REPO);
        }
    }

    // Test that SLM stats and lastSuccess/lastFailure are correctly updated with master shutdown
    public void testSLMWithMasterShutdown() throws Exception {
        final String indexName = "test";
        final String policyName = "test-policy";
        int clusterSize = masterNodeNames.size() + dataNodeNames.size();
        indexRandomDocs(indexName, 20);
        createRepository(REPO, "mock");

        createSnapshotPolicy(
            policyName,
            "snap",
            NEVER_EXECUTE_CRON_SCHEDULE,
            REPO,
            indexName,
            true,
            false,
            new SnapshotRetentionConfiguration(TimeValue.ZERO, null, null)
        );

        // block snapshot from completing
        blockMasterFromFinalizingSnapshotOnIndexFile(REPO);

        // first SLM execution
        final String snapshotName = executePolicy(policyName);
        final String initialMaster = internalCluster().getMasterName();
        waitForBlock(initialMaster, REPO);

        // restart master
        internalCluster().restartNode(initialMaster);
        ensureStableCluster(clusterSize);
        awaitNoMoreRunningOperations();

        // ensure snapshot is completed successfully after master failover
        assertBusy(() -> {
            final SnapshotInfo snapshotInfo;
            try {
                GetSnapshotsResponse snapshotsStatusResponse = clusterAdmin().prepareGetSnapshots(TEST_REQUEST_TIMEOUT, REPO)
                    .setSnapshots(snapshotName)
                    .get();
                snapshotInfo = snapshotsStatusResponse.getSnapshots().get(0);
            } catch (SnapshotMissingException sme) {
                throw new AssertionError(sme);
            }
            assertEquals(SnapshotState.SUCCESS, snapshotInfo.state());
        }, 30L, TimeUnit.SECONDS);
        assertSnapshotSuccessful(snapshotName);

        // the SLM policy metadata has not been updated due to master shutdown
        assertBusy(() -> {
            SnapshotLifecyclePolicyItem policy = client().execute(
                GetSnapshotLifecycleAction.INSTANCE,
                new GetSnapshotLifecycleAction.Request(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT, policyName)
            ).get().getPolicies().getFirst();
            assertNull(policy.getLastSuccess());
            assertNull(policy.getLastFailure());
            assertEquals(0, policy.getPolicyStats().getSnapshotFailedCount());
            assertEquals(0, policy.getPolicyStats().getSnapshotTakenCount());
        });

        // 2nd SLM execution, it should pick up the last missing stats
        String snapshotSecond = executePolicy(policyName);

        awaitNoMoreRunningOperations();
        assertSnapshotSuccessful(snapshotSecond);

        // stats should have 2 successful snapshots, 1 from the new snapshot and 1 from previous success
        assertBusy(() -> {
            SnapshotLifecyclePolicyItem policy = client().execute(
                GetSnapshotLifecycleAction.INSTANCE,
                new GetSnapshotLifecycleAction.Request(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT, policyName)
            ).get().getPolicies().getFirst();
            assertNull(policy.getLastFailure());
            assertNotNull(policy.getLastSuccess());
            assertEquals(snapshotSecond, policy.getLastSuccess().getSnapshotName());
            assertEquals(0, policy.getPolicyStats().getSnapshotFailedCount());
            assertEquals(2, policy.getPolicyStats().getSnapshotTakenCount());
        });
    }

    public void testSLMWithMasterShutdownAndDeletedSnapshot() throws Exception {
        final String indexName = "test";
        final String policyName = "test-policy";
        int clusterSize = masterNodeNames.size() + dataNodeNames.size();
        indexRandomDocs(indexName, 20);
        createRepository(REPO, "mock");

        createSnapshotPolicy(
            policyName,
            "snap",
            NEVER_EXECUTE_CRON_SCHEDULE,
            REPO,
            indexName,
            true,
            false,
            new SnapshotRetentionConfiguration(TimeValue.ZERO, null, null)
        );

        // block snapshot from completing
        blockMasterFromFinalizingSnapshotOnIndexFile(REPO);

        // first SLM execution
        final String snapshotName = executePolicy(policyName);
        final String initialMaster = internalCluster().getMasterName();
        waitForBlock(initialMaster, REPO);

        // restart master
        internalCluster().restartNode(initialMaster);
        ensureStableCluster(clusterSize);
        awaitNoMoreRunningOperations();

        // ensure snapshot is completed successfully after master failover
        assertBusy(() -> {
            final SnapshotInfo snapshotInfo;
            try {
                GetSnapshotsResponse snapshotsStatusResponse = clusterAdmin().prepareGetSnapshots(TEST_REQUEST_TIMEOUT, REPO)
                    .setSnapshots(snapshotName)
                    .get();
                snapshotInfo = snapshotsStatusResponse.getSnapshots().get(0);
            } catch (SnapshotMissingException sme) {
                throw new AssertionError(sme);
            }
            assertEquals(SnapshotState.SUCCESS, snapshotInfo.state());
        }, 30L, TimeUnit.SECONDS);
        assertSnapshotSuccessful(snapshotName);

        // the SLM policy metadata has not been updated due to master shutdown
        assertBusy(() -> {
            SnapshotLifecyclePolicyItem policy = client().execute(
                GetSnapshotLifecycleAction.INSTANCE,
                new GetSnapshotLifecycleAction.Request(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT, policyName)
            ).get().getPolicies().getFirst();
            assertNull(policy.getLastSuccess());
            assertNull(policy.getLastFailure());
            assertEquals(0, policy.getPolicyStats().getSnapshotFailedCount());
            assertEquals(0, policy.getPolicyStats().getSnapshotTakenCount());
        });

        // delete the snapshot, simulate missing snapshot from repo
        assertBusy(() -> {
            AcknowledgedResponse response = clusterAdmin().prepareDeleteSnapshot(TEST_REQUEST_TIMEOUT, REPO, snapshotName).get();
            assertTrue(response.isAcknowledged());
        });

        // 2nd SLM execution, it should pick up the last missing stats
        String snapshotSecond = executePolicy(policyName);

        awaitNoMoreRunningOperations();
        assertSnapshotSuccessful(snapshotSecond);

        // stats should have 1 successful and 1 failed snapshot, the deleted snapshot is inferred failure
        assertBusy(() -> {
            SnapshotLifecyclePolicyItem policy = client().execute(
                GetSnapshotLifecycleAction.INSTANCE,
                new GetSnapshotLifecycleAction.Request(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT, policyName)
            ).get().getPolicies().getFirst();
            assertNotNull(policy.getLastSuccess());
            assertEquals(snapshotSecond, policy.getLastSuccess().getSnapshotName());
            assertNotNull(policy.getLastFailure());
            assertEquals(snapshotName, policy.getLastFailure().getSnapshotName());
            assertEquals(1, policy.getPolicyStats().getSnapshotFailedCount());
            assertEquals(1, policy.getPolicyStats().getSnapshotTakenCount());
        });
    }

    private void assertSnapshotSuccessful(String snapshotName) throws Exception {
        assertBusy(() -> {
            final SnapshotInfo snapshotInfo;
            try {
                GetSnapshotsResponse snapshotsStatusResponse = clusterAdmin().prepareGetSnapshots(TEST_REQUEST_TIMEOUT, REPO)
                    .setSnapshots(snapshotName)
                    .get();
                snapshotInfo = snapshotsStatusResponse.getSnapshots().get(0);
            } catch (SnapshotMissingException sme) {
                throw new AssertionError(sme);
            }
            assertEquals(SnapshotState.SUCCESS, snapshotInfo.state());
        });
    }

    private void testUnsuccessfulSnapshotRetention(boolean partialSuccess) throws Exception {
        final String indexName = "test-idx";
        final String policyId = "test-policy";
        final SnapshotState expectedUnsuccessfulState = partialSuccess ? SnapshotState.PARTIAL : SnapshotState.FAILED;
        // Setup
        createAndPopulateIndex(indexName);
        createRepositoryNoVerify(REPO, "mock");

        createSnapshotPolicy(
            policyId,
            "snap",
            NEVER_EXECUTE_CRON_SCHEDULE,
            REPO,
            indexName,
            true,
            partialSuccess,
            new SnapshotRetentionConfiguration(null, 1, 2)
        );

        // Create a failed snapshot
        AtomicReference<String> failedSnapshotName = new AtomicReference<>();
        {
            if (partialSuccess) {
                logger.info("-->  stopping random data node, which should cause shards to go missing");
                internalCluster().stopRandomDataNode();
                assertBusy(
                    () -> assertEquals(ClusterHealthStatus.RED, clusterAdmin().prepareHealth(TEST_REQUEST_TIMEOUT).get().getStatus()),
                    30,
                    TimeUnit.SECONDS
                );

                blockMasterFromFinalizingSnapshotOnIndexFile(REPO);

                logger.info("-->  start snapshot");
                ActionFuture<ExecuteSnapshotLifecycleAction.Response> snapshotFuture = client().execute(
                    ExecuteSnapshotLifecycleAction.INSTANCE,
                    new ExecuteSnapshotLifecycleAction.Request(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT, policyId)
                );

                waitForBlock(internalCluster().getMasterName(), REPO);

                logger.info("-->  stopping master node");
                internalCluster().stopCurrentMasterNode();

                logger.info("-->  wait until the snapshot is done");
                failedSnapshotName.set(snapshotFuture.get().getSnapshotName());
                assertNotNull(failedSnapshotName.get());
            } else {
                final String snapshotName = "failed-snapshot-1";
                addBwCFailedSnapshot(REPO, snapshotName, Collections.singletonMap(SnapshotsService.POLICY_ID_METADATA_FIELD, policyId));
                failedSnapshotName.set(snapshotName);
            }

            logger.info("-->  verify that snapshot [{}] is {}", failedSnapshotName.get(), expectedUnsuccessfulState);
            assertBusy(() -> {
                try {
                    GetSnapshotsResponse snapshotsStatusResponse = clusterAdmin().prepareGetSnapshots(TEST_REQUEST_TIMEOUT, REPO)
                        .setSnapshots(failedSnapshotName.get())
                        .get();
                    SnapshotInfo snapshotInfo = snapshotsStatusResponse.getSnapshots().get(0);
                    assertEquals(expectedUnsuccessfulState, snapshotInfo.state());
                } catch (SnapshotMissingException ex) {
                    logger.info("failed to find snapshot {}, retrying", failedSnapshotName);
                    throw new AssertionError(ex);
                }
            });
        }

        // Run retention - we'll check the results later to make sure it's had time to run.
        {
            logger.info("--> executing SLM retention");
            assertAcked(
                client().execute(
                    ExecuteSnapshotRetentionAction.INSTANCE,
                    new ExecuteSnapshotRetentionAction.Request(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT)
                ).get()
            );
        }

        // Take a successful snapshot
        AtomicReference<String> successfulSnapshotName = new AtomicReference<>();
        {
            logger.info("--> deleting old index [{}], as it is now missing shards", indexName);
            assertAcked(indicesAdmin().prepareDelete(indexName).get());
            createAndPopulateIndex(indexName);

            logger.info("--> unblocking snapshots");
            unblockNode(REPO, internalCluster().getMasterName());
            unblockAllDataNodes(REPO);

            logger.info("--> taking new snapshot");

            ActionFuture<ExecuteSnapshotLifecycleAction.Response> snapshotResponse = client().execute(
                ExecuteSnapshotLifecycleAction.INSTANCE,
                new ExecuteSnapshotLifecycleAction.Request(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT, policyId)
            );
            logger.info("--> waiting for snapshot to complete");
            successfulSnapshotName.set(snapshotResponse.get().getSnapshotName());
            assertNotNull(successfulSnapshotName.get());
            logger.info("-->  verify that snapshot [{}] succeeded", successfulSnapshotName.get());
            assertBusy(() -> {
                final SnapshotInfo snapshotInfo;
                try {
                    GetSnapshotsResponse snapshotsStatusResponse = clusterAdmin().prepareGetSnapshots(TEST_REQUEST_TIMEOUT, REPO)
                        .setSnapshots(successfulSnapshotName.get())
                        .get();
                    snapshotInfo = snapshotsStatusResponse.getSnapshots().get(0);
                } catch (SnapshotMissingException sme) {
                    throw new AssertionError(sme);
                }
                assertEquals(SnapshotState.SUCCESS, snapshotInfo.state());
            }, 30L, TimeUnit.SECONDS);
        }

        // Check that the failed snapshot from before still exists, now that retention has run
        {
            logger.info("-->  verify that snapshot [{}] still exists", failedSnapshotName.get());
            GetSnapshotsResponse snapshotsStatusResponse = clusterAdmin().prepareGetSnapshots(TEST_REQUEST_TIMEOUT, REPO)
                .setSnapshots(failedSnapshotName.get())
                .get();
            SnapshotInfo snapshotInfo = snapshotsStatusResponse.getSnapshots().get(0);
            assertEquals(expectedUnsuccessfulState, snapshotInfo.state());
        }

        // Run retention again and make sure the failure was deleted
        {
            logger.info("--> executing SLM retention");
            assertAcked(
                client().execute(
                    ExecuteSnapshotRetentionAction.INSTANCE,
                    new ExecuteSnapshotRetentionAction.Request(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT)
                ).get()
            );
            logger.info("--> waiting for {} snapshot [{}] to be deleted", expectedUnsuccessfulState, failedSnapshotName.get());
            assertBusy(() -> {
                try {
                    GetSnapshotsResponse snapshotsStatusResponse = clusterAdmin().prepareGetSnapshots(TEST_REQUEST_TIMEOUT, REPO)
                        .setSnapshots(failedSnapshotName.get())
                        .get();
                    assertThat(snapshotsStatusResponse.getSnapshots(), empty());
                } catch (SnapshotMissingException e) {
                    // This is what we want to happen
                }
                logger.info(
                    "--> {} snapshot [{}] has been deleted, checking successful snapshot [{}] still exists",
                    expectedUnsuccessfulState,
                    failedSnapshotName.get(),
                    successfulSnapshotName.get()
                );
                GetSnapshotsResponse snapshotsStatusResponse = clusterAdmin().prepareGetSnapshots(TEST_REQUEST_TIMEOUT, REPO)
                    .setSnapshots(successfulSnapshotName.get())
                    .get();
                SnapshotInfo snapshotInfo = snapshotsStatusResponse.getSnapshots().get(0);
                assertEquals(SnapshotState.SUCCESS, snapshotInfo.state());
            }, 30L, TimeUnit.SECONDS);
        }
    }

    public void testSLMRetentionAfterRestore() throws Exception {
        final String indexName = "test";
        final String policyName = "test-policy";
        indexRandomDocs(indexName, 20);
        createRepository(REPO, "mock");

        logger.info("--> creating policy {}", policyName);
        createSnapshotPolicy(
            policyName,
            "snap",
            NEVER_EXECUTE_CRON_SCHEDULE,
            REPO,
            indexName,
            true,
            false,
            new SnapshotRetentionConfiguration(TimeValue.ZERO, null, null)
        );

        logger.info("--> executing snapshot lifecycle");
        final String snapshotName = executePolicy(policyName);

        // Check that the executed snapshot shows up in the SLM output
        assertBusy(() -> {
            GetSnapshotLifecycleAction.Response getResp = client().execute(
                GetSnapshotLifecycleAction.INSTANCE,
                new GetSnapshotLifecycleAction.Request(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT, policyName)
            ).get();
            logger.info("--> checking for in progress snapshot...");

            assertThat(getResp.getPolicies().size(), greaterThan(0));
            SnapshotLifecyclePolicyItem item = getResp.getPolicies().get(0);
            SnapshotInvocationRecord lastSuccess = item.getLastSuccess();
            assertNotNull(lastSuccess);
            assertThat(lastSuccess.getSnapshotName(), equalTo(snapshotName));
        });

        logger.info("--> restoring index");
        RestoreSnapshotRequest restoreReq = new RestoreSnapshotRequest(TEST_REQUEST_TIMEOUT, REPO, snapshotName);
        restoreReq.indices(indexName);
        restoreReq.renamePattern("(.+)");
        restoreReq.renameReplacement("restored_$1");
        restoreReq.waitForCompletion(true);
        RestoreSnapshotResponse resp = client().execute(TransportRestoreSnapshotAction.TYPE, restoreReq).get();
        assertThat(resp.status(), equalTo(RestStatus.OK));

        logger.info("--> executing SLM retention");
        assertAcked(
            client().execute(
                ExecuteSnapshotRetentionAction.INSTANCE,
                new ExecuteSnapshotRetentionAction.Request(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT)
            ).get()
        );
        logger.info("--> waiting for {} snapshot to be deleted", snapshotName);
        assertBusy(() -> {
            try {
                GetSnapshotsResponse snapshotsStatusResponse = clusterAdmin().prepareGetSnapshots(TEST_REQUEST_TIMEOUT, REPO)
                    .setSnapshots(snapshotName)
                    .get();
                assertThat(snapshotsStatusResponse.getSnapshots(), empty());
            } catch (SnapshotMissingException e) {
                // This is what we want to happen
            }
            logger.info("--> snapshot [{}] has been deleted", snapshotName);
        }, 30L, TimeUnit.SECONDS);
    }

    /**
     * Tests that an SLM-triggered partial snapshot completes as PARTIAL when an index shard is actively
     * being restored, recording the restoring shard as failed rather than waiting indefinitely.
     */
    public void testSLMPolicyPartialSnapshotWhileRestoringCompletesAsPartial() throws Exception {
        final String indexName = "test-index";
        final String policyName = "test-partial-restore-policy";
        final String sourceSnapshotName = "source-snapshot";
        createIndexWithContent(indexName);
        createRepository(REPO, "mock");
        createFullSnapshot(REPO, sourceSnapshotName);

        // DELETE (not close) to force the data node to read chunk blobs from the repo during
        // restore, so blockAllDataNodes keeps the primary INITIALIZING.
        assertAcked(indicesAdmin().prepareDelete(indexName));

        blockAllDataNodes(REPO);
        clusterAdmin().prepareRestoreSnapshot(TEST_REQUEST_TIMEOUT, REPO, sourceSnapshotName)
            .setIndices(indexName)
            .setWaitForCompletion(false)
            .execute();
        awaitPrimaryInSnapshotRestore(indexName);

        // Create an SLM policy with partial=true, then trigger it immediately.
        createSnapshotPolicy(
            policyName,
            "slm-snap",
            NEVER_EXECUTE_CRON_SCHEDULE,
            REPO,
            indexName,
            false,
            true,
            SnapshotRetentionConfiguration.EMPTY
        );
        final String snapshotName = executePolicy(policyName);

        // The SLM snapshot should record the restoring shard as MISSING immediately and complete
        // as PARTIAL rather than blocking on the ongoing restore.
        assertBusy(() -> {
            final List<SnapshotInfo> snapshots;
            try {
                snapshots = clusterAdmin().prepareGetSnapshots(TEST_REQUEST_TIMEOUT, REPO).setSnapshots(snapshotName).get().getSnapshots();
            } catch (Exception e) {
                // Snapshot may not yet be visible in the repository; retry.
                throw new AssertionError(e.getMessage(), e);
            }
            assertThat(snapshots, hasSize(1));
            final SnapshotInfo info = snapshots.get(0);
            assertThat(info.state(), is(SnapshotState.PARTIAL));
            assertThat(info.failedShards(), equalTo(1));
            assertThat(info.shardFailures().get(0).reason(), containsString(SnapshotsService.SHARD_BEING_RESTORED_REASON));
        }, 30L, TimeUnit.SECONDS);

        unblockAllDataNodes(REPO);
        awaitNoMoreRunningOperations();
    }

    /**
     * A {@code partial=false} SLM-triggered snapshot taken while a shard is being restored waits
     * for the restore to complete, then captures the shard and completes as {@link SnapshotState#SUCCESS}.
     * This is the regression guard for the non-partial path: the existing waiting behaviour must not
     * be broken by the {@code isRestoringShardFromSnapshot} predicate.
     */
    public void testSLMPolicyNonPartialSnapshotWhileRestoringWaitsAndSucceeds() throws Exception {
        final String indexName = "test-index";
        final String policyName = "test-non-partial-restore-policy";
        createIndexWithContent(indexName);
        createRepository(REPO, "mock");
        createFullSnapshot(REPO, "source-snapshot");

        // DELETE (not close) to force the data node to read chunk blobs from the repo during
        // restore, so blockAllDataNodes keeps the primary INITIALIZING.
        assertAcked(indicesAdmin().prepareDelete(indexName));

        blockAllDataNodes(REPO);
        clusterAdmin().prepareRestoreSnapshot(TEST_REQUEST_TIMEOUT, REPO, "source-snapshot")
            .setIndices(indexName)
            .setWaitForCompletion(false)
            .execute();
        awaitPrimaryInSnapshotRestore(indexName);

        // Create an SLM policy with partial=false, then trigger it.
        createSnapshotPolicy(
            policyName,
            "slm-snap",
            NEVER_EXECUTE_CRON_SCHEDULE,
            REPO,
            indexName,
            false,
            false,
            SnapshotRetentionConfiguration.EMPTY
        );
        final String snapshotName = executePolicy(policyName);

        // With partial=false the snapshot must wait (WAITING shard) rather than skip the restoring shard.
        awaitNumberOfSnapshotsInProgress(1);
        awaitClusterState(
            state -> SnapshotsInProgress.get(state)
                .forRepo(REPO)
                .stream()
                .anyMatch(e -> e.shards().values().stream().anyMatch(s -> s.state() == SnapshotsInProgress.ShardState.WAITING))
        );

        // Unblock the data node — the restore completes and the snapshot can capture the shard.
        unblockAllDataNodes(REPO);
        awaitNoMoreRunningOperations();

        assertBusy(() -> {
            final List<SnapshotInfo> snapshots;
            try {
                snapshots = clusterAdmin().prepareGetSnapshots(TEST_REQUEST_TIMEOUT, REPO).setSnapshots(snapshotName).get().getSnapshots();
            } catch (Exception e) {
                throw new AssertionError(e.getMessage(), e);
            }
            assertThat(snapshots, hasSize(1));
            final SnapshotInfo info = snapshots.get(0);
            assertThat(info.state(), is(SnapshotState.SUCCESS));
            assertThat(info.shardFailures(), empty());
        }, 30L, TimeUnit.SECONDS);
    }

    private SnapshotsStatusResponse getSnapshotStatus(String snapshotName) {
        return clusterAdmin().prepareSnapshotStatus(TEST_REQUEST_TIMEOUT, REPO).setSnapshots(snapshotName).get();
    }

    private void createAndPopulateIndex(String indexName) throws InterruptedException {
        logger.info("--> creating and populating index [{}]", indexName);
        assertAcked(prepareCreate(indexName, 0, indexSettingsNoReplicas(6)));
        ensureGreen();
        indexRandomDocs(indexName, randomIntBetween(50, 100));
    }

    private void createSnapshotPolicy(
        String policyName,
        String snapshotNamePattern,
        String schedule,
        String repoId,
        String indexPattern,
        boolean ignoreUnavailable
    ) {
        createSnapshotPolicy(
            policyName,
            snapshotNamePattern,
            schedule,
            repoId,
            indexPattern,
            ignoreUnavailable,
            false,
            SnapshotRetentionConfiguration.EMPTY
        );
    }

    private void createSnapshotPolicy(
        String policyName,
        String snapshotNamePattern,
        String schedule,
        String repoId,
        String indexPattern,
        boolean ignoreUnavailable,
        boolean partialSnapsAllowed,
        SnapshotRetentionConfiguration retention
    ) {
        Map<String, Object> snapConfig = new HashMap<>();
        snapConfig.put("indices", Collections.singletonList(indexPattern));
        snapConfig.put("ignore_unavailable", ignoreUnavailable);
        snapConfig.put("partial", partialSnapsAllowed);
        if (randomBoolean()) {
            Map<String, Object> metadata = new HashMap<>();
            int fieldCount = randomIntBetween(2, 5);
            for (int i = 0; i < fieldCount; i++) {
                metadata.put(
                    randomValueOtherThanMany(key -> "policy".equals(key) || metadata.containsKey(key), () -> randomAlphaOfLength(5)),
                    randomAlphaOfLength(4)
                );
            }
        }
        SnapshotLifecyclePolicy policy = new SnapshotLifecyclePolicy(
            policyName,
            snapshotNamePattern,
            schedule,
            repoId,
            snapConfig,
            retention
        );

        PutSnapshotLifecycleAction.Request putLifecycle = new PutSnapshotLifecycleAction.Request(
            TEST_REQUEST_TIMEOUT,
            TEST_REQUEST_TIMEOUT,
            policyName,
            policy
        );
        try {
            client().execute(PutSnapshotLifecycleAction.INSTANCE, putLifecycle).get();
        } catch (Exception e) {
            logger.error("failed to create slm policy", e);
            fail("failed to create policy " + policy + " got: " + e);
        }
    }

    /**
     * Execute the given policy and return the generated snapshot name
     */
    private String executePolicy(String policyId) {
        ExecuteSnapshotLifecycleAction.Request executeReq = new ExecuteSnapshotLifecycleAction.Request(
            TEST_REQUEST_TIMEOUT,
            TEST_REQUEST_TIMEOUT,
            policyId
        );
        ExecuteSnapshotLifecycleAction.Response resp = null;
        try {
            resp = client().execute(ExecuteSnapshotLifecycleAction.INSTANCE, executeReq).get();
            return resp.getSnapshotName();
        } catch (Exception e) {
            logger.error("failed to execute policy", e);
            fail("failed to execute policy " + policyId + " got: " + e);
            return "bad";
        }
    }
}
