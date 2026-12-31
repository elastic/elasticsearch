/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.action.support.master.AcknowledgedResponse;
import org.elasticsearch.cluster.coordination.Coordinator;
import org.elasticsearch.cluster.metadata.Dataset;
import org.elasticsearch.cluster.metadata.DatasetMetadata;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.test.disruption.BlockClusterStateProcessing;
import org.elasticsearch.xpack.esql.datasource.csv.CsvDataSourcePlugin;
import org.elasticsearch.xpack.esql.datasources.dataset.DeleteDatasetAction;
import org.elasticsearch.xpack.esql.datasources.dataset.PutDatasetAction;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;

/**
 * A worker that has applied some cluster state but not yet the one the coordinator planned from (a dataset registered or
 * changed in between) runs its splits at once: the read it executes is the one the coordinator bound and carried in the
 * plan, and it looks no dataset up in its own state. The coordinator holds a node back only while it joins
 * ({@code ExternalWorkerReadiness}, {@link ExternalWorkerFirstStateIT}). These tests pin that: a wait on the dataset's
 * state, were one to come back, would hold the query for as long as the node's applier is parked.
 *
 * <p>A dedicated master is the only voter, so parking a data-only node's applier cannot steal quorum: the dataset PUT
 * still commits, the coordinator applies it at once, and the parked node simply cannot ack. Publication waits for that
 * node until {@code cluster.publish.timeout}, so the tests shorten it.
 */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST, numDataNodes = 0, numClientNodes = 0)
public class ExternalLaggingWorkerIT extends AbstractExternalDataSourceIT {

    /** Above the eligible-worker count of the topology below, so round-robin hands every worker some splits. */
    private static final int FILES = 16;
    private static final int ROWS_PER_FILE = 100;
    private static final long ROWS = (long) FILES * ROWS_PER_FILE;
    /** Sum of ids 0 .. ROWS - 1; forces a real scan rather than an answer folded from file metadata. */
    private static final long ID_SUM = ROWS * (ROWS - 1) / 2;
    /** Short, so the parked node's missing ack is not waited out for the full default. */
    private static final TimeValue SHORT_ACK = TimeValue.timeValueSeconds(1);
    private static final String DATA_SOURCE = "lag_ds";

    @Override
    protected Collection<Class<? extends Plugin>> formatPlugins() {
        return List.of(CsvDataSourcePlugin.class);
    }

    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        return Settings.builder()
            .put(super.nodeSettings(nodeOrdinal, otherSettings))
            .put(Coordinator.PUBLISH_TIMEOUT_SETTING.getKey(), TimeValue.timeValueSeconds(2))
            .build();
    }

    /** The parked worker has never seen the dataset at all. */
    public void testWorkerBehindADatasetRegistrationRunsTheCarriedRead() throws Exception {
        String master = internalCluster().startMasterOnlyNode();
        List<String> dataNodes = internalCluster().startDataOnlyNodes(3);
        ensureStableCluster(4);
        String coordinator = dataNodes.get(0);
        String lagging = dataNodes.get(1);
        registerDataSource(DATA_SOURCE, Map.of());
        Path root = writeFixture("behind_registration");

        BlockClusterStateProcessing blocked = block(lagging);
        String dataset = null;
        try {
            dataset = putDatasetBehindTheBlock(master, coordinator, "behind_registration", root);
            assertRunsWhileParked(coordinator, lagging, dataset);
        } finally {
            unblock(blocked);
            deleteDataset(master, dataset);
        }
    }

    /** The parked worker knows the name, under the definition from before the change. */
    public void testWorkerBehindADefinitionChangeRunsTheCarriedRead() throws Exception {
        String master = internalCluster().startMasterOnlyNode();
        List<String> dataNodes = internalCluster().startDataOnlyNodes(3);
        ensureStableCluster(4);
        String coordinator = dataNodes.get(0);
        String lagging = dataNodes.get(1);
        registerDataSource(DATA_SOURCE, Map.of());
        Path before = writeFixture("behind_change_before");
        String dataset = "behind_change";
        registerDataset(dataset, DATA_SOURCE, StoragePath.fileUri(before) + "/*.csv", Map.of());
        Path after = writeFixture("behind_change_after");

        BlockClusterStateProcessing blocked = block(lagging);
        try {
            putDatasetBehindTheBlock(master, coordinator, dataset, after);
            assertRunsWhileParked(coordinator, lagging, dataset);
        } finally {
            unblock(blocked);
        }
    }

    /** Runs the query with {@code lagging} still parked and asserts the full result, with the lagging worker having run its share. */
    private void assertRunsWhileParked(String coordinator, String lagging, String dataset) {
        try (var response = client(coordinator).execute(EsqlQueryAction.INSTANCE, request(dataset)).actionGet(TIMEOUT)) {
            assertThat(response.isPartial(), equalTo(false));
            assertThat(getValuesList(response), equalTo(List.of(List.of(ROWS, ID_SUM))));
            assertThat("the parked worker runs its share", externalScanNodeNames(response), hasItem(lagging));
        }
    }

    /**
     * Registers (or replaces) {@code name} on the master while one node cannot apply state, and returns once
     * {@code coordinator} has applied it, so the coordinator plans from a state the parked node does not have.
     */
    private String putDatasetBehindTheBlock(String master, String coordinator, String name, Path root) {
        String resource = StoragePath.fileUri(root) + "/*.csv";
        AcknowledgedResponse put = client(master).execute(
            PutDatasetAction.INSTANCE,
            new PutDatasetAction.Request(TIMEOUT, SHORT_ACK, name, DATA_SOURCE, resource, null, new HashMap<>())
        ).actionGet(TIMEOUT);
        assertThat("the parked node cannot ack", put.isAcknowledged(), equalTo(false));
        awaitClusterState(coordinator, state -> {
            Dataset dataset = DatasetMetadata.get(state.metadata().getProject()).get(name);
            return dataset != null && Objects.equals(dataset.resource(), resource);
        });
        return name;
    }

    private BlockClusterStateProcessing block(String node) {
        BlockClusterStateProcessing blocked = new BlockClusterStateProcessing(node, random());
        internalCluster().setDisruptionScheme(blocked);
        blocked.startDisrupting();
        return blocked;
    }

    /** Idempotent, so it can run both at the point a test needs the state delivered and unconditionally in {@code finally}. */
    private static BlockClusterStateProcessing unblock(BlockClusterStateProcessing blocked) {
        if (blocked != null) {
            blocked.stopDisrupting();
            internalCluster().clearDisruptionScheme();
        }
        return null;
    }

    /** Datasets put behind the block bypass the base class bookkeeping; the base deletes the data source after this. */
    private void deleteDataset(String master, String dataset) {
        if (dataset == null) {
            return;
        }
        try {
            client(master).execute(
                DeleteDatasetAction.INSTANCE,
                new DeleteDatasetAction.Request(TIMEOUT, TIMEOUT, new String[] { dataset })
            ).actionGet(TIMEOUT);
        } catch (Exception e) {
            logger.warn("dataset cleanup [{}] failed", dataset, e);
        }
    }

    private Path writeFixture(String name) throws Exception {
        Path root = createTempDir().resolve(name);
        Files.createDirectories(root);
        for (int f = 0; f < FILES; f++) {
            StringBuilder body = new StringBuilder("id\n");
            for (int i = 0; i < ROWS_PER_FILE; i++) {
                body.append(f * ROWS_PER_FILE + i).append('\n');
            }
            Files.writeString(root.resolve("part_" + f + ".csv"), body.toString(), StandardCharsets.UTF_8);
        }
        return root;
    }

    private static EsqlQueryRequest request(String dataset) {
        var request = syncEsqlQueryRequest("FROM " + dataset + " | STATS c = COUNT(*), s = SUM(id)");
        request.pragmas(new QueryPragmas(Settings.builder().put(QueryPragmas.EXTERNAL_DISTRIBUTION.getKey(), "round_robin").build()));
        request.acceptedPragmaRisks(true);
        request.profile(true);
        return request;
    }
}
