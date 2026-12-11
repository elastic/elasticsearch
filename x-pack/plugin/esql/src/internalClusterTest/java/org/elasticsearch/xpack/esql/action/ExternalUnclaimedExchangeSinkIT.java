/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.compute.operator.exchange.ExchangeService;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.transport.NodeNotConnectedException;
import org.elasticsearch.xpack.esql.datasource.csv.CsvDataSourcePlugin;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.plugin.ComputeService;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;

/**
 * Tests that an exchange sink that no data node request will claim is removed from the external worker at once, not by its
 * inactive-sink reaper.
 * <p>
 * The query is started on a coordinating-only node, which is not an external worker, so every split goes to the one data node.
 * The worker also closes admission once the exchange is open there: the exchange holds its drain until the sink is removed.
 */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST, numDataNodes = 1, numClientNodes = 0, supportsDedicatedMasters = false)
public class ExternalUnclaimedExchangeSinkIT extends AbstractExternalDataSourceIT {

    @Override
    protected Collection<Class<? extends Plugin>> formatPlugins() {
        return List.of(CsvDataSourcePlugin.class);
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        List<Class<? extends Plugin>> plugins = new ArrayList<>(super.nodePlugins());
        plugins.add(MockTransportService.TestPlugin.class);
        plugins.add(InternalExchangePlugin.class);
        return plugins;
    }

    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        return Settings.builder()
            .put(super.nodeSettings(nodeOrdinal, otherSettings))
            .put(ExchangeService.INACTIVE_SINKS_INTERVAL_SETTING, EsqlUnclaimedExchangeSinkIT.INACTIVE_SINKS_INTERVAL)
            .build();
    }

    /**
     * A query cancelled with partial results between the first open on a worker and its data node request. The group task exists
     * before the open, and once it is cancelled the data node request is not sent: the coordinator removes the sink.
     */
    public void testCancelBeforeDataRequestRemovesOpenedSink() throws Exception {
        assertCancelledQueryRemovesSink(EsqlUnclaimedExchangeSinkIT.CancelPoint.BEFORE_GROUP_TASK);
    }

    /** As {@link #testCancelBeforeDataRequestRemovesOpenedSink}, without partial results: the query's task is the parent. */
    public void testCancelBeforeDataRequestWithoutPartialResultsRemovesOpenedSink() throws Exception {
        assertCancelledQueryRemovesSink(EsqlUnclaimedExchangeSinkIT.CancelPoint.BEFORE_DATA_REQUEST);
    }

    /**
     * As {@link #testCancelBeforeDataRequestRemovesOpenedSink}, with the ban held on the coordinator, so the group task is not
     * cancelled when the open's reply arrives. The data node request is sent; the sink still goes, through the exchange.
     */
    public void testCancelWithoutBanRemovesOpenedSink() throws Exception {
        assertCancelledQueryRemovesSink(EsqlUnclaimedExchangeSinkIT.CancelPoint.BEFORE_GROUP_TASK_WITHOUT_BAN);
    }

    /**
     * The open to one worker fails as not connected, and its splits hop to a second worker, whose open reply is held until the
     * query is cancelled and its group task with it. The hop leaves no sink there, and no data node request runs there.
     */
    public void testCancelRacingHopOpenLeavesNoSink() throws Exception {
        String first = internalCluster().getMasterName();
        String second = internalCluster().startDataOnlyNode();
        String coordinator = internalCluster().startCoordinatingOnlyNode(Settings.EMPTY);
        MockTransportService coordinatorTransport = MockTransportService.getInstance(coordinator);
        coordinatorTransport.addSendBehavior(MockTransportService.getInstance(first), (connection, requestId, action, request, options) -> {
            if (action.equals(ExchangeService.OPEN_EXCHANGE_ACTION_NAME)) {
                throw new NodeNotConnectedException(connection.getNode(), "simulated: the open does not reach the worker");
            }
            connection.sendRequest(requestId, action, request, options);
        });
        // the walk of each worker ends up opening on the second: its own, and the one that hops from the first
        EsqlUnclaimedExchangeSinkIT.assertCancelledQueryRemovesSink(
            EsqlUnclaimedExchangeSinkIT.CancelPoint.BEFORE_GROUP_TASK,
            client(coordinator),
            coordinatorTransport,
            Map.of(MockTransportService.getInstance(second), internalCluster().getInstance(ExchangeService.class, second)),
            ComputeService.DATA_ACTION_NAME,
            scanRequest(2),
            true,
            2
        );
    }

    private void assertCancelledQueryRemovesSink(EsqlUnclaimedExchangeSinkIT.CancelPoint cancelPoint) throws Exception {
        String worker = internalCluster().getMasterName();
        String coordinator = internalCluster().startCoordinatingOnlyNode(Settings.EMPTY);
        EsqlUnclaimedExchangeSinkIT.assertCancelledQueryRemovesSink(
            cancelPoint,
            client(coordinator),
            MockTransportService.getInstance(coordinator),
            Map.of(MockTransportService.getInstance(worker), internalCluster().getInstance(ExchangeService.class, worker)),
            ComputeService.DATA_ACTION_NAME,
            scanRequest(1),
            true
        );
    }

    /** A scan of {@code files} files, spread over the workers. */
    private EsqlQueryRequest scanRequest(int files) throws IOException {
        Path root = createTempDir().resolve("unclaimed");
        Files.createDirectories(root);
        for (int i = 0; i < files; i++) {
            Files.writeString(root.resolve("part_" + i + ".csv"), "id\n" + i + "\n", StandardCharsets.UTF_8);
        }
        String dataset = registerDataset("unclaimed", StoragePath.fileUri(root) + "/*.csv", Map.of());

        // the sum forces a scan on the worker: a count alone can be answered from the metadata of the files
        EsqlQueryRequest request = syncEsqlQueryRequest("FROM " + dataset + " | STATS COUNT(*), SUM(id)");
        request.pragmas(new QueryPragmas(Settings.builder().put(QueryPragmas.EXTERNAL_DISTRIBUTION.getKey(), "round_robin").build()));
        request.acceptedPragmaRisks(true);
        return request;
    }
}
