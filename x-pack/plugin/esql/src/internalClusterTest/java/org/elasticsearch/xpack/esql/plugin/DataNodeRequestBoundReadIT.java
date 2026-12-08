/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionListenerResponseHandler;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.routing.SplitShardCountSummary;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.exchange.ExchangeService;
import org.elasticsearch.compute.operator.exchange.ExchangeSinkHandler;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.transport.RemoteClusterAware;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xpack.esql.action.AbstractExternalDataSourceIT;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.datasource.csv.CsvDataSourcePlugin;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceResolver;
import org.elasticsearch.xpack.esql.datasources.FileSplit;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSplit;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.plan.physical.ExchangeSinkExec;
import org.elasticsearch.xpack.esql.plan.physical.ExternalSourceExec;
import org.elasticsearch.xpack.esql.session.Configuration;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_CFG;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;

/**
 * A data node executes the external read its {@link DataNodeRequest} carries as the coordinator bound it, without
 * looking anything up in its own cluster state; the one check it applies is that every split lies within the read's
 * resource. Both entry points that run such a plan are covered: {@code DataNodeComputeHandler.handleExternalSourceRequest}
 * for a request made of splits and {@code ComputeService.runCompute} for one made of shards.
 */
public class DataNodeRequestBoundReadIT extends AbstractExternalDataSourceIT {

    @Override
    protected Collection<Class<? extends Plugin>> formatPlugins() {
        return List.of(CsvDataSourcePlugin.class);
    }

    /** A dataset read with no registered dataset behind it runs on the node as carried. */
    public void testExternalRequestExecutesTheCarriedReadWithNoRegisteredDataset() throws Exception {
        Path csv = createTempDir().resolve("rows.csv");
        Files.writeString(csv, "a\n1\n2\n", StandardCharsets.UTF_8);
        ExternalResult result = sendExternal(datasetRead(StoragePath.fileUri(csv), csv));
        assertThat(result.response().shardLevelFailures().values(), empty());
        assertThat("both rows of the file are read", result.rows(), equalTo(2L));
    }

    /** Splits in the request and no shards: a split outside the read's resource is refused before anything is read. */
    public void testExternalRequestSplitOutsideTheResourceIsRefused() throws Exception {
        Path csv = createTempDir().resolve("rows.csv");
        Files.writeString(csv, "a\n1\n2\n", StandardCharsets.UTF_8);
        Path outside = createTempDir().resolve("other.csv");
        Files.writeString(outside, "a\n3\n", StandardCharsets.UTF_8);
        String resource = StoragePath.fileUri(csv);

        Exception e = expectThrows(Exception.class, () -> sendExternal(datasetRead(resource, outside)));
        assertThat(
            ExceptionsHelper.unwrapCause(e).getMessage(),
            containsString("external resource [" + resource + "] does not cover split [" + StoragePath.fileUri(outside) + "]")
        );
    }

    /**
     * A shard in the request and the exec inside its plan: the shard path through {@code runCompute}. The split names a
     * file outside the read's resource, so it is refused; the failure lands on the shard, as any compute failure on this
     * path does.
     */
    public void testShardRequestSplitOutsideTheResourceIsRefused() throws Exception {
        Path csv = createTempDir().resolve("rows.csv");
        Files.writeString(csv, "a\n1\n2\n", StandardCharsets.UTF_8);
        Path outside = createTempDir().resolve("other.csv");
        Files.writeString(outside, "a\n3\n", StandardCharsets.UTF_8);
        String resource = StoragePath.fileUri(csv);
        // The index is pinned to the node the request goes to, so that node must be able to hold its shard.
        String node = internalCluster().getRandomDataNodeName();
        String index = "bound_read_shard_idx";
        assertAcked(
            client().admin()
                .indices()
                .prepareCreate(index)
                .setSettings(
                    Settings.builder()
                        .put("index.routing.allocation.require._name", node)
                        .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
                        .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                )
                .setMapping("a", "type=keyword")
        );
        ensureGreen(index);
        String sessionId = "bound-read-shard-" + randomAlphaOfLength(8);
        ExchangeService exchange = internalCluster().getInstance(ExchangeService.class, node);
        exchange.createSinkHandler(sessionId, 1);
        try {
            ExternalSourceExec exec = datasetRead(resource, outside);
            DataNodeRequest request = request(
                sessionId,
                exec,
                List.of(new DataNodeRequest.Shard(new ShardId(resolveIndex(index), 0), SplitShardCountSummary.UNSET)),
                new String[] { index },
                List.of()
            );

            String failure;
            try {
                DataNodeComputeResponse response = send(node, request);
                assertThat("the refusal is reported on the shard", response.shardLevelFailures().values(), hasSize(1));
                failure = ExceptionsHelper.unwrapCause(response.shardLevelFailures().values().iterator().next()).getMessage();
            } catch (Exception e) {
                failure = ExceptionsHelper.unwrapCause(e).getMessage();
            }
            assertThat(
                failure,
                containsString("external resource [" + resource + "] does not cover split [" + StoragePath.fileUri(outside) + "]")
            );
        } finally {
            exchange.finishSinkHandler(sessionId, null);
        }
    }

    private record ExternalResult(DataNodeComputeResponse response, long rows) {}

    /**
     * Sends {@code exec} as an external-only request (its splits, no shards) to a random node, with a sink open, and reads
     * the sink while the request runs: the node answers only once its pages have been fetched, as a coordinator would.
     */
    private ExternalResult sendExternal(ExternalSourceExec exec) {
        String node = randomFrom(internalCluster().getNodeNames());
        String sessionId = "bound-read-external-" + randomAlphaOfLength(8);
        ExchangeService exchange = internalCluster().getInstance(ExchangeService.class, node);
        // The coordinator opens the sink before it sends the request; without one the handler answers with an empty result.
        ExchangeSinkHandler sink = exchange.createSinkHandler(sessionId, 1);
        AtomicLong rows = new AtomicLong();
        PlainActionFuture<Void> drained = new PlainActionFuture<>();
        drain(sink, rows, drained);
        try {
            DataNodeComputeResponse response = send(node, request(sessionId, exec, List.of(), new String[0], exec.splits()));
            drained.actionGet(TIMEOUT);
            return new ExternalResult(response, rows.get());
        } finally {
            exchange.finishSinkHandler(sessionId, null);
        }
    }

    /** Fetches pages from {@code sink} until it reports itself finished, counting their rows. */
    private static void drain(ExchangeSinkHandler sink, AtomicLong rows, ActionListener<Void> done) {
        sink.fetchPageAsync(false, ActionListener.wrap(response -> {
            boolean finished;
            try (response) {
                Page page = response.takePage();
                if (page != null) {
                    rows.addAndGet(page.getPositionCount());
                    page.releaseBlocks();
                }
                finished = response.finished();
            }
            if (finished) {
                done.onResponse(null);
            } else {
                drain(sink, rows, done);
            }
        }, done::onFailure));
    }

    /**
     * A dataset read of {@code resource} under a name this cluster has never registered, and one split over {@code file}.
     * A node that rebuilt the read from its own registry refused every such request, whatever the build.
     */
    private static ExternalSourceExec datasetRead(String resource, Path file) throws Exception {
        Map<String, Object> config = Map.of(
            "format",
            "csv",
            ExternalSourceResolver.DATASET_CONTEXT_KEY,
            Map.of("datasource", "local", "type", "file")
        );
        List<Attribute> output = List.of(
            new FieldAttribute(Source.EMPTY, "a", new EsField("a", DataType.KEYWORD, Map.of(), true, EsField.TimeSeriesFieldType.NONE))
        );
        ExternalSourceExec exec = new ExternalSourceExec(Source.EMPTY, resource, "csv", output, config, Map.of(), null, 10).withDatasetName(
            "not_registered"
        );
        List<ExternalSplit> splits = List.of(
            new FileSplit("csv", StoragePath.ofLocalPath(file), 0, Files.size(file), "csv", Map.of(), Map.of())
        );
        return exec.withSplits(splits);
    }

    private static DataNodeRequest request(
        String sessionId,
        ExternalSourceExec exec,
        List<DataNodeRequest.Shard> shards,
        String[] indices,
        List<ExternalSplit> externalSplits
    ) {
        Configuration configuration = TEST_CFG;
        ExchangeSinkExec plan = new ExchangeSinkExec(Source.EMPTY, exec.output(), false, exec);
        return new DataNodeRequest(
            sessionId,
            new TaskId(randomAlphaOfLength(10), randomNonNegativeLong()),
            configuration,
            RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY,
            shards,
            Map.of(),
            plan,
            indices,
            IndicesOptions.strictExpandOpen(),
            false,
            false,
            false,
            externalSplits
        );
    }

    /** Sends the request to {@code node}'s own data node action, as a coordinator would, and waits for its answer. */
    private DataNodeComputeResponse send(String node, DataNodeRequest request) {
        TransportService transportService = internalCluster().getInstance(TransportService.class, node);
        ThreadContext threadContext = transportService.getThreadPool().getThreadContext();
        // The data node action insists on a parent task; a coordinator's query task would be it.
        request.setParentTask(new TaskId(transportService.getLocalNode().getId(), randomNonNegativeLong()));
        PlainActionFuture<DataNodeComputeResponse> future = new PlainActionFuture<>();
        transportService.sendRequest(
            transportService.getLocalNode(),
            ComputeService.DATA_ACTION_NAME,
            request,
            new ActionListenerResponseHandler<>(
                future,
                in -> new DataNodeComputeResponse(in, threadContext),
                EsExecutors.DIRECT_EXECUTOR_SERVICE
            )
        );
        return future.actionGet(TIMEOUT);
    }
}
