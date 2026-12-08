/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.Build;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListenerResponseHandler;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.exchange.ExchangeService;
import org.elasticsearch.compute.operator.exchange.ExchangeSinkHandler;
import org.elasticsearch.core.Nullable;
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
import org.elasticsearch.xpack.esql.datasources.ExternalSourceSettings;
import org.elasticsearch.xpack.esql.datasources.FileSplit;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSplit;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.plan.physical.ExchangeSinkExec;
import org.elasticsearch.xpack.esql.plan.physical.ExternalSourceExec;
import org.junit.AfterClass;
import org.junit.Before;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_CFG;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;

/**
 * A data node checks each file it reads against {@code esql.external.local_allowed_paths}, not only the source location
 * the plan names. The location and the files differ: the files are the splits the plan carries. These tests send a
 * data node request whose source location is inside the allowed root, once with a split inside it and once with a
 * split outside it, and assert that only the first is read.
 * <p>
 * The allowed root is a directory of its own rather than the shared temp root the base class allows, so that another
 * temp directory is outside it while still being a place the test may write to.
 */
public class DataNodeSplitLocalPathIT extends AbstractExternalDataSourceIT {

    private static Path allowedRoot;

    @AfterClass
    public static void clearAllowedRoot() {
        allowedRoot = null;
    }

    @Before
    public void requireSnapshotBuild() {
        // The exec carries no dataset name, which a data node accepts only on a snapshot build; a release build refuses
        // the request before reading anything, so neither case would exercise the file check there.
        assumeTrue("a data node reads a source with no dataset name only on snapshot builds", Build.current().isSnapshot());
    }

    @Override
    protected Collection<Class<? extends Plugin>> formatPlugins() {
        return List.of(CsvDataSourcePlugin.class);
    }

    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        return Settings.builder()
            .put(super.nodeSettings(nodeOrdinal, otherSettings))
            .putList(ExternalSourceSettings.LOCAL_ALLOWED_PATHS.getKey(), allowedRoot().toString())
            .build();
    }

    private Path allowedRoot() {
        if (allowedRoot == null) {
            allowedRoot = createTempDir();
        }
        return allowedRoot;
    }

    public void testSplitInsideTheAllowedRootIsRead() throws Exception {
        Path source = Files.writeString(allowedRoot().resolve("source.csv"), "a\ns1\n", StandardCharsets.UTF_8);
        Path inside = Files.writeString(allowedRoot().resolve("inside.csv"), "a\nin1\nin2\n", StandardCharsets.UTF_8);

        Outcome outcome = send(exec(source, inside));
        if (outcome.failure() != null) {
            throw new AssertionError("expected the split inside the allowed root to be read", outcome.failure());
        }
        assertThat(outcome.rows(), contains("in1", "in2"));
    }

    public void testSplitOutsideTheAllowedRootIsRefused() throws Exception {
        Path source = Files.writeString(allowedRoot().resolve("source.csv"), "a\ns1\n", StandardCharsets.UTF_8);
        Path outsideDir = createTempDir();
        assertFalse("the test needs a directory outside the allowed root", outsideDir.startsWith(allowedRoot()));
        Path outside = Files.writeString(outsideDir.resolve("outside.csv"), "a\nout1\n", StandardCharsets.UTF_8);

        Outcome outcome = send(exec(source, outside));
        assertThat("no row of a file outside the allowed root may be read", outcome.rows(), empty());
        assertNotNull("expected the request to fail", outcome.failure());
        assertThat(ExceptionsHelper.stackTrace(outcome.failure()), containsString("esql.external.local_allowed_paths"));
    }

    /** An exec with no dataset name whose source location is {@code source} and whose one split is {@code split}. */
    private static ExternalSourceExec exec(Path source, Path split) throws IOException {
        List<Attribute> output = List.of(
            new FieldAttribute(Source.EMPTY, "a", new EsField("a", DataType.KEYWORD, Map.of(), true, EsField.TimeSeriesFieldType.NONE))
        );
        ExternalSourceExec exec = new ExternalSourceExec(
            Source.EMPTY,
            StoragePath.fileUri(source),
            "csv",
            output,
            Map.of("format", "csv"),
            Map.of(),
            null,
            10
        );
        List<ExternalSplit> splits = List.of(
            new FileSplit("csv", StoragePath.ofLocalPath(split), 0, Files.size(split), "csv", Map.of(), Map.of())
        );
        return exec.withSplits(splits);
    }

    /** What a request answered with: the rows it delivered to the exchange, and the failure it ended with, if any. */
    private record Outcome(List<String> rows, @Nullable Exception failure) {}

    /** Sends a data node request reading {@code exec} to a data node, as a coordinator would, and drains its exchange. */
    private Outcome send(ExternalSourceExec exec) {
        String node = randomFrom(internalCluster().getNodeNames());
        TransportService transportService = internalCluster().getInstance(TransportService.class, node);
        ExchangeService exchange = internalCluster().getInstance(ExchangeService.class, node);
        String sessionId = "split-local-path-" + randomAlphaOfLength(8);
        DataNodeRequest request = new DataNodeRequest(
            sessionId,
            new TaskId(randomAlphaOfLength(10), randomNonNegativeLong()),
            TEST_CFG,
            RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY,
            List.of(),
            Map.of(),
            new ExchangeSinkExec(Source.EMPTY, exec.output(), false, exec),
            new String[0],
            IndicesOptions.strictExpandOpen(),
            false,
            false,
            false,
            exec.splits()
        );
        // The coordinator opens the sink before it sends the request; without one the handler answers with an empty result.
        ExchangeSinkHandler sink = exchange.createSinkHandler(sessionId, randomIntBetween(1, 4));
        try {
            request.setParentTask(new TaskId(transportService.getLocalNode().getId(), randomNonNegativeLong()));
            PlainActionFuture<DataNodeComputeResponse> future = new PlainActionFuture<>();
            transportService.sendRequest(
                transportService.getLocalNode(),
                ComputeService.DATA_ACTION_NAME,
                request,
                new ActionListenerResponseHandler<>(
                    future,
                    in -> new DataNodeComputeResponse(in, transportService.getThreadPool().getThreadContext()),
                    EsExecutors.DIRECT_EXECUTOR_SERVICE
                )
            );
            List<String> rows = new ArrayList<>();
            Exception drainFailure = null;
            try {
                drain(sink, rows);
            } catch (Exception e) {
                drainFailure = e;
            }
            try {
                DataNodeComputeResponse response = future.actionGet(TIMEOUT);
                if (response.shardLevelFailures().isEmpty() == false) {
                    return new Outcome(rows, response.shardLevelFailures().values().iterator().next());
                }
                return new Outcome(rows, drainFailure);
            } catch (Exception e) {
                return new Outcome(rows, e);
            }
        } finally {
            exchange.finishSinkHandler(sessionId, sink.isFinished() ? null : new IllegalStateException("test finished"));
        }
    }

    /** What one fetch from the sink delivered; the page is taken inside the fetch callback, before the sink releases it. */
    private record Fetched(@Nullable Page page, boolean finished) {}

    /** Fetches pages the way a coordinator's exchange source does, until the sink reports it has no more. */
    private static void drain(ExchangeSinkHandler sink, List<String> rows) {
        while (true) {
            PlainActionFuture<Fetched> fetched = new PlainActionFuture<>();
            sink.fetchPageAsync(false, fetched.map(response -> new Fetched(response.takePage(), response.finished())));
            Fetched result = fetched.actionGet(TIMEOUT);
            Page page = result.page();
            if (page != null) {
                try {
                    BytesRefBlock block = page.getBlock(0);
                    for (int p = 0; p < page.getPositionCount(); p++) {
                        rows.add(block.getBytesRef(block.getFirstValueIndex(p), new BytesRef()).utf8ToString());
                    }
                } finally {
                    page.releaseBlocks();
                }
            }
            if (result.finished()) {
                return;
            }
        }
    }
}
