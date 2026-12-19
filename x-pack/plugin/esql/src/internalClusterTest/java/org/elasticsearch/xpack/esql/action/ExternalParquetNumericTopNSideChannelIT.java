/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.apache.lucene.util.BytesRef;
import org.apache.parquet.conf.PlainParquetConfiguration;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRunnable;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.compute.aggregation.AggregatorMode;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.DriverProfile;
import org.elasticsearch.compute.operator.PlanProfile;
import org.elasticsearch.compute.operator.PlanTimeProfile;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.tasks.TaskManager;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.AbstractTransportRequest;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.datasource.parquet.ParquetDataSourcePlugin;
import org.elasticsearch.xpack.esql.datasource.parquet.ParquetReaderStatus;
import org.elasticsearch.xpack.esql.datasources.AsyncExternalSourceOperator;
import org.elasticsearch.xpack.esql.datasources.ExternalSchema;
import org.elasticsearch.xpack.esql.datasources.FileSplit;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.expression.Order;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Count;
import org.elasticsearch.xpack.esql.plan.ResolvedSettings;
import org.elasticsearch.xpack.esql.plan.physical.AggregateExec;
import org.elasticsearch.xpack.esql.plan.physical.ExternalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.TopNExec;
import org.elasticsearch.xpack.esql.plan.physical.TopNPreFilterExec;
import org.elasticsearch.xpack.esql.planner.AbstractPhysicalOperationProviders;
import org.elasticsearch.xpack.esql.plugin.ComputeService;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.elasticsearch.xpack.esql.plugin.TransportEsqlQueryAction;
import org.elasticsearch.xpack.esql.session.Configuration;
import org.elasticsearch.xpack.esql.session.Result;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.IntFunction;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.not;

@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.SUITE, numDataNodes = 1)
public class ExternalParquetNumericTopNSideChannelIT extends AbstractExternalDataSourceIT {

    private static final TimeValue LONG_TIMEOUT = TimeValue.timeValueMinutes(2);

    @Override
    protected Collection<Class<? extends Plugin>> formatPlugins() {
        return List.of(ParquetDataSourcePlugin.class);
    }

    @Override
    protected QueryPragmas getPragmas() {
        return QueryPragmas.EMPTY;
    }

    public void testRowGroupSkipAscendingMonotonicData() throws Exception {
        Path file = writeParquetFile(1_000, 1L, 2 * 1024 * 1024, i -> (long) i);
        try {
            QueryResult result = runTopN(file, "id ASC", 10);
            assertIds(result, 0, 10);
        } finally {
            Files.deleteIfExists(file);
        }
    }

    public void testRowGroupSkipDescendingMonotonicData() throws Exception {
        Path file = writeParquetFile(1_000, 1L, 2 * 1024 * 1024, i -> 999L - i);
        try {
            QueryResult result = runTopN(file, "id DESC", 10);
            assertDescendingIds(result, 999, 10);
        } finally {
            Files.deleteIfExists(file);
        }
    }

    public void testPageLevelSkipWithinSingleRowGroup() throws Exception {
        Path file = writeParquetFile(2_000, 64L * 1024 * 1024, 64, i -> (long) i);
        try {
            QueryResult result = runTopN(file, "id ASC", 10);
            assertIds(result, 0, 10);
        } finally {
            Files.deleteIfExists(file);
        }
    }

    public void testSinglePageRowGroupNegativeControlReadsWholeGroup() throws Exception {
        Path file = writeParquetFile(2_000, 64L * 1024 * 1024, 2 * 1024 * 1024, i -> (long) i);
        try {
            QueryResult result = runTopN(file, "id ASC", 10);
            assertIds(result, 0, 10);
            assertThat(result.documentsFound(), greaterThan(1_500L));
        } finally {
            Files.deleteIfExists(file);
        }
    }

    public void testNullsFirstEarlyTermination() throws Exception {
        Path file = writeParquetFile(1_000, 1L, 2 * 1024 * 1024, i -> i < 100 ? null : (long) i);
        try {
            QueryResult result = runTopN(file, "id ASC NULLS FIRST", 50);
            assertEquals(50, result.ids().size());
            for (Long id : result.ids()) {
                assertNull(id);
            }
        } finally {
            Files.deleteIfExists(file);
        }
    }

    public void testNullsLastDoesNotTriggerEarlyTermination() throws Exception {
        Path file = writeParquetFile(1_000, 1L, 2 * 1024 * 1024, i -> i < 100 ? null : (long) i);
        try {
            QueryResult result = runTopN(file, "id ASC NULLS LAST", 10);
            assertIds(result, 100, 10);
            assertThat(result.documentsFound(), greaterThan(10L));
        } finally {
            Files.deleteIfExists(file);
        }
    }

    public void testOverlappingRowGroupsKeepCorrectness() throws Exception {
        Path file = writeParquetFile(500, 1L, 2 * 1024 * 1024, i -> (long) ((i * 37) % 1_000));
        try {
            QueryResult result = runTopN(file, "id ASC", 50);
            List<Long> expected = new ArrayList<>();
            for (int i = 0; i < 500; i++) {
                expected.add((long) ((i * 37) % 1_000));
            }
            expected.sort(Long::compareTo);
            assertEquals(expected.subList(0, 50), result.ids());
        } finally {
            Files.deleteIfExists(file);
        }
    }

    public void testStatsByLimitSingleFileCollapsedEsqlShape() throws Exception {
        int totalRows = 2_000;
        Path file = createTempDir().resolve("single_collapsed_esql_stats.parquet");
        writeSingleStatsParquetFile(file, 64L * 1024 * 1024, totalRows, "", true);
        try {
            // Note: ParquetFormatReader range-splits files with > 1 row group into >= 2 splits, so
            // FROM discovery stays uncollapsed whenever rowGroups > 1. A 1-row-group Parquet file
            // emits 1 split and takes ComputeService's collapsed single-split Exchange-free shape.
            String dataset = registerDataset("single_collapsed_stats_sc", StoragePath.fileUri(file), Map.of());
            String query = "FROM " + dataset + " | STATS c = COUNT(*) BY id, grp | LIMIT 10";
            var request = syncEsqlQueryRequest(query).profile(true);
            try (var response = run(request, LONG_TIMEOUT)) {
                assertSingleFileStatsTop10(getValuesList(response), "");
                assertNotNull("profile must be present", response.profile());
                assertCollapsedSingleSplitPlan(response.profile().plans(), response.profile().drivers());
                ProfileStats stats = extractProfileStats(response.profile().drivers());
                assertThat("expected single split", stats.splitsTotal(), equalTo(1));
                assertThat("expected single split processed", stats.splitsProcessed(), equalTo(1));
                assertThat("expected single row group", stats.rowGroupsInFile(), equalTo(1L));
                assertThat("expected positive Parquet reader rows emitted", stats.readerRowsEmitted(), equalTo((long) totalRows));
                assertThat("expected positive source rows emitted", stats.sourceRowsEmitted(), equalTo((long) totalRows));
            }
        } finally {
            Files.deleteIfExists(file);
        }
    }

    public void testStatsByLimitSingleSplitCollapsedPathSkipsRowGroups() throws Exception {
        // Use wide un-dictionary-encoded grp strings so the 2.5 MiB (10 * TARGET_PAGE_SIZE)
        // AsyncExternalSourceBuffer fills mid-file and parks the producer while the driver runs
        // TopNPreFilterOperator and publishes the threshold, causing later row groups in the
        // single whole-file split to be skipped.
        int totalRows = 2_500;
        String grpSuffix = "_" + "x".repeat(8_000);
        Path file = createTempDir().resolve("single_collapsed_stats.parquet");
        writeSingleStatsParquetFile(file, 512L, totalRows, grpSuffix, false);
        try {
            FieldAttribute id = new FieldAttribute(
                Source.EMPTY,
                "id",
                new EsField("id", DataType.LONG, Map.of(), true, EsField.TimeSeriesFieldType.NONE)
            );
            FieldAttribute grp = new FieldAttribute(
                Source.EMPTY,
                "grp",
                new EsField("grp", DataType.KEYWORD, Map.of(), true, EsField.TimeSeriesFieldType.NONE)
            );
            FileSplit wholeFileSplit = FileSplit.withReadSchema(
                "parquet",
                StoragePath.ofLocalPath(file),
                0,
                Files.size(file),
                ".parquet",
                Map.of(),
                Map.of(),
                null,
                ExternalSchema.fieldsOf(List.of(id, grp))
            );
            ExternalSourceExec externalSource = new ExternalSourceExec(
                Source.EMPTY,
                StoragePath.fileUri(file),
                "file",
                List.of(id, grp),
                Map.of(),
                Map.of(),
                null
            ).withSplits(List.of(wholeFileSplit));

            TopNPreFilterExec preFilter = new TopNPreFilterExec(
                Source.EMPTY,
                externalSource,
                id,
                new Literal(Source.EMPTY, 10, DataType.INTEGER),
                true,
                false
            );
            Alias countAlias = new Alias(Source.EMPTY, "c", new Count(Source.EMPTY, Literal.keyword(Source.EMPTY, "*")));
            List<Attribute> groupings = List.of(id, grp);
            List<NamedExpression> aggregates = List.of(countAlias, id, grp);
            List<Attribute> intermediateAttrs = AbstractPhysicalOperationProviders.intermediateAttributes(aggregates, groupings);
            AggregateExec initialAgg = new AggregateExec(
                Source.EMPTY,
                preFilter,
                groupings,
                aggregates,
                AggregatorMode.INITIAL,
                intermediateAttrs,
                64
            );
            AggregateExec finalAgg = new AggregateExec(
                Source.EMPTY,
                initialAgg,
                groupings,
                aggregates,
                AggregatorMode.FINAL,
                intermediateAttrs,
                64
            );
            TopNExec outerTopN = new TopNExec(
                Source.EMPTY,
                finalAgg,
                List.of(
                    new Order(Source.EMPTY, id, Order.OrderDirection.ASC, Order.NullsPosition.LAST),
                    new Order(Source.EMPTY, grp, Order.OrderDirection.ASC, Order.NullsPosition.LAST)
                ),
                new Literal(Source.EMPTY, 10, DataType.INTEGER),
                64
            );

            QueryPragmas boundedPragmas = canUseQueryPragmas()
                ? new QueryPragmas(
                    Settings.builder().put(QueryPragmas.TASK_CONCURRENCY.getKey(), 1).put(QueryPragmas.PAGE_SIZE.getKey(), 10).build()
                )
                : QueryPragmas.EMPTY;
            Configuration config = new Configuration(
                Instant.now(),
                Locale.ROOT,
                null,
                "test",
                boundedPragmas,
                10_000,
                1_000,
                "FROM single_collapsed | STATS c = COUNT(*) BY id, grp | LIMIT 10",
                true,
                Map.of(),
                System.nanoTime(),
                false,
                10_000,
                1_000,
                ResolvedSettings.EMPTY,
                Map.of()
            );
            EsqlExecutionInfo execInfo = new EsqlExecutionInfo(alias -> false, EsqlExecutionInfo.IncludeExecutionMetadata.NEVER);

            String node = internalCluster().getNodeNames()[0];
            ComputeService computeService = internalCluster().getInstance(TransportEsqlQueryAction.class, node).computeService();
            ThreadPool threadPool = internalCluster().getInstance(ThreadPool.class, node);
            TaskManager taskManager = internalCluster().getInstance(TransportService.class, node).getTaskManager();
            CancellableTask rootTask = (CancellableTask) taskManager.register("direct", "compute", new AbstractTransportRequest() {
                @Override
                public Task createTask(long id, String type, String action, TaskId parentTaskId, Map<String, String> headers) {
                    return new CancellableTask(id, type, action, "test", parentTaskId, headers);
                }
            });
            PlainActionFuture<Result> future = new PlainActionFuture<>();
            AtomicBoolean abandoned = new AtomicBoolean(false);
            AtomicReference<Result> ownedResult = new AtomicReference<>();
            ActionListener<Result> listener = new ActionListener<>() {
                @Override
                public void onResponse(Result result) {
                    if (result == null) {
                        future.onResponse(null);
                        return;
                    }
                    if (abandoned.get()) {
                        Releasables.closeExpectNoException(result.pages());
                        future.onResponse(null);
                        return;
                    }
                    if (ownedResult.compareAndSet(null, result) == false) {
                        Releasables.closeExpectNoException(result.pages());
                        future.onFailure(new IllegalStateException("duplicate compute result"));
                        return;
                    }
                    if (abandoned.get() && ownedResult.compareAndSet(result, null)) {
                        Releasables.closeExpectNoException(result.pages());
                        future.onResponse(null);
                        return;
                    }
                    future.onResponse(result);
                }

                @Override
                public void onFailure(Exception e) {
                    future.onFailure(e);
                }
            };
            boolean submitted = false;
            try {
                threadPool.executor(ThreadPool.Names.SEARCH)
                    .execute(
                        ActionRunnable.wrap(
                            listener,
                            l -> computeService.execute(
                                "collapsed-" + randomAlphaOfLength(8),
                                rootTask,
                                computeService.createFlags(),
                                outerTopN,
                                config,
                                FoldContext.small(),
                                execInfo,
                                new PlanTimeProfile(),
                                null,
                                l
                            )
                        )
                    );
                submitted = true;
                Result result = future.actionGet(LONG_TIMEOUT);
                assertSingleFileStatsTop10(extractRows(result.pages()), grpSuffix);
                var completionInfo = result.completionInfo();
                assertCollapsedSingleSplitPlan(completionInfo.planProfiles(), completionInfo.driverProfiles());
                ProfileStats stats = extractProfileStats(completionInfo.driverProfiles());
                assertThat("expected single whole-file split", stats.splitsTotal(), equalTo(1));
                assertThat("expected single split processed", stats.splitsProcessed(), equalTo(1));
                assertThat("expected multiple row groups in single split", stats.rowGroupsInFile(), greaterThan(1L));
                assertThat("expected positive Parquet reader rows emitted", stats.readerRowsEmitted(), greaterThan(0L));
                assertThat("expected positive source rows emitted", stats.sourceRowsEmitted(), greaterThan(0L));
                assertThat("expected positive documentsFound", completionInfo.documentsFound(), greaterThan(0L));
                if (canUseQueryPragmas()) {
                    assertThat(
                        "expected Parquet reader row-group skipping on collapsed single-split path",
                        stats.readerRowsEmitted(),
                        lessThan((long) totalRows)
                    );
                    assertThat(
                        "expected source rows emitted < total rows on collapsed single-split path",
                        stats.sourceRowsEmitted(),
                        lessThan((long) totalRows)
                    );
                    assertThat(
                        "expected documentsFound < total rows on collapsed single-split path",
                        completionInfo.documentsFound(),
                        lessThan((long) totalRows)
                    );
                }
            } finally {
                abandoned.set(true);
                Result held = ownedResult.getAndSet(null);
                if (held != null) {
                    Releasables.closeExpectNoException(held.pages());
                }
                if (submitted && future.isDone() == false) {
                    taskManager.cancelTaskAndDescendants(rootTask, "test finished or timed out", false, ActionListener.noop());
                    boolean interrupted = Thread.interrupted();
                    try {
                        future.get(LONG_TIMEOUT.millis(), TimeUnit.MILLISECONDS);
                    } catch (Exception ignored) {
                        // Best-effort drain before deleting the Parquet fixture; original test failure or timeout propagates.
                    } finally {
                        if (interrupted) {
                            Thread.currentThread().interrupt();
                        }
                    }
                    Result lateHeld = ownedResult.getAndSet(null);
                    if (lateHeld != null) {
                        Releasables.closeExpectNoException(lateHeld.pages());
                    }
                }
                taskManager.unregister(rootTask);
            }
        } finally {
            Files.deleteIfExists(file);
        }
    }

    public void testStatsByLimitMultiFileSkipsExternalSplitsAndRowGroups() throws Exception {
        Path dir = createTempDir();
        // Keep total leaf splits (< 32) below SplitCoalescer.COALESCING_THRESHOLD so driver profiles
        // report uncoalesced splitsTotal > splitsProcessed directly, and use wide
        // un-dictionary-encoded grp strings so the data (~24 MiB) overflows the 2.5 MiB
        // AsyncExternalSourceBuffer and deterministically parks the producer before remaining
        // splits are claimed.
        int fileCount = 10;
        int rowsPerFile = 300;
        int totalRows = fileCount * rowsPerFile;
        String grpSuffix = "_" + "x".repeat(8_000);
        writeShuffledMultiFileStatsDataset(dir, fileCount, rowsPerFile, grpSuffix, false);

        String dataset = registerDataset("multi_stats_asc_sc", StoragePath.fileUri(dir) + "/*.parquet", Map.of());
        QueryPragmas boundedPragmas = canUseQueryPragmas()
            ? new QueryPragmas(
                Settings.builder().put(QueryPragmas.TASK_CONCURRENCY.getKey(), 1).put(QueryPragmas.PAGE_SIZE.getKey(), 10).build()
            )
            : null;

        String query = "FROM " + dataset + " | STATS c = COUNT(*) BY id, grp | LIMIT 10";
        var boundedRequest = syncEsqlQueryRequest(query).profile(true);
        if (boundedPragmas != null) {
            boundedRequest.pragmas(boundedPragmas).acceptedPragmaRisks(true);
        }
        try (var response = run(boundedRequest, LONG_TIMEOUT)) {
            assertAscStatsTop10(getValuesList(response), grpSuffix);
            assertNotNull("profile must be present", response.profile());
            ProfileStats stats = extractProfileStats(response.profile().drivers());
            assertThat("expected positive splitsProcessed", stats.splitsProcessed(), greaterThan(0));
            assertThat("expected multi-row-group splits across files", stats.splitsTotal(), greaterThan(fileCount));
            assertThat("expected uncoalesced leaf splits (< 32)", stats.splitsTotal(), lessThan(32));
            assertThat("expected multiple row groups across opened files", stats.rowGroupsInFile(), greaterThan(1L));
            assertThat("expected positive Parquet reader rows emitted", stats.readerRowsEmitted(), greaterThan(0L));
            assertThat("expected positive source rows emitted", stats.sourceRowsEmitted(), greaterThan(0L));
            assertThat("expected positive documentsFound", response.documentsFound(), greaterThan(0L));
            if (boundedPragmas != null) {
                assertThat(
                    "expected split-queue threshold pruning (splitsProcessed < splitsTotal)",
                    stats.splitsProcessed(),
                    lessThan(stats.splitsTotal())
                );
                assertThat("expected Parquet reader rows emitted < total rows", stats.readerRowsEmitted(), lessThan((long) totalRows));
                assertThat("expected source rows emitted < total rows", stats.sourceRowsEmitted(), lessThan((long) totalRows));
                assertThat("expected documentsFound < total rows", response.documentsFound(), lessThan((long) totalRows));
            }
        }

        // Also run with default parallel drivers and assert exact counts.
        try (var response = run(syncEsqlQueryRequest(query), LONG_TIMEOUT)) {
            assertAscStatsTop10(getValuesList(response), grpSuffix);
        }
    }

    public void testStatsBySortDescNullsLastLimitSkipsExternalSplits() throws Exception {
        Path dir = createTempDir();
        int fileCount = 10;
        int rowsPerFile = 300;
        int totalRows = fileCount * rowsPerFile;
        long maxId = 10L + (totalRows - 1 - 350) / 10;
        String grpSuffix = "_" + "x".repeat(8_000);
        writeShuffledMultiFileStatsDataset(dir, fileCount, rowsPerFile, grpSuffix, false);

        String dataset = registerDataset("multi_stats_desc_sc", StoragePath.fileUri(dir) + "/*.parquet", Map.of());
        QueryPragmas boundedPragmas = canUseQueryPragmas()
            ? new QueryPragmas(
                Settings.builder().put(QueryPragmas.TASK_CONCURRENCY.getKey(), 1).put(QueryPragmas.PAGE_SIZE.getKey(), 10).build()
            )
            : null;

        String query = "FROM " + dataset + " | STATS c = COUNT(*) BY id, grp | SORT id DESC NULLS LAST | LIMIT 10";
        var request = syncEsqlQueryRequest(query).profile(true);
        if (boundedPragmas != null) {
            request.pragmas(boundedPragmas).acceptedPragmaRisks(true);
        }
        try (var response = run(request, LONG_TIMEOUT)) {
            List<List<Object>> rows = getValuesList(response);
            assertEquals(10, rows.size());
            for (int i = 0; i < 10; i++) {
                long expectedId = maxId - i;
                assertEquals(10L, ((Number) rows.get(i).get(0)).longValue());
                assertEquals(expectedId, ((Number) rows.get(i).get(1)).longValue());
                String expectedGrp = expectedId % 4 == 0 ? null : "g_" + expectedId + grpSuffix;
                assertEquals(expectedGrp, rows.get(i).get(2) == null ? null : bytesRefToString(rows.get(i).get(2)));
            }
            assertNotNull("profile must be present", response.profile());
            ProfileStats stats = extractProfileStats(response.profile().drivers());
            assertThat("expected positive splitsProcessed", stats.splitsProcessed(), greaterThan(0));
            assertThat("expected multi-row-group splits across files", stats.splitsTotal(), greaterThan(fileCount));
            assertThat("expected uncoalesced leaf splits (< 32)", stats.splitsTotal(), lessThan(32));
            assertThat("expected multiple row groups across opened files", stats.rowGroupsInFile(), greaterThan(1L));
            assertThat("expected positive Parquet reader rows emitted", stats.readerRowsEmitted(), greaterThan(0L));
            assertThat("expected positive source rows emitted", stats.sourceRowsEmitted(), greaterThan(0L));
            assertThat("expected positive documentsFound", response.documentsFound(), greaterThan(0L));
            if (boundedPragmas != null) {
                assertThat(
                    "expected split-queue threshold pruning (splitsProcessed < splitsTotal)",
                    stats.splitsProcessed(),
                    lessThan(stats.splitsTotal())
                );
                assertThat("expected Parquet reader rows emitted < total rows", stats.readerRowsEmitted(), lessThan((long) totalRows));
                assertThat("expected source rows emitted < total rows", stats.sourceRowsEmitted(), lessThan((long) totalRows));
                assertThat("expected documentsFound < total rows", response.documentsFound(), lessThan((long) totalRows));
            }
        }
    }

    /**
     * Regression test for release-mode multi-driver profiles: on the slice-queue path every parallel
     * {@link AsyncExternalSourceOperator} on a node reports the shared {@code sliceQueue.totalSlices()}
     * in {@code splitsTotal()}. Summing across drivers on the same node inflates {@code splitsTotal}
     * by driver count when {@code task_concurrency > 1} (e.g. when query pragmas are disabled).
     */
    public void testMultiDriverParallelProfileReportsSplitsTotalOnce() throws Exception {
        Path dir = createTempDir();
        int fileCount = 10;
        int rowsPerFile = 300;
        String grpSuffix = "_" + "x".repeat(8_000);
        writeShuffledMultiFileStatsDataset(dir, fileCount, rowsPerFile, grpSuffix, false);

        String dataset = registerDataset("multi_stats_parallel_sc", StoragePath.fileUri(dir) + "/*.parquet", Map.of());
        String query = "FROM " + dataset + " | STATS c = COUNT(*) BY id, grp | LIMIT 10";
        var request = syncEsqlQueryRequest(query).profile(true);
        if (canUseQueryPragmas()) {
            request.pragmas(new QueryPragmas(Settings.builder().put(QueryPragmas.TASK_CONCURRENCY.getKey(), 4).build()))
                .acceptedPragmaRisks(true);
        }
        try (var response = run(request, LONG_TIMEOUT)) {
            assertAscStatsTop10(getValuesList(response), grpSuffix);
            assertNotNull("profile must be present", response.profile());
            ProfileStats stats = extractProfileStats(response.profile().drivers());
            assertThat("expected multiple external-source drivers on the same node", stats.maxExternalDriversPerNode(), greaterThan(1));
            assertThat("expected multi-row-group splits across files", stats.splitsTotal(), greaterThan(fileCount));
            assertThat("expected uncoalesced leaf splits (< 32)", stats.splitsTotal(), lessThan(32));
        }
    }

    private void writeSingleStatsParquetFile(Path file, long rowGroupSize, int totalRows, String grpSuffix, boolean dictionaryEncoding)
        throws IOException {
        writeStatsParquetFile(file, rowGroupSize, 0, totalRows, dictionaryEncoding, i -> {
            if (i < 20) {
                return null;
            }
            if (i < 83) {
                return (long) ((i - 20) / 7);
            }
            if (i < 153) {
                return 9L;
            }
            return 10L + (i - 153) / 10;
        }, i -> {
            if (i < 20) {
                return i % 2 == 0 ? null : "g_null" + grpSuffix;
            }
            if (i < 83) {
                long id = (i - 20) / 7;
                return id == 2 ? null : "g_" + id + grpSuffix;
            }
            if (i < 153) {
                return "g_9" + grpSuffix;
            }
            long id = 10L + (i - 153) / 10;
            return id % 3 == 0 ? null : "g_" + id + grpSuffix;
        });
    }

    private static void assertSingleFileStatsTop10(List<List<Object>> rows, String grpSuffix) {
        assertEquals(10, rows.size());
        for (int i = 0; i < 9; i++) {
            assertEquals(7L, ((Number) rows.get(i).get(0)).longValue());
            assertEquals((long) i, ((Number) rows.get(i).get(1)).longValue());
            String expectedGrp = i == 2 ? null : "g_" + i + grpSuffix;
            assertEquals(expectedGrp, rows.get(i).get(2) == null ? null : bytesRefToString(rows.get(i).get(2)));
        }
        assertEquals(70L, ((Number) rows.get(9).get(0)).longValue());
        assertEquals(9L, ((Number) rows.get(9).get(1)).longValue());
        assertEquals("g_9" + grpSuffix, bytesRefToString(rows.get(9).get(2)));
    }

    private static List<List<Object>> extractRows(List<Page> pages) {
        List<List<Object>> rows = new ArrayList<>();
        for (Page page : pages) {
            LongBlock countBlock = (LongBlock) page.getBlock(0);
            LongBlock idBlock = (LongBlock) page.getBlock(1);
            BytesRefBlock grpBlock = (BytesRefBlock) page.getBlock(2);
            for (int r = 0; r < page.getPositionCount(); r++) {
                List<Object> row = new ArrayList<>(3);
                row.add(countBlock.isNull(r) ? null : countBlock.getLong(countBlock.getFirstValueIndex(r)));
                row.add(idBlock.isNull(r) ? null : idBlock.getLong(idBlock.getFirstValueIndex(r)));
                row.add(grpBlock.isNull(r) ? null : grpBlock.getBytesRef(grpBlock.getFirstValueIndex(r), new BytesRef()));
                rows.add(row);
            }
        }
        return rows;
    }

    private static void assertAscStatsTop10(List<List<Object>> rows, String grpSuffix) {
        assertEquals(10, rows.size());
        for (int i = 0; i < 9; i++) {
            assertEquals(20L, ((Number) rows.get(i).get(0)).longValue());
            assertEquals((long) i, ((Number) rows.get(i).get(1)).longValue());
            String expectedGrp = i == 3 ? null : "g_" + i + grpSuffix;
            assertEquals(expectedGrp, rows.get(i).get(2) == null ? null : bytesRefToString(rows.get(i).get(2)));
        }
        assertEquals(150L, ((Number) rows.get(9).get(0)).longValue());
        assertEquals(9L, ((Number) rows.get(9).get(1)).longValue());
        assertEquals("g_9" + grpSuffix, bytesRefToString(rows.get(9).get(2)));
    }

    private void writeShuffledMultiFileStatsDataset(Path dir, int fileCount, int rowsPerFile, String grpSuffix, boolean dictionaryEncoding)
        throws IOException {
        int[] order = new int[fileCount];
        for (int i = 0; i < fileCount; i++) {
            order[i] = i;
        }
        for (int i = 0; i < fileCount; i++) {
            int swap = (i * 11 + 5) % fileCount;
            int tmp = order[i];
            order[i] = order[swap];
            order[swap] = tmp;
        }
        for (int i = 0; i < fileCount; i++) {
            int start = order[i] * rowsPerFile;
            writeStatsParquetFile(
                dir.resolve(String.format(Locale.ROOT, "part_%02d.parquet", i)),
                512L,
                start,
                start + rowsPerFile,
                dictionaryEncoding,
                row -> {
                    if (row < 20) {
                        return null;
                    }
                    if (row < 200) {
                        return (long) ((row - 20) / 20);
                    }
                    if (row < 350) {
                        return 9L;
                    }
                    return 10L + (row - 350) / 10;
                },
                row -> {
                    if (row < 20) {
                        return row % 2 == 0 ? null : "g_null" + grpSuffix;
                    }
                    if (row < 200) {
                        long id = (row - 20) / 20;
                        return id == 3 ? null : "g_" + id + grpSuffix;
                    }
                    if (row < 350) {
                        return "g_9" + grpSuffix;
                    }
                    long id = 10L + (row - 350) / 10;
                    return id % 4 == 0 ? null : "g_" + id + grpSuffix;
                }
            );
        }
    }

    private void writeStatsParquetFile(
        Path target,
        long rowGroupSize,
        int startInclusive,
        int endExclusive,
        boolean dictionaryEncoding,
        IntFunction<Long> idForRow,
        IntFunction<String> grpForRow
    ) throws IOException {
        MessageType schema = MessageTypeParser.parseMessageType("message test { optional int64 id; optional binary grp (UTF8); }");
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(createOutputFile(baos))
                .withConf(new PlainParquetConfiguration())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .withDictionaryEncoding(dictionaryEncoding)
                .withRowGroupSize(rowGroupSize)
                .withPageSize(2 * 1024 * 1024)
                .build()
        ) {
            for (int i = startInclusive; i < endExclusive; i++) {
                Group group = factory.newGroup();
                Long id = idForRow.apply(i);
                if (id != null) {
                    group.add("id", id);
                }
                String grp = grpForRow.apply(i);
                if (grp != null) {
                    group.add("grp", grp);
                }
                writer.write(group);
            }
        }
        Files.write(target, baos.toByteArray());
    }

    private static void assertCollapsedSingleSplitPlan(List<PlanProfile> plans, List<DriverProfile> drivers) {
        assertThat("collapsed single-split query must have a single plan profile, got " + plans, plans.size(), equalTo(1));
        String planTree = plans.getFirst().planTree();
        assertThat(planTree, containsString("TopNExec"));
        assertThat(planTree, containsString("AggregateExec"));
        assertThat(planTree, containsString("TopNPreFilterExec"));
        assertThat(planTree, containsString("ExternalSourceExec"));
        assertThat("collapsed plan must not contain Exchange", planTree, not(containsString("Exchange")));
        boolean sawPreFilter = false;
        for (var driver : drivers) {
            for (var op : driver.operators()) {
                assertThat("collapsed driver must not contain Exchange operators", op.operator(), not(containsString("Exchange")));
                if (op.operator().startsWith("TopNPreFilterOperator")) {
                    sawPreFilter = true;
                }
            }
        }
        assertTrue("expected TopNPreFilterOperator in collapsed driver profile", sawPreFilter);
    }

    private static ProfileStats extractProfileStats(List<DriverProfile> drivers) {
        int externalStatusCount = 0;
        int parquetStatusCount = 0;
        int splitsProcessed = 0;
        // On the slice-queue path every parallel AsyncExternalSourceOperator on a node shares
        // the same sliceQueue.totalSlices(), so deduplicate splitsTotal per node.
        Map<String, Integer> splitsTotalPerNode = new HashMap<>();
        Map<String, Integer> externalDriversPerNode = new HashMap<>();
        long sourceRowsEmitted = 0L;
        long readerRowsEmitted = 0L;
        long rowGroupsInFile = 0L;
        for (var driver : drivers) {
            boolean hasExternalSource = false;
            for (var op : driver.operators()) {
                if (op.status() instanceof AsyncExternalSourceOperator.Status extStatus) {
                    hasExternalSource = true;
                    externalStatusCount++;
                    splitsProcessed += extStatus.splitsProcessed();
                    splitsTotalPerNode.merge(driver.nodeName(), extStatus.splitsTotal(), Math::max);
                    sourceRowsEmitted += extStatus.rowsEmitted();
                    if (extStatus.formatReader() instanceof ParquetReaderStatus parquetStatus) {
                        parquetStatusCount++;
                        readerRowsEmitted += parquetStatus.rowsEmitted();
                        rowGroupsInFile += parquetStatus.rowGroupsInFile();
                    }
                }
            }
            if (hasExternalSource) {
                externalDriversPerNode.merge(driver.nodeName(), 1, Integer::sum);
            }
        }
        int splitsTotal = splitsTotalPerNode.values().stream().mapToInt(Integer::intValue).sum();
        int maxExternalDriversPerNode = externalDriversPerNode.values().stream().mapToInt(Integer::intValue).max().orElse(0);
        assertThat("expected AsyncExternalSourceOperator.Status in driver profiles", externalStatusCount, greaterThan(0));
        assertThat("expected ParquetReaderStatus in driver profiles", parquetStatusCount, greaterThan(0));
        return new ProfileStats(
            splitsProcessed,
            splitsTotal,
            maxExternalDriversPerNode,
            sourceRowsEmitted,
            readerRowsEmitted,
            rowGroupsInFile
        );
    }

    private record ProfileStats(
        int splitsProcessed,
        int splitsTotal,
        int maxExternalDriversPerNode,
        long sourceRowsEmitted,
        long readerRowsEmitted,
        long rowGroupsInFile
    ) {}

    private QueryResult runTopN(Path file, String order, int limit) throws IOException {
        String dataset = registerDataset("numeric_topn_sc", StoragePath.fileUri(file), Map.of());
        String query = "FROM " + dataset + " | SORT " + order + " | LIMIT " + limit + " | KEEP id, payload";
        var request = syncEsqlQueryRequest(query);
        request.profile(true);
        try (var response = run(request, LONG_TIMEOUT)) {
            List<List<Object>> rows = getValuesList(response);
            List<Long> ids = new ArrayList<>(rows.size());
            for (List<Object> row : rows) {
                ids.add(row.get(0) == null ? null : ((Number) row.get(0)).longValue());
                Long id = ids.get(ids.size() - 1);
                if (id != null) {
                    assertEquals(payload(id), bytesRefToString(row.get(1)));
                }
            }
            return new QueryResult(ids, response.documentsFound());
        }
    }

    private static void assertIds(QueryResult result, long startInclusive, int count) {
        assertEquals(count, result.ids().size());
        for (int i = 0; i < count; i++) {
            assertEquals(startInclusive + i, result.ids().get(i).longValue());
        }
    }

    private static void assertDescendingIds(QueryResult result, long startInclusive, int count) {
        assertEquals(count, result.ids().size());
        for (int i = 0; i < count; i++) {
            assertEquals(startInclusive - i, result.ids().get(i).longValue());
        }
    }

    private Path writeParquetFile(int rowCount, long rowGroupSize, int pageSize, IntFunction<Long> valueForPosition) throws IOException {
        Path tempFile = createTempDir().resolve("numeric_topn_side_channel.parquet");
        MessageType schema = MessageTypeParser.parseMessageType("message test { optional int64 id; required binary payload (UTF8); }");
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(createOutputFile(baos))
                .withConf(new PlainParquetConfiguration())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .withRowGroupSize(rowGroupSize)
                .withPageSize(pageSize)
                .build()
        ) {
            for (int i = 0; i < rowCount; i++) {
                Long id = valueForPosition.apply(i);
                Group group = factory.newGroup();
                if (id != null) {
                    group.add("id", id);
                    group.add("payload", payload(id));
                } else {
                    group.add("payload", "payload_null_" + i);
                }
                writer.write(group);
            }
        }
        Files.write(tempFile, baos.toByteArray());
        return tempFile;
    }

    private static String bytesRefToString(Object cell) {
        if (cell instanceof BytesRef br) {
            return br.utf8ToString();
        }
        return String.valueOf(cell);
    }

    private static String payload(long id) {
        return "payload_" + id;
    }

    private record QueryResult(List<Long> ids, long documentsFound) {}
}
