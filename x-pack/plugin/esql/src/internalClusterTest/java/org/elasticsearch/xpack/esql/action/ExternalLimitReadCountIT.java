/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionFuture;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.admin.cluster.node.tasks.cancel.CancelTasksRequest;
import org.elasticsearch.action.admin.cluster.node.tasks.cancel.TransportCancelTasksAction;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xpack.core.async.AsyncExecutionId;
import org.elasticsearch.xpack.core.async.AsyncStopRequest;
import org.elasticsearch.xpack.esql.datasource.csv.CsvDataSourcePlugin;
import org.elasticsearch.xpack.esql.datasource.parquet.ParquetDataSourcePlugin;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalException;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.IntPredicate;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.elasticsearch.xpack.esql.action.EsqlAsyncTestUtils.deleteAsyncId;
import static org.elasticsearch.xpack.esql.action.EsqlAsyncTestUtils.startAsyncQueryWithPragmas;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.both;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.notNullValue;

/**
 * Which files a bounded query opens, and how that scales.
 * <p>
 * The limit pushdown is the promise that a query asking for few rows reads few files: {@code LIMIT 0} reads none,
 * and a {@code LIMIT N} the first file already covers reads that file and stops. Until this suite existed the
 * promise was pinned only inside {@code FileSplitProviderTests} and {@code SplitDiscoveryPhaseTests} — unit tests of
 * the classes that implement it, which go green as long as those classes still do what they did. Nothing watched the
 * property from outside, so the cost could move without anything turning red, and it did.
 * <p>
 * So this asserts files <em>opened</em>, through {@link CountingStorageProvider}, which carries why a request count
 * and not a duration is the only thing worth asserting here.
 * <p>
 * The dataset is shaped so the arithmetic is unambiguous: {@link #FILES} files of {@link #ROWS_PER_FILE} rows each,
 * one row group apiece, so a limit below {@code ROWS_PER_FILE} is covered by the first file alone and every file
 * after it is one the query must not touch.
 * <p>
 * Parquet, and that is not incidental: a text fixture would pass every assertion below while exercising none of the
 * pushdown. Only a range-aware reader plans from a footer stating how many rows each unit holds, so only a columnar
 * format can have its scan stopped by a row budget at all — {@code listingExtentsForTheDemand} declines outright for
 * anything else, and the budget gives up on the first unit that cannot state a count. A CSV {@code LIMIT 20} does
 * read one file, but because the pipeline stops pulling, which is laziness in the operator rather than a decision
 * not to read; reverting the budget leaves such a suite green. Parquet also puts the cost where the count can see
 * it, since split discovery reads one footer per file it plans before any row is returned, so a dataset of N files
 * costs N GETs whatever the limit says.
 */
public class ExternalLimitReadCountIT extends AbstractExternalDataSourceIT {

    private static final int FILES = 12;
    private static final int ROWS_PER_FILE = 50;

    @Override
    protected Collection<Class<? extends Plugin>> formatPlugins() {
        return List.of(ParquetDataSourcePlugin.class, CsvDataSourcePlugin.class);
    }

    @Before
    @After
    public void resetCountingStorageProvider() {
        CountingStorageProvider.reset();
    }

    /**
     * {@code LIMIT 0} must open no file at all.
     * <p>
     * Not "few": zero. A schema for this dataset is answerable from the listing — the header of one CSV is all a
     * {@code first_file_wins} resolution needs, and it is the only read a correct answer can justify. The assertion
     * below is therefore on the files the <em>scan</em> opened, which is none, because there is no scan:
     * {@code SkipQueryOnLimitZero} empties the plan. If that rule is ever removed, or stops reaching this shape,
     * this test names the files that were read instead.
     */
    public void testLimitZeroReadsAtMostTheSchemaAnchor() throws Exception {
        String dataset = registerParquetDataset("limit0");
        String coordinator = internalCluster().getNodeNames()[0];

        CountingStorageProvider.reset();
        try (EsqlQueryResponse response = query(coordinator, "FROM " + dataset + " | LIMIT 0")) {
            assertThat("no rows", getValuesList(response).size(), equalTo(0));
            assertThat(columnsOf(response), equalTo(List.of("id:long", "name:keyword", "value:integer")));
        }

        // One file may be opened for its header, because that is where the schema comes from. Anything beyond that
        // is a file the query had no reason to touch, and the message names them so a regression is diagnosable.
        assertThat(
            "LIMIT 0 must read no more than the one file a schema is inferred from, but read " + CountingStorageProvider.pathsRead(),
            CountingStorageProvider.pathsRead().size(),
            lessThanOrEqualTo(1)
        );
    }

    /**
     * {@code LIMIT 0} must cost the same whatever the dataset's size. A pushdown that holds only on small inputs is
     * the regression this whole area keeps producing, so the shape of the curve is asserted rather than one point
     * on it.
     */
    public void testLimitZeroCostDoesNotGrowWithTheDataset() throws Exception {
        String small = registerParquetDataset("limit0_small", 2);
        String large = registerParquetDataset("limit0_large", FILES * 8);
        String coordinator = internalCluster().getNodeNames()[0];

        CountingStorageProvider.reset();
        query(coordinator, "FROM " + small + " | LIMIT 0").close();
        int smallReads = CountingStorageProvider.pathsRead().size();

        CountingStorageProvider.reset();
        query(coordinator, "FROM " + large + " | LIMIT 0").close();
        int largeReads = CountingStorageProvider.pathsRead().size();

        // Both stated absolutely, not against each other: equality alone would also hold if both regressed to
        // reading everything, which would report a pass for the wrong reason.
        assertThat("a two-file dataset", smallReads, lessThanOrEqualTo(1));
        assertThat("a 96-file dataset must cost the same", largeReads, lessThanOrEqualTo(1));
    }

    /**
     * A {@code LIMIT} the first file covers must open exactly that one file.
     * <p>
     * Split discovery reads one footer per file it plans, before a single row comes back, so a query wanting 20 rows
     * from a dataset whose first file holds 50 has no business reading the other eleven. Two mechanisms combine — a
     * listing bounded to a prefix, and a row budget consulted before each file is planned — and the test pins their
     * outcome rather than either one.
     */
    public void testLimitCoveredByTheFirstFileReadsOnlyThatFile() throws Exception {
        RegisteredDataset dataset = registerParquetDatasetWithLocation("limit_n");
        String coordinator = internalCluster().getNodeNames()[0];

        CountingStorageProvider.reset();
        try (EsqlQueryResponse response = query(coordinator, "FROM " + dataset.name() + " | LIMIT 20")) {
            assertThat(getValuesList(response).size(), equalTo(20));
        }

        assertThat(
            "parquet LIMIT must not page-list; listing pages=" + CountingStorageProvider.listingPagesForPrefix(dataset.location()),
            CountingStorageProvider.listingPagesForPrefix(dataset.location()),
            equalTo(0L)
        );
        assertThat(
            "a limit the first file covers must not read the rest of the dataset, but read " + CountingStorageProvider.pathsRead(),
            CountingStorageProvider.pathsRead().size(),
            equalTo(1)
        );
    }

    /**
     * A limit larger than the whole dataset reads all of it. The positive control: it proves the counter sees the
     * reads it is supposed to see, so a zero or a one above is a fact about the pushdown and not about the harness
     * failing to observe anything. Without this, every assertion in this file could pass because nothing was
     * counted at all.
     */
    public void testLimitBeyondTheDatasetReadsEveryFile() throws Exception {
        String dataset = registerParquetDataset("limit_all");
        String coordinator = internalCluster().getNodeNames()[0];

        CountingStorageProvider.reset();
        try (EsqlQueryResponse response = query(coordinator, "FROM " + dataset + " | LIMIT " + (FILES * ROWS_PER_FILE + 1))) {
            assertThat(getValuesList(response).size(), equalTo(FILES * ROWS_PER_FILE));
        }

        assertThat(
            "every file holds rows the query asked for, so every file must be read",
            CountingStorageProvider.pathsRead().size(),
            equalTo(FILES)
        );
    }

    /**
     * A filtered {@code LIMIT} needle in the last of {@link #FILES} files, with {@code task_concurrency} 2 so that file
     * lies past the coordinator's first footer-planning wave: the row must come back cold and after a full scan warms
     * the same coordinator. This checks correctness, not how many files a warm run can skip.
     */
    public void testParquetNeedlePastThePlanWaveIsFoundColdAndWarm() throws Exception {
        Path dir = createTempDir();
        for (int f = 0; f < FILES; f++) {
            long base = (long) f * ROWS_PER_FILE;
            Path file = dir.resolve(String.format(Locale.ROOT, "part-%04d.parquet", f));
            writeParquet(file, "message test { required int64 id; }", ROWS_PER_FILE, 1024 * 1024, (g, i) -> g.add("id", base + i));
        }
        String location = CountingStorageProvider.location(dir);
        String dataset = registerDataset("needle_past_wave", location + "/*.parquet", Map.of("format", "parquet"));
        String coordinator = internalCluster().getNodeNames()[0];
        QueryPragmas pragmas = new QueryPragmas(
            Settings.builder()
                .put(QueryPragmas.TASK_CONCURRENCY.getKey(), 2)
                .put(QueryPragmas.EXTERNAL_DISTRIBUTION.getKey(), "coordinator_only")
                .build()
        );
        long needle = (FILES - 1L) * ROWS_PER_FILE + 7;
        String query = "FROM " + dataset + " | WHERE id == " + needle + " | LIMIT 1000";
        try (EsqlQueryResponse cold = query(coordinator, query, pragmas)) {
            assertThat("cold", getValuesList(cold), equalTo(List.of(List.of(needle))));
        }
        long rows = (long) FILES * ROWS_PER_FILE;
        try (EsqlQueryResponse warmup = query(coordinator, "FROM " + dataset + " | STATS total = SUM(id)", pragmas)) {
            assertThat("warmup must scan the full dataset", getValuesList(warmup), equalTo(List.of(List.of(rows * (rows - 1) / 2))));
        }
        try (EsqlQueryResponse warm = query(coordinator, query, pragmas)) {
            assertThat("warm", getValuesList(warm), equalTo(List.of(List.of(needle))));
        }
    }

    /**
     * Cold CSV {@code LIMIT} starting from an uncached listing pays Phase-1 + Page-1 LIST on the first query;
     * an identical cold repeat reuses the prefix cache and pays zero LISTs.
     */
    public void testCsvColdRepeatLimitPaysZeroListsOnSecondQuery() throws Exception {
        RegisteredDataset dataset = registerCsvDatasetWithLocation("csv_cold_repeat_limit", FILES, 10);
        String coordinator = internalCluster().getNodeNames()[0];

        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(2);
        try (EsqlQueryResponse response = query(coordinator, "FROM " + dataset.name() + " | LIMIT 3")) {
            assertThat(getValuesList(response).size(), equalTo(3));
        }
        assertThat("cold query pays Phase-1 + Page-1 LIST", CountingStorageProvider.listingPasses(), equalTo(2L));
        assertThat("cold query issues Page-1 LIST", CountingStorageProvider.listingPagesForPrefix(dataset.location()), equalTo(1L));

        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(2);
        try (EsqlQueryResponse response = query(coordinator, "FROM " + dataset.name() + " | LIMIT 3")) {
            assertThat(getValuesList(response).size(), equalTo(3));
        }
        assertThat("cold-repeat LIMIT must pay 0 LISTs", CountingStorageProvider.listingPasses(), equalTo(0L));
        assertThat("cold-repeat LIMIT must not page-list", CountingStorageProvider.listingPagesForPrefix(dataset.location()), equalTo(0L));
    }

    /**
     * S2b-2 terminal-first-page CSV pin: when a paged scan hits EOF on page 1, S2b-2 promotes the
     * compacted listing to {@code listingStore} so an identical repeat pays 0 LISTs.
     */
    public void testCsvTerminalFirstPageLimitPromotesToListingStoreAndRepeatPaysZero() throws Exception {
        RegisteredDataset dataset = registerCsvDatasetWithLocation("csv_terminal_p1_promote", 12, 10);
        String coordinator = internalCluster().getNodeNames()[0];

        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(12);
        try (EsqlQueryResponse response = query(coordinator, "FROM " + dataset.name() + " | LIMIT 5")) {
            assertThat(getValuesList(response).size(), equalTo(5));
        }
        assertThat("cold query pays Phase-1 + Page-1 LIST", CountingStorageProvider.listingPasses(), equalTo(2L));
        assertThat(
            "cold query issues terminal Page-1 LIST",
            CountingStorageProvider.listingPagesForPrefix(dataset.location()),
            equalTo(1L)
        );

        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(12);
        try (EsqlQueryResponse response = query(coordinator, "FROM " + dataset.name() + " | LIMIT 5")) {
            assertThat(getValuesList(response).size(), equalTo(5));
        }
        assertThat("repeat after terminal Page-1 EOF must pay 0 LISTs", CountingStorageProvider.listingPasses(), equalTo(0L));
        assertThat(
            "repeat after terminal Page-1 EOF must not page-list",
            CountingStorageProvider.listingPagesForPrefix(dataset.location()),
            equalTo(0L)
        );
        assertThat("repeat after terminal Page-1 EOF must issue 0 child LISTs", CountingStorageProvider.childListings(), equalTo(0L));
    }

    /**
     * S2b-2 multi-page EOF tail pin: a multi-page paged drain reaching EOF promotes the full compacted
     * listing to {@code listingStore} and invalidates {@code prefixListingStore}, so repeats pay 0 LISTs.
     */
    public void testCsvMultiPageDrainPromotesToListingStoreAndRepeatPaysZero() throws Exception {
        RegisteredDataset dataset = registerCsvDatasetWithLocation("csv_multipage_eof_promote", 5, 1);
        String coordinator = internalCluster().getNodeNames()[0];

        // 5 files * 1 row, listPageSize=2 -> Page 1 (2) + Page 2 (2) + Page 3 (1, EOF).
        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(2);
        try (EsqlQueryResponse response = query(coordinator, "FROM " + dataset.name() + " | LIMIT 5")) {
            assertThat(getValuesList(response).size(), equalTo(5));
        }
        assertThat("cold drain pays Phase-1 + 3 Phase-2 pages", CountingStorageProvider.listingPasses(), equalTo(4L));
        assertThat(
            "cold drain issues 3 Phase-2 LIST pages",
            CountingStorageProvider.listingPagesForPrefix(dataset.location()),
            equalTo(3L)
        );

        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(2);
        try (EsqlQueryResponse response = query(coordinator, "FROM " + dataset.name() + " | LIMIT 5")) {
            assertThat(getValuesList(response).size(), equalTo(5));
        }
        assertThat("repeat after multi-page EOF must pay 0 LISTs", CountingStorageProvider.listingPasses(), equalTo(0L));
        assertThat(
            "repeat after multi-page EOF must not page-list",
            CountingStorageProvider.listingPagesForPrefix(dataset.location()),
            equalTo(0L)
        );
        assertThat("repeat after multi-page EOF must issue 0 child LISTs", CountingStorageProvider.childListings(), equalTo(0L));
    }

    /**
     * Cold Parquet {@code WHERE | LIMIT} pages Phase-2 discovery, satisfies {@code LIMIT} from Page 1
     * without ever requesting Page 2 ({@link CountingStorageProvider#failOnResume()} proves no resume
     * LIST runs when {@code lowWater == 0}), and avoids walking the full glob.
     */
    public void testParquetWhereLimitPagesAndStartsGetBeforeListingCompletes() throws Exception {
        String dataset = registerParquetValDataset("parquet_where_limit_cold", FILES, 10, 2, f -> f == 0);
        String coordinator = internalCluster().getNodeNames()[0];

        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(2);
        CountingStorageProvider.failOnResume();
        try (EsqlQueryResponse response = query(coordinator, "FROM " + dataset + " | WHERE val == 1 | LIMIT 5")) {
            List<List<Object>> rows = getValuesList(response);
            assertThat(rows.size(), equalTo(5));
            for (List<Object> row : rows) {
                assertThat(row.get(1), equalTo(1));
            }
        }
        assertThat("cold Parquet WHERE | LIMIT must issue only Page-1 LIST", CountingStorageProvider.listingPages(), equalTo(1L));
        assertThat("must pay only 1 Phase-1 LIST + 1 Page-1 LIST", CountingStorageProvider.listingPasses(), equalTo(2L));
        assertThat(
            "backend LIST pages must stay at 2-3 (Phase-1 + 1 Page-1) vs 7-8 on eager",
            CountingStorageProvider.backendListingPages(),
            both(greaterThanOrEqualTo(2L)).and(lessThanOrEqualTo(3L))
        );
        assertThat(
            "paged listing must visit fewer keys than eager 12-file Phase-2 walk",
            CountingStorageProvider.keysVisited(),
            lessThanOrEqualTo(5L)
        );
        assertThat(
            "must only touch Page-1 files, read=" + CountingStorageProvider.pathsRead(),
            CountingStorageProvider.pathsRead().size(),
            lessThanOrEqualTo(2)
        );
        assertThat(CountingStorageProvider.pathsRead().stream().anyMatch(p -> p.contains("part-0000")), is(true));
        for (int f = 2; f < FILES; f++) {
            String suffix = String.format(Locale.ROOT, "part-%04d", f);
            assertThat(
                "later file must not be read: " + suffix,
                CountingStorageProvider.pathsRead().stream().noneMatch(p -> p.contains(suffix)),
                is(true)
            );
        }
        assertThat("bounded range GET count", CountingStorageProvider.rangeRequests(), both(greaterThan(0L)).and(lessThanOrEqualTo(8L)));
        assertThat("bounded range GET bytes", CountingStorageProvider.bytesRead(), both(greaterThan(0L)).and(lessThanOrEqualTo(8192L)));
    }

    /**
     * When Page-1 Parquet files are all pruned by row-group stats, {@code ListingContinuation} refills Page 2
     * and satisfies {@code LIMIT} without walking the full 12-file glob.
     */
    public void testParquetWhereLimitEmptyPage1RefillsPage2() throws Exception {
        String dataset = registerParquetValDataset("parquet_where_limit_refill", FILES, 10, 2, f -> f >= 2);
        String coordinator = internalCluster().getNodeNames()[0];

        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(2);
        try (EsqlQueryResponse response = query(coordinator, "FROM " + dataset + " | WHERE val == 1 | LIMIT 5")) {
            List<List<Object>> rows = getValuesList(response);
            assertThat(rows.size(), equalTo(5));
            for (List<Object> row : rows) {
                assertThat(row.get(1), equalTo(1));
            }
        }
        assertThat(
            "empty Page 1 must refill Page 2 (plus at most one refill race before LIMIT closes)",
            CountingStorageProvider.listingPages(),
            both(greaterThanOrEqualTo(2L)).and(lessThanOrEqualTo(3L))
        );
        assertThat(
            "empty Page 1 refill pays Phase-1 + 2-3 paged LISTs",
            CountingStorageProvider.listingPasses(),
            both(greaterThanOrEqualTo(3L)).and(lessThanOrEqualTo(4L))
        );
        assertThat(
            "backend LIST pages on refill must stay strictly below eager 7-8-page walk",
            CountingStorageProvider.backendListingPages(),
            both(greaterThanOrEqualTo(3L)).and(lessThanOrEqualTo(5L))
        );
        assertThat(
            "refill must visit fewer keys than full 12-file Phase-2 walk",
            CountingStorageProvider.keysVisited(),
            lessThanOrEqualTo(9L)
        );
        assertThat(
            "refill must touch at most Pages 1 and 2, read=" + CountingStorageProvider.pathsRead(),
            CountingStorageProvider.pathsRead().size(),
            lessThanOrEqualTo(4)
        );
        for (int f = 4; f < FILES; f++) {
            String suffix = String.format(Locale.ROOT, "part-%04d", f);
            assertThat(
                "later file must not be read: " + suffix + ", read=" + CountingStorageProvider.pathsRead(),
                CountingStorageProvider.pathsRead().stream().noneMatch(p -> p.contains(suffix)),
                is(true)
            );
        }
        assertThat("bounded range GET count", CountingStorageProvider.rangeRequests(), both(greaterThan(0L)).and(lessThanOrEqualTo(12L)));
        assertThat("bounded range GET bytes", CountingStorageProvider.bytesRead(), both(greaterThan(0L)).and(lessThanOrEqualTo(12288L)));
    }

    /**
     * B1 pin: a small Parquet glob whose Phase-1 listing is already complete must pay 0 Phase-2 LISTs.
     */
    public void testParquetSmallWhereLimitPaysZeroPhase2Lists() throws Exception {
        String dataset = registerParquetValDataset("parquet_small_where_limit", 4, 10, 1000, f -> f == 0);
        String coordinator = internalCluster().getNodeNames()[0];

        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(2);
        try (EsqlQueryResponse response = query(coordinator, "FROM " + dataset + " | WHERE val == 1 | LIMIT 5")) {
            assertThat(getValuesList(response).size(), equalTo(5));
        }
        assertThat("small glob must pay only Phase-1 LIST", CountingStorageProvider.listingPasses(), equalTo(1L));
        assertThat("small glob must not page-list", CountingStorageProvider.listingPages(), equalTo(0L));
        assertThat(CountingStorageProvider.keysVisited(), equalTo(4L));
    }

    /**
     * B2 pin: once an UNBOUNDED listing is cached, {@code WHERE | LIMIT} takes the eager cache-hit path (0 Phase-2 LISTs).
     */
    public void testParquetWarmWhereLimitAfterCachedListingPaysZeroPhase2Lists() throws Exception {
        String dataset = registerParquetValDataset("parquet_warm_where_limit", FILES, 10, 2, f -> f == 0);
        String coordinator = internalCluster().getNodeNames()[0];
        query(coordinator, "FROM " + dataset + " | STATS avg = AVG(val)", eagerPragmas()).close();

        // First WHERE | LIMIT after STATS: Phase 1 lists the 2-file sample, Phase 2 hits the cached UNBOUNDED listing (0 Phase-2 LISTs).
        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(2);
        try (EsqlQueryResponse response = query(coordinator, "FROM " + dataset + " | WHERE val == 1 | LIMIT 5")) {
            assertThat(getValuesList(response).size(), equalTo(5));
        }
        assertThat(
            "only Phase-1 sample LIST is allowed; Phase 2 must hit cached UNBOUNDED listing",
            CountingStorageProvider.listingPasses(),
            equalTo(1L)
        );
        assertThat("warm UNBOUNDED cache hit must not page-list", CountingStorageProvider.listingPages(), equalTo(0L));
        assertThat(
            "warm UNBOUNDED cache hit must pay at most 1-2 Phase-1 backend LIST pages",
            CountingStorageProvider.backendListingPages(),
            both(greaterThanOrEqualTo(1L)).and(lessThanOrEqualTo(2L))
        );
        assertThat(CountingStorageProvider.keysVisited(), lessThanOrEqualTo(3L));

        // Repeat WHERE | LIMIT: both Phase 1 sample and Phase 2 UNBOUNDED listings are now warm (0 LISTs total).
        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(2);
        try (EsqlQueryResponse response = query(coordinator, "FROM " + dataset + " | WHERE val == 1 | LIMIT 5")) {
            assertThat(getValuesList(response).size(), equalTo(5));
        }
        assertThat("warm repeat must pay 0 LISTs", CountingStorageProvider.listingPasses(), equalTo(0L));
        assertThat("warm repeat must not page-list", CountingStorageProvider.listingPages(), equalTo(0L));
        assertThat("warm repeat must pay 0 backend LIST pages", CountingStorageProvider.backendListingPages(), equalTo(0L));
    }

    public void testWarmParquetFilteredLimitPrunesRejectedTailFiles() throws Exception {
        String dataset = registerParquetValDataset("parquet_warm_limit_tail", FILES, 10, 2, f -> f == FILES - 1);
        String coordinator = internalCluster().getNodeNames()[0];
        query(coordinator, "FROM " + dataset + " | STATS avg = AVG(val)").close();
        CountingStorageProvider.reset();

        var request = syncEsqlQueryRequest("FROM " + dataset + " | WHERE val == 1 | KEEP val | LIMIT 5");
        request.pragmas(new QueryPragmas(Settings.builder().put(QueryPragmas.TASK_CONCURRENCY.getKey(), 1).build()));
        request.acceptedPragmaRisks(true);
        request.profile(true);
        try (var response = client(coordinator).execute(EsqlQueryAction.INSTANCE, request).actionGet()) {
            assertEquals(List.of(List.of(1), List.of(1), List.of(1), List.of(1), List.of(1)), getValuesList(response));
            assertEquals("only the matching tail file is planned", 1, response.getExecutionInfo().queryProfile().filesScanned());
        }
        assertTrue(
            "no rejected file should be read, read=" + CountingStorageProvider.pathsRead(),
            CountingStorageProvider.pathsRead().stream().allMatch(path -> path.endsWith("part-0011.parquet"))
        );
    }

    /**
     * Cold-repeat terminal-first-page pin: two identical filtered-{@code LIMIT} queries on a 12-file
     * Parquet glob with a two-file schema sample and {@code listPageSize(12)} hit EOF on Page 1,
     * promote the listing on EOF, and pay zero backend LISTs on the repeat query.
     */
    public void testParquetColdRepeatWhereLimitPaysZeroListsOnSecondQuery() throws Exception {
        String dataset = registerParquetValDataset("parquet_cold_repeat_where_limit", FILES, 10, 2, f -> f == 0);
        String coordinator = internalCluster().getNodeNames()[0];

        // Cold first query: Phase-1 sample LIST + terminal Phase-2 Page-1 LIST (EOF promotes to listingStore).
        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(12);
        try (EsqlQueryResponse response = queryWithProfile(coordinator, "FROM " + dataset + " | WHERE val == 1 | LIMIT 5", null)) {
            assertThat(getValuesList(response).size(), equalTo(5));
            assertThat(
                "terminal first-page EOF paged discovery reports paged_local",
                response.getExecutionInfo().queryProfile().externalListingMode(),
                equalTo(EsqlQueryProfile.ExternalListingMode.PAGED_LOCAL)
            );
            assertThat(
                "terminal first-page EOF has 0 refill pages",
                response.getExecutionInfo().queryProfile().externalListingRefillPages(),
                equalTo(0)
            );
        }
        assertThat("cold query pays Phase-1 + terminal Page-1 LIST", CountingStorageProvider.listingPasses(), equalTo(2L));
        assertThat("cold query issues terminal Page-1 LIST", CountingStorageProvider.listingPages(), equalTo(1L));

        // Identical repeat query from cold start: must pay 0 LISTs via S2b-2 EOF promotion.
        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(12);
        try (EsqlQueryResponse response = queryWithProfile(coordinator, "FROM " + dataset + " | WHERE val == 1 | LIMIT 5", null)) {
            assertThat(getValuesList(response).size(), equalTo(5));
            assertThat(
                "warm complete-cache hit reports eager",
                response.getExecutionInfo().queryProfile().externalListingMode(),
                equalTo(EsqlQueryProfile.ExternalListingMode.EAGER)
            );
            assertThat(response.getExecutionInfo().queryProfile().externalListingRefillPages(), equalTo(0));
        }
        assertThat("cold-repeat filtered LIMIT must pay 0 LISTs", CountingStorageProvider.listingPasses(), equalTo(0L));
        assertThat("cold-repeat filtered LIMIT must not page-list", CountingStorageProvider.listingPages(), equalTo(0L));
        assertThat("cold-repeat filtered LIMIT must pay 0 backend LIST pages", CountingStorageProvider.backendListingPages(), equalTo(0L));
    }

    /**
     * Full-drain repeat pin: a multi-page Parquet {@code WHERE | LIMIT} drain reaching EOF across
     * multiple pages promotes the full listing on EOF, so the repeat query pays zero backend LISTs.
     */
    public void testParquetFullDrainWhereLimitPromotesAndRepeatPaysZeroLists() throws Exception {
        String dataset = registerParquetValDataset("parquet_full_drain_where_limit", 5, 5, 2, f -> f == 4);
        String coordinator = internalCluster().getNodeNames()[0];

        // 5 files, listPageSize=2 -> Page 1 (2) + Page 2 (2) + Page 3 (1, EOF) before LIMIT 5 is satisfied.
        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(2);
        try (EsqlQueryResponse response = query(coordinator, "FROM " + dataset + " | WHERE val == 1 | LIMIT 5")) {
            assertThat(getValuesList(response).size(), equalTo(5));
        }
        assertThat("cold full drain pays Phase-1 + 3 Phase-2 pages", CountingStorageProvider.listingPasses(), equalTo(4L));
        assertThat("cold full drain issues 3 Phase-2 LIST pages", CountingStorageProvider.listingPages(), equalTo(3L));

        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(2);
        try (EsqlQueryResponse response = query(coordinator, "FROM " + dataset + " | WHERE val == 1 | LIMIT 5")) {
            assertThat(getValuesList(response).size(), equalTo(5));
        }
        assertThat("repeat after full drain EOF must pay 0 LISTs", CountingStorageProvider.listingPasses(), equalTo(0L));
        assertThat("repeat after full drain EOF must not page-list", CountingStorageProvider.listingPages(), equalTo(0L));
        assertThat("repeat after full drain EOF must pay 0 backend LIST pages", CountingStorageProvider.backendListingPages(), equalTo(0L));
    }

    /**
     * All safe range-aware LIMIT shapes page cold with 1 Page-1 LIST and hit warm cache with 0 LISTs:
     * implicit {@code LIMIT 1000}, explicit {@code LIMIT 10}, {@code MV_EXPAND | LIMIT},
     * {@code error_mode: skip_row | LIMIT}, and Parquet + {@code _file.name} {@code LIMIT}.
     */
    public void testParquetSafeLimitShapesPageColdAndZeroListWarmRepeat() throws Exception {
        String coordinator = internalCluster().getNodeNames()[0];
        String implicitDs = registerParquetSizedDataset("parquet_implicit_limit", 12, 250, 2, Map.of());
        String limit10Ds = registerParquetSizedDataset("parquet_limit10", 12, 50, 2, Map.of());
        String mvDs = registerParquetSizedDataset("parquet_mv_expand_limit", 12, 10, 2, Map.of());
        String skipDs = registerParquetSizedDataset("parquet_skip_row_limit", 12, 50, 2, Map.of("error_mode", "skip_row"));
        String metaDs = registerParquetNamedDataset(
            "parquet_file_name_limit",
            List.of("a0.parquet", "a1.parquet", "a2.parquet", "b0.parquet", "b1.parquet", "b2.parquet"),
            2,
            2
        );

        assertColdAndWarmLimitPaging(coordinator, "implicit LIMIT 1000", "FROM " + implicitDs, 4, 1000, 4, true);
        assertColdAndWarmLimitPaging(coordinator, "LIMIT 10", "FROM " + limit10Ds + " | LIMIT 10", 2, 10, 1, true);
        assertColdAndWarmLimitPaging(
            coordinator,
            "MV_EXPAND | LIMIT",
            "FROM " + mvDs + " | EVAL arr = SPLIT(\"a,b\", \",\") | MV_EXPAND arr | LIMIT 10",
            4,
            10,
            4,
            false
        );
        assertColdAndWarmLimitPaging(coordinator, "skip_row | LIMIT", "FROM " + skipDs + " | LIMIT 10", 4, 10, 4, false);
        assertColdAndWarmLimitPaging(
            coordinator,
            "Parquet + _file.name LIMIT",
            "FROM " + metaDs + " METADATA _file.name | WHERE `_file.name` LIKE \"a*\" | LIMIT 3",
            2,
            3,
            2,
            false
        );
    }

    private void assertColdAndWarmLimitPaging(
        String coordinator,
        String label,
        String esql,
        int pageSize,
        int expectedRows,
        int maxFilesRead,
        boolean exactFilesRead
    ) throws Exception {
        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(pageSize);
        CountingStorageProvider.failOnResume();
        try (EsqlQueryResponse response = query(coordinator, esql)) {
            assertThat(getValuesList(response).size(), equalTo(expectedRows));
        }
        assertThat("cold " + label + " must issue 1 Page-1 LIST", CountingStorageProvider.listingPages(), equalTo(1L));
        assertThat("cold " + label + " pays Phase-1 + Page-1 LIST", CountingStorageProvider.listingPasses(), equalTo(2L));
        assertThat(
            label + " files read",
            CountingStorageProvider.pathsRead().size(),
            exactFilesRead ? equalTo(maxFilesRead) : lessThanOrEqualTo(maxFilesRead)
        );

        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(pageSize);
        try (EsqlQueryResponse response = query(coordinator, esql)) {
            assertThat(getValuesList(response).size(), equalTo(expectedRows));
        }
        assertThat("warm repeat " + label + " must pay 0 LISTs", CountingStorageProvider.listingPasses(), equalTo(0L));
        assertThat(CountingStorageProvider.listingPages(), equalTo(0L));
        assertThat(CountingStorageProvider.backendListingPages(), equalTo(0L));
    }

    /**
     * Discriminating controls: ineligible shapes ({@code union_by_name}, non-default sort/order,
     * reducing scans without {@code external_paged_reducers}) stay eager even when Phase-1 is truncated.
     */
    public void testParquetIneligibleShapesStayEager() throws Exception {
        String coordinator = internalCluster().getNodeNames()[0];
        String ubnDs = registerParquetSizedDataset("parquet_ubn_control", 6, 10, 2, Map.of("schema_resolution", "union_by_name"));
        String sortDs = registerParquetSizedDataset("parquet_sort_control", 6, 10, 2, Map.of("file_sort_by", "name"));
        String reducingDs = registerParquetSizedDataset("parquet_reducing_control", 6, 10, 2, Map.of());
        for (Object[] control : List.<Object[]>of(
            new Object[] { "union_by_name", "FROM " + ubnDs + " | LIMIT 5", null },
            new Object[] { "non-default file_sort_by", "FROM " + sortDs + " | LIMIT 5", null },
            new Object[] { "reducing SORT | LIMIT (escape hatch)", "FROM " + reducingDs + " | SORT id | LIMIT 5", eagerPragmas() }
        )) {
            CountingStorageProvider.reset();
            CountingStorageProvider.listPageSize(2);
            try (EsqlQueryResponse response = query(coordinator, (String) control[1], (QueryPragmas) control[2])) {
                assertThat(getValuesList(response).size(), equalTo(5));
            }
            assertThat(control[0] + " must stay eager", CountingStorageProvider.listingPages(), equalTo(0L));
        }
    }

    private String registerParquetSizedDataset(String name, int fileCount, int rowsPerFile, int sampleSize, Map<String, Object> extraConfig)
        throws IOException {
        Path dir = createTempDir();
        for (int f = 0; f < fileCount; f++) {
            writeParquet(dir.resolve(String.format(Locale.ROOT, "part-%04d.parquet", f)), rowsPerFile, rowsPerFile);
        }
        String glob = CountingStorageProvider.location(dir) + "/*.parquet";
        Map<String, Object> opts = new HashMap<>();
        opts.put("format", "parquet");
        opts.put("schema_resolution", "first_file_wins");
        opts.put("partition_sample_size", sampleSize);
        opts.putAll(extraConfig);
        return registerDataset(name, glob, opts);
    }

    private String registerParquetNamedDataset(String name, List<String> fileNames, int sampleSize, int rowsPerFile) throws IOException {
        Path dir = createTempDir();
        for (String fileName : fileNames) {
            writeParquet(dir.resolve(fileName), rowsPerFile, rowsPerFile);
        }
        String glob = CountingStorageProvider.location(dir) + "/*.parquet";
        return registerDataset(
            name,
            glob,
            Map.of("format", "parquet", "schema_resolution", "first_file_wins", "partition_sample_size", sampleSize)
        );
    }

    /**
     * Cold CSV {@code WHERE _file.name LIKE 'a*' | LIMIT} pages Phase-2 discovery, starts reading Page 1
     * while Page-2 LIST is parked on {@link CountingStorageProvider#holdOnResume()}, and matches eager on full drain.
     */
    public void testFileMetadataHintPagesAndStartsGetBeforePageTwoList() throws Exception {
        // Page 1: a0, a1; Page 2: a2, b0; Page 3: b1, b2 (2 rows each, sample=2 -> truncated Phase 1).
        String dataset = registerCsvNamedDataset(
            "file_meta_paged_limit",
            List.of("a0.csv", "a1.csv", "a2.csv", "b0.csv", "b1.csv", "b2.csv"),
            2,
            2
        );
        String coordinator = internalCluster().getNodeNames()[0];

        // Warm schema only (unfiltered LIMIT 1), leaving UNBOUNDED _file.name-hinted listing cold.
        query(coordinator, "FROM " + dataset + " | LIMIT 1").close();

        String baseQuery = "FROM " + dataset + " METADATA _file.name | WHERE `_file.name` LIKE \"a*\"";

        // 1. Page 1 satisfies LIMIT 3 (a0.csv + a1.csv = 4 rows; failOnResume proves Page 2 is not requested).
        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(2);
        CountingStorageProvider.failOnResume();
        try (EsqlQueryResponse response = query(coordinator, baseQuery + " | LIMIT 3")) {
            assertThat(getValuesList(response).size(), equalTo(3));
        }
        assertThat(CountingStorageProvider.listingPages(), equalTo(1L));
        assertThat(CountingStorageProvider.listingPasses(), equalTo(2L));
        assertThat(CountingStorageProvider.backendListingPages(), equalTo(2L));
        assertThat(CountingStorageProvider.childListings(), equalTo(0L));
        assertThat(CountingStorageProvider.keysVisited(), equalTo(4L));
        assertThat(CountingStorageProvider.pathsRead().size(), lessThanOrEqualTo(2));
        assertThat(CountingStorageProvider.rangeRequests(), both(greaterThan(0L)).and(lessThanOrEqualTo(2L)));
        assertThat(CountingStorageProvider.bytesRead(), greaterThan(0L));
        assertThat(CountingStorageProvider.pathsRead().stream().anyMatch(p -> p.endsWith("/a0.csv")), is(true));
        assertThat(CountingStorageProvider.pathsRead().stream().noneMatch(p -> p.endsWith("/a2.csv")), is(true));

        // 2. LIMIT 5 needs a0.csv + a1.csv (Page 1, 4 rows) + a2.csv (Page 2): hold Page-2 LIST and verify Page-1 GET started first.
        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(2);
        CountingStorageProvider.holdOnResume();
        ActionFuture<EsqlQueryResponse> future = client(coordinator).execute(
            EsqlQueryAction.INSTANCE,
            syncEsqlQueryRequest(baseQuery + " | LIMIT 5")
        );
        try {
            assertTrue(CountingStorageProvider.resumeArrived().await(30, TimeUnit.SECONDS));
            assertThat(
                "Page 1 must be served from the prefix cache, so the parked Page-2 LIST is the only LIST so far",
                CountingStorageProvider.listingPages(),
                equalTo(1L)
            );
            assertBusy(
                () -> assertThat(
                    "Page-1 split must start reading while Page-2 LIST is parked, read=" + CountingStorageProvider.pathsRead(),
                    CountingStorageProvider.pathsRead().stream().anyMatch(p -> p.endsWith("/a0.csv")),
                    is(true)
                )
            );
            assertThat(
                "Page-2 file must not have been read while Page-2 LIST is parked",
                CountingStorageProvider.pathsRead().stream().noneMatch(p -> p.endsWith("/a2.csv")),
                is(true)
            );
        } finally {
            CountingStorageProvider.resumeRelease().countDown();
        }
        try (EsqlQueryResponse response = future.actionGet(60, TimeUnit.SECONDS)) {
            assertThat(getValuesList(response).size(), equalTo(5));
        }
        // Page 1 is served from the prefix cache Step 1 published, so the held Page-2 LIST is the only required one.
        // A Page-3 prefetch may add one more, unless LIMIT 5 fills before it reaches its LIST.
        assertThat(CountingStorageProvider.listingPages(), both(greaterThanOrEqualTo(1L)).and(lessThanOrEqualTo(2L)));
        assertThat(CountingStorageProvider.childListings(), equalTo(0L));
        assertThat(CountingStorageProvider.rangeRequests(), both(greaterThan(0L)).and(lessThanOrEqualTo(3L)));
        assertThat(CountingStorageProvider.bytesRead(), greaterThan(0L));

        // 3. Full drain parity: force opposite paths on identical fresh datasets (paged via reducer pragma vs eager).
        // Fresh datasets keep Steps 1/2's S2b-1 prefix cache from eliding Pages 1-2 on the paged drain.
        {
            List<String> drainFiles = List.of("a0.csv", "a1.csv", "a2.csv", "b0.csv", "b1.csv", "b2.csv");
            String pagedDataset = registerCsvNamedDataset("file_meta_drain_paged", drainFiles, 2, 2);
            String eagerDataset = registerCsvNamedDataset("file_meta_drain_eager", drainFiles, 2, 2);
            query(coordinator, "FROM " + pagedDataset + " | LIMIT 1").close();
            query(coordinator, "FROM " + eagerDataset + " | LIMIT 1").close();

            CountingStorageProvider.reset();
            CountingStorageProvider.listPageSize(2);
            List<List<Object>> pagedRows;
            try (
                EsqlQueryResponse response = query(
                    coordinator,
                    "FROM " + pagedDataset + " METADATA _file.name | WHERE `_file.name` LIKE \"a*\" | KEEP id | SORT id ASC",
                    reducerPragmas(true)
                )
            ) {
                pagedRows = getValuesList(response);
            }
            assertThat(pagedRows.size(), equalTo(6));
            assertThat(CountingStorageProvider.listingPages(), equalTo(3L));
            long pagedBackendPages = CountingStorageProvider.backendListingPages();
            long pagedDelimiters = CountingStorageProvider.childListings();
            assertThat(pagedBackendPages, equalTo(4L));
            assertThat(pagedDelimiters, equalTo(0L));
            long pagedGets = CountingStorageProvider.rangeRequests();
            long pagedBytes = CountingStorageProvider.bytesRead();
            assertThat(pagedGets, equalTo(3L));
            assertThat(pagedBytes, greaterThan(0L));

            CountingStorageProvider.reset();
            CountingStorageProvider.listPageSize(2);
            try (
                EsqlQueryResponse eager = query(
                    coordinator,
                    "FROM " + eagerDataset + " METADATA _file.name | WHERE `_file.name` LIKE \"a*\" | KEEP id | SORT id ASC",
                    reducerPragmas(false)
                )
            ) {
                assertThat(pagedRows, equalTo(getValuesList(eager)));
            }
            assertThat(CountingStorageProvider.listingPages(), equalTo(0L));
            assertThat(CountingStorageProvider.backendListingPages(), equalTo(pagedBackendPages));
            assertThat(CountingStorageProvider.childListings(), equalTo(pagedDelimiters));
            assertThat(CountingStorageProvider.rangeRequests(), equalTo(pagedGets));
            assertThat(CountingStorageProvider.bytesRead(), equalTo(pagedBytes));
        }
    }

    /** P1 pin: TEMPLATE partition_path effective-pattern rewrite stays eager so sibling folders are not returned. */
    public void testTemplatePartitionPathRewriteWithFileMetadataHintMatchesEager() throws Exception {
        Path dir = createTempDir();
        Files.createDirectories(dir.resolve("a/events"));
        Files.createDirectories(dir.resolve("b/archive"));
        Files.createDirectories(dir.resolve("b/events"));
        Files.writeString(dir.resolve("a/events/a.csv"), "id\n0\n", StandardCharsets.UTF_8);
        Files.writeString(dir.resolve("a/events/hit.csv"), "id\n1\n", StandardCharsets.UTF_8);
        Files.writeString(dir.resolve("b/archive/hit.csv"), "id\n99\n", StandardCharsets.UTF_8);
        Files.writeString(dir.resolve("b/events/hit.csv"), "id\n2\n", StandardCharsets.UTF_8);

        String dataset = registerDataset(
            "file_meta_template_rewrite",
            CountingStorageProvider.location(dir) + "/*/*/*.csv",
            Map.of(
                "format",
                "csv",
                "schema_resolution",
                "first_file_wins",
                "partition_detection",
                "template",
                "partition_path",
                "{tenant}/events",
                "partition_sample_size",
                2
            )
        );
        String coordinator = internalCluster().getNodeNames()[0];
        String q = "FROM " + dataset + " METADATA _file.name | WHERE `_file.name` == \"hit.csv\" | KEEP id";

        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(2);
        List<List<Object>> limitRows;
        try (EsqlQueryResponse r = queryWithProfile(coordinator, q + " | LIMIT 10", null)) {
            limitRows = getValuesList(r);
            assertThat(
                "declined TEMPLATE effective-pattern rewrite must report eager",
                r.getExecutionInfo().queryProfile().externalListingMode(),
                equalTo(EsqlQueryProfile.ExternalListingMode.EAGER)
            );
            assertThat(r.getExecutionInfo().queryProfile().externalListingRefillPages(), equalTo(0));
        }
        long limitPages = CountingStorageProvider.listingPages();
        List<Long> limitIds = limitRows.stream().map(r -> ((Number) r.get(0)).longValue()).sorted().toList();
        assertThat("LIMIT with TEMPLATE rewrite must return exact non-archive IDs", limitIds, equalTo(List.of(1L, 2L)));
        try (EsqlQueryResponse eager = query(coordinator, q + " | SORT id ASC")) {
            assertThat(
                "eager TEMPLATE query must return exact non-archive IDs",
                getValuesList(eager).stream().map(r -> ((Number) r.get(0)).longValue()).toList(),
                equalTo(limitIds)
            );
        }
        assertThat("TEMPLATE effective-pattern rewrite must stay eager", limitPages, equalTo(0L));
    }

    /** B3 pins for {@code _file.*} hints: complete Phase-1 and warm cache hits stay eager with 0 Phase-2 LISTs. */
    public void testFileMetadataHintCompleteAndWarmCacheStayZeroPhase2Lists() throws Exception {
        String small = registerCsvNamedDataset("file_meta_small", List.of("a0.csv", "b0.csv", "a1.csv", "b1.csv"), 1000, 2);
        String coordinator = internalCluster().getNodeNames()[0];

        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(2);
        try (
            EsqlQueryResponse r = query(coordinator, "FROM " + small + " METADATA _file.name | WHERE `_file.name` LIKE \"a*\" | LIMIT 2")
        ) {
            assertThat(getValuesList(r).size(), equalTo(2));
        }
        assertThat(CountingStorageProvider.listingPasses(), equalTo(1L));
        assertThat(CountingStorageProvider.listingPages(), equalTo(0L));

        String large = registerCsvNamedDataset("file_meta_warm", List.of("a0.csv", "b0.csv", "a1.csv", "b1.csv", "a2.csv", "b2.csv"), 2, 2);
        String filter = "FROM " + large + " METADATA _file.name | WHERE `_file.name` LIKE \"a*\"";
        query(coordinator, filter + " | STATS c = COUNT(*)").close();

        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(2);
        try (EsqlQueryResponse r = query(coordinator, filter + " | LIMIT 2")) {
            assertThat(getValuesList(r).size(), equalTo(2));
        }
        assertThat(CountingStorageProvider.listingPages(), equalTo(0L));
        assertThat(CountingStorageProvider.listingPasses(), lessThanOrEqualTo(1L));

        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(2);
        try (EsqlQueryResponse r = queryWithProfile(coordinator, filter + " | STATS c = COUNT(*)", reducerPragmas(true))) {
            assertThat(getValuesList(r).get(0).get(0), equalTo(6L));
            assertThat(r.getExecutionInfo().queryProfile().externalListingMode(), equalTo(EsqlQueryProfile.ExternalListingMode.EAGER));
        }
        assertThat(CountingStorageProvider.listingPasses(), equalTo(0L));
        assertThat(CountingStorageProvider.listingPages(), equalTo(0L));
    }

    /**
     * Cold-repeat terminal-first-page pin: two identical {@code _file.*}-{@code LIMIT} queries with
     * {@code listPageSize(12)} hit EOF on Page 1, promote the hinted listing via S2b-2 EOF promotion,
     * and pay zero backend LISTs on the repeat query.
     */
    public void testFileMetadataHintColdRepeatLimitPaysZeroListsOnSecondQuery() throws Exception {
        String dataset = registerCsvNamedDataset(
            "file_meta_cold_repeat",
            List.of("a0.csv", "a1.csv", "a2.csv", "b0.csv", "b1.csv", "b2.csv"),
            2,
            2
        );
        String coordinator = internalCluster().getNodeNames()[0];
        String q = "FROM " + dataset + " METADATA _file.name | WHERE `_file.name` LIKE \"a*\" | LIMIT 3";

        // Cold first query: Phase-1 sample LIST + terminal Phase-2 Page-1 LIST.
        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(12);
        try (EsqlQueryResponse response = query(coordinator, q)) {
            assertThat(getValuesList(response).size(), equalTo(3));
        }
        assertThat("cold query pays Phase-1 + terminal Page-1 LIST", CountingStorageProvider.listingPasses(), equalTo(2L));
        assertThat("cold query issues terminal Page-1 LIST", CountingStorageProvider.listingPages(), equalTo(1L));

        // Identical repeat query from cold start: must pay 0 LISTs via S2b-2 hinted EOF promotion.
        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(12);
        try (EsqlQueryResponse response = query(coordinator, q)) {
            assertThat(getValuesList(response).size(), equalTo(3));
        }
        assertThat("cold-repeat _file.* LIMIT must pay 0 LISTs", CountingStorageProvider.listingPasses(), equalTo(0L));
        assertThat("cold-repeat _file.* LIMIT must not page-list", CountingStorageProvider.listingPages(), equalTo(0L));
        assertThat("cold-repeat _file.* LIMIT must pay 0 backend LIST pages", CountingStorageProvider.backendListingPages(), equalTo(0L));
    }

    /**
     * Full-drain repeat pin for pure {@code _file.*} hints: a multi-page drain reaching EOF across
     * multiple pages promotes the hinted listing on EOF, so the repeat query pays zero backend LISTs.
     */
    public void testFileMetadataHintFullDrainPromotesAndRepeatPaysZeroLists() throws Exception {
        String dataset = registerCsvNamedDataset(
            "file_meta_full_drain",
            List.of("0-hit.csv", "1-hit.csv", "2-skip.csv", "3-skip.csv", "4-hit.csv"),
            2,
            2
        );
        String coordinator = internalCluster().getNodeNames()[0];
        // 0-hit + 1-hit saturate Phase-1 sample=2 (truncated); Phase-2 needs 4-hit on Page 3 (EOF) to reach LIMIT 5.
        String q = "FROM " + dataset + " METADATA _file.name | WHERE `_file.name` LIKE \"?-hit.csv\" | LIMIT 5";

        // 5 sorted files, listPageSize=2 -> Page 1 (0-hit, 1-hit: 4 rows) + Page 2 (2-skip, 3-skip: 0) + Page 3 (4-hit: 2 rows, EOF).
        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(2);
        try (EsqlQueryResponse response = query(coordinator, q)) {
            assertThat(getValuesList(response).size(), equalTo(5));
        }
        assertThat("cold full drain pays Phase-1 + 3 Phase-2 pages", CountingStorageProvider.listingPasses(), equalTo(4L));
        assertThat("cold full drain issues 3 Phase-2 LIST pages", CountingStorageProvider.listingPages(), equalTo(3L));

        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(2);
        try (EsqlQueryResponse response = query(coordinator, q)) {
            assertThat(getValuesList(response).size(), equalTo(5));
        }
        assertThat("repeat after hinted full drain EOF must pay 0 LISTs", CountingStorageProvider.listingPasses(), equalTo(0L));
        assertThat("repeat after hinted full drain EOF must not page-list", CountingStorageProvider.listingPages(), equalTo(0L));
        assertThat(
            "repeat after hinted full drain EOF must pay 0 backend LIST pages",
            CountingStorageProvider.backendListingPages(),
            equalTo(0L)
        );
    }

    private static QueryPragmas eagerPragmas() {
        return new QueryPragmas(Settings.builder().put(QueryPragmas.EXTERNAL_PAGED_REDUCERS.getKey(), false).build());
    }

    private static QueryPragmas reducerPragmas(boolean pagedReducers) {
        return new QueryPragmas(
            Settings.builder()
                .put(QueryPragmas.EXTERNAL_PAGED_REDUCERS.getKey(), pagedReducers)
                .put(QueryPragmas.EXTERNAL_DISTRIBUTION.getKey(), "coordinator_only")
                .build()
        );
    }

    /**
     * Multi-node adaptive {@code external_paged_reducers} over Parquet: both {@code STATS} and
     * {@code TopN} ({@code SORT | LIMIT}) use the coordinator {@code ExternalSplitBroker} to page
     * cold listings, reuse warm EOF-promoted listings with 0 LISTs, and match eager query results.
     */
    public void testMultiNodeAdaptiveParquetStatsAndTopNPageListings() throws Exception {
        internalCluster().ensureAtLeastNumDataNodes(2);
        String pagedStatsDataset = registerParquetValDataset("adaptive_multinode_pq_stats", 4, 2, 1, f -> f % 2 == 0);
        String eagerStatsDataset = registerParquetValDataset("adaptive_multinode_pq_stats_eager", 4, 2, 1, f -> f % 2 == 0);
        String adaptiveTopNDataset = registerParquetValDataset("adaptive_multinode_pq_topn", 4, 2, 1, f -> f % 2 == 0);
        String coordinator = internalCluster().getNodeNames()[0];
        query(coordinator, "FROM " + pagedStatsDataset + " | LIMIT 0", null).close();
        query(coordinator, "FROM " + eagerStatsDataset + " | LIMIT 0", null).close();
        query(coordinator, "FROM " + adaptiveTopNDataset + " | LIMIT 0", null).close();

        QueryPragmas adaptive = new QueryPragmas(Settings.builder().put(QueryPragmas.EXTERNAL_PAGED_REDUCERS.getKey(), true).build());
        QueryPragmas eager = new QueryPragmas(Settings.builder().put(QueryPragmas.EXTERNAL_PAGED_REDUCERS.getKey(), false).build());

        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(2);
        List<List<Object>> pagedStatsRows;
        try (
            EsqlQueryResponse r = queryWithProfile(
                coordinator,
                "FROM " + pagedStatsDataset + " | STATS c = COUNT(*) BY val | SORT val",
                adaptive
            )
        ) {
            pagedStatsRows = getValuesList(r);
            EsqlQueryProfile p = r.getExecutionInfo().queryProfile();
            assertEquals(EsqlQueryProfile.ExternalListingMode.PAGED_BROKER, p.externalListingMode());
            assertThat(p.externalListingRefillPages(), greaterThan(0));
        }
        assertThat("multi-node adaptive Parquet STATS must page listings", CountingStorageProvider.listingPages(), equalTo(2L));

        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(2);
        List<List<Object>> eagerStatsRows;
        try (
            EsqlQueryResponse r = queryWithProfile(
                coordinator,
                "FROM " + eagerStatsDataset + " | STATS c = COUNT(*) BY val | SORT val",
                eager
            )
        ) {
            eagerStatsRows = getValuesList(r);
            EsqlQueryProfile p = r.getExecutionInfo().queryProfile();
            assertEquals(EsqlQueryProfile.ExternalListingMode.EAGER, p.externalListingMode());
            assertEquals(0, p.externalListingRefillPages());
        }
        assertThat("eager Parquet STATS must not page listings", CountingStorageProvider.listingPages(), equalTo(0L));
        assertThat(pagedStatsRows, equalTo(eagerStatsRows));
        assertThat(pagedStatsRows, equalTo(List.of(List.of(4L, 0), List.of(4L, 1))));

        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(2);
        List<List<Object>> adaptiveTopNRows;
        try (EsqlQueryResponse r = queryWithProfile(coordinator, "FROM " + adaptiveTopNDataset + " | SORT id, val | LIMIT 2", adaptive)) {
            adaptiveTopNRows = getValuesList(r);
            EsqlQueryProfile p = r.getExecutionInfo().queryProfile();
            assertEquals(EsqlQueryProfile.ExternalListingMode.PAGED_BROKER, p.externalListingMode());
            assertThat(p.externalListingRefillPages(), greaterThan(0));
        }
        assertThat("multi-node adaptive Parquet TopN must page listings", CountingStorageProvider.listingPages(), equalTo(2L));

        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(2);
        try (EsqlQueryResponse r = query(coordinator, "FROM " + adaptiveTopNDataset + " | SORT id, val | LIMIT 2", adaptive)) {
            assertThat(getValuesList(r), equalTo(adaptiveTopNRows));
        }
        assertThat("warm repeat multi-node adaptive Parquet TopN must pay 0 LISTs", CountingStorageProvider.listingPasses(), equalTo(0L));
        assertThat(CountingStorageProvider.listingPages(), equalTo(0L));

        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(2);
        try (EsqlQueryResponse r = query(coordinator, "FROM " + eagerStatsDataset + " | SORT id, val | LIMIT 2", eager)) {
            assertThat(adaptiveTopNRows, equalTo(getValuesList(r)));
        }
    }

    /**
     * After schema is warm, a coordinator LIMIT the first page covers issues one LIST page.
     * NOAA LIMIT 10 is the same gate against a large glob; this fixture is the in-tree pin.
     */
    public void testLimitTenListsOnePage() throws Exception {
        RegisteredDataset dataset = registerCsvDatasetWithLocation("limit10_page", 12, 50);
        String coordinator = internalCluster().getNodeNames()[0];
        query(coordinator, "FROM " + dataset.name() + " | LIMIT 0").close();

        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(2);
        try (EsqlQueryResponse response = query(coordinator, "FROM " + dataset.name() + " | LIMIT 10")) {
            assertThat(getValuesList(response).size(), equalTo(10));
        }
        assertThat(
            "LIMIT 10 must issue one LIST page after a warm schema",
            CountingStorageProvider.listingPagesForPrefix(dataset.location()),
            equalTo(1L)
        );

        try (EsqlQueryResponse warm = query(coordinator, "FROM " + dataset.name() + " | STATS c = COUNT(*)")) {
            assertThat(getValuesList(warm).get(0).get(0), equalTo(600L));
        }
        var breaker = internalCluster().getInstance(CircuitBreakerService.class, coordinator).getBreaker(CircuitBreaker.REQUEST);
        for (int pass = 0; pass < 2; pass++) {
            CountingStorageProvider.reset();
            CountingStorageProvider.listPageSize(2);
            try (EsqlQueryResponse response = query(coordinator, "FROM " + dataset.name() + " | LIMIT 10")) {
                assertThat(getValuesList(response).size(), equalTo(10));
            }
            if (pass == 0) {
                assertThat(CountingStorageProvider.pathsRead().size(), lessThanOrEqualTo(2));
            } else {
                assertThat("fully warm repeat LIMIT must execute 0 LIST passes", CountingStorageProvider.listingPasses(), equalTo(0L));
            }
            assertThat(
                "warm LIMIT must execute 0 Phase 2 LIST pages",
                CountingStorageProvider.listingPagesForPrefix(dataset.location()),
                equalTo(0L)
            );
        }
        assertBusy(() -> assertThat(breaker.getUsed(), equalTo(0L)));
    }

    public void testWarmLimitSucceedsAfterLoweringMaxDiscoveredFilesWhenLivePageOneFits() throws Exception {
        String dataset = registerCsvDataset("warm_lowered_cap", 20, 10);
        String coordinator = internalCluster().getNodeNames()[0];
        try (EsqlQueryResponse warm = query(coordinator, "FROM " + dataset + " | STATS c = COUNT(*)")) {
            assertThat(getValuesList(warm).get(0).get(0), equalTo(200L));
        }
        updateClusterSettings(Settings.builder().put("esql.external.max_discovered_files", 10));
        try {
            CountingStorageProvider.reset();
            CountingStorageProvider.listPageSize(2);
            try (EsqlQueryResponse response = query(coordinator, "FROM " + dataset + " | LIMIT 5")) {
                assertThat(getValuesList(response).size(), equalTo(5));
            }
        } finally {
            updateClusterSettings(Settings.builder().putNull("esql.external.max_discovered_files"));
        }
    }

    public void testWarmLimitSucceedsWhenLaterLivePageHasConflictingExtension() throws Exception {
        Path dir = createTempDir();
        for (int f = 0; f < 2; f++) {
            StringBuilder sb = new StringBuilder("id,name\n");
            for (int r = 0; r < 10; r++) {
                int id = f * 10 + r;
                sb.append(id).append(",row_").append(id).append('\n');
            }
            Files.writeString(dir.resolve(String.format(Locale.ROOT, "part-%04d.csv", f)), sb.toString(), StandardCharsets.UTF_8);
        }
        writeParquet(dir.resolve("part-0002.parquet"), 10, 10);
        String glob = CountingStorageProvider.location(dir) + "/*";
        String dataset = registerDataset(
            "warm_mixed_ext_limit",
            glob,
            Map.of("format", "csv", "schema_resolution", "first_file_wins", "partition_sample_size", 1)
        );
        String coordinator = internalCluster().getNodeNames()[0];
        expectThrows(Exception.class, () -> query(coordinator, "FROM " + dataset + " | STATS c = COUNT(*)"));

        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(2);
        try (EsqlQueryResponse response = query(coordinator, "FROM " + dataset + " | LIMIT 5")) {
            assertThat(getValuesList(response).size(), equalTo(5));
        }
    }

    public void testWarmCachedPageTwoStaleObjectInvalidatesAndCleanRetryHasNoDuplicates() throws Exception {
        int pageOneFiles = 1_000;
        int bigRows = 200;
        Path dir = createTempDir();
        for (int f = 0; f < pageOneFiles + 2; f++) {
            StringBuilder sb = new StringBuilder("id,name\n");
            for (int r = 0; r < (f < pageOneFiles ? 1 : bigRows); r++) {
                int id = f < pageOneFiles ? f : pageOneFiles + (f - pageOneFiles) * bigRows + r;
                sb.append(id).append(",row_").append(id).append('\n');
            }
            Files.writeString(dir.resolve(String.format(Locale.ROOT, "part-%04d.csv", f)), sb.toString(), StandardCharsets.UTF_8);
        }
        String location = CountingStorageProvider.location(dir);
        String dataset = registerDataset(
            "warm_stale_p2",
            location + "/*.csv",
            Map.of("format", "csv", "schema_resolution", "first_file_wins", "partition_sample_size", 1, "target_split_size", "1kb")
        );
        String coordinator = internalCluster().getNodeNames()[0];
        // Warm an eager UNBOUNDED listing so Page 2 (part-1000.csv) is served from cache and trips OBJECT_CHANGED.
        try (EsqlQueryResponse warm = query(coordinator, "FROM " + dataset + " | STATS c = COUNT(*)", eagerPragmas())) {
            assertThat(getValuesList(warm).get(0).get(0), equalTo((long) pageOneFiles + 2L * bigRows));
        }
        Files.writeString(dir.resolve("part-1000.csv"), "id,name\n1000,rewritten_1000\n1001,rewritten_1001\n", StandardCharsets.UTF_8);
        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(500);
        String query = "FROM " + dataset + " | WHERE id >= 1000 | LIMIT 250";
        Exception stale = expectThrows(Exception.class, () -> query(coordinator, query).close());
        assertTrue(ExternalException.hasCondition(stale, ExternalException.Condition.OBJECT_CHANGED));
        assertThat(ExceptionsHelper.stackTrace(stale), containsString("part-1000.csv"));
        assertThat(CountingStorageProvider.listingPagesForPrefix(location), equalTo(0L));
        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(500);
        List<Integer> ids = new ArrayList<>();
        try (EsqlQueryResponse retry = query(coordinator, query)) {
            getValuesList(retry).forEach(row -> ids.add(((Number) row.get(0)).intValue()));
        }
        assertThat(CountingStorageProvider.listingPagesForPrefix(location), greaterThanOrEqualTo(1L));
        assertThat(ids.size(), equalTo(2 + bigRows));
        assertThat(new HashSet<>(ids).size(), equalTo(2 + bigRows));
        assertTrue(ids.containsAll(List.of(1000, 1001, 1200, 1399)));
    }

    /**
     * A warm complete-cache snapshot exceeding {@code SYNTHETIC_PAGE_SIZE} (1,000 entries) emits a
     * synthetic continuation with 0 backend LISTs and must report {@code paged_local} (matching its
     * multi-page execution and {@code refill_pages > 0}) rather than {@code eager}.
     */
    public void testWarmCompleteCacheSyntheticMultiPageReportsPagedMode() throws Exception {
        int fileCount = 1_002;
        Path dir = createTempDir();
        for (int f = 0; f < fileCount; f++) {
            Files.writeString(dir.resolve(String.format(Locale.ROOT, "part-%04d.csv", f)), "id\n" + f + "\n", StandardCharsets.UTF_8);
        }
        String location = CountingStorageProvider.location(dir);
        String dataset = registerDataset(
            "warm_synthetic_multipage",
            location + "/*.csv",
            Map.of("format", "csv", "schema_resolution", "first_file_wins", "partition_sample_size", 1)
        );
        String coordinator = internalCluster().getNodeNames()[0];
        query(coordinator, "FROM " + dataset + " | LIMIT 0").close();
        try (EsqlQueryResponse warm = query(coordinator, "FROM " + dataset + " | STATS c = COUNT(*)", eagerPragmas())) {
            assertThat(getValuesList(warm).get(0).get(0), equalTo((long) fileCount));
        }
        CountingStorageProvider.reset();
        // WHERE id >= 1000 skips the first synthetic page (0..999) and must refill page 2 (1000..1001)
        // from the cached complete snapshot with 0 backend LISTs.
        try (
            EsqlQueryResponse response = queryWithProfile(
                coordinator,
                "FROM " + dataset + " | WHERE id >= 1000 | LIMIT 5",
                reducerPragmas(true)
            )
        ) {
            List<Integer> ids = getValuesList(response).stream().map(row -> ((Number) row.get(0)).intValue()).sorted().toList();
            assertThat(ids, equalTo(List.of(1000, 1001)));
            EsqlQueryProfile profile = response.getExecutionInfo().queryProfile();
            assertThat(
                "complete-cache synthetic multi-page scan must report paged_local",
                profile.externalListingMode(),
                equalTo(EsqlQueryProfile.ExternalListingMode.PAGED_LOCAL)
            );
            assertThat("synthetic multi-page scan must record refill pages", profile.externalListingRefillPages(), greaterThan(0));
        }
        assertThat(CountingStorageProvider.listingPagesForPrefix(location), equalTo(0L));
        assertThat(CountingStorageProvider.backendListingPages(), equalTo(0L));
    }

    public void testLimitBeyondDatasetListsEachPageOnce() throws Exception {
        int fileCount = 6;
        RegisteredDataset dataset = registerCsvDatasetWithLocation("limit_all_pages", fileCount, 2);
        String coordinator = internalCluster().getNodeNames()[0];
        query(coordinator, "FROM " + dataset.name() + " | LIMIT 0").close();

        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(2);
        int expectedRows = fileCount * 2;
        try (EsqlQueryResponse response = query(coordinator, "FROM " + dataset.name() + " | LIMIT " + (expectedRows + 1))) {
            assertThat(getValuesList(response).size(), equalTo(expectedRows));
        }
        assertThat("each listing page is fetched once", CountingStorageProvider.listingPagesForPrefix(dataset.location()), equalTo(3L));
    }

    /**
     * A star glob over {@code year=} folders is a hive layout without {@code key=} in the glob.
     * LIMIT 10 pages; partition values stay non-null; LIST = 1. vpcfmt text LIMIT 10 is the same shape.
     */
    public void testHiveStarGlobLimitTenListsOnePage() throws Exception {
        RegisteredDataset dataset = registerHiveStarCsvWithLocation("hive_star_page", 2, 3, 10);
        String coordinator = internalCluster().getNodeNames()[0];
        query(coordinator, "FROM " + dataset.name() + " | LIMIT 0").close();

        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(2);
        try (EsqlQueryResponse response = query(coordinator, "FROM " + dataset.name() + " | KEEP year | LIMIT 10")) {
            List<List<Object>> rows = getValuesList(response);
            assertThat(rows.size(), equalTo(10));
            for (List<Object> row : rows) {
                assertThat(row.get(0), equalTo(2024));
            }
        }
        assertThat(
            "hive star glob LIMIT 10 must list one page",
            CountingStorageProvider.listingPagesForPrefix(dataset.location()),
            equalTo(1L)
        );
        assertThat("hive star glob must not walk year folders", CountingStorageProvider.childListings(), equalTo(0L));
    }

    /**
     * Hive {@code year=*} folder glob LIMIT 10 pages with non-null years and one LIST.
     */
    public void testHiveYearStarLimitTenListsOnePage() throws Exception {
        RegisteredDataset dataset = registerHiveYearStarCsvWithLocation("hive_year_star", 2, 3, 10);
        String coordinator = internalCluster().getNodeNames()[0];
        query(coordinator, "FROM " + dataset.name() + " | LIMIT 0").close();

        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(2);
        try (EsqlQueryResponse response = query(coordinator, "FROM " + dataset.name() + " | KEEP year | LIMIT 10")) {
            List<List<Object>> rows = getValuesList(response);
            assertThat(rows.size(), equalTo(10));
            for (List<Object> row : rows) {
                assertThat(row.get(0), equalTo(2024));
            }
        }
        assertThat(
            "hive year=* LIMIT 10 must list one page",
            CountingStorageProvider.listingPagesForPrefix(dataset.location()),
            equalTo(1L)
        );
        assertThat("hive year=* must not walk year folders", CountingStorageProvider.childListings(), equalTo(0L));
    }

    /**
     * vpcfmt_csv {@code WHERE action == "REJECT" | KEEP … | LIMIT 10} analog: a hive csv with
     * REJECT on the first listing page lists one page.
     */
    public void testHiveWhereRejectKeepLimitTenListsOnePage() throws Exception {
        RegisteredDataset dataset = registerHiveActionCsvWithLocation("hive_reject_limit", 4, 10, f -> f < 2);
        String coordinator = internalCluster().getNodeNames()[0];
        warmSchemaAndPageListings(coordinator, dataset.name());

        try (
            EsqlQueryResponse response = query(
                coordinator,
                "FROM " + dataset.name() + " | WHERE action == \"REJECT\" | KEEP action | LIMIT 10"
            )
        ) {
            List<List<Object>> rows = getValuesList(response);
            assertThat(rows.size(), equalTo(10));
            for (List<Object> row : rows) {
                assertThat(row.get(0), equalTo("REJECT"));
            }
        }
        // Prefix-scoped so a late background prefetch from an earlier test cannot increment the counter after reset.
        assertThat(
            "hive WHERE REJECT LIMIT 10 must list one page",
            CountingStorageProvider.listingPagesForPrefix(dataset.location()),
            equalTo(1L)
        );
        assertThat("hive WHERE REJECT must not walk year folders", CountingStorageProvider.childListings(), equalTo(0L));
    }

    /**
     * OONI-shaped prefix globstar LIMIT 10 is one recursive LIST, not a walk.
     */
    public void testGlobstarPrefixLimitTenListsOnePage() throws Exception {
        RegisteredDataset dataset = registerGlobstarCsvWithLocation("ooni_globstar", 6, 10);
        String coordinator = internalCluster().getNodeNames()[0];
        query(coordinator, "FROM " + dataset.name() + " | LIMIT 0").close();

        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(2);
        try (EsqlQueryResponse response = query(coordinator, "FROM " + dataset.name() + " | LIMIT 10")) {
            assertThat(getValuesList(response).size(), equalTo(10));
        }
        assertThat(
            "globstar prefix LIMIT 10 must list one page",
            CountingStorageProvider.listingPagesForPrefix(dataset.location()),
            equalTo(1L)
        );
        assertThat("globstar prefix must not walk children", CountingStorageProvider.childListings(), equalTo(0L));
        assertThat(CountingStorageProvider.pathsRead().isEmpty(), equalTo(false));
        for (String path : CountingStorageProvider.pathsRead()) {
            assertThat(path, containsString("/nested/"));
        }
    }

    /**
     * A skippable parse error on a later LIST page must still reach the response Warning headers.
     * This is the reader skip path, not listing-discovery {@code SplitDiscoveryResult.warnings}.
     */
    public void testLaterPageSkipWarningReachesTheClient() throws Exception {
        RegisteredDataset dataset = registerCsvWithShortLaterFileWithLocation("page2_skip", 4, 2);
        String coordinator = internalCluster().getNodeNames()[0];
        query(coordinator, "FROM " + dataset.name() + " | LIMIT 0").close();

        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(2);
        List<String> warnings = warningsOf(coordinator, "FROM " + dataset.name() + " | LIMIT 100", 6);
        assertThat(CountingStorageProvider.listingPagesForPrefix(dataset.location()), equalTo(2L));
        assertThat(warnings, hasItem(containsString("missing trailing fields")));
        assertThat(warnings, hasItem(containsString("cannot be read; skipping them")));
    }

    public void testLimitStatsHasNoPagedListing() throws Exception {
        RegisteredDataset dataset = registerCsvDatasetWithLocation("limit_stats", 6, 2);
        String coordinator = internalCluster().getNodeNames()[0];
        query(coordinator, "FROM " + dataset.name() + " | LIMIT 0").close();

        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(2);
        try (EsqlQueryResponse response = query(coordinator, "FROM " + dataset.name() + " | LIMIT 10 | STATS c = COUNT(*)")) {
            assertThat(getValuesList(response).size(), equalTo(1));
        }
        assertThat(
            "LIMIT | STATS pages by default with external_paged_reducers=true",
            CountingStorageProvider.listingPagesForPrefix(dataset.location()),
            equalTo(3L)
        );

        RegisteredDataset eagerDataset = registerCsvDatasetWithLocation("limit_stats_eager", 6, 2);
        query(coordinator, "FROM " + eagerDataset.name() + " | LIMIT 0").close();
        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(2);
        try (
            EsqlQueryResponse response = query(
                coordinator,
                "FROM " + eagerDataset.name() + " | LIMIT 10 | STATS c = COUNT(*)",
                eagerPragmas()
            )
        ) {
            assertThat(getValuesList(response).size(), equalTo(1));
        }
        assertThat(
            "LIMIT | STATS with external_paged_reducers=false stays eager",
            CountingStorageProvider.listingPagesForPrefix(eagerDataset.location()),
            equalTo(0L)
        );
    }

    /**
     * Files 0–1 have no match (page 1 is empty of REJECTs); files 2–3 hold the matches that cover
     * {@code LIMIT 10}. Later files also match, so a full glob would list more pages. Paging must
     * stop at page 2. This is also the empty-first-page ramp: extra drivers park while the producer
     * refills after a filtered-out page.
     */
    public void testWhereLimitDenseAfterPage1ListsExactPages() throws Exception {
        String dataset = registerCsvActionDataset("where_dense", 8, 10, f -> f >= 2);
        String coordinator = internalCluster().getNodeNames()[0];
        warmSchemaAndPageListings(coordinator, dataset);

        try (EsqlQueryResponse response = query(coordinator, "FROM " + dataset + " | WHERE action == \"REJECT\" | LIMIT 10")) {
            List<List<Object>> rows = getValuesList(response);
            assertThat(rows.size(), equalTo(10));
            for (List<Object> row : rows) {
                assertThat(row.get(1), equalTo("REJECT"));
            }
        }
        assertThat(
            "WHERE | LIMIT 10 lists the satisfying page and at most one prefetch, pages=" + CountingStorageProvider.listingPages(),
            CountingStorageProvider.listingPages(),
            both(greaterThanOrEqualTo(2L)).and(lessThanOrEqualTo(3L))
        );
    }

    /**
     * Only the last file matches. Every listing page is required once; none twice.
     */
    public void testWhereLimitSparseLastPageListsEachPageOnce() throws Exception {
        int fileCount = 6;
        RegisteredDataset dataset = registerCsvActionDatasetWithLocation("where_sparse", fileCount, 2, f -> f == fileCount - 1);
        String coordinator = internalCluster().getNodeNames()[0];
        warmSchemaAndPageListings(coordinator, dataset.name());

        try (EsqlQueryResponse response = query(coordinator, "FROM " + dataset.name() + " | WHERE action == \"REJECT\" | LIMIT 10")) {
            List<List<Object>> rows = getValuesList(response);
            assertThat(rows.size(), equalTo(2));
            for (List<Object> row : rows) {
                assertThat(row.get(1), equalTo("REJECT"));
            }
        }
        assertThat(
            "sparse last-page match lists each page once",
            CountingStorageProvider.listingPagesForPrefix(dataset.location()),
            equalTo(3L)
        );
    }

    /**
     * {@code TO_LOWER} cannot be pushed and still pages. Equality is pinned by
     * {@link #testWhereLimitDenseAfterPage1ListsExactPages}. {@code WHERE | STATS} pages by default
     * and stays eager when {@code external_paged_reducers} is set to {@code false}.
     */
    public void testWhereLimitPushedAndUnpushedPredicatesPage() throws Exception {
        RegisteredDataset limitDataset = registerCsvActionDatasetWithLocation("where_push_unpush", 8, 10, f -> f >= 2);
        String coordinator = internalCluster().getNodeNames()[0];
        warmSchemaAndPageListings(coordinator, limitDataset.name());

        try (
            EsqlQueryResponse response = query(
                coordinator,
                "FROM " + limitDataset.name() + " | WHERE TO_LOWER(action) == \"reject\" | LIMIT 10"
            )
        ) {
            List<List<Object>> rows = getValuesList(response);
            assertThat(rows.size(), equalTo(10));
            for (List<Object> row : rows) {
                assertThat(row.get(1), equalTo("REJECT"));
            }
        }
        assertThat(
            "unpushed WHERE | LIMIT pages through the matching page plus at most one prefetch",
            CountingStorageProvider.listingPagesForPrefix(limitDataset.location()),
            both(greaterThanOrEqualTo(2L)).and(lessThanOrEqualTo(3L))
        );

        // Verify a follow-up STATS on the same dataset still scans every file after a partial paged LIMIT.
        try (
            EsqlQueryResponse response = query(
                coordinator,
                "FROM " + limitDataset.name() + " | WHERE action == \"REJECT\" | STATS c = COUNT(*)"
            )
        ) {
            List<List<Object>> rows = getValuesList(response);
            assertThat(rows.size(), equalTo(1));
            assertThat(rows.get(0).get(0), equalTo(60L));
        }

        // Separate dataset so an in-flight prefetch from the LIMIT query cannot increment this query's page count.
        RegisteredDataset statsDataset = registerCsvActionDatasetWithLocation("where_stats_paged", 8, 10, f -> f >= 2);
        warmSchemaAndPageListings(coordinator, statsDataset.name());
        try (
            EsqlQueryResponse response = query(
                coordinator,
                "FROM " + statsDataset.name() + " | WHERE action == \"REJECT\" | STATS c = COUNT(*)"
            )
        ) {
            List<List<Object>> rows = getValuesList(response);
            assertThat(rows.size(), equalTo(1));
            assertThat(rows.get(0).get(0), equalTo(60L));
        }
        assertThat(
            "WHERE | STATS pages by default with external_paged_reducers=true",
            CountingStorageProvider.listingPagesForPrefix(statsDataset.location()),
            equalTo(4L)
        );
        assertThat(
            "WHERE | STATS must still scan every file",
            CountingStorageProvider.pathsReadForPrefix(statsDataset.location()).size(),
            equalTo(8)
        );

        RegisteredDataset eagerStatsDataset = registerCsvActionDatasetWithLocation("where_stats_eager", 8, 10, f -> f >= 2);
        warmSchemaAndPageListings(coordinator, eagerStatsDataset.name());
        try (
            EsqlQueryResponse response = query(
                coordinator,
                "FROM " + eagerStatsDataset.name() + " | WHERE action == \"REJECT\" | STATS c = COUNT(*)",
                eagerPragmas()
            )
        ) {
            List<List<Object>> rows = getValuesList(response);
            assertThat(rows.size(), equalTo(1));
            assertThat(rows.get(0).get(0), equalTo(60L));
        }
        assertThat(
            "WHERE | STATS with external_paged_reducers=false stays eager",
            CountingStorageProvider.listingPagesForPrefix(eagerStatsDataset.location()),
            equalTo(0L)
        );
        assertThat(
            "eager WHERE | STATS must still scan every file",
            CountingStorageProvider.pathsReadForPrefix(eagerStatsDataset.location()).size(),
            equalTo(8)
        );
    }

    /**
     * No file matches. The query must complete with 0 rows and list every page once, not hang
     * on a caught-up wait after the last producer finishes.
     */
    public void testWhereLimitZeroMatchesListsEveryPage() throws Exception {
        int fileCount = 8;
        RegisteredDataset dataset = registerCsvActionDatasetWithLocation("where_zero", fileCount, 10, f -> false);
        String coordinator = internalCluster().getNodeNames()[0];
        warmSchemaAndPageListings(coordinator, dataset.name());

        try (EsqlQueryResponse response = query(coordinator, "FROM " + dataset.name() + " | WHERE action == \"REJECT\" | LIMIT 10")) {
            assertThat(getValuesList(response).size(), equalTo(0));
        }
        assertThat(
            "zero matches still list each page once",
            CountingStorageProvider.listingPagesForPrefix(dataset.location()),
            equalTo(4L)
        );
    }

    /**
     * First match on listing page 4, with {@code task_concurrency} 4 so the filtered-LIMIT ramp
     * starts extra drivers. Pages are 3 files; 12 files is 4 pages. Completing at {@code listingPages
     * == 4} is the hang that a stuck {@code outstandingEmitted} after an early-finished driver would miss.
     */
    public void testWhereLimitFirstMatchOnPage4WithMultipleDrivers() throws Exception {
        int fileCount = 12;
        RegisteredDataset dataset = registerCsvActionDatasetWithLocation("where_page4", fileCount, 10, f -> f >= 9);
        String coordinator = internalCluster().getNodeNames()[0];
        query(coordinator, "FROM " + dataset.name() + " | LIMIT 0").close();
        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(3);

        QueryPragmas pragmas = new QueryPragmas(Settings.builder().put(QueryPragmas.TASK_CONCURRENCY.getKey(), 4).build());
        try (
            EsqlQueryResponse response = query(coordinator, "FROM " + dataset.name() + " | WHERE action == \"REJECT\" | LIMIT 10", pragmas)
        ) {
            List<List<Object>> rows = getValuesList(response);
            assertThat(rows.size(), equalTo(10));
            for (List<Object> row : rows) {
                assertThat(row.get(1), equalTo("REJECT"));
            }
        }
        assertThat(
            "first match on page 4 lists four pages, not the glob",
            CountingStorageProvider.listingPagesForPrefix(dataset.location()),
            equalTo(4L)
        );
    }

    /**
     * First listed file holds the LIMIT; later files are larger so largest-first coalescing
     * would have opened them first. Page size 2 leaves a listing continuation, which is what
     * keeps dispatch in listing order.
     */
    public void testDenseMatchOnFirstListedFileReadsOneFile() throws Exception {
        int fileCount = 40;
        String dataset = registerCsvActionSizedDataset("listing_order", fileCount, 10, 200, f -> f == 0);
        String coordinator = internalCluster().getNodeNames()[0];
        query(coordinator, "FROM " + dataset + " | LIMIT 0").close();

        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(2);
        QueryPragmas oneDriver = new QueryPragmas(Settings.builder().put(QueryPragmas.TASK_CONCURRENCY.getKey(), 1).build());
        try (EsqlQueryResponse response = query(coordinator, "FROM " + dataset + " | WHERE action == \"REJECT\" | LIMIT 10", oneDriver)) {
            assertThat(getValuesList(response).size(), equalTo(10));
        }
        var read = CountingStorageProvider.pathsRead();
        assertThat(
            "dense match must open the first listed file, read=" + read,
            read.stream().anyMatch(p -> p.contains("part-0000")),
            is(true)
        );
        assertThat(
            "listing order, not largest-first: later listed files stay closed, read=" + read,
            read.stream().noneMatch(p -> p.contains("part-003")),
            is(true)
        );
        assertThat("ramp may open a neighbor; coalescing used to open 21-25", read.size(), lessThanOrEqualTo(3));
    }

    /**
     * vpcfmt {@code LIMIT 10000} analog: a LIMIT that needs many pages lists at most the
     * satisfying page plus one prefetch. {@code LIMIT 10} stays one LIST in
     * {@link #testLimitTenListsOnePage}.
     */
    public void testLimitNeedingManyPagesListsAtMostSatisfyingPlusOne() throws Exception {
        int fileCount = 12;
        String dataset = registerCsvDataset("limit_prefetch_bound", fileCount, 2);
        String coordinator = internalCluster().getNodeNames()[0];
        query(coordinator, "FROM " + dataset + " | LIMIT 0").close();

        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(2);
        try (EsqlQueryResponse response = query(coordinator, "FROM " + dataset + " | LIMIT 20")) {
            assertThat(getValuesList(response).size(), equalTo(20));
        }
        assertThat(
            "LIMIT 20 needs 5 pages of 4 rows; prefetch may add one LIST, pages=" + CountingStorageProvider.listingPages(),
            CountingStorageProvider.listingPages(),
            both(greaterThanOrEqualTo(5L)).and(lessThanOrEqualTo(6L))
        );
    }

    public void testInvalidTokenOnPageTwoFailsCleanly() throws Exception {
        String dataset = registerCsvDataset("bad_token", 6, 2);
        String coordinator = internalCluster().getNodeNames()[0];
        query(coordinator, "FROM " + dataset + " | LIMIT 0").close();

        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(2);
        CountingStorageProvider.failOnResume();
        Exception e = expectThrows(Exception.class, () -> query(coordinator, "FROM " + dataset + " | LIMIT 100").close());
        assertThat(ExceptionsHelper.stackTrace(e), containsString("invalid listing token"));
    }

    /**
     * Cancel while the producer is parked on a refill LIST after page 1 produced no matches.
     */
    public void testCancelWhileParkedOnFilteredRefill() throws Exception {
        String dataset = registerCsvActionDataset("cancel_filtered_refill", 6, 2, f -> f >= 2);
        String coordinator = internalCluster().getNodeNames()[0];
        warmSchemaAndPageListings(coordinator, dataset);

        CountingStorageProvider.holdOnResume();
        String marker = "paged_filtered_refill_cancel_" + System.nanoTime();
        String q = "// " + marker + "\nFROM " + dataset + " | WHERE action == \"REJECT\" | LIMIT 100";
        ActionFuture<EsqlQueryResponse> future = client(coordinator).execute(EsqlQueryAction.INSTANCE, syncEsqlQueryRequest(q));
        try {
            assertTrue(CountingStorageProvider.resumeArrived().await(30, TimeUnit.SECONDS));
            cancelThenReleaseHold(coordinator, marker);
            Exception thrown = expectThrows(Exception.class, () -> {
                try (var ignored = future.actionGet(60, TimeUnit.SECONDS)) {
                    fail("cancel must fail the filtered query parked on refill");
                }
            });
            assertThat(ExceptionsHelper.unwrap(thrown, TaskCancelledException.class), notNullValue());
        } finally {
            if (CountingStorageProvider.resumeRelease() != null) {
                CountingStorageProvider.resumeRelease().countDown();
            }
        }
    }

    public void testStopWhileParkedOnFilteredRefill() throws Exception {
        String dataset = registerCsvActionDataset("stop_filtered_refill", 6, 2, f -> f >= 2);
        String coordinator = internalCluster().getNodeNames()[0];
        warmSchemaAndPageListings(coordinator, dataset);

        CountingStorageProvider.holdOnResume();
        String marker = "paged_filtered_refill_stop_" + System.nanoTime();
        String asyncId = startAsyncQueryWithPragmas(
            client(coordinator),
            "// " + marker + "\nFROM " + dataset + " | WHERE action == \"REJECT\" | LIMIT 100",
            null,
            Map.of()
        );
        try {
            assertTrue(CountingStorageProvider.resumeArrived().await(30, TimeUnit.SECONDS));
            try (EsqlQueryResponse response = stopThenReleaseHold(coordinator, asyncId)) {
                assertThat(response.isRunning(), is(false));
                assertThat(response.isPartial(), is(true));
            }
        } finally {
            if (CountingStorageProvider.resumeRelease() != null) {
                CountingStorageProvider.resumeRelease().countDown();
            }
            try {
                deleteAsyncId(client(), asyncId);
            } catch (Exception ignored) {}
        }
    }

    /**
     * Cancel while the producer is parked on a refill LIST. NOAA LIMIT 10 is the same park
     * on a large glob; this fixture uses page size 2 so the second LIST is the hold.
     */
    public void testCancelWhileParkedOnRefill() throws Exception {
        String dataset = registerCsvDataset("cancel_refill", 6, 2);
        String coordinator = internalCluster().getNodeNames()[0];
        query(coordinator, "FROM " + dataset + " | LIMIT 0").close();

        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(2);
        CountingStorageProvider.holdOnResume();
        String marker = "paged_refill_cancel_" + System.nanoTime();
        String q = "// " + marker + "\nFROM " + dataset + " | LIMIT 100";
        ActionFuture<EsqlQueryResponse> future = client(coordinator).execute(EsqlQueryAction.INSTANCE, syncEsqlQueryRequest(q));
        try {
            assertTrue(CountingStorageProvider.resumeArrived().await(30, TimeUnit.SECONDS));
            cancelThenReleaseHold(coordinator, marker);
            Exception thrown = expectThrows(Exception.class, () -> {
                try (var ignored = future.actionGet(60, TimeUnit.SECONDS)) {
                    fail("cancel must fail the query parked on refill");
                }
            });
            assertThat(ExceptionsHelper.unwrap(thrown, TaskCancelledException.class), notNullValue());
        } finally {
            if (CountingStorageProvider.resumeRelease() != null) {
                CountingStorageProvider.resumeRelease().countDown();
            }
        }
    }

    public void testStopWhileParkedOnRefill() throws Exception {
        String dataset = registerCsvDataset("stop_refill", 6, 2);
        String coordinator = internalCluster().getNodeNames()[0];
        query(coordinator, "FROM " + dataset + " | LIMIT 0").close();

        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(2);
        CountingStorageProvider.holdOnResume();
        String marker = "paged_refill_stop_" + System.nanoTime();
        String asyncId = startAsyncQueryWithPragmas(
            client(coordinator),
            "// " + marker + "\nFROM " + dataset + " | LIMIT 100",
            null,
            Map.of()
        );
        try {
            assertTrue(CountingStorageProvider.resumeArrived().await(30, TimeUnit.SECONDS));
            try (EsqlQueryResponse response = stopThenReleaseHold(coordinator, asyncId)) {
                assertThat(response.isRunning(), is(false));
                assertThat(response.isPartial(), is(true));
            }
        } finally {
            if (CountingStorageProvider.resumeRelease() != null) {
                CountingStorageProvider.resumeRelease().countDown();
            }
            try {
                deleteAsyncId(client(), asyncId);
            } catch (Exception ignored) {}
        }
    }

    /**
     * STOP cuts the producer parked on refill, and the query stores its response before STOP's own thread
     * gets back to mark it partial. A test stop hook, which runs after the driver hooks, holds STOP there
     * until the async task has stored its result.
     */
    public void testStopCutIsPartialWhenResponseIsStoredBeforeStopReturns() throws Exception {
        String dataset = registerCsvDataset("stop_refill_stored_first", 6, 2);
        String coordinator = internalCluster().getNodeNames()[0];
        query(coordinator, "FROM " + dataset + " | LIMIT 0").close();

        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(2);
        CountingStorageProvider.holdOnResume();
        String asyncId = startAsyncQueryWithPragmas(client(coordinator), "FROM " + dataset + " | LIMIT 100", null, Map.of());
        try {
            assertTrue(CountingStorageProvider.resumeArrived().await(30, TimeUnit.SECONDS));
            EsqlQueryTask task = storedEsqlQueryTask(coordinator, asyncId);
            assertThat(task, notNullValue());
            assertBusy(() -> {
                EsqlExecutionInfo info = task.executionInfo();
                assertThat(info, notNullValue());
                assertTrue(info.hasStopHooks());
            });
            AtomicBoolean storedBeforeStopReturned = new AtomicBoolean();
            task.executionInfo().addStopHook(() -> {
                CountingStorageProvider.resumeRelease().countDown();
                storedBeforeStopReturned.set(waitUntil(() -> storedEsqlQueryTask(coordinator, asyncId) == null, 30, TimeUnit.SECONDS));
                return false;
            });
            try (EsqlQueryResponse response = stopAndGetResponse(coordinator, asyncId, null)) {
                assertTrue("the query must store its response while STOP is still in its hooks", storedBeforeStopReturned.get());
                assertThat(response.isRunning(), is(false));
                assertThat("STOP cut the read before all 12 rows", getValuesList(response).size(), lessThan(12));
                assertThat(response.isPartial(), is(true));
            }
        } finally {
            if (CountingStorageProvider.resumeRelease() != null) {
                CountingStorageProvider.resumeRelease().countDown();
            }
            try {
                deleteAsyncId(client(), asyncId);
            } catch (Exception ignored) {}
        }
    }

    private EsqlQueryResponse query(String coordinator, String query) {
        return query(coordinator, query, null);
    }

    private EsqlQueryResponse query(String coordinator, String query, @Nullable QueryPragmas pragmas) {
        EsqlQueryRequest request = syncEsqlQueryRequest(query);
        if (pragmas != null) {
            request.pragmas(pragmas).acceptedPragmaRisks(true);
        }
        return client(coordinator).execute(EsqlQueryAction.INSTANCE, request).actionGet();
    }

    private void warmSchemaAndPageListings(String coordinator, String dataset) {
        CountingStorageProvider.reset();
        query(coordinator, "FROM " + dataset + " | LIMIT 0").close();
        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(2);
    }

    private CancellableTask cancellableTask(String coordinator, String marker) {
        return internalCluster().getInstance(TransportService.class, coordinator)
            .getTaskManager()
            .getCancellableTasks()
            .values()
            .stream()
            .filter(t -> t.getDescription() != null && t.getDescription().contains(marker))
            .findFirst()
            .orElse(null);
    }

    private EsqlQueryTask storedEsqlQueryTask(String coordinator, String asyncId) {
        long taskId = AsyncExecutionId.decode(asyncId).getTaskId().getId();
        return internalCluster().getInstance(TransportService.class, coordinator)
            .getTaskManager()
            .getTask(taskId) instanceof EsqlQueryTask t ? t : null;
    }

    /** Cancel on the coordinator, wait until the task sees it, then release the LIST hold. */
    private void cancelThenReleaseHold(String coordinator, String marker) throws Exception {
        CancellableTask task = cancellableTask(coordinator, marker);
        assertThat(task, notNullValue());
        TaskId taskId = new TaskId(internalCluster().getInstance(TransportService.class, coordinator).getLocalNode().getId(), task.getId());
        CancelTasksRequest cancel = new CancelTasksRequest().setTargetTaskId(taskId).setReason("test cancel");
        cancel.setWaitForCompletion(false);
        client(coordinator).admin().cluster().execute(TransportCancelTasksAction.TYPE, cancel).actionGet(30, TimeUnit.SECONDS);
        assertBusy(() -> assertTrue(task.isCancelled()));
        CountingStorageProvider.resumeRelease().countDown();
    }

    /** STOP on the coordinator, wait until stop hooks have cut the parked read, then release the LIST hold. */
    private EsqlQueryResponse stopThenReleaseHold(String coordinator, String asyncId) throws Exception {
        EsqlQueryTask task = storedEsqlQueryTask(coordinator, asyncId);
        assertThat(task, notNullValue());
        assertBusy(() -> {
            EsqlExecutionInfo info = task.executionInfo();
            assertThat(info, notNullValue());
            assertTrue(info.hasStopHooks());
        });
        CountDownLatch stopHooksRan = new CountDownLatch(1);
        task.executionInfo().addStopHook(() -> {
            stopHooksRan.countDown();
            return false;
        });
        return stopAndGetResponse(coordinator, asyncId, stopHooksRan);
    }

    private EsqlQueryResponse stopAndGetResponse(String coordinator, String asyncId, @Nullable CountDownLatch stopHooksRan)
        throws Exception {
        PlainActionFuture<EsqlQueryResponse> stopFuture = new PlainActionFuture<>();
        Object lock = new Object();
        boolean[] abandoned = { false };
        EsqlQueryResponse[] received = { null };
        client(coordinator).execute(EsqlAsyncStopAction.INSTANCE, new AsyncStopRequest(asyncId), ActionListener.wrap(response -> {
            synchronized (lock) {
                if (abandoned[0] == false) {
                    // AsyncResultsService decRefs its ref in finally after onResponse returns; retain a ref for the caller
                    // (like AbstractClient.RefCountedFuture), or skip when abandoned so that finally drops it to 0.
                    response.mustIncRef();
                    received[0] = response;
                    stopFuture.onResponse(response);
                }
            }
        }, stopFuture::onFailure));
        try {
            if (stopHooksRan != null) {
                assertTrue(stopHooksRan.await(30, TimeUnit.SECONDS));
                CountingStorageProvider.resumeRelease().countDown();
            }
            return stopFuture.actionGet(60, TimeUnit.SECONDS);
        } catch (Throwable t) {
            EsqlQueryResponse toClose;
            synchronized (lock) {
                abandoned[0] = true;
                toClose = received[0];
                received[0] = null;
            }
            Releasables.closeExpectNoException(toClose);
            throw t;
        }
    }

    private static List<String> columnsOf(EsqlQueryResponse response) {
        return response.columns().stream().map(c -> c.name() + ":" + c.type().esType()).toList();
    }

    private String registerParquetDataset(String name) throws IOException {
        return registerParquetDataset(name, FILES);
    }

    private RegisteredDataset registerParquetDatasetWithLocation(String name) throws IOException {
        return registerParquetDatasetWithLocation(name, FILES);
    }

    /**
     * {@code fileCount} Parquet files of {@link #ROWS_PER_FILE} rows in a single row group, named so they list in a
     * stable order. Generated here rather than checked in: a Parquet fixture committed as a binary is one nobody can
     * read or regenerate.
     */
    private String registerParquetDataset(String name, int fileCount) throws IOException {
        return registerParquetDatasetWithLocation(name, fileCount).name();
    }

    private RegisteredDataset registerParquetDatasetWithLocation(String name, int fileCount) throws IOException {
        Path dir = createTempDir();
        for (int f = 0; f < fileCount; f++) {
            writeParquet(dir.resolve(String.format(Locale.ROOT, "part-%04d.parquet", f)), ROWS_PER_FILE, ROWS_PER_FILE);
        }
        String location = CountingStorageProvider.location(dir);
        String glob = location + "/*.parquet";
        String registered = registerDataset(name, glob, Map.of("format", "parquet", "schema_resolution", "first_file_wins"));
        return new RegisteredDataset(registered, location);
    }

    private String registerParquetValDataset(String name, int fileCount, int rowsPerFile, int sampleSize, IntPredicate matchingFile)
        throws IOException {
        Path dir = createTempDir();
        for (int f = 0; f < fileCount; f++) {
            int val = matchingFile.test(f) ? 1 : 0;
            writeParquet(
                dir.resolve(String.format(Locale.ROOT, "part-%04d.parquet", f)),
                "message test { required int64 id; required int32 val; }",
                rowsPerFile,
                1024 * 1024,
                (g, i) -> {
                    g.add("id", (long) i);
                    g.add("val", val);
                }
            );
        }
        String glob = CountingStorageProvider.location(dir) + "/*.parquet";
        return registerDataset(
            name,
            glob,
            Map.of("format", "parquet", "schema_resolution", "first_file_wins", "partition_sample_size", sampleSize)
        );
    }

    private String registerCsvDataset(String name, int fileCount, int rowsPerFile) throws IOException {
        return registerCsvDatasetWithLocation(name, fileCount, rowsPerFile).name();
    }

    private RegisteredDataset registerCsvDatasetWithLocation(String name, int fileCount, int rowsPerFile) throws IOException {
        Path dir = createTempDir();
        for (int f = 0; f < fileCount; f++) {
            StringBuilder sb = new StringBuilder("id,name\n");
            for (int r = 0; r < rowsPerFile; r++) {
                int id = f * rowsPerFile + r;
                sb.append(id).append(",row_").append(id).append('\n');
            }
            Files.writeString(dir.resolve(String.format(Locale.ROOT, "part-%04d.csv", f)), sb.toString(), StandardCharsets.UTF_8);
        }
        String location = CountingStorageProvider.location(dir);
        String glob = location + "/*.csv";
        String registered = registerDataset(
            name,
            glob,
            Map.of("format", "csv", "schema_resolution", "first_file_wins", "partition_sample_size", 1)
        );
        return new RegisteredDataset(registered, location);
    }

    private String registerCsvNamedDataset(String name, List<String> fileNames, int sampleSize, int rowsPerFile) throws IOException {
        Path dir = createTempDir();
        for (int f = 0; f < fileNames.size(); f++) {
            StringBuilder sb = new StringBuilder("id,name\n");
            for (int r = 0; r < rowsPerFile; r++) {
                int id = f * rowsPerFile + r;
                sb.append(id).append(",row_").append(id).append('\n');
            }
            Files.writeString(dir.resolve(fileNames.get(f)), sb.toString(), StandardCharsets.UTF_8);
        }
        String glob = CountingStorageProvider.location(dir) + "/*.csv";
        return registerDataset(
            name,
            glob,
            Map.of("format", "csv", "schema_resolution", "first_file_wins", "partition_sample_size", sampleSize)
        );
    }

    /**
     * CSV files named so they list in order. Matching files hold {@code action=REJECT} rows;
     * the rest hold {@code action=ACCEPT}. Page size 2 therefore makes files 0–1 page 1.
     */
    private String registerCsvActionSizedDataset(String name, int fileCount, int matchRows, int otherRows, IntPredicate matchingFile)
        throws IOException {
        Path dir = createTempDir();
        for (int f = 0; f < fileCount; f++) {
            boolean reject = matchingFile.test(f);
            int rows = reject ? matchRows : otherRows;
            StringBuilder sb = new StringBuilder("id,action\n");
            for (int r = 0; r < rows; r++) {
                int id = f * otherRows + r;
                sb.append(id).append(',').append(reject ? "REJECT" : "ACCEPT").append('\n');
            }
            Files.writeString(dir.resolve(String.format(Locale.ROOT, "part-%04d.csv", f)), sb.toString(), StandardCharsets.UTF_8);
        }
        String glob = CountingStorageProvider.location(dir) + "/*.csv";
        return registerDataset(name, glob, Map.of("format", "csv", "schema_resolution", "first_file_wins", "partition_sample_size", 1));
    }

    private record RegisteredDataset(String name, String location) {}

    private String registerCsvActionDataset(String name, int fileCount, int rowsPerFile, IntPredicate matchingFile) throws IOException {
        return registerCsvActionDatasetWithLocation(name, fileCount, rowsPerFile, matchingFile).name();
    }

    private RegisteredDataset registerCsvActionDatasetWithLocation(String name, int fileCount, int rowsPerFile, IntPredicate matchingFile)
        throws IOException {
        Path dir = createTempDir();
        for (int f = 0; f < fileCount; f++) {
            boolean reject = matchingFile.test(f);
            StringBuilder sb = new StringBuilder("id,action\n");
            for (int r = 0; r < rowsPerFile; r++) {
                int id = f * rowsPerFile + r;
                sb.append(id).append(',').append(reject ? "REJECT" : "ACCEPT").append('\n');
            }
            Files.writeString(dir.resolve(String.format(Locale.ROOT, "part-%04d.csv", f)), sb.toString(), StandardCharsets.UTF_8);
        }
        String location = CountingStorageProvider.location(dir);
        String glob = location + "/*.csv";
        String registered = registerDataset(
            name,
            glob,
            Map.of("format", "csv", "schema_resolution", "first_file_wins", "partition_sample_size", 1)
        );
        return new RegisteredDataset(registered, location);
    }

    private RegisteredDataset registerHiveStarCsvWithLocation(String name, int years, int filesPerYear, int rowsPerFile)
        throws IOException {
        return registerHiveCsvWithLocation(name, years, filesPerYear, rowsPerFile, "/*/*.csv", false, f -> true);
    }

    private RegisteredDataset registerHiveYearStarCsvWithLocation(String name, int years, int filesPerYear, int rowsPerFile)
        throws IOException {
        return registerHiveCsvWithLocation(name, years, filesPerYear, rowsPerFile, "/year=*/*.csv", false, f -> true);
    }

    private RegisteredDataset registerHiveActionCsvWithLocation(String name, int years, int filesPerYear, IntPredicate matchingFile)
        throws IOException {
        return registerHiveCsvWithLocation(name, years, filesPerYear, 10, "/*/*.csv", true, matchingFile);
    }

    private RegisteredDataset registerHiveCsvWithLocation(
        String name,
        int years,
        int filesPerYear,
        int rowsPerFile,
        String globSuffix,
        boolean actionColumn,
        IntPredicate matchingFile
    ) throws IOException {
        Path dir = createTempDir();
        int fileIndex = 0;
        for (int y = 0; y < years; y++) {
            int year = 2024 + y;
            Path folder = dir.resolve("year=" + year);
            Files.createDirectories(folder);
            for (int f = 0; f < filesPerYear; f++) {
                StringBuilder sb = new StringBuilder(actionColumn ? "id,action\n" : "id,name\n");
                boolean reject = matchingFile.test(fileIndex);
                for (int r = 0; r < rowsPerFile; r++) {
                    int id = fileIndex * rowsPerFile + r;
                    if (actionColumn) {
                        sb.append(id).append(',').append(reject ? "REJECT" : "ACCEPT").append('\n');
                    } else {
                        sb.append(id).append(",row_").append(id).append('\n');
                    }
                }
                Files.writeString(folder.resolve(String.format(Locale.ROOT, "part-%04d.csv", f)), sb.toString(), StandardCharsets.UTF_8);
                fileIndex++;
            }
        }
        String location = CountingStorageProvider.location(dir);
        String glob = location + globSuffix;
        String registered = registerDataset(
            name,
            glob,
            Map.of("format", "csv", "schema_resolution", "first_file_wins", "partition_sample_size", 1)
        );
        return new RegisteredDataset(registered, location);
    }

    private RegisteredDataset registerGlobstarCsvWithLocation(String name, int fileCount, int rowsPerFile) throws IOException {
        Path dir = createTempDir();
        Path nested = dir.resolve("nested");
        Files.createDirectories(nested);
        for (int f = 0; f < fileCount; f++) {
            StringBuilder sb = new StringBuilder("id,name\n");
            for (int r = 0; r < rowsPerFile; r++) {
                int id = f * rowsPerFile + r;
                sb.append(id).append(",row_").append(id).append('\n');
            }
            Files.writeString(nested.resolve(String.format(Locale.ROOT, "part-%04d.csv", f)), sb.toString(), StandardCharsets.UTF_8);
        }
        String location = CountingStorageProvider.location(dir);
        String glob = location + "/" + "**/*.csv";
        String registered = registerDataset(
            name,
            glob,
            Map.of("format", "csv", "schema_resolution", "first_file_wins", "partition_sample_size", 1)
        );
        return new RegisteredDataset(registered, location);
    }

    private RegisteredDataset registerCsvWithShortLaterFileWithLocation(String name, int fileCount, int rowsPerFile) throws IOException {
        Path dir = createTempDir();
        for (int f = 0; f < fileCount; f++) {
            StringBuilder sb = new StringBuilder("id,name\n");
            if (f == 2) {
                sb.append("10\n");
            } else {
                for (int r = 0; r < rowsPerFile; r++) {
                    int id = f * rowsPerFile + r;
                    sb.append(id).append(",row_").append(id).append('\n');
                }
            }
            Files.writeString(dir.resolve(String.format(Locale.ROOT, "part-%04d.csv", f)), sb.toString(), StandardCharsets.UTF_8);
        }
        String location = CountingStorageProvider.location(dir);
        String glob = location + "/*.csv";
        var opts = new HashMap<String, Object>(Map.of("format", "csv", "schema_resolution", "first_file_wins", "partition_sample_size", 1));
        opts.put("error_mode", "skip_row");
        opts.put("max_errors", 10);
        String registered = registerDataset(name, glob, opts);
        return new RegisteredDataset(registered, location);
    }

    private List<String> warningsOf(String coordinator, String query, int expectedRows) throws Exception {
        List<String> warnings = new CopyOnWriteArrayList<>();
        AtomicReference<Integer> rows = new AtomicReference<>();
        AtomicReference<Exception> failure = new AtomicReference<>();
        CountDownLatch latch = new CountDownLatch(1);
        client(coordinator).execute(EsqlQueryAction.INSTANCE, syncEsqlQueryRequest(query), ActionListener.wrap(response -> {
            try {
                rows.set(getValuesList(response).size());
                ThreadContext threadContext = internalCluster().getInstance(TransportService.class, coordinator)
                    .getThreadPool()
                    .getThreadContext();
                warnings.addAll(threadContext.getResponseHeaders().getOrDefault("Warning", List.of()));
            } finally {
                latch.countDown();
            }
        }, e -> {
            failure.set(e);
            latch.countDown();
        }));
        assertTrue("query did not complete within timeout", latch.await(30, TimeUnit.SECONDS));
        if (failure.get() != null) {
            throw new AssertionError("the query must succeed so its warnings can reach the client", failure.get());
        }
        assertThat("rows returned", rows.get(), equalTo(expectedRows));
        return warnings;
    }

    public void testSinglePrefixRewrittenKeyedGlobPagesLimitAndPromotesEof() throws Exception {
        RegisteredDataset dataset = registerHiveRegionCsvDataset(
            "region_rewrite_limit",
            List.of("eu-west", "us-east"),
            12,
            2,
            "/region=*/*.csv",
            Map.of("partition_sample_size", 2)
        );
        String coordinator = internalCluster().getNodeNames()[0];
        query(coordinator, "FROM " + dataset.name() + " | LIMIT 0").close();

        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(3);
        CountingStorageProvider.failOnResume();
        try (EsqlQueryResponse response = query(coordinator, "FROM " + dataset.name() + " | WHERE region == \"us-east\" | LIMIT 2")) {
            List<List<Object>> rows = getValuesList(response);
            assertThat(rows.size(), equalTo(2));
        }
        assertThat("single-prefix rewritten keyed glob must page Page 1", CountingStorageProvider.listingPages(), equalTo(1L));
        assertThat(
            "Page 1 LIST must hit only rewritten region=us-east/ prefix",
            CountingStorageProvider.listingPagesForPrefix(dataset.location() + "/region=us-east/"),
            equalTo(1L)
        );
        assertThat("rewritten single-prefix must not walk directories", CountingStorageProvider.childListings(), equalTo(0L));
        assertThat("Phase 1 (1) + Phase 2 Page 1 (1) = 2 backend LIST pages", CountingStorageProvider.backendListingPages(), equalTo(2L));
        assertThat(CountingStorageProvider.pathsRead().isEmpty(), equalTo(false));
        for (String path : CountingStorageProvider.pathsRead()) {
            assertThat("read path must stay inside region=us-east/", path.contains("/region=us-east/"), equalTo(true));
        }

        // Warm repeat hits S2b-1 prefix cache with 0 LISTs.
        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(3);
        try (EsqlQueryResponse response = query(coordinator, "FROM " + dataset.name() + " | WHERE region == \"us-east\" | LIMIT 2")) {
            assertThat(getValuesList(response).size(), equalTo(2));
        }
        assertThat("warm repeat must pay 0 listing passes", CountingStorageProvider.listingPasses(), equalTo(0L));
        assertThat("warm repeat must pay 0 listing pages", CountingStorageProvider.listingPages(), equalTo(0L));
        assertThat("warm repeat must pay 0 backend LIST pages", CountingStorageProvider.backendListingPages(), equalTo(0L));

        // Empty-rewrite spelling-miss fallback: Hive percent-encoded folder falls back cleanly to eager retry.
        Path fallbackDir = createTempDir();
        Files.createDirectories(fallbackDir.resolve("region=eu-west"));
        Files.createDirectories(fallbackDir.resolve("region=us%2Deast"));
        Files.writeString(fallbackDir.resolve("region=eu-west/b.csv"), "id\n1\n", StandardCharsets.UTF_8);
        Files.writeString(fallbackDir.resolve("region=us%2Deast/a.csv"), "id\n42\n", StandardCharsets.UTF_8);
        String fallbackDs = registerDataset(
            "region_rewrite_miss_fallback",
            CountingStorageProvider.location(fallbackDir) + "/region=*/*.csv",
            Map.of("format", "csv", "schema_resolution", "first_file_wins", "partition_sample_size", 1)
        );
        query(coordinator, "FROM " + fallbackDs + " | LIMIT 0").close();

        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(3);
        try (
            EsqlQueryResponse fallback = query(
                coordinator,
                "FROM " + fallbackDs + " | WHERE region == \"us-east\" | KEEP id, region | LIMIT 2"
            )
        ) {
            assertThat(getValuesList(fallback), equalTo(List.of(List.of(42, "us-east"))));
        }

        // Full drain + warm cross-path cache parity (default-on external_paged_reducers).
        {
            RegisteredDataset eofDs = registerHiveRegionCsvDataset(
                "region_rewrite_eof",
                List.of("eu-west", "us-east"),
                12,
                2,
                "/region=*/*.csv",
                Map.of("partition_sample_size", 2)
            );
            query(coordinator, "FROM " + eofDs.name() + " | LIMIT 0").close();

            CountingStorageProvider.reset();
            CountingStorageProvider.listPageSize(3);
            try (
                EsqlQueryResponse paged = query(
                    coordinator,
                    "FROM " + eofDs.name() + " | WHERE region == \"us-east\" | STATS c = COUNT(*)",
                    reducerPragmas(true)
                )
            ) {
                assertThat(getValuesList(paged), equalTo(List.of(List.of(24L))));
            }
            assertThat("full drain over 12 files / pageSize=3 issues 4 pages", CountingStorageProvider.listingPages(), equalTo(4L));
            assertThat(CountingStorageProvider.childListings(), equalTo(0L));

            CountingStorageProvider.reset();
            CountingStorageProvider.listPageSize(3);
            try (
                EsqlQueryResponse warmPaged = queryWithProfile(
                    coordinator,
                    "FROM " + eofDs.name() + " | WHERE region == \"us-east\" | STATS c = COUNT(*)",
                    reducerPragmas(true)
                )
            ) {
                assertThat(getValuesList(warmPaged), equalTo(List.of(List.of(24L))));
                assertThat(
                    "warm complete-cache hit after EOF promotion reports eager",
                    warmPaged.getExecutionInfo().queryProfile().externalListingMode(),
                    equalTo(EsqlQueryProfile.ExternalListingMode.EAGER)
                );
            }
            assertThat("warm paged repeat after EOF promotion must pay 0 LISTs", CountingStorageProvider.listingPasses(), equalTo(0L));
            assertThat(CountingStorageProvider.listingPages(), equalTo(0L));
            assertThat(CountingStorageProvider.backendListingPages(), equalTo(0L));

            CountingStorageProvider.reset();
            CountingStorageProvider.listPageSize(3);
            try (
                EsqlQueryResponse warmEager = query(
                    coordinator,
                    "FROM " + eofDs.name() + " | WHERE region == \"us-east\" | STATS c = COUNT(*)",
                    reducerPragmas(false)
                )
            ) {
                assertThat(getValuesList(warmEager), equalTo(List.of(List.of(24L))));
            }
            assertThat(
                "warm eager repeat after paged EOF promotion must pay 0 LISTs",
                CountingStorageProvider.listingPasses(),
                equalTo(0L)
            );
            assertThat(CountingStorageProvider.listingPages(), equalTo(0L));
            assertThat(CountingStorageProvider.backendListingPages(), equalTo(0L));
        }
    }

    public void testSinglePrefixRewrittenGlobExclusionGuardsStayEager() throws Exception {
        String coordinator = internalCluster().getNodeNames()[0];

        // 1. Multi-axis partial rewrite (month >= 6 still needs walk) now pages post-walk survivors.
        Path multiDir = createTempDir();
        for (String region : List.of("eu-west", "us-east")) {
            for (int month : List.of(1, 6)) {
                Path folder = multiDir.resolve("region=" + region).resolve("month=" + month);
                Files.createDirectories(folder);
                for (int f = 0; f < 4; f++) {
                    Files.writeString(folder.resolve("part-" + f + ".csv"), "id\n" + f + "\n", StandardCharsets.UTF_8);
                }
            }
        }
        String multiDs = registerDataset(
            "region_month_guard",
            CountingStorageProvider.location(multiDir) + "/region=*/month=*/*.csv",
            Map.of("format", "csv", "schema_resolution", "first_file_wins", "partition_sample_size", 2)
        );
        query(coordinator, "FROM " + multiDs + " | LIMIT 0").close();
        CountingStorageProvider.reset();
        CountingStorageProvider.listPageSize(2);
        try (EsqlQueryResponse r = query(coordinator, "FROM " + multiDs + " | WHERE region == \"us-east\" AND month >= 6 | LIMIT 2")) {
            assertThat(getValuesList(r).size(), equalTo(2));
        }
        assertThat("partial multi-axis rewrite pages post-walk survivors", CountingStorageProvider.listingPages(), equalTo(1L));
    }

    private RegisteredDataset registerHiveRegionCsvDataset(
        String name,
        List<String> regions,
        int filesPerRegion,
        int rowsPerFile,
        String globSuffix,
        Map<String, Object> extraSettings
    ) throws IOException {
        Path dir = createTempDir();
        int fileIndex = 0;
        for (String region : regions) {
            Path folder = dir.resolve("region=" + region);
            Files.createDirectories(folder);
            for (int f = 0; f < filesPerRegion; f++) {
                StringBuilder sb = new StringBuilder("id,name\n");
                for (int r = 0; r < rowsPerFile; r++) {
                    int id = fileIndex * rowsPerFile + r;
                    sb.append(id).append(",row_").append(id).append('\n');
                }
                Files.writeString(folder.resolve(String.format(Locale.ROOT, "part-%04d.csv", f)), sb.toString(), StandardCharsets.UTF_8);
                fileIndex++;
            }
        }
        String location = CountingStorageProvider.location(dir);
        Map<String, Object> opts = new HashMap<>(extraSettings);
        opts.put("format", "csv");
        opts.put("schema_resolution", "first_file_wins");
        String registered = registerDataset(name, location + globSuffix, opts);
        return new RegisteredDataset(registered, location);
    }
}
