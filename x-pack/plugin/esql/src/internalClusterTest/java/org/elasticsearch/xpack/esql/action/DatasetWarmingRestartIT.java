/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import fixture.s3.BlobEntry;
import fixture.s3.S3ConsistencyModel;
import fixture.s3.S3HttpHandler;

import com.sun.net.httpserver.HttpServer;

import org.apache.parquet.conf.PlainParquetConfiguration;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.elasticsearch.cluster.metadata.DatasetFieldMapping;
import org.elasticsearch.cluster.metadata.DatasetMapping;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.SuppressForbidden;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.test.InternalTestCluster;
import org.elasticsearch.xpack.esql.datasource.nettycommons.NettyCommonsPlugin;
import org.elasticsearch.xpack.esql.datasource.parquet.ParquetDataSourcePlugin;
import org.elasticsearch.xpack.esql.datasource.parquet.ParquetReaderStatus;
import org.elasticsearch.xpack.esql.datasource.s3.S3DataSourcePlugin;
import org.elasticsearch.xpack.esql.datasources.AsyncExternalSourceOperator;
import org.elasticsearch.xpack.esql.datasources.DataSourceModule;
import org.elasticsearch.xpack.esql.datasources.DatasetWarmingService;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceSettings;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalSourceCacheSettings;
import org.elasticsearch.xpack.esql.datasources.dataset.PutDatasetAction;
import org.elasticsearch.xpack.esql.datasources.datasource.PutDataSourceAction;
import org.elasticsearch.xpack.esql.datasources.datasource.TestEncryptionServicePlugin;
import org.elasticsearch.xpack.esql.datasources.spi.DataSourceUsageAccumulator;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.instanceOf;

/**
 * End-to-end integration tests verifying that background cache warming persists recent-use hints
 * across node restarts and warms only hinted datasets/URIs (leaving un-hinted datasets cold),
 * delivering zero cold LIST or footer GET requests on subsequent post-restart queries.
 */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST, numDataNodes = 1, numClientNodes = 0, supportsDedicatedMasters = false)
@SuppressForbidden(reason = "uses HttpServer for local S3 fixture")
public class DatasetWarmingRestartIT extends AbstractEsqlIntegTestCase {

    private static final TimeValue TIMEOUT = TimeValue.timeValueSeconds(30);
    private static final String BUCKET = "warming-restart-bucket";
    private static final String DATASOURCE_NAME = "s3_warm_ds";
    private static final int DATASET_COUNT = 20;
    private static final int ROWS_PER_FILE = 20;
    private static final long EXPECTED_VALUE_SUM = ROWS_PER_FILE * (ROWS_PER_FILE - 1L) / 2L * 10L;

    private static HttpServer s3Server;
    private static int s3Port;
    private static volatile long parquetFileLength;
    private static volatile long wideParquetFileLength;
    private static final ConcurrentHashMap<String, AtomicInteger> s3AnyMethodByPrefix = new ConcurrentHashMap<>();
    private static final ConcurrentHashMap<String, AtomicInteger> s3ListByPrefix = new ConcurrentHashMap<>();
    private static final ConcurrentHashMap<String, AtomicInteger> s3FooterGetByKey = new ConcurrentHashMap<>();
    private static final ConcurrentHashMap<String, AtomicInteger> s3DataGetByKey = new ConcurrentHashMap<>();

    @BeforeClass
    public static void startS3Server() throws Exception {
        S3HttpHandler s3Handler = new S3HttpHandler(BUCKET, S3ConsistencyModel.STRONG_MPUS);
        byte[] parquetBytes = buildParquetBytes(ROWS_PER_FILE);
        parquetFileLength = parquetBytes.length;
        for (int i = 0; i < DATASET_COUNT; i++) {
            String key = String.format(Locale.ROOT, "/%s/datasets/ds_%02d/part-0.parquet", BUCKET, i);
            s3Handler.blobs().put(key, new BlobEntry(new BytesArray(parquetBytes), "STANDARD"));
        }
        s3Handler.blobs().put("/" + BUCKET + "/adhoc/uri/target.parquet", new BlobEntry(new BytesArray(parquetBytes), "STANDARD"));

        byte[] wideParquetBytes = buildWideParquetBytes(2_000);
        wideParquetFileLength = wideParquetBytes.length;
        s3Handler.blobs().put("/" + BUCKET + "/wide/part-0.parquet", new BlobEntry(new BytesArray(wideParquetBytes), "STANDARD"));

        s3Server = HttpServer.create(new InetSocketAddress(InetAddress.getByName("127.0.0.1"), 0), 0);
        s3Server.createContext("/", exchange -> {
            String method = exchange.getRequestMethod();
            String path = exchange.getRequestURI().getPath();
            String query = exchange.getRequestURI().getRawQuery();
            String logicalPrefix = extractLogicalPrefix(path, query);
            if (logicalPrefix != null) {
                s3AnyMethodByPrefix.computeIfAbsent(logicalPrefix, k -> new AtomicInteger()).incrementAndGet();
            }
            if ("GET".equals(method)) {
                if (query != null && (query.contains("list-type=") || query.contains("prefix="))) {
                    s3ListByPrefix.computeIfAbsent(query, k -> new AtomicInteger()).incrementAndGet();
                } else if (path != null && path.startsWith("/" + BUCKET + "/") && path.length() > ("/" + BUCKET + "/").length()) {
                    String rangeHeader = exchange.getRequestHeaders().getFirst("Range");
                    long expectedLen = path.startsWith("/" + BUCKET + "/wide/") ? wideParquetFileLength : parquetFileLength;
                    if (isFooterRangeGet(rangeHeader, expectedLen)) {
                        s3FooterGetByKey.computeIfAbsent(path, k -> new AtomicInteger()).incrementAndGet();
                    } else {
                        s3DataGetByKey.computeIfAbsent(path, k -> new AtomicInteger()).incrementAndGet();
                    }
                }
            }
            s3Handler.handle(exchange);
        });
        s3Server.start();
        s3Port = s3Server.getAddress().getPort();
    }

    private static String extractLogicalPrefix(String path, String query) {
        String candidate = null;
        if (query != null) {
            for (String param : query.split("&")) {
                if (param.startsWith("prefix=")) {
                    candidate = URLDecoder.decode(param.substring("prefix=".length()), StandardCharsets.UTF_8);
                    break;
                }
            }
        }
        if (candidate == null && path != null && path.startsWith("/" + BUCKET + "/")) {
            candidate = path.substring(("/" + BUCKET + "/").length());
        }
        if (candidate == null) {
            return null;
        }
        if (candidate.startsWith("datasets/")) {
            int slash = candidate.indexOf('/', "datasets/".length());
            return slash > 0 ? candidate.substring(0, slash + 1) : candidate;
        }
        if (candidate.startsWith("adhoc/uri/")) {
            return "adhoc/uri/";
        }
        if (candidate.startsWith("wide/")) {
            return "wide/";
        }
        return candidate;
    }

    private static boolean isFooterRangeGet(String rangeHeader, long fileLen) {
        if (rangeHeader == null || rangeHeader.startsWith("bytes=") == false) {
            return false;
        }
        String spec = rangeHeader.substring("bytes=".length());
        int dash = spec.indexOf('-');
        if (dash <= 0 || dash >= spec.length() - 1) {
            return false;
        }
        long start = Long.parseLong(spec.substring(0, dash));
        long end = Long.parseLong(spec.substring(dash + 1));
        // Tail prefetch / exact footer GET always reads up to the end of the file from offset > 0 (or tail <= 64KiB).
        return end == fileLen - 1L && (start > 0L || fileLen <= ExternalSourceCacheSettings.FOOTER_TAIL_PREFETCH_BYTES);
    }

    @AfterClass
    public static void stopS3Server() {
        if (s3Server != null) {
            s3Server.stop(0);
            s3Server = null;
        }
    }

    @Before
    public void requireCapabilitiesAndResetCounters() {
        assumeTrue("requires esql_external_cache_warming feature flag", ExternalSourceCacheSettings.WARMING_FEATURE_FLAG.isEnabled());
        assumeTrue("requires dataset-in-from-command capability", EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.isEnabled());
        assumeTrue("requires EXTERNAL command capability", EsqlCapabilities.Cap.EXTERNAL_COMMAND.isEnabled());
        resetS3Counters();
    }

    private static void resetS3Counters() {
        s3AnyMethodByPrefix.clear();
        s3ListByPrefix.clear();
        s3FooterGetByKey.clear();
        s3DataGetByKey.clear();
    }

    private static int anyRequestsForPrefix(String prefix) {
        AtomicInteger counter = s3AnyMethodByPrefix.get(prefix);
        return counter == null ? 0 : counter.get();
    }

    private static int totalLists() {
        return s3ListByPrefix.values().stream().mapToInt(AtomicInteger::get).sum();
    }

    private static int footerGetsFor(String key) {
        AtomicInteger counter = s3FooterGetByKey.get(key);
        return counter == null ? 0 : counter.get();
    }

    private static int dataGetsFor(String key) {
        AtomicInteger counter = s3DataGetByKey.get(key);
        return counter == null ? 0 : counter.get();
    }

    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        return Settings.builder()
            .put(ExternalSourceCacheSettings.WARMING_ENABLED.getKey(), true)
            .put(super.nodeSettings(nodeOrdinal, otherSettings))
            .putList(ExternalSourceSettings.ALLOWED_ENDPOINT_HOSTS.getKey(), "127.0.0.1:*", "[::1]:*", "localhost:*")
            .put(otherSettings)
            .build();
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        List<Class<? extends Plugin>> plugins = new ArrayList<>(super.nodePlugins());
        plugins.remove(EsqlPluginWithEnterpriseOrTrialLicense.class);
        plugins.add(AbstractExternalDataSourceIT.EsqlEnterpriseWithDatasourceExtensions.class);
        plugins.add(NettyCommonsPlugin.class);
        plugins.add(S3DataSourcePlugin.class);
        plugins.add(ParquetDataSourcePlugin.class);
        plugins.add(TestEncryptionServicePlugin.class);
        return plugins;
    }

    @Override
    protected QueryPragmas getPragmas() {
        return QueryPragmas.EMPTY;
    }

    public void testWarmingSurvivesRestartWithZeroColdFooterGetsForHintedDatasetsAndUriOnly() throws Exception {
        registerAnonymousS3DataSource();
        for (int i = 0; i < DATASET_COUNT; i++) {
            String dsName = String.format(Locale.ROOT, "ds_%02d", i);
            String uri = String.format(Locale.ROOT, "s3://%s/datasets/ds_%02d/*.parquet", BUCKET, i);
            registerDataset(dsName, uri, null);
        }

        String adhocQuery = "EXTERNAL \"s3://"
            + BUCKET
            + "/adhoc/uri/*.parquet\" WITH {\"auth\": \"anonymous\", \"region\": \"us-east-1\", \"endpoint\": \"http://127.0.0.1:"
            + s3Port
            + "\"}";

        // Query ONLY 2 of the 20 datasets (ds_00, ds_05) plus the 1 ad-hoc URI before restart.
        try (EsqlQueryResponse response = run(syncEsqlQueryRequest("FROM ds_00 | STATS c = COUNT(*)"))) {
            assertThat(getValuesList(response), equalTo(List.of(List.of((long) ROWS_PER_FILE))));
        }
        try (EsqlQueryResponse response = run(syncEsqlQueryRequest("FROM ds_05 | STATS c = COUNT(*)"))) {
            assertThat(getValuesList(response), equalTo(List.of(List.of((long) ROWS_PER_FILE))));
        }
        try (EsqlQueryResponse response = run(syncEsqlQueryRequest(adhocQuery + " | STATS c = COUNT(*)"))) {
            assertThat(getValuesList(response), equalTo(List.of(List.of((long) ROWS_PER_FILE))));
        }

        assertBusy(() -> {
            DatasetWarmingService warming = internalCluster().getInstance(DatasetWarmingService.class);
            assertThat("pre-restart background warming tasks must settle", warming.activeWarmCount(), equalTo(0));
        }, 30, TimeUnit.SECONDS);

        String nodeName = internalCluster().getNodeNames()[0];
        resetS3Counters();

        internalCluster().restartNode(nodeName);
        ensureGreen();

        // Wait purely on activeWarmCount() == 0 and observed S3 requests for the 3 hinted prefixes.
        assertBusy(() -> {
            DatasetWarmingService warming = internalCluster().getInstance(DatasetWarmingService.class);
            assertThat("post-restart background warming must settle", warming.activeWarmCount(), equalTo(0));
            assertThat("ds_00 must have warmed after restart", anyRequestsForPrefix("datasets/ds_00/"), greaterThan(0));
            assertThat("ds_05 must have warmed after restart", anyRequestsForPrefix("datasets/ds_05/"), greaterThan(0));
            assertThat("adhoc URI must have warmed after restart", anyRequestsForPrefix("adhoc/uri/"), greaterThan(0));
        }, 30, TimeUnit.SECONDS);

        // Behavioral assertions FIRST: un-hinted 18 datasets must have incurred 0 S3 requests of any HTTP method.
        for (int i = 0; i < DATASET_COUNT; i++) {
            if (i == 0 || i == 5) {
                continue;
            }
            String prefix = String.format(Locale.ROOT, "datasets/ds_%02d/", i);
            assertThat(
                "un-hinted dataset ds_" + i + " must have 0 S3 requests of any HTTP method",
                anyRequestsForPrefix(prefix),
                equalTo(0)
            );
        }

        // Reset S3 request counters after post-restart warming completes; first post-restart queries on hinted targets
        // must issue 0 new LIST, HEAD, or footer GET requests.
        resetS3Counters();

        String ds00Key = "/" + BUCKET + "/datasets/ds_00/part-0.parquet";
        try (EsqlQueryResponse response = run(syncEsqlQueryRequest("FROM ds_00 | STATS c = COUNT(*)"))) {
            assertThat(getValuesList(response), equalTo(List.of(List.of((long) ROWS_PER_FILE))));
        }
        assertThat("metadata COUNT(*) on warmed ds_00 must issue 0 S3 LIST calls", totalLists(), equalTo(0));
        assertThat("metadata COUNT(*) on warmed ds_00 must issue 0 S3 footer GETs", footerGetsFor(ds00Key), equalTo(0));
        assertThat("metadata COUNT(*) on warmed ds_00 must issue 0 S3 data GETs", dataGetsFor(ds00Key), equalTo(0));
        assertThat(
            "metadata COUNT(*) on warmed ds_00 must issue 0 S3 requests of any method",
            anyRequestsForPrefix("datasets/ds_00/"),
            equalTo(0)
        );

        String ds05Key = "/" + BUCKET + "/datasets/ds_05/part-0.parquet";
        EsqlQueryRequest dsScanRequest = syncEsqlQueryRequest("FROM ds_05 | STATS s = SUM(value)");
        dsScanRequest.profile(true);
        try (EsqlQueryResponse response = run(dsScanRequest, TIMEOUT)) {
            assertThat(getValuesList(response), equalTo(List.of(List.of(EXPECTED_VALUE_SUM))));
            assertThat("scan on warmed ds_05 must issue 0 S3 LIST calls", totalLists(), equalTo(0));
            assertThat("scan on warmed ds_05 must issue 0 S3 footer GETs", footerGetsFor(ds05Key), equalTo(0));
            assertParquetFooterCacheHitWithZeroMisses(response, "ds_05");
        }

        resetS3Counters();
        String uriKey = "/" + BUCKET + "/adhoc/uri/target.parquet";
        EsqlQueryRequest uriScanRequest = syncEsqlQueryRequest(adhocQuery + " | STATS s = SUM(value)");
        uriScanRequest.profile(true);
        try (EsqlQueryResponse response = run(uriScanRequest, TIMEOUT)) {
            assertThat(getValuesList(response), equalTo(List.of(List.of(EXPECTED_VALUE_SUM))));
            assertThat("scan on warmed ad-hoc URI must issue 0 S3 LIST calls", totalLists(), equalTo(0));
            assertThat("scan on warmed ad-hoc URI must issue 0 S3 footer GETs", footerGetsFor(uriKey), equalTo(0));
            assertParquetFooterCacheHitWithZeroMisses(response, "ad-hoc URI");
        }

        // Telemetry assertions AFTER behavioral proof: true insertion-only warming counters match the 3 hinted targets.
        DataSourceModule dsModule = internalCluster().getInstance(DataSourceModule.class);
        DataSourceUsageAccumulator acc = dsModule.externalSourceMetrics().usageAccumulator();
        assertThat(acc.warmingEntries(DataSourceUsageAccumulator.WARMING_ENTRY_LISTING), equalTo(3L));
        assertThat(acc.warmingEntries(DataSourceUsageAccumulator.WARMING_ENTRY_SCHEMA), equalTo(3L));
        assertThat(acc.warmingEntries(DataSourceUsageAccumulator.WARMING_ENTRY_FOOTER_BYTES), equalTo(3L));
        assertThat(acc.warmingEntries(DataSourceUsageAccumulator.WARMING_ENTRY_PARSED_FOOTER), equalTo(3L));
    }

    public void testLargeFooterPreDispatchRejectsSecondExactFooterGetOnS3() throws Exception {
        assertThat(
            "wide Parquet footer must exceed 64 KiB tail prefetch to require 2 GETs",
            wideParquetFileLength,
            greaterThan(ExternalSourceCacheSettings.FOOTER_TAIL_PREFETCH_BYTES)
        );
        registerAnonymousS3DataSource();
        registerDataset("ds_wide", "s3://" + BUCKET + "/wide/*.parquet", Map.of("schema_max_fields", 3000), null);

        try (EsqlQueryResponse response = run(syncEsqlQueryRequest("FROM ds_wide | STATS c = COUNT(*)"))) {
            assertThat(getValuesList(response), equalTo(List.of(List.of(1L))));
        }
        assertBusy(() -> {
            DatasetWarmingService warming = internalCluster().getInstance(DatasetWarmingService.class);
            assertThat(warming.activeWarmCount(), equalTo(0));
        }, 30, TimeUnit.SECONDS);

        String nodeName = internalCluster().getNodeNames()[0];
        resetS3Counters();
        internalCluster().restartNode(nodeName, new InternalTestCluster.RestartCallback() {
            @Override
            public Settings onNodeStopped(String stoppedNodeName) {
                // 1 HeadBucket region probe + 1 ListObjectsV2 + 1st tail GET = 3 requests; 2nd exact-footer GET is rejected pre-dispatch.
                return Settings.builder().put(ExternalSourceCacheSettings.WARMING_MAX_REQUESTS.getKey(), 3).build();
            }
        });
        ensureGreen();

        assertBusy(() -> {
            DatasetWarmingService warming = internalCluster().getInstance(DatasetWarmingService.class);
            assertThat(warming.activeWarmCount(), equalTo(0));
            assertThat("wide dataset must start LIST after restart", totalLists(), equalTo(1));
        }, 30, TimeUnit.SECONDS);

        String wideKey = "/" + BUCKET + "/wide/part-0.parquet";
        assertThat(
            "only the 1st tail GET must reach S3; 2nd exact-footer GET must be rejected pre-dispatch",
            footerGetsFor(wideKey) + dataGetsFor(wideKey),
            equalTo(1)
        );
        DataSourceModule dsModule = internalCluster().getInstance(DataSourceModule.class);
        DataSourceUsageAccumulator acc = dsModule.externalSourceMetrics().usageAccumulator();
        assertThat(acc.warmingAborted(DataSourceUsageAccumulator.WARMING_ABORT_BUDGET), greaterThan(0L));
        assertThat(acc.warmingEntries(DataSourceUsageAccumulator.WARMING_ENTRY_PARSED_FOOTER), equalTo(0L));
    }

    public void testWarmingDisabledLeavesColdCachesAndIssuesS3GetsAfterRestart() throws Exception {
        registerAnonymousS3DataSource();
        registerDataset("ds_00", "s3://" + BUCKET + "/datasets/ds_00/*.parquet", null);

        LinkedHashMap<String, DatasetFieldMapping> declaredProps = new LinkedHashMap<>();
        declaredProps.put("id", new DatasetFieldMapping("long", null));
        declaredProps.put("name", new DatasetFieldMapping("keyword", null));
        declaredProps.put("value", new DatasetFieldMapping("integer", null));
        DatasetMapping declaredMapping = new DatasetMapping(new DatasetMapping.Mappings(DatasetMapping.Dynamic.FALSE, declaredProps));
        registerDataset("ds_declared_cold", "s3://" + BUCKET + "/datasets/ds_01/*.parquet", declaredMapping);

        try (EsqlQueryResponse response = run(syncEsqlQueryRequest("FROM ds_00 | STATS c = COUNT(*)"))) {
            assertThat(getValuesList(response), equalTo(List.of(List.of((long) ROWS_PER_FILE))));
        }
        try (EsqlQueryResponse response = run(syncEsqlQueryRequest("FROM ds_declared_cold | STATS s = SUM(value)"))) {
            assertThat(getValuesList(response), equalTo(List.of(List.of(EXPECTED_VALUE_SUM))));
        }
        assertBusy(() -> {
            DatasetWarmingService warming = internalCluster().getInstance(DatasetWarmingService.class);
            assertThat(warming.activeWarmCount(), equalTo(0));
        }, 30, TimeUnit.SECONDS);

        String nodeName = internalCluster().getNodeNames()[0];
        internalCluster().restartNode(nodeName, new InternalTestCluster.RestartCallback() {
            @Override
            public Settings onNodeStopped(String stoppedNodeName) {
                return Settings.builder().put(ExternalSourceCacheSettings.WARMING_ENABLED.getKey(), false).build();
            }
        });
        ensureGreen();

        DatasetWarmingService warming = internalCluster().getInstance(DatasetWarmingService.class);
        DataSourceModule dsModule = internalCluster().getInstance(DataSourceModule.class);
        DataSourceUsageAccumulator acc = dsModule.externalSourceMetrics().usageAccumulator();
        assertFalse("warming must be disabled after restart", warming.isEnabled());
        assertThat("disabled warming must record 0 warming requests", acc.warmingRequests(), equalTo(0L));

        resetS3Counters();
        String ds00Key = "/" + BUCKET + "/datasets/ds_00/part-0.parquet";
        try (EsqlQueryResponse response = run(syncEsqlQueryRequest("FROM ds_00 | STATS c = COUNT(*)"))) {
            assertThat(getValuesList(response), equalTo(List.of(List.of((long) ROWS_PER_FILE))));
        }
        assertThat("cold COUNT(*) with warming disabled must fetch footer from S3", footerGetsFor(ds00Key), greaterThan(0));

        resetS3Counters();
        String ds01Key = "/" + BUCKET + "/datasets/ds_01/part-0.parquet";
        try (EsqlQueryResponse response = run(syncEsqlQueryRequest("FROM ds_declared_cold | STATS s = SUM(value)"))) {
            assertThat(getValuesList(response), equalTo(List.of(List.of(EXPECTED_VALUE_SUM))));
        }
        assertThat(
            "cold declared scan with warming disabled must fetch footer from S3",
            footerGetsFor(ds01Key) + dataGetsFor(ds01Key),
            greaterThan(0)
        );
    }

    public void testPutDatasetOnRunningClusterTriggersWarmingBeforeFirstQuery() throws Exception {
        registerAnonymousS3DataSource();
        resetS3Counters();

        // Creating ds_put_warm on a running cluster must trigger background warming before any query arrives.
        registerDataset("ds_put_warm", "s3://" + BUCKET + "/datasets/ds_02/*.parquet", null);
        String ds02Key = "/" + BUCKET + "/datasets/ds_02/part-0.parquet";

        assertBusy(() -> {
            DatasetWarmingService warming = internalCluster().getInstance(DatasetWarmingService.class);
            assertThat("PUT _dataset background warming must settle", warming.activeWarmCount(), equalTo(0));
            assertThat("PUT _dataset must issue S3 LIST before first query", totalLists(), greaterThan(0));
            assertThat("PUT _dataset must prefetch footer before first query", footerGetsFor(ds02Key), greaterThan(0));
        }, 30, TimeUnit.SECONDS);

        resetS3Counters();

        try (EsqlQueryResponse response = run(syncEsqlQueryRequest("FROM ds_put_warm | STATS c = COUNT(*)"))) {
            assertThat(getValuesList(response), equalTo(List.of(List.of((long) ROWS_PER_FILE))));
        }
        assertThat("first COUNT(*) after PUT _dataset must issue 0 S3 LIST calls", totalLists(), equalTo(0));
        assertThat("first COUNT(*) after PUT _dataset must issue 0 S3 footer GETs", footerGetsFor(ds02Key), equalTo(0));

        EsqlQueryRequest scanRequest = syncEsqlQueryRequest("FROM ds_put_warm | STATS s = SUM(value)");
        scanRequest.profile(true);
        try (EsqlQueryResponse response = run(scanRequest, TIMEOUT)) {
            assertThat(getValuesList(response), equalTo(List.of(List.of(EXPECTED_VALUE_SUM))));
            assertThat("first scan after PUT _dataset must issue 0 S3 LIST calls", totalLists(), equalTo(0));
            assertThat("first scan after PUT _dataset must issue 0 S3 footer GETs", footerGetsFor(ds02Key), equalTo(0));
            assertParquetFooterCacheHitWithZeroMisses(response, "ds_put_warm");
        }
    }

    private void registerAnonymousS3DataSource() {
        assertAcked(
            client().execute(
                PutDataSourceAction.INSTANCE,
                new PutDataSourceAction.Request(
                    TIMEOUT,
                    TIMEOUT,
                    DATASOURCE_NAME,
                    "s3",
                    null,
                    new HashMap<>(Map.of("auth", "anonymous", "region", "us-east-1", "endpoint", "http://127.0.0.1:" + s3Port))
                )
            )
        );
    }

    private void registerDataset(String name, String resource, DatasetMapping mapping) {
        registerDataset(name, resource, Map.of(), mapping);
    }

    private void registerDataset(String name, String resource, Map<String, Object> config, DatasetMapping mapping) {
        assertAcked(
            client().execute(
                PutDatasetAction.INSTANCE,
                new PutDatasetAction.Request(TIMEOUT, TIMEOUT, name, DATASOURCE_NAME, resource, null, new HashMap<>(config), mapping)
            )
        );
    }

    private static void assertParquetFooterCacheHitWithZeroMisses(EsqlQueryResponse response, String label) {
        ParquetReaderStatus parquetStatus = findParquetStatus(response);
        assertThat(label + " must hit warmed Parquet footer cache", parquetStatus.footerCacheHits(), greaterThan(0L));
        assertThat(label + " must incur 0 Parquet footer cache misses", parquetStatus.footerCacheMisses(), equalTo(0L));
    }

    private static ParquetReaderStatus findParquetStatus(EsqlQueryResponse response) {
        List<AsyncExternalSourceOperator.Status> statuses = AbstractExternalDataSourceIT.externalScanStatuses(response);
        assertThat("expected external scan status in profile", statuses.size(), greaterThanOrEqualTo(1));
        for (AsyncExternalSourceOperator.Status status : statuses) {
            if (status.formatReader() instanceof ParquetReaderStatus parquetStatus) {
                return parquetStatus;
            }
        }
        assertThat("expected ParquetReaderStatus", statuses.get(0).formatReader(), instanceOf(ParquetReaderStatus.class));
        throw new AssertionError("unreachable");
    }

    private static byte[] buildWideParquetBytes(int columnCount) throws IOException {
        StringBuilder sb = new StringBuilder("message wide { ");
        for (int i = 0; i < columnCount; i++) {
            sb.append("required int64 col_").append(i).append("; ");
        }
        sb.append('}');
        MessageType schema = MessageTypeParser.parseMessageType(sb.toString());
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(AbstractExternalDataSourceIT.createOutputFile(baos))
                .withConf(new PlainParquetConfiguration())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .build()
        ) {
            Group g = factory.newGroup();
            for (int i = 0; i < columnCount; i++) {
                g.add("col_" + i, (long) i);
            }
            writer.write(g);
        }
        return baos.toByteArray();
    }

    private static byte[] buildParquetBytes(int rowCount) throws IOException {
        MessageType schema = MessageTypeParser.parseMessageType(
            "message test { required int64 id; required binary name (UTF8); required int32 value; }"
        );
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(AbstractExternalDataSourceIT.createOutputFile(baos))
                .withConf(new PlainParquetConfiguration())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .withRowGroupSize(1024)
                .build()
        ) {
            for (int i = 0; i < rowCount; i++) {
                Group g = factory.newGroup();
                g.add("id", (long) i);
                g.add("name", "row_" + i);
                g.add("value", i * 10);
                writer.write(g);
            }
        }
        return baos.toByteArray();
    }
}
