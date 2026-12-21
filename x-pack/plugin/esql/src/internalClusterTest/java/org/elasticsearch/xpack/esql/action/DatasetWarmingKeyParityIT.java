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
import org.elasticsearch.xpack.esql.datasource.nettycommons.NettyCommonsPlugin;
import org.elasticsearch.xpack.esql.datasource.parquet.ParquetDataSourcePlugin;
import org.elasticsearch.xpack.esql.datasource.parquet.ParquetReaderStatus;
import org.elasticsearch.xpack.esql.datasource.s3.S3DataSourcePlugin;
import org.elasticsearch.xpack.esql.datasources.AsyncExternalSourceOperator;
import org.elasticsearch.xpack.esql.datasources.DataSourceModule;
import org.elasticsearch.xpack.esql.datasources.DatasetWarmingService;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceSettings;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalSourceCacheService;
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
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.allOf;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

/**
 * End-to-end key-parity integration tests verifying that background warming produces exact cache-key
 * matches for declared-schema, multi-file paged, and Hive-partitioned Parquet datasets across restarts.
 */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST, numDataNodes = 1, numClientNodes = 0, supportsDedicatedMasters = false)
@SuppressForbidden(reason = "uses HttpServer for local S3 fixture")
public class DatasetWarmingKeyParityIT extends AbstractEsqlIntegTestCase {

    private static final TimeValue TIMEOUT = TimeValue.timeValueSeconds(30);
    private static final String BUCKET = "warming-parity-bucket";
    private static final String DATASOURCE_NAME = "s3_parity_ds";
    private static final int ROWS_PER_FILE = 15;
    private static final int DECLARED_FILES = 3;
    private static final int PAGED_FILES = 3;
    private static final long FILE_VALUE_SUM = ROWS_PER_FILE * (ROWS_PER_FILE - 1L) / 2L * 10L;

    private static HttpServer s3Server;
    private static int s3Port;
    private static final AtomicInteger s3ListCount = new AtomicInteger();
    private static final AtomicInteger s3GetCount = new AtomicInteger();

    @BeforeClass
    public static void startS3Server() throws Exception {
        S3HttpHandler s3Handler = new S3HttpHandler(BUCKET, S3ConsistencyModel.STRONG_MPUS);
        byte[] parquetBytes = buildParquetBytes(ROWS_PER_FILE);

        for (int i = 0; i < DECLARED_FILES; i++) {
            s3Handler.blobs()
                .put("/" + BUCKET + "/declared/part-" + i + ".parquet", new BlobEntry(new BytesArray(parquetBytes), "STANDARD"));
        }
        for (int i = 0; i < PAGED_FILES; i++) {
            s3Handler.blobs().put("/" + BUCKET + "/paged/part-" + i + ".parquet", new BlobEntry(new BytesArray(parquetBytes), "STANDARD"));
        }
        s3Handler.blobs().put("/" + BUCKET + "/hive/year=2024/part.parquet", new BlobEntry(new BytesArray(parquetBytes), "STANDARD"));
        s3Handler.blobs().put("/" + BUCKET + "/hive/year=2025/part.parquet", new BlobEntry(new BytesArray(parquetBytes), "STANDARD"));

        s3Server = HttpServer.create(new InetSocketAddress(InetAddress.getByName("127.0.0.1"), 0), 0);
        s3Server.createContext("/", exchange -> {
            String method = exchange.getRequestMethod();
            String path = exchange.getRequestURI().getPath();
            String query = exchange.getRequestURI().getRawQuery();
            if ("GET".equals(method)) {
                if (query != null && (query.contains("list-type=") || query.contains("prefix="))) {
                    s3ListCount.incrementAndGet();
                } else if (path != null && path.startsWith("/" + BUCKET + "/") && path.length() > ("/" + BUCKET + "/").length()) {
                    s3GetCount.incrementAndGet();
                }
            }
            s3Handler.handle(exchange);
        });
        s3Server.start();
        s3Port = s3Server.getAddress().getPort();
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
        s3ListCount.set(0);
        s3GetCount.set(0);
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

    public void testWarmedKeysMatchLiveQueriesForDeclaredPagedAndHiveDatasets() throws Exception {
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

        LinkedHashMap<String, DatasetFieldMapping> declaredProps = new LinkedHashMap<>();
        declaredProps.put("id", new DatasetFieldMapping("long", null));
        declaredProps.put("name", new DatasetFieldMapping("keyword", null));
        declaredProps.put("value", new DatasetFieldMapping("integer", null));
        DatasetMapping declaredMapping = new DatasetMapping(new DatasetMapping.Mappings(DatasetMapping.Dynamic.FALSE, declaredProps));
        assertAcked(
            client().execute(
                PutDatasetAction.INSTANCE,
                new PutDatasetAction.Request(
                    TIMEOUT,
                    TIMEOUT,
                    "ds_declared",
                    DATASOURCE_NAME,
                    "s3://" + BUCKET + "/declared/*.parquet",
                    null,
                    new HashMap<>(),
                    declaredMapping
                )
            )
        );

        assertAcked(
            client().execute(
                PutDatasetAction.INSTANCE,
                new PutDatasetAction.Request(
                    TIMEOUT,
                    TIMEOUT,
                    "ds_paged",
                    DATASOURCE_NAME,
                    "s3://" + BUCKET + "/paged/*.parquet",
                    null,
                    new HashMap<>()
                )
            )
        );

        String hiveResource = "s3://" + BUCKET + "/hive/**" + "/*.parquet";
        assertAcked(
            client().execute(
                PutDatasetAction.INSTANCE,
                new PutDatasetAction.Request(
                    TIMEOUT,
                    TIMEOUT,
                    "ds_hive",
                    DATASOURCE_NAME,
                    hiveResource,
                    null,
                    new HashMap<>(Map.of("partition_detection", "hive"))
                )
            )
        );

        int expectedDeclaredCount = DECLARED_FILES * ROWS_PER_FILE;
        long expectedDeclaredSum = DECLARED_FILES * FILE_VALUE_SUM;
        int expectedPagedCount = PAGED_FILES * ROWS_PER_FILE;
        long expectedPagedSum = PAGED_FILES * FILE_VALUE_SUM;

        // Warm MRU hints via initial queries before restart.
        try (EsqlQueryResponse response = run(syncEsqlQueryRequest("FROM ds_declared | STATS c = COUNT(*)"))) {
            assertThat(getValuesList(response), equalTo(List.of(List.of((long) expectedDeclaredCount))));
        }
        try (EsqlQueryResponse response = run(syncEsqlQueryRequest("FROM ds_paged | LIMIT 10"))) {
            assertThat(getValuesList(response), hasSize(10));
        }
        try (EsqlQueryResponse response = run(syncEsqlQueryRequest("FROM ds_hive | WHERE year == 2025 | LIMIT 10"))) {
            assertThat(getValuesList(response), hasSize(10));
        }

        assertBusy(() -> {
            DatasetWarmingService warming = internalCluster().getInstance(DatasetWarmingService.class);
            DataSourceModule dsModule = internalCluster().getInstance(DataSourceModule.class);
            DataSourceUsageAccumulator acc = dsModule.externalSourceMetrics().usageAccumulator();
            assertThat("pre-restart warming must settle", warming.activeWarmCount(), equalTo(0));
            // ds_paged (bounded LIMIT) and ds_hive (filtered) never publish unfiltered UNBOUNDED from live queries;
            // ds_declared (COUNT(*)) also requests UNBOUNDED concurrently with onQueryUseDataset, so either the live
            // query or the warmer can win the InFlightCache leader race (2L or 3L). Post-restart asserts exact 3L.
            assertThat(
                "pre-restart warming must record newly inserted unbounded listings for paged and hive (and declared if warmer led)",
                acc.warmingEntries(DataSourceUsageAccumulator.WARMING_ENTRY_LISTING),
                allOf(greaterThanOrEqualTo(2L), lessThanOrEqualTo(3L))
            );
            assertThat(
                "pre-restart warming must warm uncached parsed footers",
                acc.warmingEntries(DataSourceUsageAccumulator.WARMING_ENTRY_PARSED_FOOTER),
                greaterThan(0L)
            );
        }, 30, TimeUnit.SECONDS);

        String nodeName = internalCluster().getNodeNames()[0];
        internalCluster().restartNode(nodeName);
        ensureGreen();

        long totalFiles = DECLARED_FILES + PAGED_FILES + 2L;
        assertBusy(() -> {
            DatasetWarmingService warming = internalCluster().getInstance(DatasetWarmingService.class);
            DataSourceModule dsModule = internalCluster().getInstance(DataSourceModule.class);
            DataSourceUsageAccumulator acc = dsModule.externalSourceMetrics().usageAccumulator();
            assertThat("post-restart warming must settle", warming.activeWarmCount(), equalTo(0));
            assertThat(
                "post-restart warming must record warmed listings for all 3 datasets",
                acc.warmingEntries(DataSourceUsageAccumulator.WARMING_ENTRY_LISTING),
                equalTo(3L)
            );
            assertThat(
                "post-restart warming must record warmed schemas for all 3 datasets",
                acc.warmingEntries(DataSourceUsageAccumulator.WARMING_ENTRY_SCHEMA),
                equalTo(3L)
            );
            assertThat(
                "post-restart warming must record Phase-2 footer bytes for all dataset files",
                acc.warmingEntries(DataSourceUsageAccumulator.WARMING_ENTRY_FOOTER_BYTES),
                equalTo(totalFiles)
            );
            assertThat(
                "post-restart warming must warm Phase-2 parsed footers for all dataset files",
                acc.warmingEntries(DataSourceUsageAccumulator.WARMING_ENTRY_PARSED_FOOTER),
                equalTo(totalFiles)
            );
        }, 30, TimeUnit.SECONDS);

        ExternalSourceCacheService cacheService = internalCluster().getInstance(DataSourceModule.class)
            .datasetListingService()
            .cacheService();

        // 1. Declared-schema dataset: metadata COUNT(*) hits warmed listing cache (0 S3 LIST/GET), and scan hits warmed footers.
        s3ListCount.set(0);
        s3GetCount.set(0);
        long listingHitsBefore = cacheStat(cacheService, "listing_cache.hits");
        try (EsqlQueryResponse response = run(syncEsqlQueryRequest("FROM ds_declared | STATS c = COUNT(*)"))) {
            assertThat(getValuesList(response), equalTo(List.of(List.of((long) expectedDeclaredCount))));
        }
        assertThat(
            "declared COUNT(*) must hit warmed listing cache",
            cacheStat(cacheService, "listing_cache.hits") - listingHitsBefore,
            greaterThan(0L)
        );
        assertThat("declared COUNT(*) must issue 0 S3 LIST calls", s3ListCount.get(), equalTo(0));
        assertThat("declared COUNT(*) must issue 0 S3 GET calls", s3GetCount.get(), equalTo(0));

        EsqlQueryRequest declaredScan = syncEsqlQueryRequest("FROM ds_declared | STATS s = SUM(value)");
        declaredScan.profile(true);
        try (EsqlQueryResponse response = run(declaredScan, TIMEOUT)) {
            assertThat(getValuesList(response), equalTo(List.of(List.of(expectedDeclaredSum))));
            assertParquetFooterHitsWithZeroMisses(response, "ds_declared");
        }
        assertThat("declared scan must issue 0 S3 LIST calls", s3ListCount.get(), equalTo(0));

        // 2. Paged / multi-file dataset: first LIMIT 10 after restart pays only the bounded Phase-1 sample LIST
        // (an unbounded cached listing is not served for bounded schema sampling per ExternalListingPassCountIT),
        // while Phase 2 hits the warmed unbounded listing and schema caches; repeat LIMIT 10 and full scan issue 0 LISTs.
        s3ListCount.set(0);
        s3GetCount.set(0);
        listingHitsBefore = cacheStat(cacheService, "listing_cache.hits");
        long schemaHitsBefore = cacheStat(cacheService, "schema_cache.hits");
        try (EsqlQueryResponse response = run(syncEsqlQueryRequest("FROM ds_paged | LIMIT 10"))) {
            assertThat(getValuesList(response), hasSize(10));
        }
        assertThat(
            "paged LIMIT 10 must hit warmed listing cache",
            cacheStat(cacheService, "listing_cache.hits") - listingHitsBefore,
            greaterThan(0L)
        );
        assertThat(
            "paged LIMIT 10 must hit warmed schema cache",
            cacheStat(cacheService, "schema_cache.hits") - schemaHitsBefore,
            greaterThan(0L)
        );
        assertThat(
            "first paged LIMIT 10 may issue only the bounded Phase-1 sample S3 LIST call; Phase 2 must hit warmed cache",
            s3ListCount.get(),
            equalTo(1)
        );

        s3ListCount.set(0);
        s3GetCount.set(0);
        try (EsqlQueryResponse response = run(syncEsqlQueryRequest("FROM ds_paged | LIMIT 10"))) {
            assertThat(getValuesList(response), hasSize(10));
        }
        assertThat("repeat paged LIMIT 10 must issue 0 S3 LIST calls", s3ListCount.get(), equalTo(0));

        EsqlQueryRequest pagedScan = syncEsqlQueryRequest("FROM ds_paged | STATS c = COUNT(*), s = SUM(value)");
        pagedScan.profile(true);
        try (EsqlQueryResponse response = run(pagedScan, TIMEOUT)) {
            assertThat(getValuesList(response), equalTo(List.of(List.of((long) expectedPagedCount, expectedPagedSum))));
            assertParquetFooterHitsWithZeroMisses(response, "ds_paged");
        }
        assertThat("paged scan must issue 0 S3 LIST calls", s3ListCount.get(), equalTo(0));

        // 3. Hive-partitioned dataset: unfiltered scan hits warmed listing/schema/footers; partition-filtered scan hits warmed footers.
        s3ListCount.set(0);
        s3GetCount.set(0);
        listingHitsBefore = cacheStat(cacheService, "listing_cache.hits");
        schemaHitsBefore = cacheStat(cacheService, "schema_cache.hits");
        EsqlQueryRequest unfilteredHiveScan = syncEsqlQueryRequest("FROM ds_hive | STATS c = COUNT(*), s = SUM(value)");
        unfilteredHiveScan.profile(true);
        try (EsqlQueryResponse response = run(unfilteredHiveScan, TIMEOUT)) {
            assertThat(getValuesList(response), equalTo(List.of(List.of((long) (2 * ROWS_PER_FILE), 2L * FILE_VALUE_SUM))));
            assertParquetFooterHitsWithZeroMisses(response, "ds_hive_unfiltered");
        }
        assertThat(
            "unfiltered hive scan must hit warmed listing cache",
            cacheStat(cacheService, "listing_cache.hits") - listingHitsBefore,
            greaterThan(0L)
        );
        assertThat(
            "unfiltered hive scan must hit warmed schema cache",
            cacheStat(cacheService, "schema_cache.hits") - schemaHitsBefore,
            greaterThan(0L)
        );
        assertThat("unfiltered hive scan must issue 0 S3 LIST calls", s3ListCount.get(), equalTo(0));

        s3ListCount.set(0);
        s3GetCount.set(0);
        long filteredSchemaHitsBefore = cacheStat(cacheService, "schema_cache.hits");
        EsqlQueryRequest hiveScan = syncEsqlQueryRequest("FROM ds_hive | WHERE year == 2025 | STATS c = COUNT(*), s = SUM(value)");
        hiveScan.profile(true);
        try (EsqlQueryResponse response = run(hiveScan, TIMEOUT)) {
            assertThat(getValuesList(response), equalTo(List.of(List.of((long) ROWS_PER_FILE, FILE_VALUE_SUM))));
            assertParquetFooterHitsWithZeroMisses(response, "ds_hive_filtered");
        }
        assertThat(
            "filtered hive scan must hit warmed schema cache",
            cacheStat(cacheService, "schema_cache.hits") - filteredSchemaHitsBefore,
            greaterThan(0L)
        );
    }

    private static long cacheStat(ExternalSourceCacheService cacheService, String key) {
        Object value = cacheService.usageStats().get(key);
        return value instanceof Number n ? n.longValue() : 0L;
    }

    private static void assertParquetFooterHitsWithZeroMisses(EsqlQueryResponse response, String label) {
        List<AsyncExternalSourceOperator.Status> statuses = AbstractExternalDataSourceIT.externalScanStatuses(response);
        assertThat(label + " must expose external scan status", statuses.size(), greaterThanOrEqualTo(1));
        long hits = 0;
        long misses = 0;
        boolean sawParquet = false;
        for (AsyncExternalSourceOperator.Status status : statuses) {
            if (status.formatReader() instanceof ParquetReaderStatus parquetStatus) {
                sawParquet = true;
                hits += parquetStatus.footerCacheHits();
                misses += parquetStatus.footerCacheMisses();
            }
        }
        if (sawParquet == false) {
            assertThat(label + " must report ParquetReaderStatus", statuses.get(0).formatReader(), instanceOf(ParquetReaderStatus.class));
        }
        assertThat(label + " must hit warmed Parquet footer cache", hits, greaterThan(0L));
        assertThat(label + " must incur 0 Parquet footer cache misses", misses, equalTo(0L));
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
