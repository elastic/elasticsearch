/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.compute.operator.OperatorStatus;
import org.elasticsearch.index.store.Store;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.xpack.esql.datasource.parquet.ParquetDataSourcePlugin;
import org.elasticsearch.xpack.esql.datasources.AsyncExternalSourceOperator;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collection;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.lessThan;

/**
 * The profile's {@code bytes_scanned} is what the external-source operators read, not what split discovery planned:
 * it equals the sum of their {@code bytes_read} on one node and on several, shrinks when row groups are pruned, columns
 * are projected away or a {@code LIMIT} stops early, and leaves out what Lucene read.
 *
 * <p>The fixtures are large on purpose. The Parquet reader fetches a small file whole, and merges nearby ranges of a
 * larger one, so a file has to outgrow both before reading less of it shows. Of two queries that are compared, the one
 * expected to read less runs first: footers are cached per node, so the second one can only read less than it would cold.
 */
public class ExternalBytesScannedIT extends AbstractExternalDataSourceIT {

    private static final String SCHEMA = "message test { required int64 id; required int64 ts; required binary payload (UTF8); }";
    private static final int PAYLOAD_LENGTH = 1024;
    /** Rows of the single-file fixture: about 12 MiB, in row groups of about 3 MiB. */
    private static final int ROWS = 12_000;
    private static final int ROW_GROUP_BYTES = 3 * 1024 * 1024;
    private static final String SCAN_ALL = " | STATS s = SUM(id), l = SUM(LENGTH(payload))";

    @Override
    protected Collection<Class<? extends Plugin>> formatPlugins() {
        return List.of(ParquetDataSourcePlugin.class);
    }

    /** Lucene reports the bytes it reads only with the store metrics on, and a test here needs them to tell them apart. */
    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        return Settings.builder()
            .put(super.nodeSettings(nodeOrdinal, otherSettings))
            .put(Store.STORE_METRICS_ENABLED_SETTING.getKey(), true)
            .build();
    }

    public void testProjectionReducesBytesScanned() throws IOException {
        String dataset = registerFile("scanned_projection");
        String distribution = randomDistribution();
        long narrow = bytesScanned("FROM " + dataset + " | STATS s = SUM(id)", distribution, sumOfIds(ROWS));
        long wide = bytesScanned("FROM " + dataset + SCAN_ALL, distribution, sumOfIds(ROWS));
        assertThat("reading one narrow column must read less than reading the wide one too", narrow, lessThan(wide));
    }

    public void testRowGroupPruningReducesBytesScanned() throws IOException {
        String dataset = registerFile("scanned_pruning");
        String distribution = randomDistribution();
        // ts == id and the file is written in id order, so the row groups are disjoint in ts and all but the first are pruned.
        long pruned = bytesScanned("FROM " + dataset + " | WHERE ts < 100" + SCAN_ALL, distribution, sumOfIds(100));
        long all = bytesScanned("FROM " + dataset + SCAN_ALL, distribution, sumOfIds(ROWS));
        assertThat("pruned row groups must not be read", pruned, lessThan(all));
    }

    public void testLimitReducesBytesScanned() throws IOException {
        String dataset = registerFile("scanned_limit");
        String distribution = randomDistribution();
        long limited = bytesScanned("FROM " + dataset + " | KEEP id, payload | LIMIT 1", distribution, null);
        long all = bytesScanned("FROM " + dataset + SCAN_ALL, distribution, sumOfIds(ROWS));
        assertThat("a LIMIT that stops early must read less than the whole file", limited, lessThan(all));
    }

    /** Each data node rolls up what its own operators read, and the coordinator adds the nodes up. */
    public void testAddsUpAcrossNodes() throws IOException {
        internalCluster().ensureAtLeastNumDataNodes(2);
        int files = 6;
        int rowsPerFile = 300;
        Path dir = createTempDir().resolve("scanned_nodes");
        Files.createDirectories(dir);
        for (int f = 0; f < files; f++) {
            int base = f * rowsPerFile;
            writeParquet(dir.resolve("part-" + f + ".parquet"), SCHEMA, rowsPerFile, ROW_GROUP_BYTES, (g, i) -> {
                g.add("id", (long) base + i);
                g.add("ts", (long) base + i);
                g.add("payload", randomAlphaOfLength(PAYLOAD_LENGTH));
            });
        }
        String dataset = registerDataset("scanned_nodes", StoragePath.fileUri(dir) + "/*.parquet", Map.of());
        try (var response = runProfiled("FROM " + dataset + SCAN_ALL, "round_robin")) {
            assertThat(((Number) getValuesList(response).get(0).get(0)).longValue(), equalTo(sumOfIds(files * rowsPerFile)));
            assertThat("the scan must run on several nodes", externalScanNodeNames(response).size(), greaterThanOrEqualTo(2));
            assertBytesScannedIsWhatOperatorsRead(response);
        }
    }

    public void testExcludesLuceneReads() throws IOException {
        String index = "scanned_lucene";
        assertAcked(prepareCreate(index).setSettings(indexSettings(1, 0)).setMapping("name", "type=keyword"));
        var bulk = client().prepareBulk();
        for (int i = 0; i < 50; i++) {
            bulk.add(prepareIndex(index).setSource("name", "row_" + i));
        }
        bulk.setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE).get();
        // One segment, so the term dictionary the LIKE reads is in one place and the read is reliably non-zero.
        indicesAdmin().prepareForceMerge(index).setMaxNumSegments(1).get();
        refresh(index);

        String dataset = registerFile("scanned_with_lucene");
        // The index has no id and the dataset no name: the LIKE selects 11 documents, the comparison every row of the file.
        String query = "FROM " + dataset + ", " + index + " | WHERE name LIKE \"row_2*\" OR id >= 0 | STATS s = SUM(id), c = COUNT(*)";
        try (var response = runProfiled(query, randomDistribution())) {
            assertThat(getValuesList(response).get(0), equalTo(List.<Object>of(sumOfIds(ROWS), ROWS + 11L)));
            assertBytesScannedIsWhatOperatorsRead(response);
            long luceneRead = response.profile()
                .drivers()
                .stream()
                .flatMap(driver -> driver.operators().stream())
                .filter(operator -> operator.status() instanceof AsyncExternalSourceOperator.Status == false)
                .mapToLong(OperatorStatus::bytesRead)
                .sum();
            assertThat("Lucene must have read something, or leaving it out proves nothing", luceneRead, greaterThan(0L));
        }
    }

    /** One file of {@link #ROWS} rows in {@code id} order, {@code ts == id}, with a payload that neither compresses nor dedups. */
    private String registerFile(String name) throws IOException {
        Path file = createTempDir().resolve(name + ".parquet");
        writeParquet(file, SCHEMA, ROWS, ROW_GROUP_BYTES, (g, i) -> {
            g.add("id", (long) i);
            g.add("ts", (long) i);
            g.add("payload", randomAlphaOfLength(PAYLOAD_LENGTH));
        });
        return registerDataset(name, StoragePath.fileUri(file), Map.of());
    }

    private static long sumOfIds(long rows) {
        return rows * (rows - 1) / 2;
    }

    /** Both ways a scan can be placed: read where the query is coordinated, or handed out to the data nodes. */
    private static String randomDistribution() {
        return randomFrom("coordinator_only", "round_robin");
    }

    /** Runs {@code query}, checks its first value if one is expected, and returns its checked {@code bytes_scanned}. */
    private long bytesScanned(String query, String distribution, Long expectedFirstValue) {
        try (var response = runProfiled(query, distribution)) {
            if (expectedFirstValue != null) {
                assertThat(query, ((Number) getValuesList(response).get(0).get(0)).longValue(), equalTo(expectedFirstValue));
            }
            return assertBytesScannedIsWhatOperatorsRead(response);
        }
    }

    /** Only the distribution is set: random pragmas would change how much each query reads ahead. */
    private EsqlQueryResponse runProfiled(String query, String distribution) {
        var pragmas = new QueryPragmas(Settings.builder().put(QueryPragmas.EXTERNAL_DISTRIBUTION.getKey(), distribution).build());
        return run(syncEsqlQueryRequest(query).profile(true).pragmas(pragmas).acceptedPragmaRisks(true), TIMEOUT);
    }

    private static long assertBytesScannedIsWhatOperatorsRead(EsqlQueryResponse response) {
        long scanned = response.getExecutionInfo().queryProfile().bytesScanned();
        long read = externalScanStatuses(response).stream().mapToLong(AsyncExternalSourceOperator.Status::bytesRead).sum();
        assertThat("bytes_scanned must be the sum of what the external-source operators read", scanned, equalTo(read));
        assertThat("the scan must have read something, or the comparison is vacuous", scanned, greaterThan(0L));
        return scanned;
    }
}
