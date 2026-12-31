/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.DocWriteRequest.OpType;
import org.elasticsearch.action.NoShardAvailableActionException;
import org.elasticsearch.action.admin.indices.alias.IndicesAliasesRequest;
import org.elasticsearch.action.admin.indices.template.put.TransportPutComposableIndexTemplateAction;
import org.elasticsearch.action.bulk.BatchIndexingEnabled;
import org.elasticsearch.action.bulk.BulkRequest;
import org.elasticsearch.action.bulk.TransportShardBulkAction;
import org.elasticsearch.action.datastreams.CreateDataStreamAction;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.metadata.ComposableIndexTemplate;
import org.elasticsearch.cluster.metadata.DataStreamFailureStore;
import org.elasticsearch.cluster.metadata.DataStreamOptions;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.IndexNameExpressionResolver;
import org.elasticsearch.cluster.metadata.Template;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.logging.HeaderWarning;
import org.elasticsearch.common.logging.activity.QueryLogging;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.datastreams.DataStreamsPlugin;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexingPressure;
import org.elasticsearch.index.mapper.extras.MapperExtrasPlugin;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.ingest.IngestPipelineTestUtils;
import org.elasticsearch.ingest.common.IngestCommonPlugin;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.test.ActivityLoggingUtils;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.test.FailingFieldPlugin;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.into.IntoOptions.Collisions;
import org.elasticsearch.xpack.esql.into.IntoStats;
import org.elasticsearch.xpack.esql.plugin.ComputeService;
import org.elasticsearch.xpack.esql.plugin.EsqlStatsAction;
import org.elasticsearch.xpack.esql.plugin.EsqlStatsRequest;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.hamcrest.Matcher;
import org.junit.Before;

import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.elasticsearch.test.MapMatcher.assertMap;
import static org.elasticsearch.test.MapMatcher.matchesMap;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertResponse;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.singleValue;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.closeTo;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.endsWith;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.matchesPattern;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.startsWith;

@ESIntegTestCase.ClusterScope(minNumDataNodes = 2)
public class IntoIT extends AbstractEsqlIntegTestCase {

    private static final String DESTINATION = "dest-into";
    private static final String SOURCE = "src-into";
    private static final String TS_SOURCE = "src-into-ts";
    private static final String FAILING_SOURCE = "src-into-failing";
    private static final String RETRY_SOURCE = "src-into-retry";
    private static final String DATA_STREAM_PREFIX = "into-ds-";
    private static final String DATA_STREAM = DATA_STREAM_PREFIX + "logs";
    private static final String COLLIDING_ROWS = "ROW _id = [\"a\", \"b\"], k = \"new\" | MV_EXPAND _id";
    // A row whose n does not fit the integer field of the destination is refused when it is indexed
    private static final String REFUSAL = "(?s)\\[400] .*\\[n].*";
    private static final String MAPPING = """
        {
          "dynamic": "strict",
          "properties": {
            "k":  { "type": "keyword" },
            "l":  { "type": "long" },
            "d":  { "type": "double" },
            "b":  { "type": "boolean" },
            "dt": { "type": "date" },
            "ip": { "type": "ip" }
          }
        }
        """;

    /**
     * Index modes a destination is created in, picked at random so that every mode takes the same writes. Time series is left out, as
     * it needs dimensions and a routing path. The logsdb modes need a {@code @timestamp} in every document, so only a data stream
     * gets them, and a data stream cannot be in lookup mode.
     */
    private static final List<IndexMode> DESTINATION_MODES = List.of(IndexMode.STANDARD, IndexMode.COLUMNAR, IndexMode.LOOKUP);
    private static final List<IndexMode> DATA_STREAM_MODES = List.of(
        IndexMode.STANDARD,
        IndexMode.LOGSDB,
        IndexMode.COLUMNAR,
        IndexMode.LOGSDB_COLUMNAR
    );

    @Override
    @SuppressWarnings("unchecked")
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return CollectionUtils.appendToCopyNoNullElements(
            super.nodePlugins(),
            IngestCommonPlugin.class,
            MockTransportService.TestPlugin.class,
            FailingFieldPlugin.class,
            DataStreamsPlugin.class,
            // The mapping of a failure store uses match_only_text
            MapperExtrasPlugin.class
        );
    }

    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        Settings.Builder settings = Settings.builder().put(super.nodeSettings(nodeOrdinal, otherSettings));
        if (BatchIndexingEnabled.FEATURE_FLAG.isEnabled()) {
            // The setting is rejected while the feature flag is off, which would fail the cluster before the tests can be skipped.
            settings.put(BatchIndexingEnabled.BATCH_INDEXING.getKey(), true);
        }
        // The size of the bulks that INTO sends comes from these settings, which the test cluster randomizes: with the defaults, a few
        // hundred rows go in one 4MB bulk, and tests that fail or count the bulks of a write have no second bulk to work on. Pin the
        // small sizes, so that they always get several.
        settings.put(IndexingPressure.SPLIT_BULK_LOW_WATERMARK.getKey(), "512B");
        settings.put(IndexingPressure.SPLIT_BULK_LOW_WATERMARK_SIZE.getKey(), "1KB");
        settings.put(IndexingPressure.SPLIT_BULK_HIGH_WATERMARK.getKey(), "16KB");
        settings.put(IndexingPressure.SPLIT_BULK_HIGH_WATERMARK_SIZE.getKey(), "256B");
        return settings.build();
    }

    @Before
    public void createDestination() {
        assumeTrue("INTO command required", EsqlCapabilities.Cap.INTO_COMMAND.isEnabled());
        assumeTrue("INTO writes through batch indexing", BatchIndexingEnabled.FEATURE_FLAG.isEnabled());
        assertAcked(indicesAdmin().prepareCreate(DESTINATION).setSettings(destinationSettings()).setMapping(MAPPING));
    }

    public void testTypes() {
        assertInto(
            "ROW k = \"hello\", l = 42, d = 1.5, b = true, dt = TO_DATETIME(\"2026-01-15T12:34:56.789Z\"), ip = TO_IP(\"192.168.1.1\")",
            1
        );
        assertReadBack(List.of(List.of(true, 1.5, "2026-01-15T12:34:56.789Z", "192.168.1.1", "hello", 42L)));
    }

    public void testRowsAndMultiValues() {
        assertInto("ROW k = [\"alpha\", \"beta\"], l = [1, 2] | MV_EXPAND k", 2);
        assertReadBack("KEEP k, l | SORT k", List.of(List.of("alpha", List.of(1L, 2L)), List.of("beta", List.of(1L, 2L))));
    }

    public void testSourceOmitsNullsAndHasDatesInUtc() {
        assertInto(
            "SET time_zone = \"Europe/Paris\"; ROW k = \"only_k\", l = null::long, dt = TO_DATETIME(\"2026-01-15T12:34:56.789Z\")",
            1
        );
        assertSources(DESTINATION, List.of(Map.of("k", "only_k", "dt", "2026-01-15T12:34:56.789Z")));
    }

    public void testInlineStats() {
        assertInto("ROW k = [\"a\", \"b\"] | MV_EXPAND k | INLINE STATS l = COUNT(*)", 2);
        assertReadBack("KEEP k, l | SORT k", List.of(List.of("a", 2L), List.of("b", 2L)));
    }

    public void testDateMathDestination() {
        String dateMathDest = "<dest-into-{now/d}>";
        String resolvedDest = IndexNameExpressionResolver.resolveDateMathExpression(dateMathDest);
        assertAcked(
            indicesAdmin().prepareCreate(resolvedDest)
                .setSettings(destinationSettings())
                .setMapping("{\"properties\":{\"k\":{\"type\":\"keyword\"}}}")
        );
        assertIntoTarget("ROW k = \"x\"", dateMathDest, 1);
    }

    public void testDateMathDestinationCannotAlsoBeRead() {
        // A fixed date, as now/d could roll over to the next day between the name and the query
        String dateMathDest = "<dest-into-{2026.01.01||/d}>";
        String resolvedDest = IndexNameExpressionResolver.resolveDateMathExpression(dateMathDest);
        assertAcked(
            indicesAdmin().prepareCreate(resolvedDest)
                .setSettings(destinationSettings())
                .setMapping("{\"properties\":{\"k\":{\"type\":\"keyword\"}}}")
        );

        VerificationException e = expectThrows(
            VerificationException.class,
            () -> run("FROM " + resolvedDest + " | INTO \"" + dateMathDest + "\"").close()
        );
        assertThat(
            e.getMessage(),
            containsString("INTO destination [" + resolvedDest + "] is also read by the query, through [" + resolvedDest + "]")
        );
    }

    public void testZeroRows() {
        assertInto("ROW k = \"x\" | WHERE k == \"y\"", 0);
        assertInto("ROW k = \"x\" | WHERE false", 0);
    }

    public void testEvalColumnsAreWritten() {
        assertInto("ROW k = [\"ab\", \"c\"] | MV_EXPAND k | EVAL l = LENGTH(k)", 2);
        assertReadBack("KEEP k, l | SORT k", List.of(List.of("ab", 2L), List.of("c", 1L)));
    }

    public void testExplainIntoDoesNotIndex() {
        try (EsqlQueryResponse response = run("EXPLAIN (ROW k = \"explained\" | INTO " + DESTINATION + ")")) {
            List<String> plans = getValuesList(response).stream().map(row -> (String) row.getLast()).toList();
            assertThat(plans, hasItem(containsString("IntoExec")));
        }
        assertReadBack(List.of());
    }

    /** An EXPLAIN never writes, so a destination that is not there is fine, and the EXPLAIN does not create it. */
    public void testExplainIntoMissingDestinationDoesNotCreateIt() {
        String missing = "dest-into-missing";
        try (EsqlQueryResponse response = run("EXPLAIN (ROW k = \"explained\" | INTO " + missing + ")")) {
            List<String> plans = getValuesList(response).stream().map(row -> (String) row.getLast()).toList();
            assertThat(plans, hasItem(containsString("IntoExec")));
        }
        assertFalse(indexExists(missing));
    }

    public void testRefusedRowFailsTheQuery() {
        createDestinationThatRefusesLargeNumbers();
        ElasticsearchStatusException e = expectThrows(
            ElasticsearchStatusException.class,
            () -> run("ROW k = \"ok\", n = 3000000000 | INTO " + DESTINATION).close()
        );
        assertThat(e.status(), equalTo(RestStatus.BAD_REQUEST));
        assertThat(e.getMessage(), containsString("[n]"));
    }

    public void testKeepGoingSkipsRefusedRows() {
        createDestinationThatRefusesLargeNumbers();
        String query = Strings.format("""
            ROW k = ["ok1", "bad", "ok2"]
            | MV_EXPAND k
            | EVAL n = CASE(k == "bad", 3000000000, 1)
            | INTO %s WITH {"keep_going": true}
            """, DESTINATION);
        try (EsqlQueryResponse response = run(query)) {
            assertIntoColumns(response);
            List<Object> summary = singleValue(getValuesList(response));
            assertThat(summary, hasSize(6));
            assertThat(summary.subList(0, 5), equalTo(List.of(3L, 2L, 0L, 0L, 1L)));
            assertRefusals(summary.get(5), 1);
        }
        assertReadBack("KEEP k | SORT k", List.of(List.of("ok1"), List.of("ok2")));
    }

    public void testKeepGoingFromSourceCountsEveryRefusal() {
        createSource();
        createDestinationThatRefusesLargeNumbers();
        try (var response = run("FROM " + SOURCE + " | EVAL n = 3000000000 | INTO " + DESTINATION + " WITH {\"keep_going\": true}")) {
            List<Object> summary = getValuesList(response).getFirst();
            assertThat(summary, hasSize(6));
            assertThat(summary.subList(0, 5), equalTo(List.of(3L, 0L, 0L, 0L, 3L)));
            assertRefusals(summary.get(5), 3);
        }
        assertReadBack(List.of());
    }

    // A runtime field is computed at query time and never indexed, but a strict mapping accepts a value for it, which stays in _source
    public void testColumnNamedAsARuntimeFieldIsKeptInSource() {
        assertAcked(indicesAdmin().prepareDelete(DESTINATION));
        // The columnar modes do not take runtime fields in the mapping
        Settings.Builder settings = destinationSettings(randomFrom(IndexMode.STANDARD, IndexMode.LOOKUP));
        assertAcked(indicesAdmin().prepareCreate(DESTINATION).setSettings(settings).setMapping("""
            {"dynamic": "strict", "properties": {"k": {"type": "keyword"}}, "runtime": {"rt": {"type": "keyword"}}}"""));
        assertInto("ROW k = \"a\", rt = \"b\"", 1);
        assertSources(DESTINATION, List.of(Map.of("k", "a", "rt", "b")));
    }

    // ES|QL reads a binary field as unsupported, and the writer leaves such a column out of the documents without a warning
    public void testUnsupportedColumnIsLeftOutOfTheWrittenDocuments() throws Exception {
        assertAcked(indicesAdmin().prepareCreate(SOURCE).setMapping("""
            {"properties": {"k": {"type": "keyword"}, "b": {"type": "binary"}}}"""));
        indexRandom(true, client().prepareIndex(SOURCE).setSource("k", "a", "b", "aGVsbG8="));
        List<String> warnings = warningsOf("FROM " + SOURCE + " | KEEP k, b | INTO " + DESTINATION);
        assertThat(warnings.stream().filter(warning -> warning.startsWith("INTO")).toList(), empty());
        assertSources(DESTINATION, List.of(Map.of("k", "a")));
    }

    // ES|QL has no _doc_count to read, so the column is one that the query built to say how many documents a row stands for
    public void testDocCountColumnIsWritten() {
        assertInto("ROW k = \"a\", _doc_count = 5", 1);
        assertSources(DESTINATION, List.of(Map.of("k", "a", "_doc_count", 5)));
    }

    // TODO: write a _slice column as the slice of the document, like _id. Until then a slice-enabled destination refuses every row
    public void testSliceEnabledDestinationIsNotSupportedYet() {
        assumeTrue("_slice metadata required", EsqlCapabilities.Cap.METADATA_SLICE.isEnabled());
        String sliced = "dest-into-sliced";
        assertAcked(
            indicesAdmin().prepareCreate(sliced)
                .setSettings(Settings.builder().put("index.slice.enabled", true).put("number_of_shards", 1).put("number_of_replicas", 0))
                .setMapping("{\"dynamic\": \"strict\", \"properties\": {\"k\": {\"type\": \"keyword\"}}}")
        );
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> run("ROW k = \"a\", _slice = \"tenant-a\" | INTO " + sliced).close()
        );
        assertThat(e.getMessage(), containsString("[_slice] is required when [index.slice.enabled] is true"));
    }

    public void testFromSource() {
        createSource();
        assertInto("FROM " + SOURCE, 3);
        assertReadBack(
            "SORT k",
            List.of(
                List.of(true, 1.5, "2026-01-15T12:34:56.789Z", "192.168.1.1", "a", 1L),
                List.of(false, 2.5, "2026-01-16T12:34:56.789Z", "192.168.1.2", "b", 2L),
                List.of(true, 3.5, "2026-01-17T12:34:56.789Z", "192.168.1.3", "c", 3L)
            )
        );
    }

    /**
     * A destination with an ingest pipeline cannot be written as a pre-built batch, so the query fails.
     */
    public void testIngestPipelineIsRejected() {
        String pipelineDest = createDestinationWithPipeline();

        ElasticsearchStatusException e = expectThrows(
            ElasticsearchStatusException.class,
            () -> run("ROW k = \"pipelined\" | INTO " + pipelineDest).close()
        );
        assertThat(e.status(), equalTo(RestStatus.BAD_REQUEST));
        assertThat(e.getMessage(), containsString("ingest pipelines"));
    }

    public void testFromIngestPipelineIsRejectedBeforeDispatch() {
        createSource();
        String pipelineDest = createDestinationWithPipeline();

        int dataNodeRequests = countDataNodeRequests(() -> {
            ElasticsearchStatusException e = expectThrows(
                ElasticsearchStatusException.class,
                () -> run("FROM " + SOURCE + " | KEEP k | INTO " + pipelineDest).close()
            );
            assertThat(e.status(), equalTo(RestStatus.BAD_REQUEST));
            assertThat(e.getMessage(), containsString("ingest pipelines"));
        });
        assertThat(dataNodeRequests, equalTo(0));
    }

    private static final String SAMPLED_SOURCE = "src-into-sampled";
    private static final int SAMPLED_GROUPS = 4;
    /** The fewest rows that approximation can be asked to read. */
    private static final int SAMPLE_ROWS = 10_000;
    private static final String SAMPLED_SUMS = "FROM " + SAMPLED_SOURCE + " | STATS l = SUM(l) BY k";
    /**
     * Approximation only gives confidence intervals when it reads fewer than a tenth of the rows, so a source for them has a bit
     * more than ten times {@link #SAMPLE_ROWS}. Without them it samples whenever the source has more rows than it reads.
     */
    private static final long ROWS_PER_GROUP_FOR_INTERVALS = 28_000;
    private static final long ROWS_PER_GROUP = 5_000;

    /**
     * Rows of 1 in four groups of {@code rowsPerGroup}, so that the sum of a group is {@code rowsPerGroup} and an estimate of it is
     * close to that. The rows are no more than a test needs, as the nodes of the test cluster share a small heap.
     */
    private void createSampledSource(long rowsPerGroup) {
        assertAcked(indicesAdmin().prepareCreate(SAMPLED_SOURCE).setSettings(indexSettings(between(1, 3), 0)).setMapping(MAPPING));
        long rows = SAMPLED_GROUPS * rowsPerGroup;
        int bulkSize = 4_000;
        for (long first = 0; first < rows; first += bulkSize) {
            var bulk = client().prepareBulk();
            for (long i = first; i < Math.min(rows, first + bulkSize); i++) {
                bulk.add(client().prepareIndex(SAMPLED_SOURCE).setSource("k", "g" + i % SAMPLED_GROUPS, "l", 1));
            }
            assertFalse(bulk.get().hasFailures());
        }
        refresh(SAMPLED_SOURCE);
    }

    /** Asserts that {@code destination} holds an estimate of the sum of each group of {@link #SAMPLED_SOURCE}, and not the sums. */
    private void assertEstimatesWritten(String destination, long rowsPerGroup) {
        refresh(destination);
        try (EsqlQueryResponse written = run("FROM " + destination + " | KEEP k, l | SORT k")) {
            List<List<Object>> rows = getValuesList(written);
            assertThat(rows.stream().map(List::getFirst).toList(), equalTo(List.of("g0", "g1", "g2", "g3")));
            List<Long> estimates = rows.stream().map(row -> (Long) row.get(1)).toList();
            // Ten standard deviations of the estimate of a count from a sample
            double probability = (double) SAMPLE_ROWS / (SAMPLED_GROUPS * rowsPerGroup);
            double tolerance = 10 * Math.sqrt(rowsPerGroup * (1 - probability) / probability);
            for (long estimate : estimates) {
                assertThat((double) estimate, closeTo(rowsPerGroup, tolerance));
            }
            assertThat("the sums are estimates", estimates, not(equalTo(Collections.nCopies(SAMPLED_GROUPS, rowsPerGroup))));
        }
    }

    private static List<String> columnNames(EsqlQueryResponse response) {
        return response.columns().stream().map(ColumnInfoImpl::name).toList();
    }

    private static final List<Long> EVERY_GROUP_WRITTEN = List.of((long) SAMPLED_GROUPS, (long) SAMPLED_GROUPS, 0L, 0L, 0L);

    /**
     * Approximation runs a query on a sample of its rows and returns estimates, with their confidence intervals. It applies to a
     * query whatever its rows are sent to: INTO writes what the query would return, which is then the estimates and their
     * confidence intervals.
     * <p>
     * The confidence intervals are columns that INTO writes like those of the query. So a strict destination that does not map
     * them is refused when the query is planned, before any row is written, as for any column that it does not map: that is not
     * a row that the destination refuses, so {@code keep_going} does not let it through. One that maps them takes them.
     */
    public void testApproximatedRowsAreWritten() {
        assumeTrue("requires SET approximation", EsqlCapabilities.Cap.APPROXIMATION_V7.isEnabled());
        createSampledSource(ROWS_PER_GROUP_FOR_INTERVALS);
        String query = "SET approximation={\"rows\": " + SAMPLE_ROWS + "}; " + SAMPLED_SUMS;
        List<String> returned;
        try (EsqlQueryResponse estimates = run(query)) {
            assertThat(estimates.approximationApplied(), equalTo(true));
            returned = columnNames(estimates);
            assertThat(returned, hasItem("_approximation_confidence_interval(l)"));
        }

        String dynamic = createDynamicDestination();
        Written written = write(query + " | INTO " + dynamic);
        assertThat(written.approximationApplied, equalTo(true));
        assertThat(written.approximationWarnings(), empty());
        assertThat(written.stats, equalTo(EVERY_GROUP_WRITTEN));
        assertEstimatesWritten(dynamic, ROWS_PER_GROUP_FOR_INTERVALS);
        try (EsqlQueryResponse readBack = run("FROM " + dynamic)) {
            // A dynamic destination may map a string with a keyword sub-field, which is not a column of the query
            Set<String> columns = new HashSet<>(columnNames(readBack));
            columns.remove("k.keyword");
            assertThat("every column that the query returns is written", columns, equalTo(Set.copyOf(returned)));
        }

        for (String options : List.of("", " WITH {\"keep_going\": true}")) {
            VerificationException e = expectThrows(
                VerificationException.class,
                () -> run(query + " | INTO " + DESTINATION + options).close()
            );
            assertThat(
                e.getMessage(),
                containsString(
                    "INTO cannot write column [_approximation_confidence_interval(l)]: ["
                        + DESTINATION
                        + "] does not map it and its root object is [dynamic: strict]"
                )
            );
        }
        assertReadBack(List.of());

        String mapped = "dest-into-intervals";
        assertAcked(indicesAdmin().prepareCreate(mapped).setSettings(destinationSettings()).setMapping("""
            {
              "dynamic": "strict",
              "properties": {
                "k": { "type": "keyword" },
                "l": { "type": "long" },
                "_approximation_confidence_interval(l)": { "type": "long" },
                "_approximation_certified(l)": { "type": "boolean" }
              }
            }"""));
        written = write(query + " | INTO " + mapped);
        assertThat(written.approximationApplied, equalTo(true));
        assertThat(written.approximationWarnings(), empty());
        assertThat(written.stats, equalTo(EVERY_GROUP_WRITTEN));
        assertEstimatesWritten(mapped, ROWS_PER_GROUP_FOR_INTERVALS);
        try (
            EsqlQueryResponse intervals = run(
                "FROM " + mapped + " | EVAL bounds = MV_COUNT(`_approximation_confidence_interval(l)`) | KEEP bounds"
            )
        ) {
            assertThat(getValuesList(intervals), equalTo(Collections.nCopies(SAMPLED_GROUPS, List.of(2))));
        }
    }

    /** Without confidence intervals, an approximated query only has its own columns, which a strict destination that maps them takes. */
    public void testApproximatedRowsWithoutConfidenceIntervalsAreWritten() {
        assumeTrue("requires SET approximation", EsqlCapabilities.Cap.APPROXIMATION_V7.isEnabled());
        createSampledSource(ROWS_PER_GROUP);
        Written written = write(
            "SET approximation={\"rows\": " + SAMPLE_ROWS + ", \"confidence_level\": null}; " + SAMPLED_SUMS + " | INTO " + DESTINATION
        );
        assertThat(written.approximationApplied, equalTo(true));
        assertThat(written.approximationWarnings(), empty());
        assertThat(written.stats, equalTo(EVERY_GROUP_WRITTEN));
        assertEstimatesWritten(DESTINATION, ROWS_PER_GROUP);
    }

    /** The default of the cluster applies to a query with INTO as to any other. */
    public void testApproximationByDefaultAppliesToInto() {
        assumeTrue("requires SET approximation", EsqlCapabilities.Cap.APPROXIMATION_V7.isEnabled());
        createSampledSource(ROWS_PER_GROUP);
        updateClusterSettings(
            Settings.builder().put("esql.query.settings.approximation", "{\"rows\": " + SAMPLE_ROWS + ", \"confidence_level\": null}")
        );
        try {
            Written written = write(SAMPLED_SUMS + " | INTO " + DESTINATION);
            assertThat(written.approximationApplied, equalTo(true));
            assertThat(written.approximationWarnings(), empty());
            assertThat(written.stats, equalTo(EVERY_GROUP_WRITTEN));
            assertEstimatesWritten(DESTINATION, ROWS_PER_GROUP);
        } finally {
            updateClusterSettings(Settings.builder().putNull("esql.query.settings.approximation"));
        }
    }

    /** A query that cannot be approximated runs on every row, with a warning that says why, and its rows are written. */
    public void testQueryThatCannotBeApproximatedIsWritten() {
        assumeTrue("requires SET approximation", EsqlCapabilities.Cap.APPROXIMATION_V7.isEnabled());
        createSource();
        Written written = write("SET approximation=true; FROM " + SOURCE + " | KEEP k, l | INTO " + DESTINATION);
        assertThat(written.approximationApplied, equalTo(false));
        assertThat(written.warnings, hasItem(containsString("approximation not supported: query must have [STATS]")));
        assertThat(written.stats, equalTo(List.of(3L, 3L, 0L, 0L, 0L)));
        assertReadBack("KEEP k, l | SORT k", List.of(List.of("a", 1L), List.of("b", 2L), List.of("c", 3L)));
    }

    /** A query that does not ask for approximation says nothing about it. */
    public void testIntoWithoutApproximationSaysNothingAboutIt() {
        createSource();
        Written written = write("FROM " + SOURCE + " | KEEP k, l | INTO " + DESTINATION);
        assertNull(written.approximationApplied);
        assertThat(written.approximationWarnings(), empty());
    }

    /** What a query with INTO answered: its warnings, whether it was approximated, and the counts of its statistics row. */
    private record Written(List<String> warnings, Boolean approximationApplied, List<Object> stats) {
        /**
         * The warnings about approximation, however they are worded. Not every warning: the response headers of a node also
         * carry the warnings of the queries that other tests of this suite ran before.
         */
        List<String> approximationWarnings() {
            return warnings.stream().filter(warning -> warning.toLowerCase(Locale.ROOT).contains("approximat")).toList();
        }
    }

    private Written write(String query) {
        AtomicReference<Boolean> approximationApplied = new AtomicReference<>();
        AtomicReference<List<Object>> stats = new AtomicReference<>();
        // The response is read on the thread that answers, so nothing is asserted there
        List<String> warnings = warningsOf(syncEsqlQueryRequest(query), response -> {
            approximationApplied.set(response.approximationApplied());
            stats.set(List.copyOf(getValuesList(response).getFirst().subList(0, 5)));
        });
        return new Written(warnings, approximationApplied.get(), stats.get());
    }

    public void testAllowPartialResultsRequestedForIntoIsIgnoredWithAWarning() {
        Matcher<Iterable<? super String>> warned = hasItem(containsString("allow_partial_results"));

        assertThat(warningsOf(syncEsqlQueryRequest("ROW k = \"a\" | INTO " + DESTINATION).allowPartialResults(true)), warned);
        assertThat(warningsOf(syncEsqlQueryRequest("ROW k = \"b\" | INTO " + DESTINATION)), not(warned));
        assertThat(warningsOf(syncEsqlQueryRequest("ROW k = \"c\" | INTO " + DESTINATION).allowPartialResults(false)), not(warned));
    }

    public void testDescribeOutputIsWritten() {
        createSource();
        String describeDestination = "dest-describe";
        assertAcked(indicesAdmin().prepareCreate(describeDestination).setSettings(destinationSettings()).setMapping("""
            {
              "dynamic": "strict",
              "properties": {
                "name": { "type": "keyword" },
                "type": { "type": "keyword" },
                "role": { "type": "keyword" },
                "field": { "type": "keyword" },
                "origin": { "type": "keyword" },
                "metric_type": { "type": "keyword" },
                "unit": { "type": "keyword" },
                "interval": { "type": "keyword" },
                "time_zone": { "type": "keyword" },
                "description": { "type": "keyword" },
                "original_types": { "type": "keyword" },
                "suggested_cast": { "type": "keyword" },
                "approximation": {
                  "properties": {
                    "type": { "type": "keyword" },
                    "column": { "type": "keyword" }
                  }
                }
              }
            }
            """));

        assertIntoTarget("FROM " + SOURCE + " | DESCRIBE", describeDestination, 6);
        refresh(describeDestination);
        try (EsqlQueryResponse response = run("FROM " + describeDestination + " | KEEP name, type | SORT name")) {
            assertThat(
                getValuesList(response),
                equalTo(
                    List.of(
                        List.of("b", "boolean"),
                        List.of("d", "double"),
                        List.of("dt", "date"),
                        List.of("ip", "ip"),
                        List.of("k", "keyword"),
                        List.of("l", "long")
                    )
                )
            );
        }
    }

    public void testFromWithCommandsBeforeInto() {
        createSource();
        assertInto("FROM " + SOURCE + " | WHERE l > 1 | EVAL d = l * 10.0 | KEEP k, d", 2);
        assertReadBack("KEEP k, d, l | SORT k", List.of(Arrays.asList("b", 20.0, null), Arrays.asList("c", 30.0, null)));
    }

    public void testFromSortLimitInto() {
        createSource();
        assertInto("FROM " + SOURCE + " | SORT k | LIMIT 2 | KEEP k", 2);
        assertReadBack("KEEP k | SORT k", List.of(List.of("a"), List.of("b")));
    }

    public void testUnboundedSortBeforeIntoIsRejected() {
        createSource();
        VerificationException e = expectThrows(
            VerificationException.class,
            () -> run("FROM " + SOURCE + " | SORT k | INTO " + DESTINATION).close()
        );
        assertThat(e.getMessage(), containsString("INTO cannot be preceded by an unbounded SORT [SORT k]"));
        assertThat(e.getMessage(), not(containsString("not supported yet")));
    }

    public void testFromStatsInto() {
        createSource();
        assertInto("FROM " + SOURCE + " | STATS l = SUM(l) BY b | EVAL k = TO_STRING(b)", 2);
        assertReadBack("KEEP k, l | SORT k", List.of(List.of("false", 2L), List.of("true", 4L)));
    }

    public void testForkWithAnAggregatingBranch() {
        createSource();
        assertIntoThenReadBack(
            "FROM " + SOURCE + " | FORK (STATS l = SUM(l)) (WHERE l > 2) | KEEP k, l",
            "KEEP k, l | SORT l",
            List.of(Arrays.asList("c", 3L), Arrays.asList(null, 6L))
        );
    }

    public void testForkBranchColumnIsWrittenToADynamicDestination() {
        String dynamic = createDynamicDestination();
        createSource();
        assertIntoTarget("FROM " + SOURCE + " | FORK (WHERE l < 2) (WHERE l > 2) | KEEP k, _fork", dynamic, 2);
        assertReadBackFrom(dynamic, "KEEP k, _fork | SORT k", List.of(List.of("a", "fork1"), List.of("c", "fork2")));
    }

    public void testTimeSeriesSource() {
        createTimeSeriesSource();
        assertIntoThenReadBack(
            "TS " + TS_SOURCE + " | STATS cpu = AVG(cpu) BY host | EVAL k = host, l = TO_LONG(cpu * 2) | KEEP k, l",
            "KEEP k, l | SORT k",
            List.of(List.of("a", 5L), List.of("b", 7L))
        );
    }

    public void testRawTimeSeriesSource() {
        String dynamic = createDynamicDestination();
        createTimeSeriesSource();
        assertIntoTarget("TS " + TS_SOURCE + " | KEEP host, cpu", dynamic, 3);
        assertReadBackFrom(dynamic, "KEEP host, cpu | SORT host, cpu", List.of(List.of("a", 1.5), List.of("a", 2.5), List.of("b", 3.5)));
    }

    public void testPromqlSource() {
        assumeTrue("requires PROMQL command", EsqlCapabilities.Cap.PROMQL_COMMAND_V0.isEnabled());
        String dynamic = createDynamicDestination();
        createTimeSeriesSource();
        assertIntoTarget(
            "PROMQL index="
                + TS_SOURCE
                + " step=1m start=\"2024-01-01T00:00:00Z\" end=\"2024-01-01T00:05:00Z\" avg(cpu) | RENAME `avg(cpu)` AS cpu_avg",
            dynamic,
            2
        );
        assertReadBackFrom(dynamic, "KEEP cpu_avg | SORT cpu_avg", List.of(List.of(2.5), List.of(2.5)));
    }

    public void testPromqlOverNoIndicesWritesNothing() {
        assumeTrue("requires PROMQL command", EsqlCapabilities.Cap.PROMQL_COMMAND_V0.isEnabled());
        assertIntoTarget(
            "PROMQL index=nomatch* step=1m start=\"2024-01-01T00:00:00Z\" end=\"2024-01-01T00:05:00Z\" avg(cpu)",
            createDynamicDestination(),
            0
        );
    }

    public void testShowSource() {
        String dynamic = createDynamicDestination();
        assertIntoTarget("SHOW INFO", dynamic, 1);
    }

    public void testSubqueryWritesTheRowsOfEveryBranch() {
        createSource();
        assertIntoThenReadBack(
            "FROM " + SOURCE + ", (FROM " + SOURCE + " | WHERE l > 1) | KEEP k, l",
            "KEEP k, l | SORT k, l",
            List.of(List.of("a", 1L), List.of("b", 2L), List.of("b", 2L), List.of("c", 3L), List.of("c", 3L))
        );
    }

    public void testForkBranchesAreNotCappedByTheImplicitLimit() {
        createSourceWithRows(between(2, 5), 1500, "r");
        // Each branch has more rows than the default limit of 1000. INTO adds no limit, so none is pushed into the branches.
        assertInto("FROM " + SOURCE + " | FORK (WHERE true) (WHERE true) | KEEP k", 3000);
    }

    public void testDestinationCannotAlsoBeReadInASubquery() {
        createSource();
        expectThrows(
            VerificationException.class,
            containsString("INTO destination [" + DESTINATION + "] is also read by the query, through [" + DESTINATION + "]"),
            () -> run("FROM " + SOURCE + ", (FROM " + DESTINATION + ") | INTO " + DESTINATION).close()
        );
    }

    public void testManyRowsFromManyShardsAreAllWritten() {
        createSourceWithRows(5, 2000, "x".repeat(4096));
        try (EsqlQueryResponse response = run(requestWithManyWriters("FROM " + SOURCE + " | KEEP k | INTO " + DESTINATION))) {
            assertThat(getValuesList(response), equalTo(List.of(Arrays.asList(2000L, 2000L, 0L, 0L, 0L, null))));
            assertThat(countWriters(response), greaterThan(1L));
        }
        assertReadBack("STATS c = COUNT(*) BY k | STATS groups = COUNT(*), rows = SUM(c)", List.of(List.of(2000L, 2000L)));
    }

    /**
     * Writers on several nodes each create some rows and refuse others, which is where the stats of the writers meet: the counts add up
     * exactly, the details stop at the cap however many each writer reports, and every accepted row is there.
     */
    public void testKeepGoingAddsUpTheStatsOfEveryWriter() {
        int rows = 600;
        // No node holds more than three of the five shards, so the source is spread over at least two nodes
        assertAcked(
            indicesAdmin().prepareCreate(SOURCE)
                .setSettings(indexSettings(5, 0).put("index.routing.allocation.total_shards_per_node", 3))
                .setMapping(MAPPING)
        );
        indexRandom(
            true,
            IntStream.range(0, rows)
                .mapToObj(i -> client().prepareIndex(SOURCE).setSource("k", "k" + i, "l", i))
                .collect(Collectors.toList())
        );
        createDestinationThatRefusesLargeNumbers();
        // The rows with an even l are refused, since their n does not fit the integer field of the destination
        String query = "FROM "
            + SOURCE
            + " | KEEP k, l | EVAL n = CASE(l % 2 == 0, 3000000000, 1) | INTO "
            + DESTINATION
            + " WITH {\"keep_going\": true}";
        try (EsqlQueryResponse response = run(requestWithManyWriters(query))) {
            List<Object> summary = singleValue(getValuesList(response));
            assertThat(summary, hasSize(6));
            assertThat(summary.subList(0, 5), equalTo(List.of(600L, 300L, 0L, 0L, 300L)));
            assertRefusals(summary.get(5), IntoStats.MAX_FAILURE_DETAILS);
            // Writers on one node share their stats, so the stats of several nodes are only merged if writers ran on several nodes
            assertThat(writerNodes(response), hasSize(greaterThan(1)));
        }
        assertReadBack("STATS c = COUNT(*), s = SUM(l)", List.of(List.of(300L, 90_000L)));
    }

    /** A request with several slices per shard and several drivers, instead of whatever the randomized pragmas pick. */
    private static EsqlQueryRequest requestWithManyWriters(String query) {
        EsqlQueryRequest request = syncEsqlQueryRequest(query);
        request.profile(true);
        request.pragmas(
            new QueryPragmas(
                Settings.builder()
                    .put(QueryPragmas.TASK_CONCURRENCY.getKey(), 4)
                    .put(QueryPragmas.DATA_PARTITIONING.getKey(), "doc")
                    .put(QueryPragmas.MIN_DOCS_PER_SLICE.getKey(), 100)
                    .build()
            )
        );
        request.acceptedPragmaRisks(true);
        return request;
    }

    private static Set<String> writerNodes(EsqlQueryResponse response) {
        return response.profile()
            .drivers()
            .stream()
            .filter(driver -> driver.description().equals(ComputeService.DATA_DESCRIPTION))
            .filter(driver -> driver.operators().stream().anyMatch(op -> op.operator().contains("IntoOperator")))
            .map(driver -> driver.nodeName())
            .collect(Collectors.toSet());
    }

    private static long countWriters(EsqlQueryResponse response) {
        return response.profile()
            .drivers()
            .stream()
            .filter(driver -> driver.description().equals(ComputeService.DATA_DESCRIPTION))
            .filter(driver -> driver.operators().stream().anyMatch(op -> op.operator().contains("IntoOperator")))
            .count();
    }

    public void testDestinationCannotAlsoBeRead() {
        assertAcked(indicesAdmin().prepareAliases(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT).addAlias(DESTINATION, "dest-alias"));

        for (String source : List.of(DESTINATION, "dest-alias", "dest-into*")) {
            VerificationException e = expectThrows(
                VerificationException.class,
                () -> run("FROM " + source + " | INTO " + DESTINATION).close()
            );
            assertThat(
                e.getMessage(),
                containsString("INTO destination [" + DESTINATION + "] is also read by the query, through [" + source + "]")
            );
        }
    }

    public void testDestinationWithoutMappingsCannotAlsoBeRead() {
        assertAcked(indicesAdmin().prepareDelete(DESTINATION));
        assertAcked(indicesAdmin().prepareCreate(DESTINATION).setSettings(destinationSettings()));
        assertAcked(indicesAdmin().prepareAliases(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT).addAlias(DESTINATION, "dest-alias"));
        expectThrows(
            VerificationException.class,
            containsString("INTO destination [" + DESTINATION + "] is also read by the query, through [dest-alias]"),
            () -> run("FROM dest-alias | INTO " + DESTINATION).close()
        );
    }

    public void testDestinationCannotAlsoBeReadWithRequestFilterAnalyzesOnce() throws Exception {
        indexRandom(true, client().prepareIndex(DESTINATION).setSource("k", "a"));
        for (boolean withFilter : List.of(false, true)) {
            long into = usageCounter("features.into");
            long from = usageCounter("features.from");
            EsqlQueryRequest request = syncEsqlQueryRequest("FROM " + DESTINATION + " | INTO " + DESTINATION);
            if (withFilter) {
                request.filter(QueryBuilders.existsQuery("k"));
            }
            VerificationException e = expectThrows(
                VerificationException.class,
                containsString("INTO destination [" + DESTINATION + "] is also read by the query"),
                () -> run(request).close()
            );
            assertThat(usageCounter("features.into") - into, equalTo(1L));
            assertThat(usageCounter("features.from") - from, equalTo(1L));
        }
    }

    public void testDestinationCannotAlsoBeReadWithTimeRangeAnalyzesOnce() throws Exception {
        createDataStream();
        long into = usageCounter("features.into");
        VerificationException e = expectThrows(
            VerificationException.class,
            () -> run("FROM " + DATA_STREAM + " | WHERE @timestamp >= \"2025-01-01\" | INTO " + DATA_STREAM).close()
        );
        assertThat(e.getClass(), equalTo(VerificationException.class));
        assertThat(e.getMessage(), containsString("INTO destination [" + DATA_STREAM + "] is also read by the query"));
        assertThat(usageCounter("features.into") - into, equalTo(1L));
    }

    /** Sums a usage counter over every node: the node that coordinated a query counts it. */
    private long usageCounter(String name) throws Exception {
        EsqlStatsRequest request = new EsqlStatsRequest();
        request.includeStats(true);
        return client().execute(EsqlStatsAction.INSTANCE, request)
            .get()
            .getNodes()
            .stream()
            .flatMap(node -> Optional.of(node.getStats()).stream())
            .mapToLong(stats -> stats.get(name))
            .sum();
    }

    public void testFromShardFailureFailsEvenWithPartialResults() {
        // The failing index has no @timestamp, so it sorts first on its node and no row may be written after it
        String node = clusterService().state().nodes().getDataNodes().values().iterator().next().getName();
        Settings.Builder onNode = indexSettings(1, 0).put("index.routing.allocation.require._name", node);
        assertAcked(indicesAdmin().prepareCreate(FAILING_SOURCE).setSettings(onNode).setMapping("""
            {
              "runtime": {
                "fail_me": { "type": "long", "script": { "source": "", "lang": "failing_field" } }
              },
              "properties": { "k": { "type": "keyword" } }
            }
            """));
        indexRandom(true, client().prepareIndex(FAILING_SOURCE).setSource("k", "boom"));
        createSource(onNode, MAPPING.replace("\"k\":", "\"@timestamp\": { \"type\": \"date\" }, \"k\":"));
        EsqlQueryRequest request = syncEsqlQueryRequest(
            "FROM " + SOURCE + "," + FAILING_SOURCE + " | EVAL l = COALESCE(fail_me, l) | KEEP k, l | INTO " + DESTINATION
        ).allowPartialResults(true)
            .pragmas(new QueryPragmas(Settings.builder().put(QueryPragmas.MAX_CONCURRENT_SHARDS_PER_NODE.getKey(), 1).build()))
            .acceptedPragmaRisks(true);
        IllegalStateException e = expectThrows(IllegalStateException.class, () -> run(request).close());
        assertThat(e.getMessage(), equalTo("Accessing failing field"));
        assertReadBack(List.of());
    }

    /**
     * A shard that fails an INTO fails the request of its data node, which sends its peak memory in a response header. Only the data
     * node builds the long string, for the filter that runs before the field that fails is loaded.
     */
    public void testFailureOnADataNodeReportsItsPeakMemory() throws Exception {
        assertAcked(indicesAdmin().prepareCreate(FAILING_SOURCE).setSettings(indexSettings(1, 0)).setMapping("""
            {
              "runtime": {
                "fail_me": { "type": "long", "script": { "source": "", "lang": "failing_field" } }
              },
              "properties": { "k": { "type": "keyword" } }
            }
            """));
        indexRandom(true, client().prepareIndex(FAILING_SOURCE).setSource("k", "boom"));
        EsqlQueryRequest request = syncEsqlQueryRequest(
            "FROM " + FAILING_SOURCE + " | WHERE LENGTH(REPEAT(k, 200000)) == 800000 | EVAL l = fail_me | KEEP k, l | INTO " + DESTINATION
        );
        Map<String, String> log = ActivityLoggingUtils.lastQueryLog(() -> {
            Exception e = expectThrows(
                Exception.class,
                () -> internalCluster().coordOnlyNodeClient().execute(EsqlQueryAction.INSTANCE, request).actionGet(30, TimeUnit.SECONDS)
            );
            assertThat(e.getMessage(), equalTo("Accessing failing field"));
        });
        assertThat(Long.parseLong(log.get(QueryLogging.QUERY_FIELD_RESOURCES_PEAK_MEMORY)), greaterThanOrEqualTo(800_000L));
    }

    public void testShardFailureAfterBulkIsNotRetried() {
        // The destination refuses the n of "b", so the bulk writes "a" and fails on "b"
        createDestinationThatRefusesLargeNumbers();
        createRetrySource();
        client().prepareIndex(RETRY_SOURCE).setSource("k", "a", "extra", "1").get();
        client().prepareIndex(RETRY_SOURCE).setSource("k", "b", "extra", "3000000000").get();
        refresh(RETRY_SOURCE);
        EsqlQueryRequest request = syncEsqlQueryRequest(
            "FROM " + RETRY_SOURCE + " | EVAL n = TO_LONG(extra) | KEEP k, n | INTO " + DESTINATION
        );
        request.pragmas(new QueryPragmas(Settings.builder().put(QueryPragmas.PAGE_SIZE.getKey(), 10).build()));
        request.acceptedPragmaRisks(true);
        ElasticsearchStatusException e = expectThrows(ElasticsearchStatusException.class, () -> run(request).close());
        assertThat(e.getMessage(), startsWith("INTO [dest-into] failed: "));
        assertThat(e.getMessage(), containsString("[n]"));
        assertReadBack("KEEP k", List.of(List.of("a")));
    }

    /**
     * The node fails after it has written a bulk, and before it has returned its stats page, so the coordinator has fetched nothing
     * and the failure looks like one of a read, which could go to the other copy of the shard.
     */
    public void testFailureDuringTheWriteIsNotRetried() {
        internalCluster().ensureAtLeastNumDataNodes(3);
        ensureStableCluster(internalCluster().size());
        List<String> dataNodeNames = clusterService().state().nodes().getDataNodes().values().stream().map(DiscoveryNode::getName).toList();
        String destinationNode = dataNodeNames.getFirst();
        assertAcked(
            indicesAdmin().prepareUpdateSettings(DESTINATION)
                .setSettings(
                    Settings.builder()
                        .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                        .put("index.routing.allocation.require._name", destinationNode)
                )
        );
        ensureGreen(DESTINATION);
        createRetrySource();
        assertAcked(
            indicesAdmin().prepareUpdateSettings(RETRY_SOURCE)
                .setSettings(
                    Settings.builder().put("index.routing.allocation.include._name", dataNodeNames.get(1) + "," + dataNodeNames.get(2))
                )
        );
        ensureGreen(RETRY_SOURCE);
        String wide = "x".repeat(2048);
        indexRandom(
            true,
            IntStream.range(0, 600).mapToObj(i -> client().prepareIndex(RETRY_SOURCE).setSource("k", wide + i)).collect(Collectors.toList())
        );
        AtomicInteger dataNodeRequests = new AtomicInteger();
        AtomicInteger bulks = new AtomicInteger();
        for (String node : internalCluster().getNodeNames()) {
            MockTransportService service = MockTransportService.getInstance(node);
            service.addRequestHandlingBehavior(ComputeService.DATA_ACTION_NAME, (handler, request, channel, task) -> {
                dataNodeRequests.incrementAndGet();
                handler.messageReceived(request, channel, task);
            });
            service.addRequestHandlingBehavior(TransportShardBulkAction.ACTION_NAME, (handler, request, channel, task) -> {
                if (bulks.incrementAndGet() == 2) {
                    channel.sendResponse(new NoShardAvailableActionException(new ShardId(DESTINATION, "_na_", 0), "simulated"));
                } else {
                    handler.messageReceived(request, channel, task);
                }
            });
        }
        try {
            // The writer takes a whole page before it looks at the size of its bulk, so all rows in one page are one bulk, and there
            // would be no second one to fail. The randomized pragmas can pick a page of any size, so pick a small one.
            EsqlQueryRequest request = syncEsqlQueryRequest("FROM " + RETRY_SOURCE + " | KEEP k | INTO " + DESTINATION);
            request.pragmas(new QueryPragmas(Settings.builder().put(QueryPragmas.PAGE_SIZE.getKey(), 10).build()));
            request.acceptedPragmaRisks(true);
            expectThrows(Exception.class, () -> run(request).close());
            assertThat("the second bulk was reached", bulks.get(), greaterThan(1));
            assertThat(dataNodeRequests.get(), equalTo(1));
        } finally {
            for (String node : internalCluster().getNodeNames()) {
                MockTransportService.getInstance(node).clearAllRules();
            }
        }
        assertReadBack("STATS c = COUNT(*) BY k | STATS most = MAX(c)", List.of(List.of(1L)));
    }

    /**
     * The destination passes the coordinator's check and then gets an ingest pipeline, before a data node plans the write. The coordinator
     * is the one that authorizes the caller, so the data node must not tell the caller what is wrong with the destination. A single shard
     * means a single data node request, which is held until the destination has changed.
     */
    public void testDestinationThatChangesBeforeADataNodePlansTheWriteFailsWithoutSayingWhy() throws Exception {
        createSource(indexSettings(1, 0), MAPPING);
        indexRandom(true, client().prepareIndex(SOURCE).setSource("k", "a"));
        CountDownLatch requestArrived = new CountDownLatch(1);
        CountDownLatch destinationChanged = new CountDownLatch(1);
        for (String node : internalCluster().getNodeNames()) {
            MockTransportService.getInstance(node)
                .addRequestHandlingBehavior(ComputeService.DATA_ACTION_NAME, (handler, request, channel, task) -> {
                    requestArrived.countDown();
                    destinationChanged.await();
                    handler.messageReceived(request, channel, task);
                });
        }
        try {
            // The query is expected to fail. The listener only borrows a response, which the action releases afterwards.
            PlainActionFuture<Exception> outcome = new PlainActionFuture<>();
            client().execute(
                EsqlQueryAction.INSTANCE,
                syncEsqlQueryRequest("FROM " + SOURCE + " | KEEP k | INTO " + DESTINATION).pragmas(getPragmas()),
                ActionListener.wrap(response -> outcome.onResponse(null), outcome::onResponse)
            );
            try {
                safeAwait(requestArrived);
                assertAcked(
                    indicesAdmin().prepareUpdateSettings(DESTINATION)
                        .setSettings(Settings.builder().put(IndexSettings.DEFAULT_PIPELINE.getKey(), "some-pipeline"))
                );
            } finally {
                destinationChanged.countDown();
            }
            Exception failure = safeGet(outcome);
            assertNotNull("the query was expected to fail", failure);
            ElasticsearchStatusException e = (ElasticsearchStatusException) ExceptionsHelper.unwrapCause(failure);
            assertThat(e.status(), equalTo(RestStatus.CONFLICT));
            assertThat(e.getMessage(), not(containsString("pipeline")));
        } finally {
            for (String node : internalCluster().getNodeNames()) {
                MockTransportService.getInstance(node).clearAllRules();
            }
        }
    }

    public void testUnknownColumnUnderFalseDynamicIsWrittenWithAWarning() throws Exception {
        String loose = "dest-into-loose";
        // The columnar modes ignore [dynamic: false] and map the column
        assertAcked(
            indicesAdmin().prepareCreate(loose)
                .setSettings(destinationSettings(randomFrom(IndexMode.STANDARD, IndexMode.LOOKUP)))
                .setMapping("{\"dynamic\": false, \"properties\": {\"k\": {\"type\": \"keyword\"}}}")
        );
        List<String> values = warningsOf("ROW k = \"x\", extra = 7 | INTO " + loose);
        assertThat(
            values,
            hasItem(
                "INTO column [extra] is not mapped in ["
                    + loose
                    + "] and will not be indexed, as ["
                    + loose
                    + "] is configured with [dynamic: false]"
            )
        );

        assertSources(loose, List.of(Map.of("k", "x", "extra", 7)));
        Map<String, Object> mapping = indicesAdmin().prepareGetMappings(TEST_REQUEST_TIMEOUT, loose)
            .get()
            .mappings()
            .get(loose)
            .sourceAsMap();
        assertMap(
            mapping,
            matchesMap().entry("dynamic", "false").entry("properties", matchesMap().entry("k", matchesMap().entry("type", "keyword")))
        );
    }

    public void testMetadataColumnsAreDroppedWithAWarningAndIdNamesTheDocument() throws Exception {
        String dest = "dest-into-metadata";
        assertAcked(
            indicesAdmin().prepareCreate(dest)
                .setSettings(destinationSettings())
                .setMapping("{\"properties\": {\"k\": {\"type\": \"keyword\"}}}")
        );
        List<String> values = warningsOf("ROW k = \"x\", _score = 1.5, _id = \"doc-1\" | INTO " + dest);
        assertThat(values, hasItem("INTO dropped metadata column [_score] from the rows it writes"));

        assertSources(dest, List.of(Map.of("k", "x")));
        assertThat(client().prepareGet(dest, "doc-1").get().isExists(), equalTo(true));
    }

    /** Runs {@code query} through a random coordinator and returns the warnings it responded with. */
    private List<String> warningsOf(String query) throws Exception {
        DiscoveryNode coordinator = randomFrom(clusterService().state().nodes().stream().toList());
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<List<String>> warnings = new AtomicReference<>();
        AtomicReference<Exception> failure = new AtomicReference<>();
        execute(client(coordinator.getName()), syncEsqlQueryRequest(query), ActionListener.runAfter(ActionListener.wrap(response -> {
            ThreadContext threadContext = internalCluster().getInstance(TransportService.class, coordinator.getName())
                .getThreadPool()
                .getThreadContext();
            warnings.set(threadContext.getResponseHeaders().getOrDefault("Warning", List.of()));
        }, failure::set), latch::countDown));
        assertTrue("query timed out", latch.await(30, TimeUnit.SECONDS));
        if (failure.get() != null) {
            throw failure.get();
        }
        return warnings.get().stream().map(w -> HeaderWarning.extractWarningValueFromWarningHeader(w, false)).toList();
    }

    public void testAllowPartialResultsDoesNotBypassRowFailure() {
        createDestinationThatRefusesLargeNumbers();
        ElasticsearchStatusException failed = expectThrows(
            ElasticsearchStatusException.class,
            () -> run(syncEsqlQueryRequest("ROW k = \"ok\", n = 3000000000 | INTO " + DESTINATION).allowPartialResults(true)).close()
        );
        assertThat(failed.status(), equalTo(RestStatus.BAD_REQUEST));
        assertThat(failed.getMessage(), containsString("[n]"));
    }

    public void testRefreshByDefaultMakesRowsVisible() {
        disableDestinationRefresh();
        assertInto("ROW k = [\"a\", \"b\"] | MV_EXPAND k", 2);
        assertThat(countDestinationDocuments(), equalTo(2L));
    }

    public void testRefreshByDefaultMakesRowsFromSourceVisible() {
        createSource();
        disableDestinationRefresh();
        assertInto("FROM " + SOURCE, 3);
        assertThat(countDestinationDocuments(), equalTo(3L));
    }

    public void testRefreshFalseLeavesRowsInvisibleUntilRefreshed() {
        disableDestinationRefresh();
        assertRefreshFalseLeavesThreeRowsInvisibleUntilRefreshed("ROW k = [\"a\", \"b\", \"c\"] | MV_EXPAND k");
    }

    public void testRefreshFalseLeavesRowsFromSourceInvisibleUntilRefreshed() {
        createSource();
        disableDestinationRefresh();
        assertRefreshFalseLeavesThreeRowsInvisibleUntilRefreshed("FROM " + SOURCE);
    }

    public void testRefreshSkipsAClosedNonWriteMemberOfTheDestinationAlias() {
        String older = "dest-into-older";
        String alias = "dest-into-alias";
        assertAcked(indicesAdmin().prepareCreate(older).setSettings(destinationSettings()).setMapping(MAPPING));
        assertAcked(
            indicesAdmin().prepareAliases(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT)
                .addAliasAction(IndicesAliasesRequest.AliasActions.add().index(older).alias(alias).writeIndex(false))
                .addAliasAction(IndicesAliasesRequest.AliasActions.add().index(DESTINATION).alias(alias).writeIndex(true))
        );
        assertAcked(indicesAdmin().prepareClose(older));
        disableDestinationRefresh();

        assertIntoTarget("ROW k = [\"a\", \"b\"] | MV_EXPAND k", alias, 2);
        assertThat("the write index was refreshed", countDestinationDocuments(), equalTo(2L));
    }

    public void testIntoRunsOnCoordinatorWithoutDataNodeRequests() {
        assertThat(countDataNodeRequests(() -> assertInto("ROW k = [\"r1\", \"r2\"] | MV_EXPAND k", 2)), equalTo(0));
        assertReadBack("KEEP k | SORT k", List.of(List.of("r1"), List.of("r2")));
    }

    public void testCopyingTwiceWithKeepCountsEveryDocumentAsAConflict() {
        createSource();
        String copy = "FROM "
            + SOURCE
            + " METADATA _id | KEEP _id, k | INTO "
            + DESTINATION
            + " WITH {\"collisions\": \"keep\", \"refresh\": true}";
        try (EsqlQueryResponse response = run(copy)) {
            assertStats(response, IntoStats.builder().total(3).created(3).build());
        }
        try (EsqlQueryResponse response = run(copy)) {
            assertStats(response, IntoStats.builder().total(3).versionConflicts(3).build());
        }
        assertReadBack("KEEP k | SORT k", List.of(List.of("a"), List.of("b"), List.of("c")));
    }

    public void testCollisionsAbortFailsAndLeavesTheExistingDocument() {
        indexExistingDocument();
        ElasticsearchStatusException e = expectThrows(
            ElasticsearchStatusException.class,
            // A columnar destination names the document [id] in the conflict, and the other modes by its id
            matchesPattern(
                "INTO \\["
                    + DESTINATION
                    + "] failed: (\\[a]|id): version conflict, document already exists \\(current version \\[1]\\); "
                    + "to handle documents that already exist, use \"collisions\": \"keep\" or \"collisions\": \"replace\""
            ),
            () -> run(COLLIDING_ROWS + " | INTO " + DESTINATION + " WITH {\"collisions\": \"abort\"}").close()
        );
        assertThat(e.status(), equalTo(RestStatus.CONFLICT));
        assertReadBackWithIds("WHERE _id == \"a\" | KEEP k, l", List.of(List.of("old", 1L)));
    }

    public void testCollisionsKeepCountsConflictsAndLeavesTheExistingDocument() {
        indexExistingDocument();
        try (EsqlQueryResponse response = run(COLLIDING_ROWS + " | INTO " + DESTINATION + " WITH {\"collisions\": \"keep\"}")) {
            assertStats(response, IntoStats.builder().total(2).created(1).versionConflicts(1).build());
        }
        assertReadBackWithIds("KEEP _id, k, l | SORT _id", List.of(Arrays.asList("a", "old", 1L), Arrays.asList("b", "new", null)));
    }

    public void testCollisionsReplaceOverwritesTheWholeDocument() {
        indexExistingDocument();
        try (EsqlQueryResponse response = run(COLLIDING_ROWS + " | INTO " + DESTINATION + " WITH {\"collisions\": \"REPLACE\"}")) {
            assertStats(response, IntoStats.builder().total(2).created(1).updated(1).build());
        }
        // l was only on the old document, so a replace drops it
        assertReadBackWithIds("KEEP _id, k, l | SORT _id", List.of(Arrays.asList("a", "new", null), Arrays.asList("b", "new", null)));
    }

    public void testNullIdLeavesTheIdToTheDestinationUnderEveryPolicy() {
        for (Collisions collisions : Collisions.values()) {
            String name = collisions.optionValue();
            try (
                var response = run(
                    "ROW _id = null, k = \"" + name + "\" | INTO " + DESTINATION + " WITH {\"collisions\": \"" + name + "\"}"
                )
            ) {
                assertStats(response, IntoStats.builder().total(1).created(1).build());
            }
        }
        assertReadBack("KEEP k | SORT k", List.of(List.of("abort"), List.of("keep"), List.of("replace")));
    }

    private static final String ROWS_WITH_INVALID_IDS = """
        ROW x = [1, 2, 3, 4, 5]
        | MV_EXPAND x
        | EVAL _id = CASE(x == 2, "", x == 3, REPEAT("x", 513), x == 4, MV_APPEND("p", "q"), CONCAT("id", TO_STRING(x))),
               k = CONCAT("k", TO_STRING(x))
        | KEEP _id, k
        """;

    /** An empty, over-long or multi-valued {@code _id} is refused on its own, and does not take the valid rows around it with it. */
    public void testKeepGoingRefusesOnlyTheRowsWithAnInvalidId() {
        try (var response = run(ROWS_WITH_INVALID_IDS + "| INTO " + DESTINATION + " WITH {\"keep_going\": true}")) {
            IntoStats expected = IntoStats.builder()
                .total(5)
                .created(2)
                .failures(3)
                .failureDetails(
                    List.of(
                        "[400] if _id is specified it must not be empty",
                        "[400] _id is too long, must be no longer than 512 bytes but was: 513",
                        "[400] [_id] must be single-valued, found [p, q]"
                    )
                )
                .build();
            assertStats(response, expected);
        }
        assertReadBackWithIds("KEEP _id, k | SORT _id", List.of(List.of("id1", "k1"), List.of("id5", "k5")));
    }

    public void testInvalidIdFailsTheQueryWithoutKeepGoing() {
        ElasticsearchStatusException e = expectThrows(
            ElasticsearchStatusException.class,
            equalTo("INTO [" + DESTINATION + "] failed: if _id is specified it must not be empty"),
            () -> run(ROWS_WITH_INVALID_IDS + "| INTO " + DESTINATION + " WITH {\"keep_going\": false}").close()
        );
        assertThat(e.status(), equalTo(RestStatus.BAD_REQUEST));
        assertReadBack(List.of());
    }

    public void testAPolicyOtherThanAbortOnAnExistingDataStreamIsRejected() {
        createDataStream();
        for (Collisions collisions : List.of(Collisions.KEEP, Collisions.REPLACE)) {
            String name = collisions.optionValue();
            expectThrows(
                VerificationException.class,
                containsString("INTO collisions [" + name + "] is not supported on data stream [" + DATA_STREAM + "]"),
                () -> run("ROW k = \"y\" | INTO " + DATA_STREAM + " WITH {\"collisions\": \"" + name + "\"}").close()
            );
        }
    }

    public void testAbortOnADataStreamFailsOnAConflict() {
        createDataStream();
        String query = "ROW @timestamp = TO_DATETIME(\"2026-01-01T00:00:00Z\"), _id = \"a\", k = \"x\" | INTO "
            + DATA_STREAM
            + " WITH {\"collisions\": \"abort\"}";
        try (EsqlQueryResponse response = run(query)) {
            assertStats(response, IntoStats.builder().total(1).created(1).build());
        }
        ElasticsearchStatusException e = expectThrows(
            ElasticsearchStatusException.class,
            // The message ends where the conflict does: the hint to use another policy would only point to what a data stream rejects
            endsWith("version conflict, document already exists (current version [1])"),
            () -> run(query).close()
        );
        assertThat(e.status(), equalTo(RestStatus.CONFLICT));
    }

    public void testDestinationCannotAlsoBeReadThroughItsFailureStore() {
        String dataStream = DATA_STREAM_PREFIX + "with-failure-store";
        assertAcked(
            client().execute(
                TransportPutComposableIndexTemplateAction.TYPE,
                new TransportPutComposableIndexTemplateAction.Request("into-fs-template").indexTemplate(
                    ComposableIndexTemplate.builder()
                        .indexPatterns(List.of(dataStream))
                        .template(
                            Template.builder()
                                .dataStreamOptions(new DataStreamOptions.Template(new DataStreamFailureStore.Template(true, null)))
                        )
                        .dataStreamTemplate(new ComposableIndexTemplate.DataStreamTemplate())
                        .build()
                )
            )
        );
        assertAcked(
            client().execute(
                CreateDataStreamAction.INSTANCE,
                new CreateDataStreamAction.Request(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT, dataStream)
            )
        );
        // A document that does not fit its mapping is redirected to the failure store, which also creates it
        client().bulk(
            new BulkRequest().add(client().prepareIndex(dataStream).setOpType(OpType.CREATE).setSource("@timestamp", 1).request())
                .add(client().prepareIndex(dataStream).setOpType(OpType.CREATE).setSource("@timestamp", "invalid").request())
        ).actionGet();
        // The rows that fail to be written to the data stream land in the failure store that the query is reading
        expectThrows(
            VerificationException.class,
            containsString("INTO destination [" + dataStream + "] is also read by the query, through [" + dataStream + "::failures]"),
            () -> run("FROM " + dataStream + "::failures | KEEP @timestamp | EVAL n = 3000000000 | INTO " + dataStream).close()
        );
    }

    private void disableDestinationRefresh() {
        assertAcked(indicesAdmin().prepareUpdateSettings(DESTINATION).setSettings(Settings.builder().put("index.refresh_interval", -1)));
    }

    private void assertRefreshFalseLeavesThreeRowsInvisibleUntilRefreshed(String producer) {
        // A replica refreshes when its recovery ends, which shows the rows that were written to it while it was recovering
        ensureGreen(DESTINATION);
        try (EsqlQueryResponse response = run(producer + " | INTO " + DESTINATION + " WITH {\"refresh\": false}")) {
            assertStats(response, IntoStats.builder().total(3).created(3).build());
        }
        assertThat(countDestinationDocuments(), equalTo(0L));
        refresh(DESTINATION);
        assertThat(countDestinationDocuments(), equalTo(3L));
    }

    private long countDestinationDocuments() {
        try (EsqlQueryResponse response = run("FROM " + DESTINATION + " | STATS c = COUNT(*)")) {
            return (long) getValuesList(response).getFirst().getFirst();
        }
    }

    private void indexExistingDocument() {
        indexRandom(true, client().prepareIndex(DESTINATION).setId("a").setSource("k", "old", "l", 1));
    }

    private void createDataStream() {
        putDataStreamTemplate();
        client().prepareIndex(DATA_STREAM)
            .setCreate(true)
            .setSource("@timestamp", "2025-12-31T00:00:00Z", "k", "seed")
            .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE)
            .get();
    }

    private void putDataStreamTemplate() {
        assertAcked(
            client().execute(
                TransportPutComposableIndexTemplateAction.TYPE,
                new TransportPutComposableIndexTemplateAction.Request("into-ds-template").indexTemplate(
                    ComposableIndexTemplate.builder()
                        .indexPatterns(List.of(DATA_STREAM_PREFIX + "*"))
                        .template(Template.builder().settings(destinationSettings(randomFrom(DATA_STREAM_MODES))))
                        .dataStreamTemplate(new ComposableIndexTemplate.DataStreamTemplate())
                        .build()
                )
            )
        );
    }

    private Settings.Builder destinationSettings() {
        return destinationSettings(randomFrom(DESTINATION_MODES));
    }

    /** The settings of a destination in the given mode. Lookup mode needs a single shard. */
    private Settings.Builder destinationSettings(IndexMode mode) {
        logger.info("--> destination index mode [{}]", mode);
        Settings.Builder settings = Settings.builder().put(IndexSettings.MODE.getKey(), mode.getName());
        if (mode == IndexMode.LOOKUP) {
            settings.put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1);
        }
        return settings;
    }

    private int countDataNodeRequests(Runnable action) {
        AtomicInteger dataNodeRequests = new AtomicInteger();
        for (String node : internalCluster().getNodeNames()) {
            MockTransportService.getInstance(node)
                .addRequestHandlingBehavior(ComputeService.DATA_ACTION_NAME, (handler, request, channel, task) -> {
                    dataNodeRequests.incrementAndGet();
                    handler.messageReceived(request, channel, task);
                });
        }
        try {
            action.run();
        } finally {
            for (String node : internalCluster().getNodeNames()) {
                MockTransportService.getInstance(node).clearAllRules();
            }
        }
        return dataNodeRequests.get();
    }

    private void createSource() {
        createSource(indexSettings(between(2, 5), 0), MAPPING);
    }

    private void createSourceWithRows(int shards, int rows, String keyPrefix) {
        assertAcked(indicesAdmin().prepareCreate(SOURCE).setSettings(indexSettings(shards, 0)).setMapping(MAPPING));
        indexRandom(
            true,
            IntStream.range(0, rows).mapToObj(i -> client().prepareIndex(SOURCE).setSource("k", keyPrefix + i)).collect(Collectors.toList())
        );
    }

    /** Creates a destination without mappings, which accepts any field. */
    private String createDynamicDestination() {
        String name = "dest-into-dynamic";
        assertAcked(indicesAdmin().prepareCreate(name).setSettings(destinationSettings()));
        return name;
    }

    private void createTimeSeriesSource() {
        assertAcked(
            indicesAdmin().prepareCreate(TS_SOURCE)
                .setSettings(
                    Settings.builder()
                        .put("index.mode", "time_series")
                        .putList("index.routing_path", List.of("host"))
                        .put("index.time_series.start_time", "2020-01-01T00:00:00Z")
                        .put("index.time_series.end_time", "2030-01-01T00:00:00Z")
                )
                .setMapping(
                    "@timestamp",
                    "type=date",
                    "host",
                    "type=keyword,time_series_dimension=true",
                    "cpu",
                    "type=double,time_series_metric=gauge"
                )
        );
        // indexRandom adds routed bogus documents, which time series indices reject
        var bulk = client().prepareBulk().setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
        Object[][] points = {
            { "2024-01-01T00:00:00Z", "a", 1.5 },
            { "2024-01-01T00:01:00Z", "a", 2.5 },
            { "2024-01-01T00:00:00Z", "b", 3.5 } };
        for (Object[] point : points) {
            bulk.add(client().prepareIndex(TS_SOURCE).setSource("@timestamp", point[0], "host", point[1], "cpu", point[2]));
        }
        assertFalse(bulk.get().hasFailures());
    }

    private void createSource(Settings.Builder settings, String mapping) {
        assertAcked(indicesAdmin().prepareCreate(SOURCE).setSettings(settings).setMapping(mapping));
        indexRandom(
            true,
            client().prepareIndex(SOURCE)
                .setSource("k", "a", "l", 1, "d", 1.5, "b", true, "dt", "2026-01-15T12:34:56.789Z", "ip", "192.168.1.1"),
            client().prepareIndex(SOURCE)
                .setSource("k", "b", "l", 2, "d", 2.5, "b", false, "dt", "2026-01-16T12:34:56.789Z", "ip", "192.168.1.2"),
            client().prepareIndex(SOURCE)
                .setSource("k", "c", "l", 3, "d", 3.5, "b", true, "dt", "2026-01-17T12:34:56.789Z", "ip", "192.168.1.3")
        );
    }

    private void assertSources(String index, List<Map<String, Object>> expected) {
        refresh(index);
        assertResponse(
            prepareSearch(index),
            r -> assertThat(Arrays.stream(r.getHits().getHits()).map(SearchHit::getSourceAsMap).toList(), equalTo(expected))
        );
    }

    // Now that a column the mapping does not have fails at planning, a refused row needs a value that its field cannot take
    private void createDestinationThatRefusesLargeNumbers() {
        assertAcked(indicesAdmin().prepareDelete(DESTINATION));
        assertAcked(
            indicesAdmin().prepareCreate(DESTINATION)
                .setSettings(destinationSettings())
                .setMapping(MAPPING.replace("\"k\":", "\"n\": { \"type\": \"integer\" }, \"k\":"))
        );
    }

    /** The details of the refusals of a write: one string for a single refusal, and a list for several. */
    private static void assertRefusals(Object details, int count) {
        List<?> refusals = details instanceof List<?> list ? list : List.of(details);
        assertThat(refusals, hasSize(count));
        refusals.forEach(refusal -> assertThat((String) refusal, matchesPattern(REFUSAL)));
    }

    private void createRetrySource() {
        assertAcked(indicesAdmin().prepareCreate(RETRY_SOURCE).setSettings(indexSettings(1, 1)).setMapping("""
            { "properties": { "k": { "type": "keyword" }, "extra": { "type": "keyword" } } }
            """));
        ensureGreen(RETRY_SOURCE);
    }

    private String createDestinationWithPipeline() {
        String pipeline = "into-add-field-pipeline";
        String pipelineDest = "dest-into-with-pipeline";

        IngestPipelineTestUtils.putJsonPipeline(client(), pipeline, """
            {"processors": [{"set": {"field": "pipeline_ran", "value": true}}]}""");

        assertAcked(
            indicesAdmin().prepareCreate(pipelineDest)
                .setSettings(destinationSettings().put(IndexSettings.DEFAULT_PIPELINE.getKey(), pipeline))
                .setMapping("""
                    {
                      "dynamic": "strict",
                      "properties": {
                        "k":            { "type": "keyword" },
                        "pipeline_ran": { "type": "boolean" }
                      }
                    }""")
        );
        return pipelineDest;
    }

    private List<String> warningsOf(EsqlQueryRequest request) {
        return warningsOf(request, response -> {});
    }

    /**
     * Runs the request with {@code client}, for the tests that read what the node of that client answered with, such as its
     * warnings. A subclass that runs the queries of {@link #run} in another way runs these in that way too.
     */
    protected void execute(Client client, EsqlQueryRequest request, ActionListener<EsqlQueryResponse> listener) {
        client.execute(EsqlQueryAction.INSTANCE, request, listener);
    }

    /** Runs the request and returns the warnings it responded with, after {@code onResponse} has looked at the response. */
    private List<String> warningsOf(EsqlQueryRequest request, Consumer<EsqlQueryResponse> onResponse) {
        // One client: each call to client() picks a random node, and the warnings are in the thread context of the node that ran it
        Client client = client();
        PlainActionFuture<List<String>> warnings = new PlainActionFuture<>();
        // The framework releases the response after the listener returns, so it is not closed here
        execute(client, request, ActionListener.wrap(response -> {
            onResponse.accept(response);
            warnings.onResponse(
                client.threadPool()
                    .getThreadContext()
                    .getResponseHeaders()
                    .getOrDefault("Warning", List.of())
                    .stream()
                    .map(w -> HeaderWarning.extractWarningValueFromWarningHeader(w, false))
                    .toList()
            );
        }, warnings::onFailure));
        return warnings.actionGet(30, TimeUnit.SECONDS);
    }

    private void assertInto(String producer, long rows) {
        assertIntoTarget(producer, DESTINATION, rows);
    }

    private void assertIntoThenReadBack(String producer, String readBack, List<List<Object>> expected) {
        assertInto(producer, expected.size());
        assertReadBack(readBack, expected);
    }

    private void assertIntoTarget(String producer, String target, long rows) {
        try (EsqlQueryResponse response = run(producer + " | INTO " + target)) {
            assertStats(response, IntoStats.builder().total(rows).created(rows).build());
        }
    }

    private static void assertIntoColumns(EsqlQueryResponse response) {
        assertColumnNames(response.columns(), List.of("total", "created", "updated", "version_conflicts", "failures", "failure_details"));
        assertColumnTypes(response.columns(), List.of("long", "long", "long", "long", "long", "keyword"));
    }

    private void assertStats(EsqlQueryResponse response, IntoStats stats) {
        assertIntoColumns(response);
        List<String> details = stats.failureDetails().isEmpty() ? null : stats.failureDetails();
        var asList = Arrays.asList(stats.total(), stats.created(), stats.updated(), stats.versionConflicts(), stats.failures(), details);
        assertThat(singleValue(getValuesList(response)), equalTo(asList));
    }

    private void assertReadBack(List<List<Object>> expected) {
        assertReadBack("", expected);
    }

    private void assertReadBackWithIds(String commands, List<List<Object>> expected) {
        refresh(DESTINATION);
        try (EsqlQueryResponse response = run("FROM " + DESTINATION + " METADATA _id | " + commands)) {
            assertThat(getValuesList(response), equalTo(expected));
        }
    }

    private void assertReadBack(String commands, List<List<Object>> expected) {
        assertReadBackFrom(DESTINATION, commands, expected);
    }

    private void assertReadBackFrom(String index, String commands, List<List<Object>> expected) {
        refresh(index);
        String query = commands.isEmpty() ? "FROM " + index : "FROM " + index + " | " + commands;
        try (EsqlQueryResponse response = run(query)) {
            assertThat(getValuesList(response), equalTo(expected));
        }
    }
}
