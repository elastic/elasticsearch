/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.action.admin.indices.template.put.TransportPutComposableIndexTemplateAction;
import org.elasticsearch.action.bulk.BatchIndexingEnabled;
import org.elasticsearch.action.bulk.TransportShardBulkAction;
import org.elasticsearch.action.datastreams.CreateDataStreamAction;
import org.elasticsearch.cluster.metadata.ComposableIndexTemplate;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.Template;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.compress.CompressedXContent;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.datastreams.DataStreamsPlugin;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexingPressure;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.xpack.constantkeyword.ConstantKeywordMapperPlugin;
import org.elasticsearch.xpack.core.async.GetAsyncResultRequest;
import org.elasticsearch.xpack.unsignedlong.UnsignedLongMapperPlugin;
import org.junit.Before;

import java.io.IOException;
import java.math.BigInteger;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.matchesPattern;

// A planning-time check cannot see the values of the rows, so the destination's mapper refuses some of them at runtime.
@ESIntegTestCase.ClusterScope(minNumDataNodes = 2)
public class IntoRuntimeFailuresIT extends AbstractEsqlIntegTestCase {

    private static final String SOURCE = "src-into-runtime";
    private static final String RUNTIME_DESTINATION = "dest-into-runtime";
    private static final int LARGE_WRITE_ROWS = 2000;
    /** How long the server waits for an async result; the client waits a little longer so the server answers first. */
    private static final long ASYNC_RESULT_TIMEOUT_SECONDS = 60;

    /** A column value that the destination field accepts, and one that it refuses. */
    private record Refusal(String name, String fieldMapping, String good, String bad) {}

    private static final List<Refusal> REFUSALS = List.of(
        new Refusal("long-into-integer", """
            { "type": "integer" }""", "1::long", "3000000000"),
        new Refusal("integer-into-short", """
            { "type": "short" }""", "1", "40000"),
        new Refusal("negative-long-into-unsigned-long", """
            { "type": "unsigned_long" }""", "1::long", "TO_LONG(-1)"),
        new Refusal("unsigned-long-max-into-long", """
            { "type": "long" }""", "TO_UNSIGNED_LONG(1)", "TO_UNSIGNED_LONG(\"18446744073709551615\")"),
        new Refusal("keyword-that-is-not-a-number-into-long", """
            { "type": "long" }""", "\"12\"", "\"abc\""),
        // Without coercion no string parses as a long, so the good row leaves the field out.
        new Refusal("numeric-keyword-into-long-without-coercion", """
            { "type": "long", "coerce": false }""", "null::keyword", "\"12\""),
        new Refusal("keyword-into-boolean", """
            { "type": "boolean" }""", "\"true\"", "\"maybe\""),
        new Refusal("keyword-into-ip", """
            { "type": "ip" }""", "\"192.168.1.1\"", "\"not-an-ip\""),
        new Refusal("datetime-before-the-epoch-into-date-nanos", """
            { "type": "date_nanos" }""", "TO_DATETIME(\"2026-01-01T00:00:00Z\")", "TO_DATETIME(\"1960-01-01T00:00:00Z\")"),
        new Refusal("keyword-that-is-not-a-date-into-date", """
            { "type": "date" }""", "\"2026-01-01T00:00:00Z\"", "\"not-a-date\""),
        new Refusal("dense-vector-with-other-dimensions", """
            { "type": "dense_vector", "dims": 3, "index": false }""", "TO_DENSE_VECTOR([1.0, 2.0, 3.0])", "TO_DENSE_VECTOR([1.0, 2.0])"),
        new Refusal("keyword-into-constant-keyword-with-another-value", """
            { "type": "constant_keyword", "value": "fixed" }""", "\"fixed\"", "\"other\"")
    );

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return CollectionUtils.concatLists(
            List.copyOf(super.nodePlugins()),
            List.of(
                MockTransportService.TestPlugin.class,
                DataStreamsPlugin.class,
                ConstantKeywordMapperPlugin.class,
                UnsignedLongMapperPlugin.class,
                EsqlAsyncActionIT.LocalStateEsqlAsync.class
            )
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
        // hundred rows go in one 4MB bulk, and the large write has no second bulk to work on. Pin the small sizes, so that it always
        // gets several.
        settings.put(IndexingPressure.SPLIT_BULK_LOW_WATERMARK.getKey(), "512B");
        settings.put(IndexingPressure.SPLIT_BULK_LOW_WATERMARK_SIZE.getKey(), "1KB");
        settings.put(IndexingPressure.SPLIT_BULK_HIGH_WATERMARK.getKey(), "16KB");
        settings.put(IndexingPressure.SPLIT_BULK_HIGH_WATERMARK_SIZE.getKey(), "256B");
        return settings.build();
    }

    @Before
    public void requireInto() {
        assumeTrue("INTO command required", EsqlCapabilities.Cap.INTO_COMMAND.isEnabled());
        assumeTrue("INTO writes through batch indexing", BatchIndexingEnabled.FEATURE_FLAG.isEnabled());
    }

    public void testRuntimeRefusals() {
        for (Refusal refusal : REFUSALS) {
            String base = RUNTIME_DESTINATION + "-" + refusal.name();
            for (String destination : runtimeDestinations(base)) {
                createRuntimeDestination(destination, refusal.fieldMapping());
            }
            assertRefusedAtRuntime(base, "f", refusal.good(), refusal.bad(), "[f]");
        }
    }

    public void testRuntimeNullTimestampIntoDataStream() throws IOException {
        assertAcked(
            client().execute(
                TransportPutComposableIndexTemplateAction.TYPE,
                new TransportPutComposableIndexTemplateAction.Request("into-runtime-ds").indexTemplate(
                    ComposableIndexTemplate.builder()
                        .indexPatterns(List.of(RUNTIME_DESTINATION + "*"))
                        .template(Template.builder().settings(batchIndexingSettings()).mappings(CompressedXContent.fromJSON("""
                            { "properties": { "@timestamp": { "type": "date" }, "k": { "type": "keyword" } } }""")))
                        .dataStreamTemplate(new ComposableIndexTemplate.DataStreamTemplate())
                        .build()
                )
            )
        );
        for (String destination : runtimeDestinations(RUNTIME_DESTINATION)) {
            assertAcked(
                client().execute(
                    CreateDataStreamAction.INSTANCE,
                    new CreateDataStreamAction.Request(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT, destination)
                )
            );
        }
        assertRefusedAtRuntime(
            RUNTIME_DESTINATION,
            "@timestamp",
            "TO_DATETIME(\"2026-01-01T00:00:00Z\")",
            "null::datetime",
            "[@timestamp]"
        );
    }

    // The first row maps f as a date by date detection, so a later row that is not a date is refused
    public void testRuntimeDynamicDateDetectionRefusesALaterRow() {
        String mapping = """
            { "properties": { "k": { "type": "keyword" } } }""";
        for (String destination : runtimeDestinations(RUNTIME_DESTINATION)) {
            assertAcked(
                indicesAdmin().prepareCreate(destination).setSettings(batchIndexingSettings().put(singleShard())).setMapping(mapping)
            );
        }
        assertRefusedAtRuntime(RUNTIME_DESTINATION, "f", "\"2026-01-01\"", "\"abc\"", "[f]");
    }

    // With ignore_malformed the destination keeps the row and drops the value, so nothing fails
    public void testRuntimeIgnoreMalformedKeepsTheRow() {
        createRuntimeDestination(RUNTIME_DESTINATION, """
            { "type": "integer", "ignore_malformed": true }""");
        assertIntoTarget(goodThenBad("f", "1::long", "3000000000"), RUNTIME_DESTINATION, 2);
        refresh(RUNTIME_DESTINATION);
        try (EsqlQueryResponse response = run("FROM " + RUNTIME_DESTINATION + " METADATA _ignored | KEEP k, f, _ignored | SORT k")) {
            assertThat(getValuesList(response), equalTo(List.of(Arrays.asList("bad", null, "f"), Arrays.asList("good", 1, null))));
        }
    }

    // Above Long.MAX_VALUE it is written as a decimal string, which an unsigned_long field parses exactly
    public void testRuntimeUnsignedLongMaxRoundTrips() {
        createRuntimeDestination(RUNTIME_DESTINATION, """
            { "type": "unsigned_long" }""");
        assertIntoTarget(
            """
                ROW k = ["many", "max"] | MV_EXPAND k
                | EVAL f = CASE(k == "max", TO_UNSIGNED_LONG("18446744073709551615"), TO_UNSIGNED_LONG(["7", "18446744073709551614"]))""",
            RUNTIME_DESTINATION,
            2
        );
        refresh(RUNTIME_DESTINATION);
        try (EsqlQueryResponse response = run("FROM " + RUNTIME_DESTINATION + " | KEEP k, f | SORT k")) {
            assertThat(
                getValuesList(response),
                equalTo(
                    List.of(
                        List.of("many", List.of(7L, new BigInteger("18446744073709551614"))),
                        List.of("max", new BigInteger("18446744073709551615"))
                    )
                )
            );
        }
    }

    // Dynamic mapping takes a field's type from the first value, so a string would make it a text field and later numbers would be
    // stored as strings without a failure. The write fails instead, whatever the order of the rows.
    public void testRuntimeUnsignedLongMaxIntoADynamicallyMappedFieldFails() {
        for (String order : List.of("small-first", "large-first")) {
            String destination = RUNTIME_DESTINATION + "-" + order;
            assertAcked(indicesAdmin().prepareCreate(destination).setSettings(batchIndexingSettings().put(singleShard())).setMapping("""
                { "properties": { "k": { "type": "keyword" } } }"""));
            String small = "TO_UNSIGNED_LONG(1)";
            String large = "TO_UNSIGNED_LONG(\"18446744073709551615\")";
            String values = order.equals("small-first") ? small + ", " + large : large + ", " + small;
            String query = Strings.format("""
                ROW k = ["a", "b"] | MV_EXPAND k | EVAL f = CASE(k == "a", %s) | INTO %s""", values, destination);
            ElasticsearchStatusException e = expectThrows(ElasticsearchStatusException.class, () -> run(query).close());
            assertThat(order, e.status(), equalTo(RestStatus.BAD_REQUEST));
            assertThat(order, e.getMessage(), containsString("column [f]"));
            assertThat(order, e.getMessage(), containsString("dynamic mapping"));
        }
    }

    public void testKeepGoingCountsEveryRowOfALargeWrite() {
        assertKeepGoingCountsEveryRowOfALargeWrite(this::run);
    }

    public void testKeepGoingCountsEveryRowOfALargeWriteAsync() {
        assertKeepGoingCountsEveryRowOfALargeWrite(this::runAsync);
    }

    /** Many rows from several shards, one of which overflows the destination: it alone is counted as a failure. */
    private void assertKeepGoingCountsEveryRowOfALargeWrite(Function<String, EsqlQueryResponse> runner) {
        long total = LARGE_WRITE_ROWS;
        long created = LARGE_WRITE_ROWS - 1L;
        long failures = 1L;
        createLargeWriteSource(indexSettings(between(2, 5), 0));
        createRuntimeDestination(RUNTIME_DESTINATION, """
            { "type": "integer" }""");
        try (EsqlQueryResponse response = runner.apply(largeWriteQuery(" WITH {\"keep_going\": true}"))) {
            List<Object> summary = getValuesList(response).getFirst();
            assertThat(summary.subList(0, 5), equalTo(List.of(total, created, 0L, 0L, failures)));
            String detail = (String) summary.get(5);
            assertThat(detail, matchesPattern("(?s)\\[400] .*\\[f].*"));
        }
        assertThat(countRows(RUNTIME_DESTINATION), equalTo(created));
    }

    /** The row in the middle of the source is the one that overflows. */
    private void createLargeWriteSource(Settings.Builder settings) {
        assertAcked(indicesAdmin().prepareCreate(SOURCE).setSettings(settings).setMapping("""
            { "properties": { "k": { "type": "keyword" }, "n": { "type": "long" } } }"""));
        int bad = LARGE_WRITE_ROWS / 2;
        indexRandom(
            true,
            IntStream.range(0, LARGE_WRITE_ROWS)
                .mapToObj(i -> client().prepareIndex(SOURCE).setSource("k", "row-" + i, "n", i == bad ? 3_000_000_000L : i))
                .collect(Collectors.toList())
        );
    }

    private static String largeWriteQuery(String with) {
        return "FROM " + SOURCE + " | EVAL f = n | KEEP k, f | INTO " + RUNTIME_DESTINATION + with;
    }

    private long countRows(String index) {
        refresh(index);
        try (EsqlQueryResponse response = run("FROM " + index + " | STATS c = COUNT(*)")) {
            return (long) getValuesList(response).getFirst().getFirst();
        }
    }

    /**
     * Runs the query through the async API. The shard bulks are held until the submission has returned, so the query is certain to
     * still be running then, and its result is always fetched afterwards. They are held at the primary action: a bulk that reaches a
     * remote primary through its reroute step is received as the shard action, but one whose primary is on the node that sends it
     * goes straight to the primary action, so only that one is common to every bulk.
     */
    private EsqlQueryResponse runAsync(String query) {
        CountDownLatch submitted = new CountDownLatch(1);
        for (String node : internalCluster().getNodeNames()) {
            MockTransportService.getInstance(node)
                .addRequestHandlingBehavior(TransportShardBulkAction.ACTION_NAME + "[p]", (handler, request, channel, task) -> {
                    safeAwait(submitted);
                    handler.messageReceived(request, channel, task);
                });
        }
        try {
            EsqlQueryRequest request = EsqlQueryRequest.asyncEsqlQueryRequest(query);
            request.waitForCompletionTimeout(TimeValue.timeValueNanos(1));
            request.keepOnCompletion(false);
            String id;
            try (EsqlQueryResponse response = run(request)) {
                assertTrue("the submission returns while the write is held", response.isRunning());
                id = response.asyncExecutionId().orElseThrow();
            }
            submitted.countDown();
            GetAsyncResultRequest get = new GetAsyncResultRequest(id).setWaitForCompletionTimeout(
                TimeValue.timeValueSeconds(ASYNC_RESULT_TIMEOUT_SECONDS)
            );
            return client().execute(EsqlAsyncGetResultAction.INSTANCE, get).actionGet(ASYNC_RESULT_TIMEOUT_SECONDS + 30, TimeUnit.SECONDS);
        } finally {
            submitted.countDown();
            for (String node : internalCluster().getNodeNames()) {
                MockTransportService.getInstance(node).clearAllRules();
            }
        }
    }

    /**
     * Writes a good row then a bad row into the destinations of {@code base} that exist already: failing the query, then under
     * keep_going. Either way the good row is written and the error names the field, through {@code reason}.
     */
    private void assertRefusedAtRuntime(String base, String field, String good, String bad, String reason) {
        String query = goodThenBad(field, good, bad);
        String abort = runtimeDestinations(base).getFirst();
        ElasticsearchStatusException e = expectThrows(ElasticsearchStatusException.class, () -> run(query + " | INTO " + abort).close());
        assertThat(base, e.status(), equalTo(RestStatus.BAD_REQUEST));
        assertThat(base, e.getMessage(), containsString(reason));
        assertThat(base, writtenKeys(abort), equalTo(List.of("good")));

        String keepGoing = runtimeDestinations(base).getLast();
        try (EsqlQueryResponse response = run(query + " | INTO " + keepGoing + " WITH {\"keep_going\": true}")) {
            List<Object> summary = getValuesList(response).getFirst();
            assertThat(base, summary.subList(0, 5), equalTo(List.of(2L, 1L, 0L, 0L, 1L)));
            String detail = (String) summary.get(5);
            assertThat(base, detail, matchesPattern("(?s)\\[400] .*" + Pattern.quote(reason) + ".*"));
        }
        assertThat(base, writtenKeys(keepGoing), equalTo(List.of("good")));
    }

    /** One page of two rows, the good one first, so the bad one is the last row of the only bulk. */
    private static String goodThenBad(String field, String good, String bad) {
        return Strings.format("""
            ROW k = ["good", "bad"] | MV_EXPAND k | EVAL `%s` = CASE(k == "good", %s, %s)""", field, good, bad);
    }

    private static List<String> runtimeDestinations(String base) {
        return List.of(base + "-abort", base + "-keep-going");
    }

    /** A destination of one shard, so that rows are indexed in the order they are written. */
    private void createRuntimeDestination(String name, String fieldMapping) {
        String mapping = Strings.format("""
            { "dynamic": "strict", "properties": { "k": { "type": "keyword" }, "f": %s } }""", fieldMapping);
        assertAcked(indicesAdmin().prepareCreate(name).setSettings(batchIndexingSettings().put(singleShard())).setMapping(mapping));
    }

    private static Settings singleShard() {
        return Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1).build();
    }

    private List<String> writtenKeys(String index) {
        refresh(index);
        try (EsqlQueryResponse response = run("FROM " + index + " | KEEP k | SORT k")) {
            return getValuesList(response).stream().map(row -> (String) row.getFirst()).toList();
        }
    }

    private static Settings.Builder batchIndexingSettings() {
        return Settings.builder().put(IndexSettings.BATCH_INDEXING.getKey(), true);
    }

    private void assertIntoTarget(String producer, String target, long rows) {
        try (EsqlQueryResponse response = run(producer + " | INTO " + target)) {
            assertColumnNames(
                response.columns(),
                List.of("total", "created", "updated", "version_conflicts", "failures", "failure_details")
            );
            assertColumnTypes(response.columns(), List.of("long", "long", "long", "long", "long", "keyword"));
            assertThat(getValuesList(response), equalTo(List.of(Arrays.asList(rows, rows, 0L, 0L, 0L, null))));
        }
    }
}
