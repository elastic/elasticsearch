/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.Build;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.search.ShardSearchFailure;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.compute.operator.OperatorStatus;
import org.elasticsearch.index.query.BoolQueryBuilder;
import org.elasticsearch.index.query.ExistsQueryBuilder;
import org.elasticsearch.index.query.MatchAllQueryBuilder;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.RangeQueryBuilder;
import org.elasticsearch.index.query.TermQueryBuilder;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.test.FailingFieldPlugin;
import org.elasticsearch.test.XContentTestUtils;
import org.elasticsearch.test.xcontent.JsonSchemaTestValidator;
import org.elasticsearch.transport.RemoteClusterAware;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.eql.action.EqlSearchAction;
import org.elasticsearch.xpack.eql.action.EqlSearchRequest;
import org.elasticsearch.xpack.eql.action.EqlSearchResponse;
import org.elasticsearch.xpack.eql.plugin.EqlPlugin;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.action.AbstractEsqlIntegTestCase;
import org.elasticsearch.xpack.esql.action.EsqlExecutionInfo;
import org.elasticsearch.xpack.esql.action.EsqlQueryAction;
import org.elasticsearch.xpack.esql.action.EsqlQueryRequest;
import org.elasticsearch.xpack.esql.action.EsqlQueryResponse;
import org.elasticsearch.xpack.esql.eql.EqlSourceOperatorStatus;
import org.junit.Before;

import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.startsWith;

/**
 * End-to-end integration test for the {@code EQL <indexPattern> "<query>"} source command. Loads the EQL plugin
 * into the test cluster alongside ES|QL and exercises the real delegation path: the ES|QL coordinator resolves
 * the target index's mapping through field-caps, issues an {@code EqlSearchAction} requesting those fields, and
 * converts the response into typed rows. This test pins real typed VALUES (not just column names) so it catches
 * fields-API value-shape surprises the unit tests cannot model.
 */
public class EqlCommandIT extends AbstractEsqlIntegTestCase {

    private static final String INDEX = "eql_events";
    private static final String PARTIAL_PATTERN = "eql_partial_*";
    private static final String PARTIAL_SEQUENCE = "sequence [process where value == 1 or fail_me == 1] [process where value == 3]";
    private static final String PARTIAL_EVENT = "process where value == 1 or fail_me == 1";
    private static final String PARTIAL_SAMPLE = "sample by host [process where value == 1 or fail_me == 1] [process where value == 3]";
    private static final List<String> PARTIAL_MATCH_IDS = List.of("ok1", "ok3");
    private static final String FAILING_OR_LATE_QUERY = "EQL eql_partial_fail,eql_partial_late \"process where fail_me == 1\" METADATA _id"
        + " | KEEP _id";

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        // The EQL source command delegates to the EQL engine, so the EQL plugin must be loaded on the nodes.
        List<Class<? extends Plugin>> plugins = new ArrayList<>(super.nodePlugins());
        plugins.add(EqlPlugin.class);
        plugins.add(FailingFieldPlugin.class);
        return plugins;
    }

    @Before
    public void setupIndex() {
        assumeTrue("EQL command is snapshot-only", Build.current().isSnapshot());
        assertAcked(
            client().admin()
                .indices()
                .prepareCreate(INDEX)
                .setSettings(Settings.builder().put("index.number_of_shards", 1))
                .setMapping(
                    "@timestamp",
                    "type=date",
                    "event.category",
                    "type=keyword",
                    "process.name",
                    "type=keyword",
                    "process.pid",
                    "type=long"
                )
        );
        client().prepareBulk()
            .add(
                new IndexRequest(INDEX).id("p1")
                    .source(
                        "@timestamp",
                        "2026-07-22T10:00:00Z",
                        "event.category",
                        "process",
                        "process.name",
                        "cmd.exe",
                        "process.pid",
                        100
                    )
            )
            .add(
                new IndexRequest(INDEX).id("n1")
                    .source("@timestamp", "2026-07-22T10:00:01Z", "event.category", "network", "process.pid", 100)
            )
            .add(
                new IndexRequest(INDEX).id("p2")
                    .source(
                        "@timestamp",
                        "2026-07-22T10:00:02Z",
                        "event.category",
                        "process",
                        "process.name",
                        "powershell.exe",
                        "process.pid",
                        200
                    )
            )
            .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE)
            .get();
    }

    public void testEventQueryReturnsTypedRows() {
        // Columns are the mapping resolved through field-caps, name-sorted, one typed column per field.
        String query = "EQL " + INDEX + " \"process where true\"";
        try (EsqlQueryResponse resp = run(query)) {
            assertColumnNames(resp.columns(), List.of("@timestamp", "event.category", "process.name", "process.pid"));
            assertColumnTypes(resp.columns(), List.of("date", "keyword", "keyword", "long"));

            List<List<Object>> rows = getValuesList(resp);
            assertThat(rows, hasSize(2)); // the two process events, not the network event

            List<String> names = rows.stream().map(row -> Objects.toString(row.get(2))).collect(Collectors.toList());
            assertThat(names, containsInAnyOrder("cmd.exe", "powershell.exe"));

            // Pin real typed values end-to-end: the long pid and the date path (the response renders datetime as ISO).
            List<Object> cmd = rowByName(rows, "cmd.exe");
            assertEquals(100L, cmd.get(3));
            assertEquals("2026-07-22T10:00:00.000Z", cmd.get(0));
        }
    }

    public void testLimitTrimsRowsOfTheDefaultTailResult() {
        assertSingleProcessName("EQL " + INDEX + " \"process where true\" | LIMIT 1", "cmd.exe");
        assertSingleProcessName("EQL " + INDEX + " \"process where true\" | KEEP process.name | LIMIT 1", "cmd.exe");
    }

    public void testHeadResultPositionReturnsTheOldestEvent() {
        assertSingleProcessName("EQL " + INDEX + " \"process where true\" WITH {\"result_position\": \"head\", \"size\": 1}", "cmd.exe");
    }

    public void testSequenceQueryUnnestsToOneRowPerEventWithTypedColumns() {
        // process (pid 100) followed by network (pid 100) forms one sequence; pid 200 has no network follow-up.
        String query = "EQL " + INDEX + " \"sequence by process.pid [process where true] [network where true]\"";
        try (EsqlQueryResponse resp = run(query)) {
            assertColumnNames(
                resp.columns(),
                List.of("_sequence", "_sequence_stage", "_join_keys", "@timestamp", "event.category", "process.name", "process.pid")
            );
            assertColumnTypes(resp.columns(), List.of("long", "integer", "keyword", "date", "keyword", "keyword", "long"));

            List<List<Object>> rows = getValuesList(resp);
            assertThat(rows, hasSize(2)); // one sequence, two events (process then network), unnested

            // Row 0: the process event (stage 0). _join_keys is the pid the sequence matched on.
            assertEquals(0L, rows.get(0).get(0));
            assertEquals(0, rows.get(0).get(1));
            assertEquals("100", Objects.toString(rows.get(0).get(2)));
            assertEquals("process", Objects.toString(rows.get(0).get(4)));
            assertEquals("cmd.exe", Objects.toString(rows.get(0).get(5)));
            assertEquals(100L, rows.get(0).get(6));

            // Row 1: the network event (stage 1). It has no process.name, so that column is null.
            assertEquals(0L, rows.get(1).get(0));
            assertEquals(1, rows.get(1).get(1));
            assertEquals("network", Objects.toString(rows.get(1).get(4)));
            assertNull(rows.get(1).get(5));
        }
    }

    public void testProfileShowsTheEqlSourceOperator() {
        String query = "EQL " + INDEX + " \"sequence by process.pid [process where true] [network where true]\" | KEEP process.name";
        try (EsqlQueryResponse resp = run(syncEsqlQueryRequest(query).profile(true))) {
            List<OperatorStatus> eqlSources = resp.profile()
                .drivers()
                .stream()
                .flatMap(driver -> driver.operators().stream())
                .filter(operator -> operator.operator().equals("EqlSourceOperator[mode=SEQUENCE, indices=" + INDEX + "]"))
                .toList();
            assertThat(eqlSources, hasSize(1));
            OperatorStatus eqlSource = eqlSources.getFirst();
            EqlSourceOperatorStatus status = (EqlSourceOperatorStatus) eqlSource.status();
            assertThat(status.mode(), equalTo("sequence"));
            assertThat(status.indices(), equalTo(List.of(INDEX)));
            assertThat(status.size(), equalTo(10));
            assertTrue(status.fieldCapsReused());
            assertThat(status.search().matches(), equalTo(1L));
            assertFalse(status.search().timedOut());
            assertThat(status.search().shardFailures(), equalTo(0));
            assertThat(status.pagesEmitted(), equalTo(1));
            assertThat(status.rowsEmitted(), equalTo(2L));
            long rowsOfTheOtherOperators = resp.profile()
                .drivers()
                .stream()
                .flatMap(driver -> driver.operators().stream())
                .filter(operator -> operator != eqlSource)
                .mapToLong(OperatorStatus::rowsEmitted)
                .sum();
            assertThat(resp.rowsEmitted(), equalTo(rowsOfTheOtherOperators + 2));
        }
    }

    public void testProfileCountsEveryEqlPage() {
        QueryPragmas onePerPage = new QueryPragmas(Settings.builder().put(QueryPragmas.PAGE_SIZE.getKey(), 1).build());
        String query = "EQL " + INDEX + " \"sequence by process.pid [process where true] [network where true]\"";
        try (EsqlQueryResponse resp = run(syncEsqlQueryRequest(query).profile(true).pragmas(onePerPage))) {
            List<EqlSourceOperatorStatus> statuses = eqlSourceStatuses(resp);
            assertThat(statuses, hasSize(1));
            EqlSourceOperatorStatus status = statuses.getFirst();
            assertThat(status.search().matches(), equalTo(1L));
            assertThat(status.pagesEmitted(), equalTo(2));
            assertThat(status.rowsEmitted(), equalTo(2L));
        }
    }

    public void testProfileCountsTheShardsTheEqlSearchLost() {
        setupFailingShardIndices();
        try (EsqlQueryResponse resp = run(syncEsqlQueryRequest(partialQuery(PARTIAL_EVENT)).allowPartialResults(true).profile(true))) {
            List<EqlSourceOperatorStatus> statuses = eqlSourceStatuses(resp);
            assertThat(statuses, hasSize(1));
            EqlSourceOperatorStatus status = statuses.getFirst();
            assertThat(status.indices(), equalTo(List.of(PARTIAL_PATTERN)));
            assertThat(status.search().matches(), equalTo(1L));
            assertFalse(status.search().timedOut());
            assertThat(status.search().shardFailures(), equalTo(1));
            assertThat(status.rowsEmitted(), equalTo(1L));
        }
    }

    public void testProfileShowsEachEqlSourceOfAUnion() {
        String query = "FROM (EQL "
            + INDEX
            + " \"process where true\" WITH {\"size\": 5} | KEEP process.name), (EQL "
            + INDEX
            + " \"sequence by process.pid [process where true] [network where true]\" | KEEP process.name)";
        try (EsqlQueryResponse resp = run(syncEsqlQueryRequest(query).profile(true))) {
            Map<String, EqlSourceOperatorStatus> byMode = eqlSourceStatuses(resp).stream()
                .collect(Collectors.toMap(EqlSourceOperatorStatus::mode, status -> status));
            assertThat(byMode.keySet(), containsInAnyOrder("event", "sequence"));
            assertThat(byMode.values().stream().map(EqlSourceOperatorStatus::fieldCapsReused).toList(), everyItem(equalTo(true)));

            EqlSourceOperatorStatus event = byMode.get("event");
            assertThat(event.size(), equalTo(5));
            assertThat(event.search().matches(), equalTo(2L));
            assertThat(event.rowsEmitted(), equalTo(2L));

            EqlSourceOperatorStatus sequence = byMode.get("sequence");
            assertThat(sequence.size(), equalTo(10));
            assertThat(sequence.search().matches(), equalTo(1L));
            assertThat(sequence.rowsEmitted(), equalTo(2L));
        }
    }

    public void testEqlProfileMatchesThePublishedSchema() throws IOException {
        String query = "EQL " + INDEX + " \"sequence by process.pid [process where true] [network where true]\" | KEEP process.name";
        try (EsqlQueryResponse resp = run(syncEsqlQueryRequest(query).profile(true))) {
            assertThat(eqlSourceStatuses(resp), hasSize(1));
            Object profile = XContentTestUtils.convertToMap(resp).get("profile");
            Map<String, Object> schema;
            try (InputStream in = EqlCommandIT.class.getResourceAsStream("/esql_profile.schema.json")) {
                assertNotNull("missing [/esql_profile.schema.json] on the test classpath", in);
                try (XContentParser parser = XContentType.JSON.xContent().createParser(XContentParserConfiguration.EMPTY, in)) {
                    schema = parser.map();
                }
            }
            @SuppressWarnings("unchecked")
            Map<String, Object> renderedProfile = (Map<String, Object>) profile;
            List<String> errors = JsonSchemaTestValidator.draft7(schema)
                .validate(XContentTestUtils.convertToXContent(renderedProfile, XContentType.JSON));
            assertEquals(
                "The EQL profile does not match the published schema. Update its PROFILE_SCHEMA and regenerate "
                    + "the schema with ./gradlew :x-pack:plugin:esql:profile-schema:updateProfileSchema",
                List.of(),
                errors
            );
        }
    }

    public void testRowsConvertedOneRowPerPageMatchTheDefaultPages() {
        QueryPragmas onePerPage = new QueryPragmas(Settings.builder().put(QueryPragmas.PAGE_SIZE.getKey(), 1).build());
        String sequence = "\"sequence by process.pid [process where true] [network where true]\"";
        for (String query : List.of(
            "EQL " + INDEX + " \"any where true\"",
            "EQL " + INDEX + " " + sequence,
            "EQL " + INDEX + " " + sequence + " | LIMIT 1",
            "EQL " + INDEX + " \"sample by process.pid [process where true] [network where true]\""
        )) {
            List<List<Object>> expected;
            try (EsqlQueryResponse resp = run(syncEsqlQueryRequest(query))) {
                expected = getValuesList(resp);
            }
            assertThat(query, expected, not(empty()));
            try (EsqlQueryResponse resp = run(syncEsqlQueryRequest(query).pragmas(onePerPage))) {
                assertThat(query, getValuesList(resp), equalTo(expected));
            }
        }
    }

    public void testEventQueryMetadataColumns() {
        String query = "EQL " + INDEX + " \"process where true\" METADATA _index, _id, _source | KEEP process.name, _index, _id, _source";
        try (EsqlQueryResponse resp = run(query)) {
            assertColumnNames(resp.columns(), List.of("process.name", "_index", "_id", "_source"));
            assertColumnTypes(resp.columns(), List.of("keyword", "keyword", "keyword", "_source"));

            List<List<Object>> rows = getValuesList(resp);
            assertThat(rows, hasSize(2));
            for (List<Object> row : rows) {
                assertEquals("eql_events", Objects.toString(row.get(1))); // _index — the concrete index, both rows
            }
            List<Object> cmd = rows.stream().filter(r -> "cmd.exe".equals(Objects.toString(r.get(0)))).findFirst().orElseThrow();
            assertEquals("p1", Objects.toString(cmd.get(2)));                 // _id matches the seeded doc id
            assertThat(cmd.get(3), instanceOf(Map.class));                    // _source parses to a map
            assertThat(((Map<?, ?>) cmd.get(3)).get("process.name"), equalTo("cmd.exe"));
        }
    }

    public void testSequenceQueryMetadataColumns() {
        String query = "EQL "
            + INDEX
            + " \"sequence by process.pid [process where true] [network where true]\" METADATA _id | KEEP _sequence_stage, _id";
        try (EsqlQueryResponse resp = run(query)) {
            assertColumnNames(resp.columns(), List.of("_sequence_stage", "_id"));
            List<List<Object>> rows = getValuesList(resp);
            assertThat(rows, hasSize(2));
            // _id tracks the per-event envelope through unnesting: stage 0 is the process event, stage 1 the network one.
            assertEquals(0, rows.get(0).get(0));
            assertEquals("p1", Objects.toString(rows.get(0).get(1)));
            assertEquals(1, rows.get(1).get(0));
            assertEquals("n1", Objects.toString(rows.get(1).get(1)));
        }
    }

    public void testUnsupportedMetadataFieldFailsE2E() {
        VerificationException e = expectThrows(
            VerificationException.class,
            () -> run("EQL " + INDEX + " \"process where true\" METADATA _score").close()
        );
        assertThat(e.getMessage(), containsString("metadata field [_score] is not supported by the EQL command"));
    }

    public void testRequestFilterMatchesEqlSearchForEventQuery() {
        List<QueryBuilder> filters = List.of(
            new MatchAllQueryBuilder(),
            new BoolQueryBuilder(),
            new TermQueryBuilder("process.name", "cmd.exe"),
            new RangeQueryBuilder("@timestamp").gte("2026-07-22T10:00:01Z")
        );
        for (QueryBuilder filter : filters) {
            List<String> expected = eqlSearchIds("process where true", filter);
            assertThat(filter.toString(), expected, not(hasSize(0)));
            assertThat(filter.toString(), esqlIds("process where true", filter), equalTo(expected));
        }
    }

    public void testRequestFilterMatchesEqlSearchForSequenceQuery() {
        String sequence = "sequence by process.pid [process where true] [network where true]";
        assertThat(esqlIds(sequence, new MatchAllQueryBuilder()), equalTo(List.of("n1", "p1")));
        QueryBuilder samePid = new TermQueryBuilder("process.pid", 100);
        assertThat(eqlSearchIds(sequence, samePid), equalTo(List.of("n1", "p1")));
        assertThat(esqlIds(sequence, samePid), equalTo(List.of("n1", "p1")));
        List<QueryBuilder> withoutSequence = List.of(
            new TermQueryBuilder("process.pid", 200),
            new RangeQueryBuilder("@timestamp").lte("2026-07-22T10:00:00Z")
        );
        for (QueryBuilder filter : withoutSequence) {
            assertThat(filter.toString(), eqlSearchIds(sequence, filter), hasSize(0));
            assertThat(filter.toString(), esqlIds(sequence, filter), hasSize(0));
        }
    }

    public void testRequestFilterAppliesBeforeTheEqlResultSize() {
        QueryBuilder filter = new RangeQueryBuilder("@timestamp").lte("2026-07-22T10:00:01Z");
        QueryBuilder afterFirstEvent = new RangeQueryBuilder("@timestamp").gte("2026-07-22T10:00:01Z");
        assertSingleProcessName(
            syncEsqlQueryRequest("EQL " + INDEX + " \"process where true\" WITH {\"result_position\": \"head\"} | LIMIT 1").filter(
                afterFirstEvent
            ),
            "powershell.exe"
        );
        assertSingleProcessName(
            syncEsqlQueryRequest("EQL " + INDEX + " \"process where true\" WITH {\"size\": 1}").filter(filter),
            "cmd.exe"
        );
    }

    public void testRequestFilterDoesNotNarrowTheEqlColumns() {
        for (String index : List.of("eql_window_a", "eql_window_b")) {
            String onlyField = index.equals("eql_window_a") ? "only_a" : "only_b";
            assertAcked(
                client().admin()
                    .indices()
                    .prepareCreate(index)
                    .setMapping("@timestamp", "type=date", "event.category", "type=keyword", onlyField, "type=keyword")
            );
            client().prepareIndex(index)
                .setSource("@timestamp", "2026-07-22T10:00:00Z", "event.category", "process", onlyField, "v")
                .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE)
                .get();
        }
        String query = "EQL eql_window_* \"process where true\"";
        try (EsqlQueryResponse resp = run(syncEsqlQueryRequest(query).filter(new ExistsQueryBuilder("only_a")))) {
            assertColumnNames(resp.columns(), List.of("@timestamp", "event.category", "only_a", "only_b"));
            List<List<Object>> rows = getValuesList(resp);
            assertThat(rows, hasSize(1));
            assertEquals("v", Objects.toString(rows.get(0).get(2)));
            assertNull(rows.get(0).get(3));
        }
    }

    public void testTimeRangeOfAFromDoesNotNarrowTheEqlColumnsOnItsPattern() {
        for (String index : List.of("eql_range_old", "eql_range_new")) {
            boolean old = index.equals("eql_range_old");
            String onlyField = old ? "old_only" : "new_only";
            assertAcked(
                client().admin()
                    .indices()
                    .prepareCreate(index)
                    .setMapping("@timestamp", "type=date", "event.category", "type=keyword", onlyField, "type=keyword")
            );
            client().prepareIndex(index)
                .setSource("@timestamp", old ? "2020-01-01T00:00:00Z" : "2026-07-22T10:00:00Z", "event.category", "process", onlyField, "v")
                .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE)
                .get();
        }
        String query = "FROM (FROM eql_range_* | WHERE @timestamp >= \"2024-01-01T00:00:00Z\"), (EQL eql_range_* \"process where true\")";
        try (EsqlQueryResponse resp = run(query)) {
            List<String> names = resp.columns().stream().map(column -> column.name()).toList();
            assertThat(names, containsInAnyOrder("@timestamp", "event.category", "new_only", "old_only"));
            int oldOnly = names.indexOf("old_only");
            List<List<Object>> rows = getValuesList(resp);
            assertThat(rows, hasSize(3));
            assertThat(rows.stream().filter(row -> "v".equals(Objects.toString(row.get(oldOnly), null))).count(), equalTo(1L));
        }
    }

    public void testDelegateRuntimeErrorSurfacesE2E() {
        // A query that passes ES|QL analysis but fails inside the EQL engine (an unknown timestamp_field) must surface
        // the engine's error to the client rather than hang or come back empty.
        Exception e = expectThrows(
            Exception.class,
            () -> run("EQL " + INDEX + " \"process where true\" WITH {\"timestamp_field\": \"no_such_ts\"}").close()
        );
        assertThat(e.getMessage(), containsString("no_such_ts"));
        // ES|QL passes timestamp_field through opaquely, so the error must originate in the EQL delegate, not ES|QL
        // analysis — pin that origin so a future change that resolves the field ES|QL-side does not silently pass here.
        assertThat(e.getMessage(), startsWith("line 1:1: EQL query failed: "));
    }

    public void testUnknownFieldInTheEqlQueryKeepsTheEngineHintAndBothPositions() {
        VerificationException e = expectThrows(
            VerificationException.class,
            () -> run("EQL " + INDEX + " \"process where process.nam == \\\"cmd.exe\\\"\"").close()
        );
        assertThat(
            e.getMessage(),
            equalTo(
                "line 1:1: EQL query failed: line 1:15 of the EQL query: "
                    + "Unknown column [process.nam], did you mean any of [process.name, process.pid]?"
            )
        );
        assertThat(ExceptionsHelper.status(e), equalTo(RestStatus.BAD_REQUEST));
    }

    public void testEqlQueryPositionIsRelativeToTheEqlText() {
        VerificationException e = expectThrows(
            VerificationException.class,
            () -> run("FROM (EQL " + INDEX + " \"process where\\n zzz == 1\")").close()
        );
        assertThat(e.getMessage(), equalTo("line 1:7: EQL query failed: line 2:2 of the EQL query: Unknown column [zzz]"));
    }

    public void testEqlFunctionErrorFoundAtRunTimeIsLocatedInTheEqlQuery() {
        VerificationException e = expectThrows(
            VerificationException.class,
            () -> run("EQL " + INDEX + " \"process where between(process.name) == \\\"x\\\"\"").close()
        );
        assertThat(e.getMessage(), startsWith("line 1:1: EQL query failed: line 1:"));
        assertThat(e.getMessage(), containsString(" of the EQL query: "));
        assertThat(e.getMessage(), containsString("[between]"));
    }

    public void testSeveralEqlProblemsAreListedOnePerLine() {
        VerificationException e = expectThrows(
            VerificationException.class,
            () -> run("EQL " + INDEX + " \"process where process.nam == \\\"x\\\" and zzz == 1\"").close()
        );
        assertThat(e.getMessage(), startsWith("line 1:1: EQL query failed with 2 problems:\n"));
        String unknownProcessNam = "Unknown column [process.nam], did you mean any of [process.name, process.pid]?";
        assertThat(e.getMessage(), containsString("\n    line 1:15 of the EQL query: " + unknownProcessNam));
        assertThat(e.getMessage(), containsString("\n    line 1:38 of the EQL query: Unknown column [zzz]"));
    }

    public void testEqlEngineBugIsAServerError() {
        Exception e = expectThrows(Exception.class, () -> run("EQL " + INDEX + " \"process where process.name like null\"").close());
        assertThat(ExceptionsHelper.unwrap(e, NullPointerException.class), notNullValue());
        assertThat(ExceptionsHelper.status(ExceptionsHelper.unwrapCause(e)), equalTo(RestStatus.INTERNAL_SERVER_ERROR));
    }

    public void testEventQueryReportsALostShard() throws Exception {
        setupFailingShardIndices();
        assertPartialResults(partialQuery(PARTIAL_EVENT), List.of("ok1"));
    }

    public void testQueryThatLosesNoShardIsNotPartial() throws Exception {
        setupFailingShardIndices();
        String query = partialQuery("process where value == 1");
        CapturedQuery result = runCapturingWarnings(syncEsqlQueryRequest(query).allowPartialResults(true));
        assertThat(ids(result), equalTo(List.of("ok1")));
        assertFalse(result.partial());
        assertThat(result.localCluster().getFailures(), empty());
        assertThat(result.localCluster().getStatus(), not(equalTo(EsqlExecutionInfo.Cluster.Status.PARTIAL)));
    }

    public void testSampleQueryReportsALostShard() throws Exception {
        setupFailingShardIndices();
        CapturedQuery result = assertPartialResults(partialQuery(PARTIAL_SAMPLE), PARTIAL_MATCH_IDS);
        assertShardCounts(result.localCluster(), 2, 1, 0, 1);
        assertThat(eqlSearchIds(partialSearch(PARTIAL_SAMPLE)), equalTo(PARTIAL_MATCH_IDS));
    }

    public void testSequenceCountsAShardOnceWhenLaterStagesSeeItAgain() throws Exception {
        setupFailingShardIndices();
        String eql = "sequence [process where value == 1 or fail_me == 1] [process where value == 3 or fail_me == 1]";
        updateClusterSettings(Settings.builder().put(EqlPlugin.DEFAULT_ALLOW_PARTIAL_SEQUENCE_RESULTS.getKey(), true));
        try {
            CapturedQuery result = assertPartialResults(partialQuery(eql), PARTIAL_MATCH_IDS);
            assertShardCounts(result.localCluster(), 2, 1, 0, 1);
        } finally {
            updateClusterSettings(Settings.builder().putNull(EqlPlugin.DEFAULT_ALLOW_PARTIAL_SEQUENCE_RESULTS.getKey()));
        }
    }

    public void testSequenceCountsAShardWhenLaterStagesFail() throws Exception {
        setupFailingShardIndices();
        String eql = "sequence [process where value == 1 or value == 3] [process where value == 3 or fail_me == 1]";
        String query = "EQL " + PARTIAL_PATTERN + " \"" + eql + "\" METADATA _id WITH {\"fetch_size\": 2} | KEEP _id";
        updateClusterSettings(Settings.builder().put(EqlPlugin.DEFAULT_ALLOW_PARTIAL_SEQUENCE_RESULTS.getKey(), true));
        try {
            CapturedQuery result = assertPartialResults(query, PARTIAL_MATCH_IDS);
            assertShardCounts(result.localCluster(), 2, 1, 0, 1);
        } finally {
            updateClusterSettings(Settings.builder().putNull(EqlPlugin.DEFAULT_ALLOW_PARTIAL_SEQUENCE_RESULTS.getKey()));
        }
    }

    public void testSequenceCountsAShardWhenUntilStageFail() throws Exception {
        setupFailingShardIndices();
        String eql = "sequence [process where value == 1] [process where value == 3] until [process where fail_me == 1]";
        updateClusterSettings(Settings.builder().put(EqlPlugin.DEFAULT_ALLOW_PARTIAL_SEQUENCE_RESULTS.getKey(), true));
        try {
            CapturedQuery result = assertPartialResults(partialQuery(eql), PARTIAL_MATCH_IDS);
            assertShardCounts(result.localCluster(), 2, 1, 0, 1);
        } finally {
            updateClusterSettings(Settings.builder().putNull(EqlPlugin.DEFAULT_ALLOW_PARTIAL_SEQUENCE_RESULTS.getKey()));
        }
    }

    public void testShardsThatAllFailOrAreSkippedFailTheQuery() {
        setupFailingShardIndices();
        setupIndexAfterTheFailingShard();
        EsqlQueryRequest request = syncEsqlQueryRequest(FAILING_OR_LATE_QUERY).filter(
            new RangeQueryBuilder("@timestamp").lte("2026-07-22T23:59:59Z")
        ).allowPartialResults(true);
        Exception e = expectThrows(Exception.class, () -> run(request).close());
        assertThat(ExceptionsHelper.stackTrace(e), containsString("Accessing failing field"));
    }

    public void testAShardThatSucceedsWithoutMatchesKeepsTheQueryPartial() throws Exception {
        setupFailingShardIndices();
        setupIndexAfterTheFailingShard();
        CapturedQuery result = assertPartialResults(FAILING_OR_LATE_QUERY, List.of());
        assertShardCounts(result.localCluster(), 2, 1, 0, 1);
    }

    public void testForkBranchesReportALostShard() throws Exception {
        setupFailingShardIndices();
        String query = "EQL " + PARTIAL_PATTERN + " \"" + PARTIAL_EVENT + "\" METADATA _id | FORK (WHERE true) (WHERE true) | KEEP _id";
        CapturedQuery result = assertPartialResults(query, List.of("ok1", "ok1"));
        assertShardCounts(result.localCluster(), 4, 2, 0, 2);
    }

    public void testEqlShardCountsReplaceThoseOfAnInSubqueryOnTheSameCluster() throws Exception {
        setupFailingShardIndices();
        String query = "EQL "
            + PARTIAL_PATTERN
            + " \""
            + PARTIAL_EVENT
            + "\" METADATA _id | WHERE value IN (FROM eql_partial_ok | KEEP value) | KEEP _id";
        CapturedQuery result = assertPartialResults(query, List.of("ok1"));
        assertShardCounts(result.localCluster(), 2, 1, 0, 1);
    }

    public void testInSubqueryReportsALostShard() throws Exception {
        setupFailingShardIndices();
        String query = "FROM eql_partial_ok METADATA _id | WHERE value IN (EQL "
            + PARTIAL_PATTERN
            + " \""
            + PARTIAL_EVENT
            + "\" | KEEP value) | KEEP _id";
        assertPartialResults(query, List.of("ok1"));
    }

    public void testInSubqueryOfAnEqlQueryReportsALostShard() throws Exception {
        setupFailingShardIndices();
        String query = "EQL eql_partial_ok \"process where true\" METADATA _id | WHERE value IN (EQL "
            + PARTIAL_PATTERN
            + " \""
            + PARTIAL_EVENT
            + "\" | KEEP value) | KEEP _id";
        CapturedQuery result = assertPartialResults(query, List.of("ok1"));
        assertShardCounts(result.localCluster(), 1, 1, 0, 0);
    }

    public void testLostShardFailsTheQueryWhenPartialResultsAreDisallowed() {
        setupFailingShardIndices();
        for (String eql : List.of(PARTIAL_EVENT, PARTIAL_SEQUENCE, PARTIAL_SAMPLE)) {
            EsqlQueryRequest request = syncEsqlQueryRequest(partialQuery(eql)).allowPartialResults(false);
            Exception e = expectThrows(Exception.class, () -> run(request).close());
            Throwable cause = ExceptionsHelper.unwrap(e, IllegalStateException.class);
            assertNotNull(eql + ": " + ExceptionsHelper.stackTrace(e), cause);
            assertThat(eql, cause.getMessage(), equalTo("Accessing failing field"));
        }
    }

    public void testPartialSequenceResultsFollowTheEqlClusterDefault() throws Exception {
        setupFailingShardIndices();
        assertPartialResults(partialSequenceQuery(""), List.of());
        assertThat(eqlSearchIds(partialSearch(PARTIAL_SEQUENCE)), empty());
        updateClusterSettings(Settings.builder().put(EqlPlugin.DEFAULT_ALLOW_PARTIAL_SEQUENCE_RESULTS.getKey(), true));
        try {
            assertPartialResults(partialSequenceQuery(""), PARTIAL_MATCH_IDS);
            assertThat(eqlSearchIds(partialSearch(PARTIAL_SEQUENCE)), equalTo(PARTIAL_MATCH_IDS));
        } finally {
            updateClusterSettings(Settings.builder().putNull(EqlPlugin.DEFAULT_ALLOW_PARTIAL_SEQUENCE_RESULTS.getKey()));
        }
    }

    public void testWithOptionOverridesTheEqlClusterDefaultForPartialSequences() throws Exception {
        setupFailingShardIndices();
        assertPartialResults(partialSequenceQuery(" WITH {\"allow_partial_sequence_results\": true}"), PARTIAL_MATCH_IDS);
        updateClusterSettings(Settings.builder().put(EqlPlugin.DEFAULT_ALLOW_PARTIAL_SEQUENCE_RESULTS.getKey(), true));
        try {
            assertPartialResults(partialSequenceQuery(" WITH {\"allow_partial_sequence_results\": false}"), List.of());
        } finally {
            updateClusterSettings(Settings.builder().putNull(EqlPlugin.DEFAULT_ALLOW_PARTIAL_SEQUENCE_RESULTS.getKey()));
        }
    }

    public void testPartialSequenceClusterDefaultDoesNotAllowPartialSearchResults() {
        setupFailingShardIndices();
        updateClusterSettings(Settings.builder().put(EqlPlugin.DEFAULT_ALLOW_PARTIAL_SEQUENCE_RESULTS.getKey(), true));
        try {
            Exception e = expectThrows(
                Exception.class,
                () -> run(syncEsqlQueryRequest(partialSequenceQuery("")).allowPartialResults(false)).close()
            );
            assertThat(ExceptionsHelper.stackTrace(e), containsString("Accessing failing field"));
        } finally {
            updateClusterSettings(Settings.builder().putNull(EqlPlugin.DEFAULT_ALLOW_PARTIAL_SEQUENCE_RESULTS.getKey()));
        }
    }

    public void testUnmappedLoadReturnsSourceValues() {
        setupUnmappedIndex();
        // note lives only in _source (the index is dynamic:false); LOAD must fetch it via the fields API's
        // include_unmapped — the E2E proof that the flag survives EqlSearchRequest → SourceGenerator → fetch phase.
        String query =
            "SET unmapped_fields = \"load\"; EQL eql_unmapped \"process where true\" | KEEP process.name, note | SORT process.name";
        try (EsqlQueryResponse resp = run(query)) {
            assertColumnNames(resp.columns(), List.of("process.name", "note"));
            assertColumnTypes(resp.columns(), List.of("keyword", "keyword"));
            List<List<Object>> rows = getValuesList(resp);
            assertThat(rows, hasSize(2));
            assertEquals("alpha", Objects.toString(rows.get(0).get(1)));  // cmd.exe
            assertEquals("beta", Objects.toString(rows.get(1).get(1)));   // powershell.exe
        }
    }

    public void testUnmappedLoadSequenceReturnsSourceValues() {
        setupUnmappedIndex();
        // Sequence reconstruction uses a different EQL fetch path (BasicQueryClient) than event queries; prove
        // include_unmapped is honored there too.
        String query = "SET unmapped_fields = \"load\"; EQL eql_unmapped "
            + "\"sequence by process.pid [process where true] [network where true]\" | KEEP _sequence_stage, note";
        try (EsqlQueryResponse resp = run(query)) {
            List<List<Object>> rows = getValuesList(resp);
            assertThat(rows, hasSize(2));
            assertEquals("alpha", Objects.toString(rows.get(0).get(1)));  // process event p1
            assertEquals("gamma", Objects.toString(rows.get(1).get(1)));  // network event n1
        }
    }

    public void testUnmappedNullifyReturnsNulls() {
        setupUnmappedIndex();
        String query = "SET unmapped_fields = \"nullify\"; EQL eql_unmapped \"process where true\" | KEEP process.name, note";
        try (EsqlQueryResponse resp = run(query)) {
            assertColumnNames(resp.columns(), List.of("process.name", "note"));
            List<List<Object>> rows = getValuesList(resp);
            assertThat(rows, hasSize(2));
            rows.forEach(row -> assertNull("nullify must not leak the _source value", row.get(1)));
        }
    }

    public void testUnmappedDefaultFailsUnknownColumnE2E() {
        setupUnmappedIndex();
        VerificationException e = expectThrows(
            VerificationException.class,
            () -> run("EQL eql_unmapped \"process where true\" | KEEP note").close()
        );
        assertThat(e.getMessage(), containsString("Unknown column [note]"));
    }

    private void setupUnmappedIndex() {
        // dynamic:false so `note` stays in _source without being added to the mapping — a genuinely unmapped field.
        assertAcked(
            client().admin()
                .indices()
                .prepareCreate("eql_unmapped")
                .setSettings(Settings.builder().put("index.number_of_shards", 1))
                .setMapping("""
                    {"dynamic":false,"properties":{
                      "@timestamp":{"type":"date"},
                      "event.category":{"type":"keyword"},
                      "process.name":{"type":"keyword"},
                      "process.pid":{"type":"long"}
                    }}""")
        );
        client().prepareBulk()
            .add(
                new IndexRequest("eql_unmapped").id("p1")
                    .source(
                        "@timestamp",
                        "2026-07-22T10:00:00Z",
                        "event.category",
                        "process",
                        "process.name",
                        "cmd.exe",
                        "process.pid",
                        100,
                        "note",
                        "alpha"
                    )
            )
            .add(
                new IndexRequest("eql_unmapped").id("n1")
                    .source("@timestamp", "2026-07-22T10:00:01Z", "event.category", "network", "process.pid", 100, "note", "gamma")
            )
            .add(
                new IndexRequest("eql_unmapped").id("p2")
                    .source(
                        "@timestamp",
                        "2026-07-22T10:00:02Z",
                        "event.category",
                        "process",
                        "process.name",
                        "powershell.exe",
                        "process.pid",
                        200,
                        "note",
                        "beta"
                    )
            )
            .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE)
            .get();
    }

    private void setupFailingShardIndices() {
        assertAcked(
            client().admin()
                .indices()
                .prepareCreate("eql_partial_ok")
                .setSettings(Settings.builder().put("index.number_of_shards", 1))
                .setMapping("@timestamp", "type=date", "event.category", "type=keyword", "value", "type=long", "host", "type=keyword")
        );
        assertAcked(
            client().admin()
                .indices()
                .prepareCreate("eql_partial_fail")
                .setSettings(Settings.builder().put("index.number_of_shards", 1))
                .setMapping("""
                    {"properties":{
                      "@timestamp":{"type":"date"},
                      "event.category":{"type":"keyword"},
                      "value":{"type":"long"},
                      "host":{"type":"keyword"}
                    },
                    "runtime":{"fail_me":{"type":"long","script":{"source":"","lang":"failing_field"}}}}""")
        );
        client().prepareBulk()
            .add(
                new IndexRequest("eql_partial_ok").id("ok1")
                    .source("@timestamp", "2026-07-22T10:00:00Z", "event.category", "process", "value", 1, "host", "h1")
            )
            .add(
                new IndexRequest("eql_partial_fail").id("fail2")
                    .source("@timestamp", "2026-07-22T10:00:01Z", "event.category", "process", "value", 2, "host", "h1")
            )
            .add(
                new IndexRequest("eql_partial_ok").id("ok3")
                    .source("@timestamp", "2026-07-22T10:00:02Z", "event.category", "process", "value", 3, "host", "h1")
            )
            .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE)
            .get();
    }

    private void setupIndexAfterTheFailingShard() {
        assertAcked(
            client().admin()
                .indices()
                .prepareCreate("eql_partial_late")
                .setSettings(Settings.builder().put("index.number_of_shards", 1))
                .setMapping("@timestamp", "type=date", "event.category", "type=keyword", "fail_me", "type=long")
        );
        client().prepareIndex("eql_partial_late")
            .setId("late1")
            .setSource("@timestamp", "2026-07-23T10:00:00Z", "event.category", "process", "fail_me", 2)
            .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE)
            .get();
    }

    private CapturedQuery assertPartialResults(String query, List<String> expectedIds) throws Exception {
        CapturedQuery result = runCapturingWarnings(syncEsqlQueryRequest(query).allowPartialResults(true));
        assertThat(ids(result), equalTo(expectedIds));
        assertTrue("a lost shard must mark the response partial", result.partial());
        List<String> eqlWarnings = result.warnings().stream().filter(w -> w.contains("EQL")).toList();
        assertThat(eqlWarnings, everyItem(containsString("EQL query used the default size")));
        EsqlExecutionInfo.Cluster local = result.localCluster();
        assertThat(local.getStatus(), equalTo(EsqlExecutionInfo.Cluster.Status.PARTIAL));
        assertThat("the lost shard is listed once", local.getFailures(), hasSize(1));
        ShardSearchFailure lost = local.getFailures().get(0);
        assertThat(lost.index(), equalTo("eql_partial_fail"));
        assertThat(lost.shardId(), equalTo(0));
        assertThat(lost.reason(), containsString("Accessing failing field"));
        return result;
    }

    private static void assertShardCounts(EsqlExecutionInfo.Cluster cluster, int total, int successful, int skipped, int failed) {
        assertThat(cluster.getTotalShards(), equalTo(total));
        assertThat(cluster.getSuccessfulShards(), equalTo(successful));
        assertThat(cluster.getSkippedShards(), equalTo(skipped));
        assertThat(cluster.getFailedShards(), equalTo(failed));
    }

    private static List<EqlSourceOperatorStatus> eqlSourceStatuses(EsqlQueryResponse resp) {
        return resp.profile()
            .drivers()
            .stream()
            .flatMap(driver -> driver.operators().stream())
            .map(OperatorStatus::status)
            .filter(EqlSourceOperatorStatus.class::isInstance)
            .map(EqlSourceOperatorStatus.class::cast)
            .toList();
    }

    private static List<String> ids(CapturedQuery result) {
        return result.rows().stream().map(row -> Objects.toString(row.get(0))).sorted().toList();
    }

    private static String partialQuery(String eql) {
        return "EQL " + PARTIAL_PATTERN + " \"" + eql + "\" METADATA _id | KEEP _id";
    }

    private static String partialSequenceQuery(String with) {
        return "EQL " + PARTIAL_PATTERN + " \"" + PARTIAL_SEQUENCE + "\" METADATA _id" + with + " | KEEP _id";
    }

    private static EqlSearchRequest partialSearch(String eql) {
        return new EqlSearchRequest().indices(PARTIAL_PATTERN).query(eql).allowPartialSearchResults(true);
    }

    private record CapturedQuery(List<List<Object>> rows, List<String> warnings, boolean partial, EsqlExecutionInfo.Cluster localCluster) {}

    private CapturedQuery runCapturingWarnings(EsqlQueryRequest request) throws Exception {
        DiscoveryNode coordinator = randomFrom(clusterService().state().nodes().stream().toList());
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<List<List<Object>>> rows = new AtomicReference<>(List.of());
        List<String> warnings = new CopyOnWriteArrayList<>();
        AtomicBoolean partial = new AtomicBoolean();
        AtomicReference<EsqlExecutionInfo.Cluster> localCluster = new AtomicReference<>();
        AtomicReference<Exception> failure = new AtomicReference<>();
        client(coordinator.getName()).execute(EsqlQueryAction.INSTANCE, request, ActionListener.wrap(response -> {
            try {
                rows.set(getValuesList(response));
                partial.set(response.isPartial());
                localCluster.set(response.getExecutionInfo().getCluster(RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY));
                ThreadContext threadContext = internalCluster().getInstance(TransportService.class, coordinator.getName())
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
        assertTrue("query did not complete within 1 minute", latch.await(1, TimeUnit.MINUTES));
        if (failure.get() != null) {
            throw new AssertionError("query must not fail", failure.get());
        }
        return new CapturedQuery(rows.get(), warnings, partial.get(), localCluster.get());
    }

    private List<String> esqlIds(String eqlQuery, QueryBuilder filter) {
        String query = "EQL " + INDEX + " \"" + eqlQuery + "\" METADATA _id | KEEP _id";
        try (EsqlQueryResponse resp = run(syncEsqlQueryRequest(query).filter(filter))) {
            return getValuesList(resp).stream().map(row -> Objects.toString(row.get(0))).sorted().toList();
        }
    }

    private List<String> eqlSearchIds(String eqlQuery, QueryBuilder filter) {
        return eqlSearchIds(new EqlSearchRequest().indices(INDEX).query(eqlQuery).filter(filter));
    }

    private List<String> eqlSearchIds(EqlSearchRequest request) {
        EqlSearchResponse response = client().execute(EqlSearchAction.INSTANCE, request).actionGet();
        try {
            EqlSearchResponse.Hits hits = response.hits();
            Stream<EqlSearchResponse.Event> events = hits.sequences() != null
                ? hits.sequences().stream().flatMap(sequence -> sequence.events().stream())
                : hits.events().stream();
            return events.map(EqlSearchResponse.Event::id).sorted().toList();
        } finally {
            response.decRef();
        }
    }

    private void assertSingleProcessName(String query, String expected) {
        assertSingleProcessName(syncEsqlQueryRequest(query), expected);
    }

    private void assertSingleProcessName(EsqlQueryRequest request, String expected) {
        try (EsqlQueryResponse resp = run(request)) {
            int nameColumn = resp.columns().stream().map(c -> c.name()).toList().indexOf("process.name");
            List<List<Object>> rows = getValuesList(resp);
            assertThat(rows, hasSize(1));
            assertEquals(expected, Objects.toString(rows.get(0).get(nameColumn)));
        }
    }

    private static List<Object> rowByName(List<List<Object>> rows, String processName) {
        return rows.stream().filter(row -> processName.equals(Objects.toString(row.get(2)))).findFirst().orElseThrow();
    }
}
