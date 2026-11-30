/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.execution.sequence;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.action.AbstractSequenceIntegTestCase;
import org.elasticsearch.xpack.esql.action.EsqlQueryAction;
import org.junit.Before;

import java.util.List;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.containsString;

/** A stage union can widen a date after SEQUENCE has bound the column for output or an in-stage condition. */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.SUITE, numDataNodes = 1)
public class SequenceMixedDateUnionIT extends AbstractSequenceIntegTestCase {
    private static final String MILLIS = "sequence-union-millis";
    private static final String NANOS = "sequence-union-nanos";
    private static final String FINAL = "sequence-union-final";
    private static final String MILLIS_DATE = "2026-09-25T21:14:51.389Z";
    private static final String NANOS_DATE = "2026-09-25T21:14:52.389000001Z";
    private static final String MILLIS_FIRST = union(MILLIS, NANOS, false);
    private static final String NANOS_FIRST = union(NANOS, MILLIS, false);
    private static final String CAST_BRANCHES = union(MILLIS, NANOS, true);
    private static final List<List<String>> ID_COLUMN = List.of(List.of("_id", "keyword"));
    private static final List<List<String>> NANOS_COLUMNS = List.of(List.of("_id", "keyword"), List.of("d", "date_nanos"));
    private static final List<List<Object>> IDS = List.of(List.of("a-millis"), List.of("b-nanos"));
    private static final List<List<Object>> DATES = List.of(List.of("a-millis", MILLIS_DATE), List.of("b-nanos", NANOS_DATE));
    private static final String PRIMARY_PROJECTION = "| KEEP _id, d | SORT _id";
    private static final String ID_PROJECTION = "| KEEP _id | SORT _id";
    private static final String CONDITION = "| WHERE MEMBER(1, d) < TO_DATETIME(\"2030-01-01T00:00:00Z\")";

    @Before
    public void createEvents() {
        for (String index : List.of(MILLIS, NANOS, FINAL)) {
            String dateType = index.equals(MILLIS) ? "date" : "date_nanos";
            assertAcked(
                indicesAdmin().prepareCreate(index)
                    .setSettings(indexSettings(1, 0))
                    .setMapping("@timestamp", "type=date", "key", "type=keyword", "d", "type=" + dateType)
            );
        }
        var bulk = client().prepareBulk();
        bulk.add(prepareIndex(MILLIS).setId("a-millis").setSource("@timestamp", MILLIS_DATE, "key", "a", "d", MILLIS_DATE));
        bulk.add(prepareIndex(NANOS).setId("b-nanos").setSource("@timestamp", "2026-09-25T21:14:52.389Z", "key", "b", "d", NANOS_DATE));
        bulk.add(prepareIndex(FINAL).setId("a-final").setSource("@timestamp", "2026-09-25T21:14:53.389Z", "key", "a", "d", MILLIS_DATE));
        bulk.add(prepareIndex(FINAL).setId("b-final").setSource("@timestamp", "2026-09-25T21:14:54.389Z", "key", "b", "d", NANOS_DATE));
        assertFalse(bulk.get().hasFailures());
        refresh(MILLIS, NANOS, FINAL);
    }

    public void testPrimaryProjection() {
        assertTypeChange("millis-first PRIMARY", sequence(MILLIS_FIRST, 1, "key", "", PRIMARY_PROJECTION), "output");
        assertResult("explicit casts PRIMARY", sequence(CAST_BRANCHES, 1, "key", "", PRIMARY_PROJECTION), NANOS_COLUMNS, DATES);
    }

    public void testDownstreamMemberProjection() {
        String member = "| EVAL start_id = MEMBER(1, _id), start_d = MEMBER(1, d) | KEEP start_id, start_d | SORT start_id";
        assertTypeChange("millis-first downstream MEMBER", sequence(MILLIS_FIRST, 2, "key", "", member), "output");
        assertResult(
            "explicit casts downstream MEMBER",
            sequence(CAST_BRANCHES, 2, "key", "", member),
            List.of(List.of("start_id", "keyword"), List.of("start_d", "date_nanos")),
            DATES
        );
    }

    public void testDownstreamFilterWithUnprojectedDate() {
        String filter = "| WHERE d < TO_DATETIME(\"2030-01-01T00:00:00Z\") " + ID_PROJECTION;
        assertTypeChange("millis-first downstream filter", sequence(MILLIS_FIRST, 1, "key", "", filter), "output");
        assertResult("explicit casts downstream filter", sequence(CAST_BRANCHES, 1, "key", "", filter), ID_COLUMN, IDS);
    }

    public void testMemberConditionWithoutDateProjection() {
        assertTypeChange("millis-first condition only", sequence(MILLIS_FIRST, 1, "key", CONDITION, ID_PROJECTION), "condition");
        assertResult("explicit casts condition only", sequence(CAST_BRANCHES, 1, "key", CONDITION, ID_PROJECTION), ID_COLUMN, IDS);
    }

    public void testMemberConditionWithDateProjection() {
        assertTypeChange(
            "millis-first condition and projection",
            sequence(MILLIS_FIRST, 1, "key", CONDITION, PRIMARY_PROJECTION),
            "condition"
        );
        assertResult(
            "explicit casts condition and projection",
            sequence(CAST_BRANCHES, 1, "key", CONDITION, PRIMARY_PROJECTION),
            NANOS_COLUMNS,
            DATES
        );
    }

    public void testVisibleKeyProjection() {
        assertTypeChange("millis-first visible key", sequence(MILLIS_FIRST, 1, "d", "", PRIMARY_PROJECTION), "output");
        assertResult("explicit casts visible key", sequence(CAST_BRANCHES, 1, "d", "", PRIMARY_PROJECTION), NANOS_COLUMNS, DATES);
    }

    public void testNanosFirstUnion() {
        assertResult("nanos-first PRIMARY", sequence(NANOS_FIRST, 1, "key", "", PRIMARY_PROJECTION), NANOS_COLUMNS, DATES);
    }

    public void testUnusedDateIsPruned() {
        assertResult("millis-first pruned date", sequence(MILLIS_FIRST, 1, "key", "", ID_PROJECTION), ID_COLUMN, IDS);
    }

    public void testUniformDateStage() {
        assertResult(
            "uniform date stage",
            sequence(branch(MILLIS, false), 1, "key", "", PRIMARY_PROJECTION),
            List.of(List.of("_id", "keyword"), List.of("d", "date")),
            List.of(List.of("a-millis", MILLIS_DATE))
        );
    }

    private static String branch(String index, boolean cast) {
        return "FROM " + index + " METADATA _id" + (cast ? " | EVAL d = TO_DATE_NANOS(d)" : "");
    }

    private static String union(String first, String second, boolean cast) {
        return "FROM (%s), (%s)".formatted(branch(first, cast), branch(second, cast));
    }

    private static String sequence(String first, int primary, String key, String condition, String projection) {
        return """
            SEQUENCE BY %s WITHIN 30s PRIMARY %s
            (%s),
            (FROM %s METADATA _id %s)
            %s | LIMIT 10
            """.formatted(key, primary, first, FINAL, condition, projection);
    }

    private void assertTypeChange(String witness, String query, String use) {
        var failure = expectThrows(VerificationException.class, () -> observe(witness, query));
        assertThat(
            failure.getMessage(),
            containsString("SEQUENCE stage [1] " + use + " column [d] changed type from [date] to [date_nanos]")
        );
        assertThat(failure.getMessage(), containsString("use an explicit TO_DATE_NANOS(...) cast in each UNION ALL branch"));
    }

    private void assertResult(String witness, String query, List<List<String>> columns, List<List<Object>> rows) {
        var observed = observe(witness, query);
        logger.info("SEQUENCE mixed date union [{}] {}", witness, observed);
        assertEquals(columns, observed.columns());
        assertEquals(rows, observed.rows());
        assertFalse(observed.partial());
        assertEquals(List.of(), observed.warnings());
    }

    private Observed observe(String witness, String query) {
        String coordinator = internalCluster().getMasterName();
        var context = internalCluster().getInstance(TransportService.class, coordinator).getThreadPool().getThreadContext();
        var future = new PlainActionFuture<Observed>();
        // Start with an empty response context so cluster and fixture setup warnings cannot carry over.
        try (var ignored = context.stashContext()) {
            client(coordinator).execute(
                EsqlQueryAction.INSTANCE,
                syncEsqlQueryRequest(query).allowPartialResults(false),
                ActionListener.wrap(response -> {
                    var columns = response.columns().stream().map(column -> List.of(column.name(), column.outputType())).toList();
                    var warnings = context.getResponseHeaders().getOrDefault("Warning", List.of());
                    future.onResponse(new Observed(columns, getValuesList(response), response.isPartial(), warnings));
                }, failure -> {
                    var warnings = context.getResponseHeaders().getOrDefault("Warning", List.of());
                    logger.info("SEQUENCE mixed date union [{}] verification={} warnings={}", witness, failure.getMessage(), warnings);
                    future.onFailure(
                        warnings.isEmpty() ? failure : new IllegalStateException("Unexpected query warnings " + warnings, failure)
                    );
                })
            );
        }
        return future.actionGet(DEFAULT_REQUEST_TIMEOUT);
    }

    private record Observed(List<List<String>> columns, List<List<Object>> rows, boolean partial, List<String> warnings) {}
}
