/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.qa.rest.generative;

import org.elasticsearch.index.IndexMode;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.generator.Column;
import org.elasticsearch.xpack.esql.generator.QueryExecuted;
import org.elasticsearch.xpack.esql.generator.command.CommandGenerator;
import org.elasticsearch.xpack.esql.generator.command.pipe.LimitGenerator;
import org.elasticsearch.xpack.esql.generator.command.pipe.SubqueryJoinGenerator;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

import static org.hamcrest.Matchers.equalTo;

public class IntoRoundTripTests extends ESTestCase {

    private static final String PARSE_FAILURE = "failed to parse field [languages] of type [long]";

    private static Column column(String name, String type) {
        return new Column(name, type, List.of());
    }

    private static List<Object> row(Object... values) {
        List<Object> row = new ArrayList<>();
        for (Object value : values) {
            row.add(value);
        }
        return row;
    }

    private static IntoRoundTrip.Attempt attempt(List<Column> schema, List<List<Object>> rows, IndexMode mode) {
        return attempt(schema, rows, mode, false);
    }

    private static IntoRoundTrip.Attempt attempt(List<Column> schema, List<List<Object>> rows, IndexMode mode, boolean mayBeCut) {
        return new IntoRoundTrip.Attempt(new QueryExecuted("FROM employees", 0, schema, rows, null), schema, mode, mayBeCut);
    }

    private static QueryExecuted result(int rows) {
        List<List<Object>> result = new ArrayList<>();
        for (int i = 0; i < rows; i++) {
            result.add(row(i));
        }
        return new QueryExecuted("FROM employees", 0, List.of(column("a", "integer")), result, null);
    }

    private static CommandGenerator.CommandDescription where(String condition) {
        return new CommandGenerator.CommandDescription("where", LimitGenerator.INSTANCE, " | where " + condition, Map.of());
    }

    private static CommandGenerator.CommandDescription limit(int n) {
        return new CommandGenerator.CommandDescription("limit", LimitGenerator.INSTANCE, " | LIMIT " + n, Map.of());
    }

    public void testParseFailureIsExplainedByADottedColumn() {
        List<Column> schema = List.of(column("languages", "long"), column("languages.byte", "long"));
        IntoRoundTrip.Attempt attempt = attempt(schema, List.of(row(1L, 2L)), IndexMode.STANDARD);
        assertThat(IntoRoundTrip.refusalIsExplained(PARSE_FAILURE, attempt), equalTo(true));
    }

    public void testParseFailureIsNotExplainedWithoutADottedColumn() {
        List<Column> schema = List.of(column("languages", "long"), column("languages_byte", "long"));
        IntoRoundTrip.Attempt attempt = attempt(schema, List.of(row(1L, 2L)), IndexMode.STANDARD);
        assertThat(IntoRoundTrip.refusalIsExplained(PARSE_FAILURE, attempt), equalTo(false));
    }

    public void testParseFailureIsExplainedByAnUnsignedLongColumn() {
        String error = "failed to parse field [bytes_in] of type [long] in document with id 'x'. Preview of field's value: "
            + "'11054572642507476486'";
        List<Column> unsigned = List.of(column("bytes_in", "unsigned_long"));
        List<Column> signed = List.of(column("bytes_in", "long"));
        List<List<Object>> outOfRange = List.of(row(1L), row(new BigInteger("11054572642507476486")));
        assertThat(IntoRoundTrip.refusalIsExplained(error, attempt(unsigned, outOfRange, IndexMode.STANDARD)), equalTo(true));
        assertThat(IntoRoundTrip.refusalIsExplained(error, attempt(signed, List.of(row(1L)), IndexMode.STANDARD)), equalTo(false));
    }

    public void testParseFailureIsNotExplainedByAnUnsignedLongThatFits() {
        String error = "failed to parse field [bytes_in] of type [long] in document with id 'x'";
        List<Column> schema = List.of(column("bytes_in", "unsigned_long"));
        List<List<Object>> inRange = List.of(row(1L), row(BigInteger.valueOf(Long.MAX_VALUE)));
        assertThat(IntoRoundTrip.refusalIsExplained(error, attempt(schema, inRange, IndexMode.STANDARD)), equalTo(false));
        // Unless a limit cut the rows, as the value can then be in one of the rows that are not there.
        assertThat(IntoRoundTrip.refusalIsExplained(error, attempt(schema, inRange, IndexMode.STANDARD, true)), equalTo(true));
    }

    public void testParseFailureOfAnotherFieldIsNotExplainedByAnUnsignedLong() {
        List<Column> schema = List.of(column("bytes_in", "unsigned_long"), column("other", "long"));
        List<List<Object>> rows = List.of(row(new BigInteger("11054572642507476486"), 1L));
        IntoRoundTrip.Attempt attempt = attempt(schema, rows, IndexMode.STANDARD);
        assertThat(IntoRoundTrip.refusalIsExplained("failed to parse field [other] of type [long]", attempt), equalTo(false));
        assertThat(IntoRoundTrip.refusalIsExplained("failed to parse field [bytes_in] of type [keyword]", attempt), equalTo(false));
        assertThat(IntoRoundTrip.refusalIsExplained("document_parsing_exception", attempt), equalTo(false));
    }

    public void testDuplicateIdsExplainAVersionConflict() {
        List<Column> schema = List.of(column("_id", "keyword"), column("a", "integer"));
        List<List<Object>> rows = List.of(row("1", 1), row("1", 2));
        IntoRoundTrip.Attempt attempt = attempt(schema, rows, IndexMode.STANDARD);
        assertThat(IntoRoundTrip.refusalIsExplained("version conflict, document already exists", attempt), equalTo(true));
    }

    public void testDistinctIdsDoNotExplainAVersionConflict() {
        List<Column> schema = List.of(column("_id", "keyword"), column("a", "integer"));
        List<List<Object>> rows = List.of(row("1", 1), row("2", 2), row(null, 3), row(null, 4));
        IntoRoundTrip.Attempt attempt = attempt(schema, rows, IndexMode.STANDARD);
        assertThat(IntoRoundTrip.refusalIsExplained("version conflict, document already exists", attempt), equalTo(false));
    }

    public void testNullTimestampExplainsAMissingTimestampOnlyInALogsdbTarget() {
        List<Column> schema = List.of(column("@timestamp", "date"), column("a", "integer"));
        List<List<Object>> rows = List.of(row("2020-01-01T00:00:00.000Z", 1), row(null, 2));
        String error = "timestamp field [@timestamp] is missing";
        assertThat(IntoRoundTrip.refusalIsExplained(error, attempt(schema, rows, IndexMode.LOGSDB)), equalTo(true));
        assertThat(IntoRoundTrip.refusalIsExplained(error, attempt(schema, rows, IndexMode.STANDARD)), equalTo(false));
    }

    public void testAMultiValuedTimestampExplainsItsRefusalOnlyInALogsdbTarget() {
        String error = "data stream timestamp field [@timestamp] encountered multiple values";
        List<Column> schema = List.of(column("@timestamp", "date"));
        List<List<Object>> several = List.of(row(List.of("2024-10-23T12:27:28.948Z", "2024-10-23T13:33:34.937Z")));
        List<List<Object>> one = List.of(row("2024-10-23T12:27:28.948Z"));
        assertThat(IntoRoundTrip.refusalIsExplained(error, attempt(schema, several, IndexMode.LOGSDB)), equalTo(true));
        assertThat(IntoRoundTrip.refusalIsExplained(error, attempt(schema, several, IndexMode.STANDARD)), equalTo(false));
        assertThat(IntoRoundTrip.refusalIsExplained(error, attempt(schema, one, IndexMode.LOGSDB)), equalTo(false));
    }

    public void testAllTimestampsPresentDoNotExplainAMissingTimestamp() {
        List<Column> schema = List.of(column("@timestamp", "date"), column("a", "integer"));
        List<List<Object>> rows = List.of(row("2020-01-01T00:00:00.000Z", 1));
        String error = "timestamp field [@timestamp] is missing";
        assertThat(IntoRoundTrip.refusalIsExplained(error, attempt(schema, rows, IndexMode.LOGSDB)), equalTo(false));
    }

    public void testAnIdThatIsNotAStringExplainsTheTypeRefusal() {
        String error = "INTO column [_id] must be of type [keyword]";
        List<Column> longId = List.of(column("_id", "long"));
        List<Column> keywordId = List.of(column("_id", "keyword"));
        assertThat(IntoRoundTrip.refusalIsExplained(error, attempt(longId, List.of(row(1L)), IndexMode.STANDARD)), equalTo(true));
        assertThat(IntoRoundTrip.refusalIsExplained(error, attempt(keywordId, List.of(row("1")), IndexMode.STANDARD)), equalTo(false));
    }

    public void testAnUnknownErrorIsNeverExplained() {
        List<Column> schema = List.of(column("languages", "long"), column("languages.byte", "long"));
        IntoRoundTrip.Attempt attempt = attempt(schema, List.of(row(1L, 2L)), IndexMode.STANDARD);
        assertThat(IntoRoundTrip.refusalIsExplained("circuit_breaking_exception", attempt), equalTo(false));
    }

    public void testAColumnBelowAnObjectColumnIsNotCompared() {
        Column flattened = new Column("attributes", "flattened", List.of());
        Column keyword = new Column("name", "keyword", List.of());
        Column belowFlattened = new Column("attributes.host", "keyword", List.of());
        Column belowKeyword = new Column("name.first", "keyword", List.of());
        List<Column> written = List.of(flattened, keyword, belowFlattened, belowKeyword);
        assertThat(IntoRoundTrip.comparison(belowFlattened, DataType.KEYWORD, written), equalTo(IntoRoundTrip.Comparison.NONE));
        assertThat(IntoRoundTrip.comparison(belowKeyword, DataType.KEYWORD, written), equalTo(IntoRoundTrip.Comparison.VALUE));
        assertThat(IntoRoundTrip.comparison(keyword, DataType.KEYWORD, written), equalTo(IntoRoundTrip.Comparison.VALUE));
        assertThat(IntoRoundTrip.comparison(flattened, DataType.FLATTENED, written), equalTo(IntoRoundTrip.Comparison.NONE));
    }

    public void testAColumnNamedLikeTheMultiFieldOfAStringIsNotCompared() {
        Column author = new Column("author", "text", List.of());
        Column multiField = new Column("author.keyword", "keyword", List.of());
        Column number = new Column("pages", "long", List.of());
        Column belowNumber = new Column("pages.keyword", "keyword", List.of());
        Column other = new Column("author.first", "keyword", List.of());
        List<Column> written = List.of(author, multiField, number, belowNumber, other);
        assertThat(IntoRoundTrip.comparison(multiField, DataType.KEYWORD, written), equalTo(IntoRoundTrip.Comparison.NONE));
        assertThat(IntoRoundTrip.comparison(author, DataType.TEXT, written), equalTo(IntoRoundTrip.Comparison.VALUE));
        assertThat(IntoRoundTrip.comparison(belowNumber, DataType.KEYWORD, written), equalTo(IntoRoundTrip.Comparison.VALUE));
        assertThat(IntoRoundTrip.comparison(other, DataType.KEYWORD, written), equalTo(IntoRoundTrip.Comparison.VALUE));
    }

    public void testAnObjectColumnWithoutAColumnBelowItIsComparedByPresence() {
        Column flattened = new Column("attributes", "flattened", List.of());
        Column keyword = new Column("attributes_host", "keyword", List.of());
        List<Column> written = List.of(flattened, keyword);
        assertThat(IntoRoundTrip.comparison(flattened, DataType.FLATTENED, written), equalTo(IntoRoundTrip.Comparison.PRESENCE));
    }

    public void testAnUnsignedLongIsNotComparedInALogsdbTarget() {
        Column unsigned = new Column("bytes_in", "unsigned_long", List.of());
        List<Column> written = List.of(unsigned);
        assertThat(
            IntoRoundTrip.comparison(unsigned, DataType.UNSIGNED_LONG, written, IndexMode.LOGSDB),
            equalTo(IntoRoundTrip.Comparison.NONE)
        );
        assertThat(
            IntoRoundTrip.comparison(unsigned, DataType.UNSIGNED_LONG, written, IndexMode.STANDARD),
            equalTo(IntoRoundTrip.Comparison.PRESENCE)
        );
    }

    public void testADoubleOutOfFloatRangeExplainsAFloatParseFailure() {
        String error = "failed to parse field [d] of type [float] in document with id 'x'";
        List<Column> schema = List.of(column("d", "double"));
        assertThat(
            IntoRoundTrip.refusalIsExplained(error, attempt(schema, List.of(row(1.5), row(3.5e39)), IndexMode.STANDARD)),
            equalTo(true)
        );
        assertThat(
            IntoRoundTrip.refusalIsExplained(error, attempt(schema, List.of(row(List.of(1.5, -3.5e39))), IndexMode.STANDARD)),
            equalTo(true)
        );
        assertThat(
            IntoRoundTrip.refusalIsExplained(error, attempt(schema, List.of(row(1.5), row(2.5)), IndexMode.STANDARD)),
            equalTo(false)
        );
        assertThat(
            IntoRoundTrip.refusalIsExplained(error, attempt(schema, List.of(row(1.5), row(2.5)), IndexMode.STANDARD, true)),
            equalTo(true)
        );
        assertThat(
            IntoRoundTrip.refusalIsExplained(error, attempt(List.of(column("k", "keyword")), List.of(row("a")), IndexMode.STANDARD, true)),
            equalTo(false)
        );
    }

    public void testAllZeroDoublesExplainAZeroMagnitudeVectorRefusal() {
        String error = "[0:0] failed to parse: The [cosine] similarity does not support vectors with zero magnitude. "
            + "Preview of invalid vector: [0.0, 0.0, 0.0, 0.0, 0.0, ...]";
        List<Column> schema = List.of(column("d", "double"));
        List<Double> zeros = Collections.nCopies(32, 0.0);
        List<Double> oneNonZero = Stream.concat(zeros.stream().limit(31), Stream.of(1.5)).toList();
        assertThat(
            IntoRoundTrip.refusalIsExplained(error, attempt(schema, List.of(row(zeros)), IndexMode.VECTORDB_COLUMNAR)),
            equalTo(true)
        );
        assertThat(
            IntoRoundTrip.refusalIsExplained(error, attempt(schema, List.of(row(oneNonZero)), IndexMode.VECTORDB_COLUMNAR)),
            equalTo(false)
        );
        assertThat(
            IntoRoundTrip.refusalIsExplained(error, attempt(schema, List.of(row(zeros.subList(1, 32))), IndexMode.VECTORDB_COLUMNAR)),
            equalTo(false)
        );
        assertThat(IntoRoundTrip.refusalIsExplained(error, attempt(schema, List.of(row(zeros)), IndexMode.STANDARD)), equalTo(false));
    }

    public void testAFlattenedColumnExplainsAParseFailure() {
        String error = "failed to parse field [attributes.host] of type [text]";
        List<Column> flattened = List.of(column("attributes", "flattened"));
        List<Column> keyword = List.of(column("attributes", "keyword"));
        assertThat(IntoRoundTrip.refusalIsExplained(error, attempt(flattened, List.of(row("{}")), IndexMode.STANDARD)), equalTo(true));
        assertThat(IntoRoundTrip.refusalIsExplained(error, attempt(keyword, List.of(row("a")), IndexMode.STANDARD)), equalTo(false));
    }

    public void testColumnsBelowAWrittenColumn() {
        Set<String> written = Set.of("point", "name");
        assertThat(IntoRoundTrip.isOrIsBelow("point", written), equalTo(true));
        assertThat(IntoRoundTrip.isOrIsBelow("point.lat", written), equalTo(true));
        assertThat(IntoRoundTrip.isOrIsBelow("name.keyword", written), equalTo(true));
        assertThat(IntoRoundTrip.isOrIsBelow("pointer", written), equalTo(false));
        assertThat(IntoRoundTrip.isOrIsBelow("other.point", written), equalTo(false));
    }

    public void testSourcesMatchTheTarget() {
        String target = "into_target_3";
        assertThat(IntoRoundTrip.sourcesMatch("FROM *", target), equalTo(true));
        assertThat(IntoRoundTrip.sourcesMatch("SET unmapped_fields=\"load\";from employees,into_t* METADATA _id", target), equalTo(true));
        assertThat(IntoRoundTrip.sourcesMatch("FROM employees | FORK (FROM into_target_3) (WHERE a > 1)", target), equalTo(true));
        assertThat(IntoRoundTrip.sourcesMatch("TS k8s* | STATS x = 1", target), equalTo(false));
        assertThat(IntoRoundTrip.sourcesMatch("FROM employees,books", target), equalTo(false));
    }

    public void testSourcesAfterASubqueryMatchTheTarget() {
        String target = "into_target_3";
        assertThat(IntoRoundTrip.sourcesMatch("from (from employees | where a > 1),*", target), equalTo(true));
        assertThat(IntoRoundTrip.sourcesMatch("from (from employees),(from books | limit 5), into_t* | keep a", target), equalTo(true));
        assertThat(IntoRoundTrip.sourcesMatch("from (from employees,into_t* metadata _id),books", target), equalTo(true));
        assertThat(IntoRoundTrip.sourcesMatch("from (from employees | where a > 1),books", target), equalTo(false));
        assertThat(IntoRoundTrip.sourcesMatch("from (from employees),books metadata _id | eval into_target_3 = 1", target), equalTo(false));
    }

    /** When a limit may have cut the rows, one of those that are not there can be the row that explains a refusal. */
    public void testRowsThatMayBeCutExplainARefusalByTheirColumn() {
        List<Column> schema = List.of(column("_id", "keyword"), column("@timestamp", "date"));
        List<List<Object>> rows = List.of(row("1", "2020-01-01T00:00:00.000Z"), row("2", "2020-01-01T00:00:00.000Z"));
        for (String error : List.of(
            "version conflict, document already exists",
            "timestamp field [@timestamp] is missing",
            "data stream timestamp field [@timestamp] encountered multiple values"
        )) {
            assertThat(error, IntoRoundTrip.refusalIsExplained(error, attempt(schema, rows, IndexMode.LOGSDB, true)), equalTo(true));
            assertThat(error, IntoRoundTrip.refusalIsExplained(error, attempt(schema, rows, IndexMode.LOGSDB, false)), equalTo(false));
        }
        // Without the column that the refusal is about, rows that were cut explain nothing.
        List<Column> other = List.of(column("a", "keyword"), column("b", "date"));
        assertThat(
            IntoRoundTrip.refusalIsExplained("version conflict, document already exists", attempt(other, rows, IndexMode.LOGSDB, true)),
            equalTo(false)
        );
    }

    public void testBoundOnRefusals() {
        IntoRoundTrip.assertBounded(19, 19);
        IntoRoundTrip.assertBounded(10, 20);
        AssertionError failure = expectThrows(AssertionError.class, () -> IntoRoundTrip.assertBounded(11, 20));
        assertThat(
            failure.getMessage(),
            equalTo("the destination refused [11] of [20] INTO writes, more than [50] percent, so the run checks too little")
        );
    }

    public void testALimitThatKeepsEveryRowKeepsTheGateOpen() {
        assertThat(IntoRoundTrip.updateDeterminismGate(true, limit(500), result(30), result(30)), equalTo(true));
    }

    public void testALimitThatCutsRowsClosesTheGate() {
        assertThat(IntoRoundTrip.updateDeterminismGate(true, limit(10), result(10), result(30)), equalTo(false));
    }

    public void testALimitAfterAResultThatTheImplicitLimitMayHaveCutClosesTheGate() {
        assertThat(IntoRoundTrip.updateDeterminismGate(true, limit(1774), result(1774), result(1000)), equalTo(false));
    }

    public void testANegatedFullTextFunctionClosesTheGate() {
        assertThat(
            IntoRoundTrip.updateDeterminismGate(true, where("NOT  match(agent, \"return\")"), result(3), result(30)),
            equalTo(false)
        );
        assertThat(IntoRoundTrip.updateDeterminismGate(true, where("a > 1 AND  NOT qstr(\"x\")"), result(3), result(30)), equalTo(false));
        assertThat(IntoRoundTrip.updateDeterminismGate(true, where("match(agent, \"return\")"), result(3), result(30)), equalTo(true));
        assertThat(IntoRoundTrip.updateDeterminismGate(true, where("NOT matches > 1"), result(3), result(30)), equalTo(true));
    }

    public void testAClosedGateStaysClosed() {
        assertThat(IntoRoundTrip.updateDeterminismGate(false, limit(500), result(30), result(30)), equalTo(false));
    }

    public void testAJoinOnASubqueryClosesTheGate() {
        CommandGenerator.CommandDescription join = new CommandGenerator.CommandDescription(
            SubqueryJoinGenerator.SUBQUERY_JOIN,
            SubqueryJoinGenerator.INSTANCE,
            " | LEFT JOIN (FROM employees | KEEP emp_no, salary | LIMIT 100) ON `emp_no`",
            Map.of()
        );
        assertThat(IntoRoundTrip.updateDeterminismGate(true, join, result(30), result(30)), equalTo(false));
    }

    public void testAJoinOnASubqueryThatSamplesClosesTheGate() {
        CommandGenerator.CommandDescription join = new CommandGenerator.CommandDescription(
            SubqueryJoinGenerator.SUBQUERY_JOIN,
            SubqueryJoinGenerator.INSTANCE,
            " | JOIN (FROM employees | SAMPLE 0.5 | KEEP emp_no) ON `emp_no`",
            Map.of()
        );
        assertThat(IntoRoundTrip.updateDeterminismGate(true, join, result(30), result(30)), equalTo(false));
    }

    public void testAJoinOnAnIndexKeepsTheGateOpen() {
        CommandGenerator.CommandDescription join = new CommandGenerator.CommandDescription(
            SubqueryJoinGenerator.SUBQUERY_JOIN,
            SubqueryJoinGenerator.INSTANCE,
            " | LEFT JOIN employees ON `emp_no`",
            Map.of()
        );
        assertThat(IntoRoundTrip.updateDeterminismGate(true, join, result(30), result(30)), equalTo(true));
    }
}
