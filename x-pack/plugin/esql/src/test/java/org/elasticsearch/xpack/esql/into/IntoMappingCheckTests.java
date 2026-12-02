/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.into;

import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.esql.common.Failure;
import org.elasticsearch.xpack.esql.common.Failures;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.into.IntoDestinationMapping.MappedField;
import org.elasticsearch.xpack.esql.into.IntoMappingCheck.Outcome;
import org.elasticsearch.xpack.esql.plan.logical.Into;
import org.elasticsearch.xpack.esql.plan.logical.local.EmptyLocalSupplier;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.core.type.DataType.AGGREGATE_METRIC_DOUBLE;
import static org.elasticsearch.xpack.esql.core.type.DataType.BOOLEAN;
import static org.elasticsearch.xpack.esql.core.type.DataType.CARTESIAN_POINT;
import static org.elasticsearch.xpack.esql.core.type.DataType.CARTESIAN_SHAPE;
import static org.elasticsearch.xpack.esql.core.type.DataType.DATETIME;
import static org.elasticsearch.xpack.esql.core.type.DataType.DATE_NANOS;
import static org.elasticsearch.xpack.esql.core.type.DataType.DATE_RANGE;
import static org.elasticsearch.xpack.esql.core.type.DataType.DENSE_VECTOR;
import static org.elasticsearch.xpack.esql.core.type.DataType.DOUBLE;
import static org.elasticsearch.xpack.esql.core.type.DataType.FLATTENED;
import static org.elasticsearch.xpack.esql.core.type.DataType.GEOHASH;
import static org.elasticsearch.xpack.esql.core.type.DataType.GEOHEX;
import static org.elasticsearch.xpack.esql.core.type.DataType.GEOTILE;
import static org.elasticsearch.xpack.esql.core.type.DataType.GEO_POINT;
import static org.elasticsearch.xpack.esql.core.type.DataType.GEO_SHAPE;
import static org.elasticsearch.xpack.esql.core.type.DataType.INTEGER;
import static org.elasticsearch.xpack.esql.core.type.DataType.IP;
import static org.elasticsearch.xpack.esql.core.type.DataType.KEYWORD;
import static org.elasticsearch.xpack.esql.core.type.DataType.LONG;
import static org.elasticsearch.xpack.esql.core.type.DataType.NULL;
import static org.elasticsearch.xpack.esql.core.type.DataType.SOURCE;
import static org.elasticsearch.xpack.esql.core.type.DataType.TEXT;
import static org.elasticsearch.xpack.esql.core.type.DataType.UNSIGNED_LONG;
import static org.elasticsearch.xpack.esql.core.type.DataType.VERSION;
import static org.hamcrest.Matchers.allOf;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.endsWith;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;

public class IntoMappingCheckTests extends ESTestCase {

    /** The column types of {@link #TABLE}, in the order of its letters. */
    private static final List<DataType> COLUMNS = List.of(
        KEYWORD,
        TEXT,
        INTEGER,
        LONG,
        UNSIGNED_LONG,
        DOUBLE,
        BOOLEAN,
        DATETIME,
        DATE_NANOS,
        IP,
        VERSION,
        GEO_POINT,
        GEO_SHAPE,
        CARTESIAN_POINT,
        CARTESIAN_SHAPE,
        GEOHASH,
        GEOTILE,
        GEOHEX,
        DENSE_VECTOR,
        AGGREGATE_METRIC_DOUBLE,
        DATE_RANGE,
        SOURCE,
        FLATTENED
    );

    /**
     * The compatibility table: {@code O} is always written, {@code R} is allowed at planning but some values may be refused
     * by the destination, {@code L} is rejected because it loses data an explicit cast keeps, and {@code X} is rejected
     * because the destination can never take it.
     * <p>
     * The {@code O}, {@code R} and {@code X} cells were checked against the real mappers by writing one row per pair. The
     * {@code L} cells are a policy, not a mapper outcome: the mapper accepts those values and the check rejects them only
     * because an explicit cast keeps the data, as for a {@code long} into a {@code double} field, which loses bits above 2^53,
     * unlike a {@code long} into a {@code float} field, where ES|QL has no narrower type to cast to. A type that parses
     * an object, such as {@code aggregate_metric_double}, takes only a {@code SOURCE} column, as {@code R}. A field alias takes
     * no column, so it is {@code X} for every column, and a type the check does not know is {@code R} for every column,
     * leaving it to its mapper. A numeric column may be an array of coordinates or of vector elements, so it is {@code R} for
     * a {@code dense_vector}, {@code geo_point} and {@code point} field.
     */
    private static final Map<String, String> TABLE = Map.ofEntries(
        // One letter per entry of COLUMNS, in the same order.
        Map.entry("keyword", "O O O O O O O O O O O O O O O O O O O O O X O"),
        Map.entry("wildcard", "O O O O O O O O O O O O O O O O O O O O O X O"),
        Map.entry("text", "O O O O O O O O O O O O O O O O O O O O O X O"),
        Map.entry("match_only_text", "O O O O O O O O O O O O O O O O O O O O O X O"),
        Map.entry("constant_keyword", "R R R R R R R R R R R R R R R R R R R R R X R"),
        Map.entry("long", "R R O O R L X X X X X X X X X X X X X X X X R"),
        Map.entry("integer", "R R O R R L X X X X X X X X X X X X X X X X R"),
        Map.entry("short", "R R R R R L X X X X X X X X X X X X X X X X R"),
        Map.entry("byte", "R R R R R L X X X X X X X X X X X X X X X X R"),
        Map.entry("unsigned_long", "R R R R O R X X X X X X X X X X X X X X X X R"),
        Map.entry("double", "R R O L L O X X X X X X X X X X X X O X X X R"),
        Map.entry("float", "R R O O O O X X X X X X X X X X X X O X X X R"),
        Map.entry("scaled_float", "R R O O O O X X X X X X X X X X X X O X X X R"),
        Map.entry("half_float", "R R R R R R X X X X X X X X X X X X R X X X R"),
        Map.entry("boolean", "R R X X X X O X X X X X X X X X X X X X X X R"),
        Map.entry("date", "R R R R R R X O L X X X X X X X X X R X X X R"),
        Map.entry("date_nanos", "R R R R R R X R O X X X X X X X X X R X X X R"),
        Map.entry("ip", "R R X X X X X X X O X X X X X X X X X X X X R"),
        Map.entry("version", "O O R R R R O O O O O O O O O O O O R O O X O"),
        Map.entry("geo_point", "R R R R R R X X X X X O X R X O X O R X X X R"),
        Map.entry("geo_shape", "R R X X X X X X X X X O O R R X X X X X X X R"),
        Map.entry("point", "R R R R R R X X X X X O X O X X X X R X X X R"),
        Map.entry("shape", "R R X X X X X X X X X O O O O X X X X X X X R"),
        Map.entry("dense_vector", "R R R R R R X X X X X X X X X X X X R X X X R"),
        Map.entry("flattened", "X X X X X X X X X X X X X X X X X X X X X O X"),
        Map.entry("binary", "R R R R R R R R R R R R R R R R R R R R R X R"),
        Map.entry("completion", "O O X X X X X O O O O O O O O O O O X O O X O"),
        Map.entry("ip_range", "R R X X X X X X X X X X X X X X X X X X X X R"),
        Map.entry("aggregate_metric_double", "X X X X X X X X X X X X X X X X X X X X X R X"),
        Map.entry("histogram", "X X X X X X X X X X X X X X X X X X X X X R X"),
        Map.entry("date_range", "X X X X X X X X X X X X X X X X X X X X X R X"),
        Map.entry("long_range", "X X X X X X X X X X X X X X X X X X X X X R X"),
        Map.entry("alias", "X X X X X X X X X X X X X X X X X X X X X X X"),
        Map.entry("sparse_vector", "X X X X X X X X X X X X X X X X X X X X X R X"),
        Map.entry("rank_features", "X X X X X X X X X X X X X X X X X X X X X R X"),
        Map.entry("percolator", "X X X X X X X X X X X X X X X X X X X X X R X"),
        Map.entry("some_plugin_type", "R R R R R R R R R R R R R R R R R R R R R R R"),
        Map.entry("counted_keyword", "R R R R R R R R R R R R R R R R R R R R R R R"),
        Map.entry("token_count", "R R R R R R R R R R R R R R R R R R R R R R R")
    );

    public void testCompatibilityTable() {
        List<String> mismatches = new ArrayList<>();
        for (Map.Entry<String, String> row : TABLE.entrySet()) {
            String[] expected = row.getValue().split(" ");
            assertThat(row.getKey(), expected.length, equalTo(COLUMNS.size()));
            MappedField field = new MappedField(row.getKey(), Map.of("type", row.getKey()));
            for (int c = 0; c < COLUMNS.size(); c++) {
                Outcome actual = IntoMappingCheck.compatibility(COLUMNS.get(c), field).outcome();
                if (actual != outcome(expected[c])) {
                    mismatches.add(COLUMNS.get(c) + " -> " + row.getKey() + ": expected " + outcome(expected[c]) + " but was " + actual);
                }
            }
        }
        assertThat(mismatches, empty());
    }

    public void testEveryWritableTypeHasAnOutcomeForEveryFamily() {
        for (DataType type : DataType.values()) {
            if (IntoValueKind.forType(type) == null) {
                continue;
            }
            for (String mappingType : TABLE.keySet()) {
                IntoMappingCheck.compatibility(type, new MappedField(mappingType, Map.of("type", mappingType)));
            }
        }
    }

    public void testLossyPairsNameTheirCast() {
        assertLossy(DOUBLE, "long", "TO_LONG");
        assertLossy(DOUBLE, "integer", "TO_INTEGER");
        assertLossy(DOUBLE, "short", "TO_INTEGER");
        assertLossy(LONG, "double", "TO_DOUBLE");
        assertLossy(UNSIGNED_LONG, "double", "TO_DOUBLE");
        assertLossy(DATE_NANOS, "date", "TO_DATETIME");
    }

    public void testLossyColumnFailureHasTheHint() {
        List<String> failures = failures(mapping("{\"properties\": {\"l\": {\"type\": \"long\"}}}"), column("l", DOUBLE));
        assertThat(
            failures,
            contains(
                "INTO cannot write column [l] of type [double] to field [l] of type [long] in [dest] without losing data;"
                    + " use TO_LONG(l) to convert it explicitly"
            )
        );
    }

    public void testIncompatibleColumnFailure() {
        List<String> failures = failures(mapping("{\"properties\": {\"b\": {\"type\": \"boolean\"}}}"), column("b", IP));
        assertThat(failures, contains("INTO cannot write column [b] of type [ip] to field [b] of type [boolean] in [dest]"));
    }

    public void testCompatibleAndRuntimeColumnsPass() {
        IntoDestinationMapping mapping = mapping("""
            {"dynamic": "strict", "properties": {"k": {"type": "keyword"}, "i": {"type": "integer"}, "n": {"type": "long"}}}""");
        assertThat(failures(mapping, column("k", IP), column("i", LONG), column("n", KEYWORD)), empty());
    }

    public void testDoubleIntoUnsignedLongIsLeftToTheDestination() {
        assertThat(
            IntoMappingCheck.compatibility(DOUBLE, new MappedField("unsigned_long", Map.of("type", "unsigned_long"))).outcome(),
            equalTo(Outcome.RUNTIME)
        );
    }

    public void testNumbersIntoDateFieldsAreAllowed() {
        IntoDestinationMapping mapping = mapping("""
            {"properties": {"d": {"type": "date"}, "n": {"type": "date_nanos"}, "e": {"type": "date", "format": "epoch_millis"}}}""");
        for (DataType type : List.of(INTEGER, LONG, UNSIGNED_LONG, DOUBLE, DENSE_VECTOR)) {
            assertThat(type.toString(), failures(mapping, column("d", type), column("n", type), column("e", type)), empty());
        }
    }

    public void testUnknownMappingTypeIsLeftToTheDestination() {
        IntoDestinationMapping mapping = mapping("""
            {"properties": {"c": {"type": "counted_keyword"}, "p": {"type": "some_plugin_type"}}}""");
        assertThat(failures(mapping, column("c", KEYWORD), column("p", LONG), column("p", SOURCE)), empty());
    }

    public void testUnwritableMappingTypeIsRejected() {
        assertThat(
            failures(mapping("{\"properties\": {\"h\": {\"type\": \"histogram\"}}}"), column("h", KEYWORD)),
            contains("INTO cannot write column [h] of type [keyword] to field [h] of type [histogram] in [dest]")
        );
    }

    public void testCustomDateFormat_withUnparsableFormat_isRejected() {
        IntoDestinationMapping slashes = mapping("{\"properties\": {\"d\": {\"type\": \"date\", \"format\": \"yyyy/MM/dd\"}}}");
        assertThat(
            failures(slashes, column("d", DATETIME)),
            contains(
                allOf(
                    containsString("INTO cannot write column [d] of type [datetime] to field [d] of type [date] in [dest]: its format"),
                    not(containsString("use TO_LONG"))
                )
            )
        );
    }

    public void testCustomDateFormat_withKeywordColumn_isLeftToTheDestination() {
        IntoDestinationMapping slashes = mapping("{\"properties\": {\"d\": {\"type\": \"date\", \"format\": \"yyyy/MM/dd\"}}}");
        assertThat(failures(slashes, column("d", KEYWORD)), empty());
    }

    public void testCustomDateFormat_withAlternativeFormats_triesEach() {
        IntoDestinationMapping alternatives = mapping("""
            {"properties": {"d": {"type": "date", "format": "yyyy/MM/dd||strict_date_optional_time"}}}""");
        assertThat(failures(alternatives, column("d", DATETIME)), empty());
    }

    public void testCustomDateFormat_withEpochMillis_hintsToLong() {
        IntoDestinationMapping epoch = mapping("{\"properties\": {\"d\": {\"type\": \"date\", \"format\": \"epoch_millis\"}}}");
        assertThat(failures(epoch, column("d", DATETIME)), contains(endsWith("; use TO_LONG(d) to write it as epoch milliseconds")));
    }

    // A nanos column prints as many fractional digits as the value needs, so which values a format parses depends on the values
    public void testCustomDateFormat_withNanosColumn_isLeftToTheDestination() {
        IntoDestinationMapping millisOnly = mapping("""
            {"properties": {"d": {"type": "date_nanos", "format": "uuuu-MM-dd'T'HH:mm:ss.SSSXXX"}}}""");
        assertThat(failures(millisOnly, column("d", DATE_NANOS)), empty());
        assertThat(
            failures(
                mapping("{\"properties\": {\"d\": {\"type\": \"date_nanos\", \"format\": \"epoch_millis\"}}}"),
                column("d", DATE_NANOS)
            ),
            empty()
        );
    }

    // A datetime column always prints three fractional digits, so a format that cannot parse them rejects every value
    public void testCustomDateFormat_withMillisOnlyFormat_acceptsDatetimeColumn() {
        IntoDestinationMapping millisOnly = mapping("""
            {"properties": {"d": {"type": "date", "format": "uuuu-MM-dd'T'HH:mm:ss.SSSXXX"}}}""");
        assertThat(failures(millisOnly, column("d", DATETIME)), empty());
    }

    public void testCustomDateFormat_withIsoNanosFormat_passes() {
        IntoDestinationMapping isoNanos = mapping("""
            {"properties": {"d": {"type": "date_nanos", "format": "strict_date_optional_time_nanos"}}}""");
        assertThat(failures(isoNanos, column("d", DATE_NANOS)), empty());
    }

    public void testKeywordIntoNumericFieldWithoutCoercionIsRejected() {
        for (String type : List.of("long", "integer", "short", "double", "float", "half_float")) {
            IntoDestinationMapping mapping = mapping("{\"properties\": {\"n\": {\"type\": \"" + type + "\", \"coerce\": false}}}");
            assertThat(
                type,
                failures(mapping, column("n", KEYWORD)),
                contains("INTO cannot write column [n] of type [keyword] to field [n] of type [" + type + "] in [dest]")
            );
        }
    }

    public void testKeywordIntoNumericFieldIsAllowedWithCoercionOrIgnoredMalformedValues() {
        assertThat(failures(mapping("{\"properties\": {\"n\": {\"type\": \"long\"}}}"), column("n", KEYWORD)), empty());
        assertThat(failures(mapping("{\"properties\": {\"n\": {\"type\": \"long\", \"coerce\": true}}}"), column("n", KEYWORD)), empty());
        IntoDestinationMapping ignoring = mapping(
            "{\"properties\": {\"n\": {\"type\": \"long\", \"coerce\": false, \"ignore_malformed\": true}}}"
        );
        assertThat(failures(ignoring, column("n", KEYWORD)), empty());
    }

    public void testMapperMetadataColumnsAreRejected() {
        for (String name : List.of("_index", "_routing", "_seq_no", "_field_names", "_source", "_version")) {
            assertThat(
                name,
                failures(mapping("{\"properties\": {}}"), column(name, KEYWORD)),
                contains("INTO cannot write metadata column [" + name + "]; DROP or RENAME it")
            );
        }
    }

    // It names the document and is not a field of it
    public void testIdColumnIsNotChecked() {
        assertThat(failures(mapping("{\"dynamic\": \"strict\", \"properties\": {}}"), column("_id", KEYWORD)), empty());
    }

    public void testColumnsThatOnlyEsqlTreatsAsMetadataAreOrdinaryFields() {
        for (String name : List.of("_class", "_name", "_score", "_size", "_doc_count")) {
            assertThat(name, failures(mapping("{\"properties\": {}}"), column(name, LONG)), empty());
        }
    }

    public void testMultiFieldColumnIsRejected() {
        IntoDestinationMapping mapping = mapping("""
            {"properties": {"t": {"type": "text", "fields": {"keyword": {"type": "keyword"}}}}}""");
        assertThat(
            failures(mapping, column("t", TEXT), column("t.keyword", KEYWORD)),
            contains("INTO cannot write column [t.keyword]: it is a multi-field of [t] in [dest], which derives it from [t]; DROP it")
        );
    }

    public void testColumnUnderALeafFieldIsRejected() {
        IntoDestinationMapping mapping = mapping("{\"properties\": {\"l\": {\"type\": \"long\"}}}");
        assertThat(
            failures(mapping, column("l.sub", LONG)),
            contains("INTO cannot write column [l.sub]: field [l] of type [long] in [dest] cannot hold sub-fields")
        );
    }

    public void testColumnUnderAFlattenedFieldIsAllowed() {
        assertThat(failures(mapping("{\"properties\": {\"f\": {\"type\": \"flattened\"}}}"), column("f.key", KEYWORD)), empty());
    }

    public void testColumnUnderALeafFieldIsAllowedWithoutSubobjects() {
        IntoDestinationMapping mapping = mapping("""
            {"properties": {"o": {"subobjects": false, "properties": {"a": {"type": "long"}}},
                            "p": {"type": "passthrough", "properties": {"a": {"type": "long"}}}}}""");
        assertThat(failures(mapping, column("o.a", LONG), column("o.a.b", LONG), column("p.a", LONG), column("p.a.b", LONG)), empty());
    }

    public void testScalarIntoObjectIsRejected() {
        IntoDestinationMapping mapping = mapping("{\"properties\": {\"o\": {\"properties\": {\"x\": {\"type\": \"keyword\"}}}}}");
        assertThat(
            failures(mapping, column("o", KEYWORD)),
            contains("INTO cannot write column [o] of type [keyword] to object field [o] in [dest]")
        );
    }

    public void testScalarIntoNestedIsRejected() {
        assertThat(
            failures(mapping("{\"properties\": {\"n\": {\"type\": \"nested\"}}}"), column("n", LONG)),
            contains("INTO cannot write column [n] of type [long] to object field [n] in [dest]")
        );
    }

    public void testSourceIntoObjectIsAllowed() {
        IntoDestinationMapping mapping = mapping("{\"properties\": {\"o\": {\"properties\": {\"x\": {\"type\": \"keyword\"}}}}}");
        assertThat(failures(mapping, column("o", SOURCE), column("o.x", KEYWORD)), empty());
    }

    public void testScalarIntoDisabledObjectIsAllowed() {
        IntoDestinationMapping mapping = mapping("""
            {"dynamic": "strict", "properties": {"o": {"type": "object", "enabled": false}}}""");
        assertThat(failures(mapping, column("o", KEYWORD), column("o.anything", LONG), column("o.deeper.x", LONG)), empty());
    }

    public void testUnknownColumnUnderStrictDynamicIsRejected() {
        IntoDestinationMapping mapping = mapping("{\"dynamic\": \"strict\", \"properties\": {}}");
        assertThat(
            failures(mapping, column("top", LONG)),
            contains("INTO cannot write column [top]: [dest] does not map it and its mapping is [dynamic: strict]")
        );
    }

    public void testUnknownColumnInAStrictObjectUnderFalseDynamicIsRejected() {
        IntoDestinationMapping mapping = mapping("""
            {"dynamic": false, "properties": {"loose": {"properties": {"strict_again": {"dynamic": "strict", "properties": {}}}}}}""");
        assertThat(
            failures(mapping, column("loose.strict_again.x", LONG)),
            contains("INTO cannot write column [loose.strict_again.x]: [dest] does not map it and its mapping is [dynamic: strict]")
        );
    }

    public void testUnknownColumnUnderTrueOrRuntimeDynamicIsAllowed() {
        IntoDestinationMapping mapping = mapping("""
            {"dynamic": "strict", "properties": {
              "rt": {"dynamic": "runtime", "properties": {}},
              "on": {"dynamic": true, "properties": {}}
            }}""");
        assertThat(failures(mapping, column("rt.x", LONG), column("on.x", LONG)), empty());
    }

    public void testRuntimeSectionFieldIsAcceptedUnderStrictAndFalseDynamic() {
        IntoDestinationMapping strict = mapping("""
            {"dynamic": "strict", "runtime": {"computed": {"type": "keyword"}, "o.computed": {"type": "long"}}, "properties": {}}""");
        assertThat(failures(strict, column("computed", KEYWORD), column("o.computed", LONG)), empty());

        IntoDestinationMapping loose = mapping("""
            {"dynamic": false, "runtime": {"computed": {"type": "keyword"}}, "properties": {}}""");
        assertThat(warnings(loose, column("computed", KEYWORD)), empty());
    }

    public void testUnknownColumnUnderFalseDynamicIsOneWarning() {
        IntoDestinationMapping mapping = mapping("{\"dynamic\": false, \"properties\": {\"k\": {\"type\": \"keyword\"}}}");
        assertThat(
            warnings(mapping, column("a", LONG), column("k", KEYWORD)),
            contains("INTO column [a] is not mapped in [dest] and will not be indexed")
        );
        assertThat(
            warnings(mapping, column("a", LONG), column("b", LONG)),
            contains("INTO columns [a, b] are not mapped in [dest] and will not be indexed")
        );
    }

    // Whether a column that is not indexed can be read back from _source depends on more than the mapping, so the warning does not say
    public void testUnknownColumnUnderFalseDynamicWithDisabledSourceWarnsTheSame() {
        IntoDestinationMapping mapping = mapping("""
            {"dynamic": false, "_source": {"enabled": false}, "properties": {}}""");
        assertThat(warnings(mapping, column("a", LONG)), contains("INTO column [a] is not mapped in [dest] and will not be indexed"));
    }

    public void testUnknownColumnUnderFlattenedDynamicIsAllowed() {
        IntoDestinationMapping mapping = mapping("""
            {"dynamic": "flattened", "properties": {"k": {"type": "keyword"}}}""");
        assertThat(failures(mapping, column("k", KEYWORD), column("unknown", LONG)), empty());
        assertThat(warnings(mapping, column("unknown", LONG)), empty());
    }

    // The writer leaves out a column of nulls, so the destination would see no timestamp at all
    public void testDataStreamRejectsATimestampColumnOfNulls() {
        IntoDestinationMapping dataStream = dataStreamMapping("{\"properties\": {\"@timestamp\": {\"type\": \"date\"}}}");
        assertThat(
            failures(dataStream, column("@timestamp", NULL)),
            contains("INTO destination [dest] is a data stream and needs a [@timestamp] column that is not null")
        );
    }

    public void testMultipleColumnErrorsAreAllReported() {
        IntoDestinationMapping mapping = mapping("""
            {"dynamic": "strict", "properties": {"b": {"type": "boolean"}, "l": {"type": "long"}}}""");
        assertThat(
            failures(mapping, column("b", IP), column("l", DOUBLE), column("unknown", LONG), column("_routing", KEYWORD)),
            containsInAnyOrder(
                "INTO cannot write column [b] of type [ip] to field [b] of type [boolean] in [dest]",
                "INTO cannot write column [l] of type [double] to field [l] of type [long] in [dest] without losing data;"
                    + " use TO_LONG(l) to convert it explicitly",
                "INTO cannot write column [unknown]: [dest] does not map it and its mapping is [dynamic: strict]",
                "INTO cannot write metadata column [_routing]; DROP or RENAME it"
            )
        );
    }

    public void testCastHintQuotesAColumnNameThatIsNotAnIdentifier() {
        IntoDestinationMapping mapping = mapping("""
            {"properties": {"a b": {"type": "long"}, "@timestamp": {"type": "long"}, "x.y": {"type": "long"}}}""");
        assertThat(
            failures(mapping, column("a b", DOUBLE), column("@timestamp", DOUBLE), column("x.y", DOUBLE)),
            containsInAnyOrder(
                containsString("use TO_LONG(`a b`) to convert"),
                containsString("use TO_LONG(@timestamp) to convert"),
                containsString("use TO_LONG(x.y) to convert")
            )
        );
    }

    public void testTimestampFailureIsNotDroppedAmongOtherFailures() {
        IntoDestinationMapping dataStream = dataStreamMapping("{\"properties\": {\"b\": {\"type\": \"boolean\"}}}");
        assertThat(
            failures(dataStream, column("b", IP)),
            containsInAnyOrder(
                "INTO cannot write column [b] of type [ip] to field [b] of type [boolean] in [dest]",
                "INTO destination [dest] is a data stream and needs a [@timestamp] column"
            )
        );
    }

    public void testDataStreamNeedsATimestampColumn() {
        IntoDestinationMapping dataStream = dataStreamMapping("{\"properties\": {\"@timestamp\": {\"type\": \"date\"}}}");
        assertThat(
            failures(dataStream, column("k", KEYWORD)),
            contains("INTO destination [dest] is a data stream and needs a [@timestamp] column")
        );
        assertThat(failures(dataStream, column("k", KEYWORD), column("@timestamp", DATETIME)), empty());
    }

    public void testNullColumnIsNeverChecked() {
        IntoDestinationMapping mapping = mapping("""
            {"dynamic": "strict", "properties": {"b": {"type": "boolean"}, "o": {"properties": {}}}}""");
        assertThat(failures(mapping, column("b", NULL), column("o", NULL), column("unknown", NULL)), empty());
    }

    private static void assertLossy(DataType type, String mappingType, String cast) {
        IntoMappingCheck.Compatibility compatibility = IntoMappingCheck.compatibility(
            type,
            new MappedField(mappingType, Map.of("type", mappingType))
        );
        assertThat(type + " -> " + mappingType, compatibility.outcome(), equalTo(Outcome.LOSSY));
        assertThat(type + " -> " + mappingType, compatibility.cast(), equalTo(cast));
    }

    private static Outcome outcome(String letter) {
        return switch (letter) {
            case "O" -> Outcome.OK;
            case "R" -> Outcome.RUNTIME;
            case "L" -> Outcome.LOSSY;
            case "X" -> Outcome.INCOMPATIBLE;
            default -> throw new IllegalArgumentException("unknown outcome [" + letter + "]");
        };
    }

    private static List<String> failures(IntoDestinationMapping mapping, Attribute... columns) {
        Failures failures = new Failures();
        IntoMappingCheck.check(into(columns), mapping, failures, warning -> fail("unexpected warning " + warning));
        return failures.failures().stream().map(Failure::message).toList();
    }

    private static List<String> warnings(IntoDestinationMapping mapping, Attribute... columns) {
        Failures failures = new Failures();
        List<String> warnings = new ArrayList<>();
        IntoMappingCheck.check(into(columns), mapping, failures, warnings::add);
        assertThat(failures.failures().stream().map(Failure::message).toList(), empty());
        return warnings;
    }

    private static Into into(Attribute... columns) {
        return new Into(
            Source.EMPTY,
            new LocalRelation(Source.EMPTY, Arrays.asList(columns), EmptyLocalSupplier.EMPTY),
            "dest",
            IntoOptions.DEFAULT
        );
    }

    private static Attribute column(String name, DataType type) {
        return new ReferenceAttribute(Source.EMPTY, name, type);
    }

    private static IntoDestinationMapping dataStreamMapping(String json) {
        return IntoDestinationMapping.fromMapping(XContentHelper.convertToMap(JsonXContent.jsonXContent, json, false), true);
    }

    private static IntoDestinationMapping mapping(String json) {
        IndexMetadata.Builder index = IndexMetadata.builder("dest")
            .settings(settings(IndexVersion.current()))
            .numberOfShards(1)
            .numberOfReplicas(0)
            .putMapping(json);
        return IntoDestinationMapping.resolve(ProjectMetadata.builder(randomProjectIdOrDefault()).put(index).build(), "dest");
    }
}
