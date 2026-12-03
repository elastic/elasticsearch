/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.into;

import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.common.settings.Settings;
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
import org.elasticsearch.xpack.esql.into.IntoMappingCheck.Compatibility;
import org.elasticsearch.xpack.esql.into.IntoMappingCheck.Outcome;
import org.elasticsearch.xpack.esql.plan.logical.Into;
import org.elasticsearch.xpack.esql.plan.logical.local.EmptyLocalSupplier;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.core.type.DataType.BOOLEAN;
import static org.elasticsearch.xpack.esql.core.type.DataType.DATETIME;
import static org.elasticsearch.xpack.esql.core.type.DataType.DATE_NANOS;
import static org.elasticsearch.xpack.esql.core.type.DataType.DENSE_VECTOR;
import static org.elasticsearch.xpack.esql.core.type.DataType.DOUBLE;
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

    public void testACastIsGivenExactlyForALossyOutcome() {
        expectThrows(IllegalArgumentException.class, () -> new Compatibility(Outcome.OK, "TO_LONG"));
        expectThrows(IllegalArgumentException.class, () -> new Compatibility(Outcome.LOSSY, null));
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

    public void testScalarsIntoNumericFieldAreAllowedWhenItIgnoresMalformedValues() {
        IntoDestinationMapping mapping = mapping("{\"properties\": {\"n\": {\"type\": \"long\", \"ignore_malformed\": true}}}");
        assertThat(failures(mapping, column("n", BOOLEAN)), empty());
        assertThat(failures(mapping, column("n", IP)), empty());
    }

    public void testScalarsIntoNumericFieldAreRejectedWhenItDoesNotIgnoreMalformedValues() {
        IntoDestinationMapping mapping = mapping("{\"properties\": {\"n\": {\"type\": \"long\", \"ignore_malformed\": false}}}");
        assertThat(
            failures(mapping, column("n", BOOLEAN)),
            contains("INTO cannot write column [n] of type [boolean] to field [n] of type [long] in [dest]")
        );
    }

    public void testIndexSettingIsTheDefaultOfIgnoringMalformedValues() {
        Settings ignoring = Settings.builder().put("index.mapping.ignore_malformed", true).build();
        IntoDestinationMapping inherited = mapping("{\"properties\": {\"n\": {\"type\": \"long\"}}}", ignoring);
        assertThat(failures(inherited, column("n", IP)), empty());
        IntoDestinationMapping overridden = mapping(
            "{\"properties\": {\"n\": {\"type\": \"long\", \"ignore_malformed\": false}}}",
            ignoring
        );
        assertThat(
            failures(overridden, column("n", IP)),
            contains("INTO cannot write column [n] of type [ip] to field [n] of type [long] in [dest]")
        );
    }

    public void testScalarIntoBooleanFieldIsAllowedWhenItIgnoresMalformedValues() {
        IntoDestinationMapping field = mapping("{\"properties\": {\"b\": {\"type\": \"boolean\", \"ignore_malformed\": true}}}");
        assertThat(failures(field, column("b", LONG)), empty());
        IntoDestinationMapping index = mapping(
            "{\"properties\": {\"b\": {\"type\": \"boolean\"}}}",
            Settings.builder().put("index.mapping.ignore_malformed", true).build()
        );
        assertThat(failures(index, column("b", LONG)), empty());
    }

    // Such a field keeps its value in _source without parsing it
    public void testBooleanFieldWithoutIndexDocValuesAndStoreTakesAnyValue() {
        IntoDestinationMapping mapping = mapping("""
            {"properties": {"b": {"type": "boolean", "index": false, "doc_values": false}}}""");
        assertThat(failures(mapping, column("b", LONG)), empty());
    }

    // Whether the object is flattened into mapped sub-fields or left unread by the mapper is up to the destination
    public void testObjectIntoBooleanFieldWithoutIndexDocValuesAndStoreIsLeftToTheDestination() {
        IntoDestinationMapping mapping = mapping("""
            {"properties": {"b": {"type": "boolean", "index": false, "doc_values": false}}}""");
        assertThat(failures(mapping, column("b", SOURCE)), empty());
    }

    // A prefix of a columnar index is not an object: a leaf of the same name can sit next to its sub-fields
    public void testScalarNamedAsAPrefixOfAStrictColumnarIndexIsAllowed() {
        Settings columnar = Settings.builder().put("index.mode", "columnar").build();
        IntoDestinationMapping mapping = mapping("""
            {"properties": {"a.x": {"type": "long"}}, "prefix_properties": {"a": {"dynamic": "true"}}}""", columnar);
        assertThat(failures(mapping, column("a", LONG)), empty());
    }

    public void testPrefixPropertiesOfAStrictColumnarIndexSetTheDynamicOfTheirColumns() {
        Settings columnar = Settings.builder().put("index.mode", "columnar").build();
        IntoDestinationMapping lenientPrefix = mapping("""
            {"dynamic": "strict", "properties": {"a.x": {"type": "long"}}, "prefix_properties": {"a": {"dynamic": "true"}}}""", columnar);
        assertThat(failures(lenientPrefix, column("a.y", LONG)), empty());
        IntoDestinationMapping disabledPrefix = mapping("""
            {"dynamic": "strict", "properties": {}, "prefix_properties": {"a": {"enabled": false}}}""", columnar);
        assertThat(failures(disabledPrefix, column("a.y", LONG)), empty());
        IntoDestinationMapping strictPrefix = mapping("""
            {"properties": {"a.x": {"type": "long"}}, "prefix_properties": {"a": {"dynamic": "strict"}}}""", columnar);
        assertThat(
            failures(strictPrefix, column("a.y", LONG)),
            contains("INTO cannot write column [a.y]: [dest] does not map it and its mapping is [dynamic: strict]")
        );
    }

    public void testUnsignedLongTakesNumericStringsWhateverTheIndexCoercion() {
        Settings noCoercion = Settings.builder().put("index.mapping.coerce", false).build();
        assertThat(
            failures(mapping("{\"properties\": {\"n\": {\"type\": \"unsigned_long\"}}}", noCoercion), column("n", KEYWORD)),
            empty()
        );
        assertThat(
            failures(mapping("{\"properties\": {\"n\": {\"type\": \"long\"}}}", noCoercion), column("n", KEYWORD)),
            contains("INTO cannot write column [n] of type [keyword] to field [n] of type [long] in [dest]")
        );
    }

    public void testSubFieldOfALeafIsAllowedInAStrictColumnarIndex() {
        Settings columnar = Settings.builder().put("index.mode", "columnar").build();
        assertThat(failures(mapping("{\"properties\": {\"a\": {\"type\": \"long\"}}}", columnar), column("a.b", LONG)), empty());
    }

    public void testSubFieldOfACompositeRuntimeFieldIsMapped() {
        IntoDestinationMapping mapping = mapping("""
            {"dynamic": "strict", "subobjects": false, "runtime": {"rt": {"type": "composite", "script": "emit(1)",
              "fields": {"value": {"type": "long"}}}}}""");
        assertThat(failures(mapping, column("rt.value", LONG)), empty());
    }

    public void testIgnoredMalformedDateIsLeftToTheDestinationWhateverItsFormat() {
        IntoDestinationMapping mapping = mapping("""
            {"properties": {"d": {"type": "date", "format": "epoch_millis", "ignore_malformed": true}}}""");
        assertThat(failures(mapping, column("d", DATETIME)), empty());
    }

    public void testVersionIntoDateIpAndGeoFieldsIsLeftToTheDestination() {
        for (String type : List.of("date", "date_nanos", "ip", "geo_point", "geo_shape", "point", "shape")) {
            assertThat(type, failures(mapping("{\"properties\": {\"f\": {\"type\": \"" + type + "\"}}}"), column("f", VERSION)), empty());
        }
    }

    public void testSourceIntoFieldsThatParseObjectsIsLeftToTheDestination() {
        for (String type : List.of("ip_range", "completion", "geo_point", "geo_shape", "point", "shape")) {
            assertThat(type, failures(mapping("{\"properties\": {\"f\": {\"type\": \"" + type + "\"}}}"), column("f", SOURCE)), empty());
        }
        assertThat(
            failures(mapping("{\"properties\": {\"f\": {\"type\": \"ip\"}}}"), column("f", SOURCE)),
            contains("INTO cannot write column [f] of type [_source] to field [f] of type [ip] in [dest]")
        );
    }

    public void testDenseVectorIntoNumericFieldIsLeftToTheDestination() {
        IntoDestinationMapping mapping = mapping("{\"properties\": {\"n\": {\"type\": \"integer\"}}}");
        assertThat(failures(mapping, column("n", DENSE_VECTOR)), empty());
    }

    public void testVersionIntoNumericFieldWithoutCoercionIsRejected() {
        IntoDestinationMapping mapping = mapping("{\"properties\": {\"n\": {\"type\": \"double\", \"coerce\": false}}}");
        assertThat(
            failures(mapping, column("n", VERSION)),
            contains("INTO cannot write column [n] of type [version] to field [n] of type [double] in [dest]")
        );
    }

    public void testMetadataColumnsAreRecognized() {
        for (String name : List.of("_index", "_routing", "_seq_no", "_field_names", "_source", "_version", "_score", "_size", "_class")) {
            assertTrue(name, IntoMappingCheck.isMetadataColumn(name));
        }
    }

    public void testIdAndOrdinaryColumnsAreNotMetadataColumns() {
        for (String name : List.of("_id", "_doc_count", "_x", "a")) {
            assertFalse(name, IntoMappingCheck.isMetadataColumn(name));
        }
    }

    // It names the document and is not a field of it
    public void testIdColumnIsNotChecked() {
        assertThat(failures(mapping("{\"dynamic\": \"strict\", \"properties\": {}}"), column("_id", KEYWORD)), empty());
    }

    // A built-in field that the mapping never lists
    public void testDocCountColumnIsNotChecked() {
        assertThat(failures(mapping("{\"dynamic\": \"strict\", \"properties\": {}}"), column("_doc_count", LONG)), empty());
        assertThat(warnings(mapping("{\"dynamic\": false, \"properties\": {}}"), column("_doc_count", LONG)), empty());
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
            failures(mapping, column("b", IP), column("l", DOUBLE), column("unknown", LONG)),
            containsInAnyOrder(
                "INTO cannot write column [b] of type [ip] to field [b] of type [boolean] in [dest]",
                "INTO cannot write column [l] of type [double] to field [l] of type [long] in [dest] without losing data;"
                    + " use TO_LONG(l) to convert it explicitly",
                "INTO cannot write column [unknown]: [dest] does not map it and its mapping is [dynamic: strict]"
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
        return mapping(json, Settings.EMPTY);
    }

    private static IntoDestinationMapping mapping(String json, Settings indexSettings) {
        IndexMetadata.Builder index = IndexMetadata.builder("dest")
            .settings(settings(IndexVersion.current()).put(indexSettings))
            .numberOfShards(1)
            .numberOfReplicas(0)
            .putMapping(json);
        return IntoDestinationMapping.resolve(ProjectMetadata.builder(randomProjectIdOrDefault()).put(index).build(), "dest");
    }
}
