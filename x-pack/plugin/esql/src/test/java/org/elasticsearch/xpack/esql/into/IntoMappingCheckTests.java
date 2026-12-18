/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.into;

import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.common.Failure;
import org.elasticsearch.xpack.esql.common.Failures;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.plan.logical.Into;
import org.elasticsearch.xpack.esql.plan.logical.local.EmptyLocalSupplier;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.elasticsearch.xpack.esql.core.type.DataType.DATETIME;
import static org.elasticsearch.xpack.esql.core.type.DataType.DOUBLE;
import static org.elasticsearch.xpack.esql.core.type.DataType.IP;
import static org.elasticsearch.xpack.esql.core.type.DataType.KEYWORD;
import static org.elasticsearch.xpack.esql.core.type.DataType.LONG;
import static org.elasticsearch.xpack.esql.core.type.DataType.NULL;
import static org.elasticsearch.xpack.esql.core.type.DataType.SOURCE;
import static org.elasticsearch.xpack.esql.core.type.DataType.UNSUPPORTED;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.empty;

public class IntoMappingCheckTests extends ESTestCase {

    public void testPrefixPropertiesSetTheDynamicOfTheirColumns() {
        IntoDestinationMapping lenientPrefix = mapping("""
            {"dynamic": "strict", "properties": {"a.x": {"type": "long"}}, "prefix_properties": {"a": {"dynamic": "true"}}}""");
        assertThat(failures(lenientPrefix, column("a.y", LONG)), empty());
        IntoDestinationMapping strictPrefix = mapping("""
            {"properties": {"a.x": {"type": "long"}}, "prefix_properties": {"a": {"dynamic": "strict"}}}""");
        assertThat(
            failures(strictPrefix, column("a.y", LONG)),
            contains("INTO cannot write column [a.y]: [dest] does not map it and its object [a] is [dynamic: strict]")
        );
    }

    public void testSubFieldOfACompositeRuntimeFieldIsMapped() {
        IntoDestinationMapping mapping = mapping("""
            {"dynamic": "strict", "subobjects": false, "runtime": {"rt": {"type": "composite", "script": "emit(1)",
              "fields": {"value": {"type": "long"}}}}}""");
        assertThat(failures(mapping, column("rt.value", LONG)), empty());
    }

    public void testScalarIntoAnObjectIsRejected() {
        IntoDestinationMapping mapping = mapping("""
            {"properties": {"o": {"properties": {"x": {"type": "keyword"}}}, "n": {"type": "nested"}}}""");
        assertThat(
            failures(mapping, column("o", KEYWORD), column("n", LONG)),
            containsInAnyOrder(
                "INTO cannot write column [o] of type [keyword] to object field [o] in [dest]",
                "INTO cannot write column [n] of type [long] to object field [n] in [dest]"
            )
        );
        assertThat(failures(mapping, column("o", SOURCE), column("o.x", KEYWORD)), empty());
    }

    /** A destination that maps a column of such a type on its own maps it as an object, which the same query then writes again. */
    public void testColumnThatIsWrittenAsAnObjectIsWrittenToAnObject() {
        IntoDestinationMapping mapping = mapping("""
            {"properties": {"p": {"properties": {"lat": {"type": "float"}, "lon": {"type": "float"}}}}}""");
        for (DataType type : List.of(
            DataType.GEO_POINT,
            DataType.DATE_RANGE,
            DataType.DOUBLE_RANGE,
            DataType.AGGREGATE_METRIC_DOUBLE,
            DataType.HISTOGRAM,
            DataType.EXPONENTIAL_HISTOGRAM,
            DataType.TDIGEST,
            DataType.FLATTENED
        )) {
            assertThat(type.typeName(), failures(mapping, column("p", type)), empty());
        }
        assertThat(
            failures(mapping, column("p", DataType.CARTESIAN_POINT)),
            contains("INTO cannot write column [p] of type [cartesian_point] to object field [p] in [dest]")
        );
    }

    // A prefix only carries the settings of the flattened fields below it, so a leaf of the same name may sit next to them
    public void testScalarNamedAsAPrefixIsNotWrittenToAnObject() {
        IntoDestinationMapping mapping = mapping("""
            {"properties": {"a.x": {"type": "long"}}, "prefix_properties": {"a": {"dynamic": "true"}}}""");
        assertThat(failures(mapping, column("a", LONG)), empty());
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

    public void testColumnUnderAFlattenedFieldIsAllowed() {
        assertThat(failures(mapping("{\"properties\": {\"f\": {\"type\": \"flattened\"}}}"), column("f.key", KEYWORD)), empty());
    }

    public void testDisabledObjectIsNotSpecial() {
        IntoDestinationMapping mapping = mapping("""
            {"dynamic": "strict", "properties": {"o": {"type": "object", "enabled": false}}}""");
        assertThat(
            failures(mapping, column("o", KEYWORD), column("o.anything", LONG)),
            containsInAnyOrder(
                "INTO cannot write column [o] of type [keyword] to object field [o] in [dest]",
                "INTO cannot write column [o.anything]: [dest] does not map it and its root object is [dynamic: strict]"
            )
        );
    }

    public void testUnknownColumnUnderStrictDynamicIsRejected() {
        IntoDestinationMapping mapping = mapping("{\"dynamic\": \"strict\", \"properties\": {}}");
        assertThat(
            failures(mapping, column("top", LONG)),
            contains("INTO cannot write column [top]: [dest] does not map it and its root object is [dynamic: strict]")
        );
    }

    public void testUnknownColumnInAStrictObjectUnderFalseDynamicIsRejected() {
        IntoDestinationMapping mapping = mapping("""
            {"dynamic": false, "properties": {"loose": {"properties": {"strict_again": {"dynamic": "strict", "properties": {}}}}}}""");
        assertThat(
            failures(mapping, column("loose.strict_again.x", LONG)),
            contains(
                "INTO cannot write column [loose.strict_again.x]: [dest] does not map it "
                    + "and its object [loose.strict_again] is [dynamic: strict]"
            )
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
            contains("INTO column [a] is not mapped in [dest] and will not be indexed, as [dest] is configured with [dynamic: false]")
        );
        assertThat(
            warnings(mapping, column("a", LONG), column("b", LONG)),
            contains("INTO columns [a, b] are not mapped in [dest] and will not be indexed, as [dest] is configured with [dynamic: false]")
        );
    }

    public void testUnknownColumnsAreWarnedAboutPerObjectThatLeavesThemOut() {
        IntoDestinationMapping mapping = mapping("""
            {"dynamic": false, "properties": {"o": {"dynamic": false, "properties": {}}, "t": {"dynamic": true, "properties": {}}}}""");
        assertThat(
            warnings(mapping, column("a", LONG), column("o.x", LONG), column("t.y", LONG), column("o.z", LONG)),
            contains(
                "INTO column [a] is not mapped in [dest] and will not be indexed, as [dest] is configured with [dynamic: false]",
                "INTO columns [o.x, o.z] are not mapped in [dest] and will not be indexed, "
                    + "as the object [o] is configured with [dynamic: false]"
            )
        );
    }

    // Whether a column that is not indexed can be read back from _source depends on more than the mapping, so the warning does not say
    public void testUnknownColumnUnderFalseDynamicWithDisabledSourceWarnsTheSame() {
        IntoDestinationMapping mapping = mapping("""
            {"dynamic": false, "_source": {"enabled": false}, "properties": {}}""");
        assertThat(
            warnings(mapping, column("a", LONG)),
            contains("INTO column [a] is not mapped in [dest] and will not be indexed, as [dest] is configured with [dynamic: false]")
        );
    }

    public void testUnknownColumnUnderFlattenedDynamicIsAllowed() {
        IntoDestinationMapping mapping = mapping("""
            {"dynamic": "flattened", "properties": {"k": {"type": "keyword"}}}""");
        assertThat(failures(mapping, column("k", KEYWORD), column("unknown", LONG)), empty());
        assertThat(warnings(mapping, column("unknown", LONG)), empty());
    }

    // What a leaf takes below it is up to the destination, and the mapping lists neither a multi-field nor a flattened key
    /**
     * A value of these types is written as its fields, such as {@code p.lat} and {@code p.lon} for a point, which are not fields of
     * the mapping. A field of the type of the column takes them, so the column is checked by its own name.
     */
    public void testColumnThatIsWrittenAsAnObjectIsWrittenToAFieldOfItsType() {
        for (DataType type : List.of(
            DataType.GEO_POINT,
            DataType.DATE_RANGE,
            DataType.DOUBLE_RANGE,
            DataType.AGGREGATE_METRIC_DOUBLE,
            DataType.HISTOGRAM,
            DataType.EXPONENTIAL_HISTOGRAM,
            DataType.TDIGEST,
            DataType.FLATTENED
        )) {
            IntoDestinationMapping mapping = mapping(
                "{\"dynamic\": \"strict\", \"properties\": {\"p\": {\"type\": \"" + type.esType() + "\"}}}"
            );
            assertThat(type.typeName(), failures(mapping, column("p", type)), empty());
            assertThat(type.typeName(), warnings(mapping, column("p", type)), empty());
        }
    }

    /**
     * The fields that such a value is written as are not looked up in an object that the column is written to. One that does not
     * map them and is strict refuses the rows when they are written, as for any value that a field does not take.
     */
    public void testFieldsOfAColumnThatIsWrittenAsAnObjectAreLeftToTheDestination() {
        IntoDestinationMapping mapping = mapping("""
            {"dynamic": "strict", "properties": {"p": {"properties": {"x": {"type": "keyword"}}}}}""");
        assertThat(failures(mapping, column("p", DataType.GEO_POINT)), empty());
    }

    public void testColumnBelowALeafIsMapped() {
        IntoDestinationMapping mapping = mapping("""
            {"dynamic": "strict", "properties": {
              "t": {"type": "text", "fields": {"keyword": {"type": "keyword"}}},
              "l": {"type": "long"}
            }}""");
        assertThat(failures(mapping, column("t.keyword", KEYWORD), column("l.sub", LONG)), empty());
    }

    // A type that does not fit a field that parses values is left to the destination, which refuses it at runtime
    public void testColumnTypeIsNotCheckedAgainstAFieldThatParsesValues() {
        IntoDestinationMapping mapping = mapping("""
            {"dynamic": "strict", "properties": {"b": {"type": "boolean"}, "l": {"type": "long"}}}""");
        assertThat(failures(mapping, column("b", IP), column("l", DOUBLE)), empty());
    }

    // A mapping can fill @timestamp from another field, so whether the destination gets one is left to indexing
    public void testDataStreamWithoutATimestampColumnIsLeftToTheDestination() {
        IntoDestinationMapping dataStream = mapping("""
            {"properties": {"@timestamp": {"type": "date"}, "ts": {"type": "date", "copy_to": "@timestamp"}}}""");
        assertThat(failures(dataStream, column("ts", DATETIME)), empty());
        assertThat(failures(dataStream, column("ts", DATETIME), column("@timestamp", NULL)), empty());
    }

    public void testNullColumnIsNeverChecked() {
        IntoDestinationMapping mapping = mapping("""
            {"dynamic": "strict", "properties": {"b": {"type": "boolean"}, "o": {"properties": {}}}}""");
        assertThat(failures(mapping, column("b", NULL), column("o", NULL), column("unknown", NULL)), empty());
    }

    public void testUnsupportedColumnIsNeverChecked() {
        IntoDestinationMapping mapping = mapping("""
            {"dynamic": "strict", "properties": {"b": {"type": "boolean"}, "o": {"properties": {}}}}""");
        assertThat(failures(mapping, column("b", UNSUPPORTED), column("o", UNSUPPORTED), column("unknown", UNSUPPORTED)), empty());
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

    private static IntoDestinationMapping mapping(String json) {
        IndexMetadata.Builder index = IndexMetadata.builder("dest")
            .settings(settings(IndexVersion.current()))
            .numberOfShards(1)
            .numberOfReplicas(0)
            .putMapping(json);
        return IntoDestinationMapping.resolve(ProjectMetadata.builder(randomProjectIdOrDefault()).put(index).build(), "dest");
    }
}
