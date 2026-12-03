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
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.empty;

public class IntoMappingCheckTests extends ESTestCase {

    public void testPrefixPropertiesSetTheDynamicOfTheirColumns() {
        IntoDestinationMapping lenientPrefix = mapping("""
            {"dynamic": "strict", "properties": {"a.x": {"type": "long"}}, "prefix_properties": {"a": {"dynamic": "true"}}}""");
        assertThat(failures(lenientPrefix, column("a.y", LONG)), empty());
        IntoDestinationMapping disabledPrefix = mapping("""
            {"dynamic": "strict", "properties": {}, "prefix_properties": {"a": {"enabled": false}}}""");
        assertThat(failures(disabledPrefix, column("a.y", LONG)), empty());
        IntoDestinationMapping strictPrefix = mapping("""
            {"properties": {"a.x": {"type": "long"}}, "prefix_properties": {"a": {"dynamic": "strict"}}}""");
        assertThat(
            failures(strictPrefix, column("a.y", LONG)),
            contains("INTO cannot write column [a.y]: [dest] does not map it and its mapping is [dynamic: strict]")
        );
    }

    public void testSubFieldOfACompositeRuntimeFieldIsMapped() {
        IntoDestinationMapping mapping = mapping("""
            {"dynamic": "strict", "subobjects": false, "runtime": {"rt": {"type": "composite", "script": "emit(1)",
              "fields": {"value": {"type": "long"}}}}}""");
        assertThat(failures(mapping, column("rt.value", LONG)), empty());
    }

    public void testScalarIntoAFieldThatIgnoresMalformedValuesIsLeftToTheDestination() {
        IntoDestinationMapping field = mapping("""
            {"properties": {"m": {"type": "aggregate_metric_double", "ignore_malformed": true}}}""");
        assertThat(failures(field, column("m", LONG)), empty());
        IntoDestinationMapping index = mapping(
            "{\"properties\": {\"m\": {\"type\": \"aggregate_metric_double\"}}}",
            Settings.builder().put("index.mapping.ignore_malformed", true).build()
        );
        assertThat(failures(index, column("m", LONG)), empty());
    }

    // Only some of these types have the parameter, so the setting of the index does not reach the others
    public void testIndexSettingToIgnoreMalformedValuesDoesNotReachATypeWithoutIt() {
        IntoDestinationMapping mapping = mapping(
            "{\"properties\": {\"r\": {\"type\": \"rank_features\"}}}",
            Settings.builder().put("index.mapping.ignore_malformed", true).build()
        );
        assertThat(
            failures(mapping, column("r", LONG)),
            contains("INTO cannot write column [r] of type [long] to field [r] of type [rank_features] in [dest]")
        );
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

    public void testTimestampFailureIsNotDroppedAmongOtherFailures() {
        IntoDestinationMapping dataStream = dataStreamMapping("{\"dynamic\": \"strict\", \"properties\": {}}");
        assertThat(
            failures(dataStream, column("unknown", LONG)),
            containsInAnyOrder(
                "INTO cannot write column [unknown]: [dest] does not map it and its mapping is [dynamic: strict]",
                "INTO destination [dest] is a data stream and needs a [@timestamp] column"
            )
        );
    }

    // What a leaf takes below it is up to the destination, and the mapping lists neither a multi-field nor a flattened key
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

    public void testScalarIntoAFieldThatOnlyParsesObjectsIsRejected() {
        IntoDestinationMapping mapping = mapping("{\"properties\": {\"m\": {\"type\": \"aggregate_metric_double\"}}}");
        assertThat(
            failures(mapping, column("m", LONG)),
            contains("INTO cannot write column [m] of type [long] to field [m] of type [aggregate_metric_double] in [dest]")
        );
        assertThat(failures(mapping, column("m", SOURCE)), empty());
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
