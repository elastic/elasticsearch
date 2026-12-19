/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesIndexResponse;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesResponse;
import org.elasticsearch.action.fieldcaps.IndexFieldCapabilities;
import org.elasticsearch.action.fieldcaps.IndexFieldCapabilitiesBuilder;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedMetadataAttributeExpression;
import org.elasticsearch.xpack.esql.core.expression.UnsupportedAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.InvalidMappedField;
import org.elasticsearch.xpack.esql.core.type.PotentiallyUnmappedKeywordEsField;
import org.elasticsearch.xpack.esql.core.type.UnsupportedEsField;
import org.elasticsearch.xpack.esql.index.EsIndex;
import org.elasticsearch.xpack.esql.index.IndexProperties;
import org.elasticsearch.xpack.esql.index.IndexResolution;
import org.elasticsearch.xpack.esql.plan.IndexPattern;
import org.elasticsearch.xpack.esql.plan.logical.Enrich;
import org.elasticsearch.xpack.esql.plan.logical.EqlRelation;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedEqlRelation;
import org.elasticsearch.xpack.esql.session.IndexResolver;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_CFG;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_PARSER;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.analyzer;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.withDefaultLimitWarning;
import static org.elasticsearch.xpack.esql.core.type.DataType.DATETIME;
import static org.elasticsearch.xpack.esql.core.type.DataType.DATE_NANOS;
import static org.elasticsearch.xpack.esql.core.type.DataType.INTEGER;
import static org.elasticsearch.xpack.esql.core.type.DataType.KEYWORD;
import static org.elasticsearch.xpack.esql.core.type.DataType.LONG;
import static org.elasticsearch.xpack.esql.core.type.DataType.UNSUPPORTED;
import static org.hamcrest.Matchers.allOf;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;

/**
 * Unit tests for analysis of the {@code EQL <indexPattern> "<query>"} source command, which delegates execution to
 * the EQL engine. {@code ResolveEqlRelation} resolves the target index pattern through the SAME field-caps path
 * {@code FROM} uses — so the output is one typed column per mapped field — and prepends the sequence synthetics when
 * the result mode the parser derived is sequence or sample.
 * These tests assert the resolved schema for each mode, plus the unknown-index and unconvertible-type paths.
 */
public class AnalyzerEqlTests extends ESTestCase {

    private static final String INDEX = "eql_test";

    @Override
    protected List<String> filteredWarnings() {
        return withDefaultLimitWarning(super.filteredWarnings());
    }

    public void testEventQuerySchema() {
        assumeTrue("requires EQL command support", EsqlCapabilities.Cap.EQL_COMMAND.isEnabled());

        List<Attribute> output = eqlLeafOutput(analyze("EQL eql_test \"process where true\""));

        assertThat(names(output), contains("@timestamp", "category", "ingested", "name", "pid"));
        assertThat(types(output), contains(DATETIME, KEYWORD, DATETIME, KEYWORD, LONG));
    }

    public void testSequenceQuerySchema() {
        assumeTrue("requires EQL command support", EsqlCapabilities.Cap.EQL_COMMAND.isEnabled());

        List<Attribute> output = eqlLeafOutput(analyze("EQL eql_test \"sequence [process where true] [network where true]\""));

        assertThat(
            names(output),
            contains("_sequence", "_sequence_stage", "join_keys", "@timestamp", "category", "ingested", "name", "pid")
        );
        assertThat(types(output), contains(LONG, INTEGER, KEYWORD, DATETIME, KEYWORD, DATETIME, KEYWORD, LONG));
    }

    public void testSampleQuerySchema() {
        assumeTrue("requires EQL command support", EsqlCapabilities.Cap.EQL_COMMAND.isEnabled());

        List<Attribute> output = eqlLeafOutput(analyze("EQL eql_test \"sample by category [process where true] [network where true]\""));

        assertThat(
            names(output),
            contains("_sequence", "_sequence_stage", "join_keys", "@timestamp", "category", "ingested", "name", "pid")
        );
        assertThat(types(output), contains(LONG, INTEGER, KEYWORD, DATETIME, KEYWORD, DATETIME, KEYWORD, LONG));
    }

    public void testUnknownIndexFailsVerification() {
        assumeTrue("requires EQL command support", EsqlCapabilities.Cap.EQL_COMMAND.isEnabled());

        // Mirror production: preAnalysis resolves the pattern to an invalid resolution rather than leaving it absent.
        analyzer().addIndex("missing_index", IndexResolution.invalid("Unknown index [missing_index]"))
            .error("EQL missing_index \"process where true\"", containsString("Unknown index [missing_index]"));
    }

    public void testSampleJoinKeysColumnShadowsMappedFieldOfAnotherType() {
        assumeTrue("requires EQL command support", EsqlCapabilities.Cap.EQL_COMMAND.isEnabled());

        IndexResolution resolution = indexWith("eql_shadow", Map.of("join_keys", field("join_keys", LONG), "name", field("name", KEYWORD)));
        LogicalPlan analyzed = analyze(
            "eql_shadow",
            resolution,
            "EQL eql_shadow \"sample by name [process where true] [network where true]\" | EVAL keys = join_keys | KEEP keys"
        );

        assertThat(types(eqlLeafOutput(analyzed)), contains(LONG, INTEGER, KEYWORD, KEYWORD));
        assertThat(types(analyzed.output()), contains(KEYWORD));
        assertWarnings(shadowedWarning("1:1", "join_keys"));
    }

    public void testEveryShadowedFieldIsReported() {
        assumeTrue("requires EQL command support", EsqlCapabilities.Cap.EQL_COMMAND.isEnabled());

        IndexResolution resolution = indexWith(
            "eql_shadow",
            Map.of(
                "_sequence",
                field("_sequence", KEYWORD),
                "_sequence_stage",
                field("_sequence_stage", KEYWORD),
                "join_keys",
                field("join_keys", KEYWORD),
                "name",
                field("name", KEYWORD)
            )
        );
        List<Attribute> output = eqlLeafOutput(
            analyze("eql_shadow", resolution, "FROM (EQL eql_shadow \"sequence [a where true] [b where true]\") | KEEP _sequence, name")
        );

        assertThat(names(output), contains("_sequence", "_sequence_stage", "join_keys", "name"));
        assertThat(types(output), contains(LONG, INTEGER, KEYWORD, KEYWORD));
        assertWarnings(shadowedWarning("1:7", "_sequence"), shadowedWarning("1:7", "_sequence_stage"), shadowedWarning("1:7", "join_keys"));
    }

    public void testMetadataColumnShadowsMappedFieldOfTheSameName() {
        assumeTrue("requires EQL command support", EsqlCapabilities.Cap.EQL_COMMAND.isEnabled());

        IndexResolution resolution = indexWith("eql_shadow", Map.of("_id", field("_id", LONG), "name", field("name", KEYWORD)));
        List<Attribute> output = eqlLeafOutput(analyze("eql_shadow", resolution, "EQL eql_shadow \"process where true\" METADATA _id"));

        assertThat(names(output), contains("name", "_id"));
        assertThat(output.get(1), instanceOf(MetadataAttribute.class));
        assertThat(output.get(1).dataType(), equalTo(KEYWORD));
        assertWarnings(shadowedWarning("1:1", "_id"));
    }

    public void testMappedSequenceFieldAllowedInEventMode() {
        assumeTrue("requires EQL command support", EsqlCapabilities.Cap.EQL_COMMAND.isEnabled());

        IndexResolution resolution = indexWith(
            "eql_event_seq",
            Map.of("_sequence", field("_sequence", KEYWORD), "name", field("name", KEYWORD))
        );
        List<Attribute> output = eqlLeafOutput(analyze("eql_event_seq", resolution, "EQL eql_event_seq \"process where true\""));
        assertThat(names(output), containsInAnyOrder("_sequence", "name"));
    }

    public void testUnconvertibleTypeBecomesUnsupportedColumn() {
        assumeTrue("requires EQL command support", EsqlCapabilities.Cap.EQL_COMMAND.isEnabled());

        // date_nanos is not in EqlRelation.CONVERTIBLE_TYPES, so the column must surface as unsupported (like FROM).
        IndexResolution resolution = indexWith(
            "eql_unconv",
            Map.of("name", field("name", KEYWORD), "ts_nanos", field("ts_nanos", DATE_NANOS))
        );
        LogicalPlan analyzed = analyzer().addIndex("eql_unconv", resolution)
            .buildAnalyzer()
            .analyze(TEST_PARSER.parseQuery("EQL eql_unconv \"process where true\""));
        List<Attribute> output = eqlLeafOutput(analyzed);

        assertThat(names(output), contains("name", "ts_nanos"));
        assertThat(types(output), contains(KEYWORD, UNSUPPORTED));
    }

    public void testUnionTypeFieldFlagged() {
        assumeTrue("requires EQL command support", EsqlCapabilities.Cap.EQL_COMMAND.isEnabled());

        // A field with conflicting types across the pattern's indices (long here, keyword there — the standard shape of
        // a wildcard security pattern) is diagnosed through the blessed FROM flagTypeConflicts() path: the column
        // surfaces as unsupported carrying a message that names the ambiguity, not a generic EQL limitation.
        LinkedHashMap<String, Set<String>> typesToIndices = new LinkedHashMap<>();
        typesToIndices.put("keyword", Set.of("eql_a"));
        typesToIndices.put("long", Set.of("eql_b"));
        InvalidMappedField pidField = new InvalidMappedField("pid", typesToIndices);
        IndexResolution resolution = indexWith("eql_union", Map.of("name", field("name", KEYWORD), "pid", pidField));
        LogicalPlan analyzed = analyzer().addIndex("eql_union", resolution)
            .buildAnalyzer()
            .analyze(TEST_PARSER.parseQuery("EQL eql_union \"process where true\""));
        List<Attribute> output = eqlLeafOutput(analyzed);

        assertThat(names(output), contains("name", "pid"));
        Attribute pid = output.get(1);
        assertThat(pid, instanceOf(UnsupportedAttribute.class));
        assertThat(pid.dataType(), equalTo(UNSUPPORTED));
        assertThat(
            ((UnsupportedAttribute) pid).unresolvedMessage(),
            allOf(containsString("Cannot use field [pid] due to ambiguities"), containsString("keyword"), containsString("long"))
        );
    }

    public void testFieldCapsUnsupportedFieldPassesThrough() {
        assumeTrue("requires EQL command support", EsqlCapabilities.Cap.EQL_COMMAND.isEnabled());

        // A field field-caps ALREADY resolved as unsupported (e.g. a binary field) passes through the type gate
        // untouched, keeping its original type info — it is not re-wrapped as an "EQL does not support" column.
        IndexResolution resolution = indexWith(
            "eql_binary",
            Map.of("name", field("name", KEYWORD), "blob", new UnsupportedEsField("blob", List.of("binary"), null, Map.of()))
        );
        LogicalPlan analyzed = analyzer().addIndex("eql_binary", resolution)
            .buildAnalyzer()
            .analyze(TEST_PARSER.parseQuery("EQL eql_binary \"process where true\""));
        List<Attribute> output = eqlLeafOutput(analyzed);

        assertThat(names(output), containsInAnyOrder("name", "blob"));
        Attribute blob = output.stream().filter(a -> a.name().equals("blob")).findFirst().orElseThrow();
        assertThat(blob, instanceOf(UnsupportedAttribute.class));
        assertThat(((UnsupportedAttribute) blob).field().getOriginalTypes(), contains("binary"));
    }

    public void testEventQuerySchemaWithMetadata() {
        assumeTrue("requires EQL command support", EsqlCapabilities.Cap.EQL_COMMAND.isEnabled());

        List<Attribute> output = eqlLeafOutput(analyze("EQL eql_test \"process where true\" METADATA _index, _id, _source"));

        assertThat(names(output), contains("@timestamp", "category", "ingested", "name", "pid", "_index", "_id", "_source"));
        assertThat(types(output), contains(DATETIME, KEYWORD, DATETIME, KEYWORD, LONG, KEYWORD, KEYWORD, DataType.SOURCE));
        // The trailing three are metadata attributes, not mapped fields.
        output.subList(5, 8).forEach(a -> assertThat(a, instanceOf(MetadataAttribute.class)));
    }

    public void testSequenceQuerySchemaWithMetadata() {
        assumeTrue("requires EQL command support", EsqlCapabilities.Cap.EQL_COMMAND.isEnabled());

        List<Attribute> output = eqlLeafOutput(analyze("EQL eql_test \"sequence [process where true] [network where true]\" METADATA _id"));

        // Synthetics first, mapped fields in the middle, metadata last.
        assertThat(
            names(output),
            contains("_sequence", "_sequence_stage", "join_keys", "@timestamp", "category", "ingested", "name", "pid", "_id")
        );
        assertThat(output.get(8), instanceOf(MetadataAttribute.class));
    }

    public void testMetadataDeclaredOrderPreserved() {
        assumeTrue("requires EQL command support", EsqlCapabilities.Cap.EQL_COMMAND.isEnabled());

        List<Attribute> output = eqlLeafOutput(analyze("EQL eql_test \"process where true\" METADATA _source, _index"));

        // Declared order, not registry or alphabetical order.
        assertThat(names(output.subList(output.size() - 2, output.size())), contains("_source", "_index"));
    }

    public void testUnsupportedMetadataFieldFails() {
        assumeTrue("requires EQL command support", EsqlCapabilities.Cap.EQL_COMMAND.isEnabled());

        analyzer().addIndex(INDEX, "mapping-eql_test.json")
            .error(
                "EQL eql_test \"process where true\" METADATA _score",
                equalTo(
                    "Found 1 problem\nline 1:1: metadata field [_score] is not supported by the EQL command; "
                        + "supported metadata fields are [_id, _index, _source]"
                )
            );
        analyzer().addIndex(INDEX, "mapping-eql_test.json")
            .error(
                "EQL eql_test \"process where true\" METADATA _version",
                containsString("metadata field [_version] is not supported by the EQL command")
            );
    }

    public void testSampleQuerySchemaWithMetadata() {
        assumeTrue("requires EQL command support", EsqlCapabilities.Cap.EQL_COMMAND.isEnabled());

        List<Attribute> output = eqlLeafOutput(
            analyze("EQL eql_test \"sample by category [process where true] [network where true]\" METADATA _id")
        );

        assertThat(output.get(output.size() - 1).name(), equalTo("_id"));
        assertThat(output.get(output.size() - 1), instanceOf(MetadataAttribute.class));
    }

    public void testMultipleMetadataErrorsReported() {
        assumeTrue("requires EQL command support", EsqlCapabilities.Cap.EQL_COMMAND.isEnabled());

        analyzer().addIndex(INDEX, "mapping-eql_test.json")
            .error(
                "EQL eql_test \"process where true\" METADATA _score, _bogus",
                equalTo(
                    "Found 2 problems\nline 1:1: metadata field [_score] is not supported by the EQL command; "
                        + "supported metadata fields are [_id, _index, _source]; "
                        + "unknown metadata field [_bogus]; supported metadata fields are [_id, _index, _source]"
                        + "\nline 1:52: Unresolved metadata pattern [_bogus]"
                )
            );
    }

    public void testUnknownMetadataFieldFails() {
        assumeTrue("requires EQL command support", EsqlCapabilities.Cap.EQL_COMMAND.isEnabled());

        analyzer().addIndex(INDEX, "mapping-eql_test.json")
            .error("EQL eql_test \"process where true\" METADATA _bogus", containsString("unknown metadata field [_bogus]"));
    }

    public void testWildcardMetadataFails() {
        assumeTrue("requires EQL command support", EsqlCapabilities.Cap.EQL_COMMAND.isEnabled());

        // The EQL delegate resolves no custom tags, so a wildcard cannot match anything.
        analyzer().addIndex(INDEX, "mapping-eql_test.json")
            .error("EQL eql_test \"process where true\" METADATA _i*", containsString("unknown metadata field [_i*]"));
    }

    public void testUnknownIndexWinsOverBadMetadata() {
        assumeTrue("requires EQL command support", EsqlCapabilities.Cap.EQL_COMMAND.isEnabled());

        // Index resolution is validated before metadata, so the "Unknown index" message takes precedence.
        analyzer().addIndex("missing_index", IndexResolution.invalid("Unknown index [missing_index]"))
            .error(
                "EQL missing_index \"process where true\" METADATA _score",
                equalTo("Found 1 problem\nline 1:1: Unknown index [missing_index]")
            );
    }

    /**
     * A relation that already carries the index's message still has its known {@code METADATA} names typed, so the missing index is
     * reported alone.
     */
    public void testUnknownIndexAlreadyReportedTypesKnownMetadata() {
        assumeTrue("requires EQL command support", EsqlCapabilities.Cap.EQL_COMMAND.isEnabled());

        String message = "Unknown index [missing_index]";
        UnresolvedEqlRelation relation = new UnresolvedEqlRelation(
            Source.EMPTY,
            new IndexPattern(Source.EMPTY, "missing_index"),
            "process where true",
            Map.of(),
            EqlRelation.Mode.EVENT,
            false,
            List.of(new UnresolvedMetadataAttributeExpression(Source.EMPTY, MetadataAttribute.SCORE)),
            message
        );
        var analyzer = analyzer().addIndex("missing_index", IndexResolution.invalid(message)).buildAnalyzer();
        VerificationException e = expectThrows(VerificationException.class, () -> analyzer.analyze(relation));
        assertThat(e.getMessage(), equalTo("Found 1 problem\nline -1:-1: " + message));
    }

    public void testEmptyMappingWithMetadataYieldsMetadataOnlySchema() {
        assumeTrue("requires EQL command support", EsqlCapabilities.Cap.EQL_COMMAND.isEnabled());

        // An empty mapping plus a METADATA clause must yield the real metadata column, not the NULL NO_FIELDS placeholder.
        IndexResolution resolution = indexWith("eql_empty", Map.of());
        LogicalPlan analyzed = analyzer().addIndex("eql_empty", resolution)
            .buildAnalyzer()
            .analyze(TEST_PARSER.parseQuery("EQL eql_empty \"process where true\" METADATA _id"));
        List<Attribute> output = eqlLeafOutput(analyzed);

        assertThat(names(output), contains("_id"));
        assertThat(types(output), contains(KEYWORD));
        assertThat(output.get(0), instanceOf(MetadataAttribute.class));
    }

    public void testEmptyMappingYieldsNoFields() {
        assumeTrue("requires EQL command support", EsqlCapabilities.Cap.EQL_COMMAND.isEnabled());

        // An index with no mapping must not produce a zero-column relation; mirror FROM and emit NO_FIELDS.
        IndexResolution resolution = indexWith("eql_empty", Map.of());
        LogicalPlan analyzed = analyzer().addIndex("eql_empty", resolution)
            .buildAnalyzer()
            .analyze(TEST_PARSER.parseQuery("EQL eql_empty \"process where true\""));
        List<Attribute> output = eqlLeafOutput(analyzed);

        assertThat(output, hasSize(1));
        assertThat(types(output), contains(DataType.NULL));
    }

    public void testNullifyDoesNotCrashOnEqlSource() {
        assumeTrue("requires EQL command support", EsqlCapabilities.Cap.EQL_COMMAND.isEnabled());

        // Regression: nullify over an EQL source used to hit assertSourceType's default throw (a 500-class error).
        List<Attribute> output = eqlLeafOutput(
            analyze("EQL eql_test \"process where true\" | WHERE foo == \"x\"", UnmappedResolution.NULLIFY)
        );

        // The downstream-referenced unmapped field is appended last as a NULL-typed column.
        Attribute foo = output.get(output.size() - 1);
        assertThat(foo.name(), equalTo("foo"));
        assertThat(foo.dataType(), equalTo(DataType.NULL));
    }

    public void testLoadAddsKeywordColumnForDownstreamReference() {
        assumeTrue("requires EQL command support", EsqlCapabilities.Cap.EQL_COMMAND.isEnabled());

        List<Attribute> output = eqlLeafOutput(
            analyze("EQL eql_test \"process where true\" | WHERE foo == \"x\"", UnmappedResolution.LOAD)
        );

        Attribute foo = output.get(output.size() - 1);
        assertThat(foo.name(), equalTo("foo"));
        assertThat(foo.dataType(), equalTo(KEYWORD));
        assertThat(foo, instanceOf(FieldAttribute.class));
        assertThat(((FieldAttribute) foo).field(), instanceOf(PotentiallyUnmappedKeywordEsField.class));
    }

    public void testDefaultFailsUnknownColumnDownstream() {
        assumeTrue("requires EQL command support", EsqlCapabilities.Cap.EQL_COMMAND.isEnabled());

        analyzer().addIndex(INDEX, "mapping-eql_test.json")
            .unmappedResolution(UnmappedResolution.DEFAULT)
            .error("EQL eql_test \"process where true\" | WHERE foo == \"x\"", containsString("Unknown column [foo]"));
    }

    public void testSequenceModeUnmappedColumnAppendedLast() {
        assumeTrue("requires EQL command support", EsqlCapabilities.Cap.EQL_COMMAND.isEnabled());

        List<Attribute> output = eqlLeafOutput(
            analyze("EQL eql_test \"sequence [process where true] [network where true]\" | WHERE foo == \"x\"", UnmappedResolution.LOAD)
        );

        // Order stays synthetics, mapped fields, then the unmapped column last.
        assertThat(
            names(output),
            contains("_sequence", "_sequence_stage", "join_keys", "@timestamp", "category", "ingested", "name", "pid", "foo")
        );
    }

    public void testMetadataThenUnmappedColumnOrder() {
        assumeTrue("requires EQL command support", EsqlCapabilities.Cap.EQL_COMMAND.isEnabled());

        List<Attribute> output = eqlLeafOutput(
            analyze("EQL eql_test \"process where true\" METADATA _index | WHERE foo == \"x\"", UnmappedResolution.NULLIFY)
        );

        // Metadata columns precede the appended unmapped column.
        assertThat(names(output.subList(output.size() - 2, output.size())), contains("_index", "foo"));
    }

    public void testEmptyMappingMarkerReplacedOnLoad() {
        assumeTrue("requires EQL command support", EsqlCapabilities.Cap.EQL_COMMAND.isEnabled());

        // The NO_FIELDS placeholder must be replaced by the loaded column, not left alongside it.
        IndexResolution resolution = indexWith("eql_empty", Map.of());
        LogicalPlan analyzed = analyzer().addIndex("eql_empty", resolution)
            .unmappedResolution(UnmappedResolution.LOAD)
            .buildAnalyzer()
            .analyze(TEST_PARSER.parseQuery("EQL eql_empty \"process where true\" | WHERE foo == \"x\""));
        List<Attribute> output = eqlLeafOutput(analyzed);

        assertThat(names(output), contains("foo"));
        assertThat(((FieldAttribute) output.get(0)).field(), instanceOf(PotentiallyUnmappedKeywordEsField.class));
    }

    public void testNullifyUnmappedJoinKeyDoesNotCrashOnEqlSource() {
        assumeTrue("requires EQL command support", EsqlCapabilities.Cap.EQL_COMMAND.isEnabled());

        // LOOKUP JOIN puts the EqlRelation as a Join's (n-ary) direct leaf child — the OTHER path that reaches
        // assertSourceType. The unmapped join key must land on the EqlRelation, not throw.
        LogicalPlan analyzed = analyzer().addIndex(INDEX, "mapping-eql_test.json")
            .addLanguagesLookup()
            .unmappedResolution(UnmappedResolution.NULLIFY)
            .buildAnalyzer()
            .analyze(TEST_PARSER.parseQuery("EQL eql_test \"process where true\" | LOOKUP JOIN languages_lookup ON language_code"));

        assertThat(names(eqlLeafOutput(analyzed)), hasItem("language_code"));
    }

    public void testRemoteEnrichWithUnresolvedPolicyAfterEqlIsRejected() {
        assumeTrue("requires EQL command support", EsqlCapabilities.Cap.EQL_COMMAND.isEnabled());

        analyzer().addIndex(INDEX, "mapping-eql_test.json")
            .addEnrichError("languages", Enrich.Mode.REMOTE, "cannot find enrich policy [languages]")
            .error(
                "EQL eql_test \"process where true\" | ENRICH _remote:languages ON name",
                containsString(
                    "ENRICH with remote policy can't be executed after [EQL eql_test \"process where true\"]@1:1"
                        + "; the EQL source command returns its events to the coordinating node and is incompatible with remote ENRICH"
                )
            );
    }

    public void testRemoteEnrichWithUnresolvedPolicyAfterEqlInWhereInSubqueryKeepsPolicyError() {
        assumeTrue("requires EQL in subqueries", EsqlCapabilities.Cap.EQL_IN_SUBQUERY.isEnabled());

        analyzer().addIndex(INDEX, "mapping-eql_test.json")
            .addEnrichError("languages", Enrich.Mode.REMOTE, "cannot find enrich policy [languages]")
            .error(
                "FROM eql_test | WHERE pid IN (EQL eql_test \"process where true\" | KEEP pid) | ENRICH _remote:languages ON name",
                containsString("cannot find enrich policy [languages]")
            );
    }

    public void testNonRemoteEnrichWithUnresolvedPolicyAfterEqlKeepsPolicyError() {
        assumeTrue("requires EQL command support", EsqlCapabilities.Cap.EQL_COMMAND.isEnabled());

        for (Enrich.Mode mode : List.of(Enrich.Mode.ANY, Enrich.Mode.COORDINATOR)) {
            String prefix = mode == Enrich.Mode.ANY ? "" : "_coordinator:";
            analyzer().addIndex(INDEX, "mapping-eql_test.json")
                .addEnrichError("languages", mode, "cannot find enrich policy [languages]")
                .error(
                    "EQL eql_test \"process where true\" | ENRICH " + prefix + "languages ON name",
                    containsString("cannot find enrich policy [languages]")
                );
        }
    }

    public void testEmptyMappingMarkerReplacedOnNullify() {
        assumeTrue("requires EQL command support", EsqlCapabilities.Cap.EQL_COMMAND.isEnabled());

        // The NULLIFY branch of the NO_FIELDS replacement (sibling of testEmptyMappingMarkerReplacedOnLoad).
        IndexResolution resolution = indexWith("eql_empty", Map.of());
        LogicalPlan analyzed = analyzer().addIndex("eql_empty", resolution)
            .unmappedResolution(UnmappedResolution.NULLIFY)
            .buildAnalyzer()
            .analyze(TEST_PARSER.parseQuery("EQL eql_empty \"process where true\" | WHERE foo == \"x\""));
        List<Attribute> output = eqlLeafOutput(analyzed);

        assertThat(names(output), contains("foo"));
        assertThat(output.get(0).dataType(), equalTo(DataType.NULL));
    }

    public void testMappedFieldNotTreatedAsUnmapped() {
        assumeTrue("requires EQL command support", EsqlCapabilities.Cap.EQL_COMMAND.isEnabled());

        // A downstream reference to a MAPPED field must not add a column.
        List<Attribute> output = eqlLeafOutput(
            analyze("EQL eql_test \"process where true\" | WHERE name == \"x\"", UnmappedResolution.LOAD)
        );

        assertThat(names(output), contains("@timestamp", "category", "ingested", "name", "pid"));
    }

    public void testFlattenedKeyScopedInEqlMembershipSubquery() {
        assumeTrue("requires EQL command support", EsqlCapabilities.Cap.EQL_COMMAND.isEnabled());

        FieldCapabilitiesIndexResponse flatIndex = capsIndex(
            "eql_flat",
            cap("@timestamp", "date"),
            cap("category", "keyword"),
            cap("id", "keyword"),
            cap("attributes", "flattened")
        );
        FieldCapabilitiesIndexResponse kwIndex = capsIndex("eql_kw", cap("id", "keyword"), cap("attributes.host", "keyword"));
        IndexResolution flatResolution = IndexResolver.mergedMappings(
            "eql_flat",
            false,
            new IndexResolver.FieldsInfo(
                FieldCapabilitiesResponse.builder().withIndexResponses(List.of(flatIndex)).build(),
                TransportVersion.current(),
                false,
                false,
                false,
                false,
                false,
                false,
                true,
                new IndexResolver.NamedFields(Set.of("attributes.host"), Set.of()),
                false
            ),
            false,
            IndexResolver.DO_NOT_GROUP
        );
        IndexResolution kwResolution = IndexResolver.mergedMappings(
            "eql_kw",
            false,
            new IndexResolver.FieldsInfo(
                FieldCapabilitiesResponse.builder().withIndexResponses(List.of(kwIndex)).build(),
                TransportVersion.current(),
                false,
                false,
                false,
                false,
                false,
                false,
                true,
                new IndexResolver.NamedFields(Set.of(), Set.of()),
                false
            ),
            false,
            IndexResolver.DO_NOT_GROUP
        );

        var eqlAnalyzer = analyzer().configuration(TEST_CFG.withFlattenedKeys(true))
            .minimumTransportVersion(TransportVersion.current())
            .addIndex("eql_flat", flatResolution)
            .addIndex("eql_kw", kwResolution);

        LogicalPlan scopedOut = eqlAnalyzer.query("""
            EQL eql_flat "process where true"
            | WHERE id IN (FROM eql_kw | WHERE attributes.host == "k" | KEEP id)
            | KEEP id, attributes*
            """);
        assertThat(names(scopedOut.output()), contains("id", "attributes"));

        LogicalPlan namedInOuter = eqlAnalyzer.query("""
            EQL eql_flat "process where true"
            | WHERE id IN (FROM eql_kw | KEEP id)
            | KEEP id, attributes.host
            """);
        assertThat(names(namedInOuter.output()), contains("id", "attributes.host"));
    }

    private static IndexFieldCapabilities cap(String name, String type) {
        return new IndexFieldCapabilitiesBuilder(name, type).build();
    }

    private static FieldCapabilitiesIndexResponse capsIndex(String name, IndexFieldCapabilities... fields) {
        Map<String, IndexFieldCapabilities> byName = new HashMap<>();
        for (IndexFieldCapabilities field : fields) {
            byName.put(field.name(), field);
        }
        return new FieldCapabilitiesIndexResponse(name, name, byName, true, IndexMode.STANDARD, 1, 0, 1L, 1L, null);
    }

    private static LogicalPlan analyze(String query) {
        return analyzer().addIndex(INDEX, "mapping-eql_test.json").buildAnalyzer().analyze(TEST_PARSER.parseQuery(query));
    }

    private static LogicalPlan analyze(String query, UnmappedResolution unmappedResolution) {
        return analyzer().addIndex(INDEX, "mapping-eql_test.json")
            .unmappedResolution(unmappedResolution)
            .buildAnalyzer()
            .analyze(TEST_PARSER.parseQuery(query));
    }

    private static LogicalPlan analyze(String index, IndexResolution resolution, String query) {
        return analyzer().addIndex(index, resolution).buildAnalyzer().analyze(TEST_PARSER.parseQuery(query));
    }

    private static String shadowedWarning(String location, String field) {
        return "Line "
            + location
            + ": Mapped field ["
            + field
            + "] is shadowed by the EQL command's column of the same name; "
            + "read it with FROM, or with JSON_EXTRACT on METADATA _source if the document stores it";
    }

    private static IndexResolution indexWith(String name, Map<String, EsField> mapping) {
        return IndexResolution.valid(
            new EsIndex(
                name,
                mapping,
                Map.of(name, new IndexProperties(IndexMode.STANDARD, 0)),
                Map.of("", List.of(name)),
                Map.of("", List.of(name))
            )
        );
    }

    private static EsField field(String name, DataType type) {
        return new EsField(name, type, Map.of(), true, EsField.TimeSeriesFieldType.NONE);
    }

    private static List<Attribute> eqlLeafOutput(LogicalPlan analyzed) {
        List<EqlRelation> leaves = new ArrayList<>();
        analyzed.forEachDown(EqlRelation.class, leaves::add);
        assertThat("analyzed plan must contain exactly one EqlRelation", leaves, hasSize(1));
        return leaves.get(0).output();
    }

    private static List<String> names(List<Attribute> attrs) {
        return attrs.stream().map(Attribute::name).toList();
    }

    private static List<DataType> types(List<Attribute> attrs) {
        return attrs.stream().map(Attribute::dataType).toList();
    }
}
