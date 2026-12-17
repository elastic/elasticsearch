/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.NamedWriteableAwareStreamInput;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.xpack.esql.SerializationTestUtils.TestNameIdMapper;
import org.elasticsearch.xpack.esql.analysis.Analyzer;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.DatasetFieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.ExternalMetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.DeclaredReadSpec;
import org.elasticsearch.xpack.esql.datasources.ExternalSchema;
import org.elasticsearch.xpack.esql.datasources.FileMetadataColumns;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.SimpleSourceMetadata;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamInput;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamOutput;
import org.elasticsearch.xpack.esql.plan.PrunableSource;
import org.elasticsearch.xpack.esql.plan.PruningConditions;
import org.elasticsearch.xpack.esql.plan.PruningConditionsTests;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.datasetColumn;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.referenceAttribute;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.instanceOf;

public class ExternalRelationSerializationTests extends AbstractLogicalPlanSerializationTests<ExternalRelation> {

    public static ExternalRelation randomExternalRelation() {
        String sourcePath = "s3://bucket/" + randomAlphaOfLength(8) + ".parquet";
        String sourceType = randomFrom("parquet", "csv", "file", "iceberg");
        List<Attribute> output = randomFieldAttributes(1, 5, false);
        Map<String, Object> config = randomBoolean() ? Map.of() : Map.of("endpoint", "https://s3.example.com");
        Map<String, Object> sourceMetadata = randomBoolean() ? Map.of() : randomSourceMetadataWithStats();
        SimpleSourceMetadata metadata = new SimpleSourceMetadata(
            ExternalSchema.fieldsOf(output),
            sourceType,
            sourcePath,
            null,
            null,
            sourceMetadata,
            config
        );
        return new ExternalRelation(randomSource(), sourcePath, metadata, output, FileList.UNRESOLVED, Map.of());
    }

    private static Map<String, Object> randomSourceMetadataWithStats() {
        Map<String, Object> map = new HashMap<>();
        map.put("schema_version", 1);
        if (randomBoolean()) {
            map.put("_stats.row_count", randomLongBetween(0, 100_000));
            map.put("_stats.size_bytes", randomLongBetween(1000, 10_000_000));
            String intCol = randomAlphaOfLength(5);
            map.put("_stats.columns." + intCol + ".null_count", randomLongBetween(0, 1000));
            map.put("_stats.columns." + intCol + ".min", randomIntBetween(0, 100));
            map.put("_stats.columns." + intCol + ".max", randomIntBetween(100, 1000));
            String strCol = randomAlphaOfLength(5);
            map.put("_stats.columns." + strCol + ".null_count", randomLongBetween(0, 100));
            map.put("_stats.columns." + strCol + ".min", randomAlphaOfLength(5));
            map.put("_stats.columns." + strCol + ".max", randomAlphaOfLength(5));
        }
        return map;
    }

    @Override
    protected ExternalRelation createTestInstance() {
        return randomExternalRelation();
    }

    @Override
    protected ExternalRelation mutateInstance(ExternalRelation instance) throws IOException {
        String sourcePath = instance.sourcePath();
        List<Attribute> output = instance.output();
        String sourceType = instance.metadata().sourceType();
        Map<String, Object> config = instance.metadata().config();
        Map<String, Object> sourceMetadata = instance.metadata().sourceMetadata();
        List<DatasetField> schema = instance.metadata().schema();
        PruningConditions pruning = instance.pruningConditionsHolder();

        switch (between(0, 3)) {
            case 0 -> sourcePath = randomValueOtherThan(sourcePath, () -> "s3://bucket/" + randomAlphaOfLength(8) + ".parquet");
            case 1 -> {
                output = randomValueOtherThan(output, () -> randomFieldAttributes(1, 5, false));
                schema = ExternalSchema.fieldsOf(output);
            }
            case 2 -> sourceType = randomValueOtherThan(sourceType, () -> randomFrom("parquet", "csv", "file", "iceberg"));
            case 3 -> {
                Attribute firstAttr = output.getFirst();
                pruning = randomValueOtherThan(
                    pruning,
                    () -> PruningConditions.of(List.of(PruningConditionsTests.eqCond(firstAttr, randomAlphaOfLength(5))))
                );
            }
            default -> throw new IllegalStateException();
        }
        SimpleSourceMetadata metadata = new SimpleSourceMetadata(schema, sourceType, sourcePath, null, null, sourceMetadata, config);
        return new ExternalRelation(instance.source(), sourcePath, metadata, output, FileList.UNRESOLVED, Map.of()).withPruningConditions(
            pruning.conditions()
        );
    }

    public void testPruningConditionsRoundTripAndDroppedOnOlderVersion() throws IOException {
        TransportVersion before = TransportVersionUtils.getPreviousVersion(PrunableSource.ESQL_SOURCE_PRUNING_CONDITIONS);
        List<Attribute> output = randomFieldAttributes(1, 3, false, before);
        ExternalRelation expectedOld = PruningConditionsTests.extRel(output);
        ExternalRelation original = expectedOld.withPruningConditions(List.of(PruningConditionsTests.eqCond(output.getFirst(), "v1")));
        assertThat(copyInstance(original, TransportVersion.current()), equalTo(original));
        assertThat(copyInstance(original, before), equalTo(expectedOld));
    }

    @Override
    protected boolean alwaysEmptySource() {
        return true;
    }

    /**
     * Exercises the wire-encoding branch where the projected {@code output} is narrower than the
     * source's full positional column layout — the case that triggers post-optimizer-narrowing
     * (e.g. a STATS aggregation projects external columns down to a single aggregated column).
     * The serialized form must carry the full {@code metadata.schema()} so that the data-node
     * rebuild does not mistake the projection for the source schema, which would lose the
     * coordinator's reconciled per-source layout.
     */
    public void testSchemaWiderThanOutputRoundTrips() throws IOException {
        List<Attribute> fullSchema = randomFieldAttributes(3, 6, false);
        // Pick a strict subset for the narrowed output.
        List<Attribute> narrowedOutput = List.of(fullSchema.get(0));
        SimpleSourceMetadata metadata = new SimpleSourceMetadata(
            ExternalSchema.fieldsOf(fullSchema),
            "csv",
            "s3://bucket/" + randomAlphaOfLength(8) + ".csv",
            null,
            null,
            Map.of(),
            Map.of()
        );
        ExternalRelation original = new ExternalRelation(
            randomSource(),
            metadata.location(),
            metadata,
            narrowedOutput,
            FileList.UNRESOLVED,
            Map.of()
        );

        ExternalRelation roundTripped = copyInstance(original);

        assertEquals(narrowedOutput, roundTripped.output());
        assertEquals(
            "metadata.schema() must preserve the source's full column layout across the wire, " + "not the (potentially narrower) output",
            metadata.schema(),
            roundTripped.metadata().schema()
        );
    }

    /**
     * Like {@link #testSchemaWiderThanOutputRoundTrips} but with the narrowed output sharing its column with the schema, so
     * that schema entry goes out as a reference to the output attribute already written.
     */
    public void testSchemaSharingOutputColumnRoundTrips() throws IOException {
        List<Attribute> fullSchema = List.of(
            referenceAttribute("id", DataType.LONG),
            referenceAttribute("name", DataType.KEYWORD),
            referenceAttribute("score", DataType.DOUBLE)
        );
        List<Attribute> narrowedOutput = List.of(fullSchema.get(1));
        SimpleSourceMetadata metadata = new SimpleSourceMetadata(
            ExternalSchema.fieldsOf(fullSchema),
            "csv",
            "s3://bucket/x.csv",
            null,
            null,
            Map.of(),
            Map.of()
        );
        ExternalRelation original = new ExternalRelation(
            randomSource(),
            metadata.location(),
            metadata,
            narrowedOutput,
            FileList.UNRESOLVED,
            Map.of()
        );

        ExternalRelation roundTripped = copyInstance(original);

        assertEquals(narrowedOutput, roundTripped.output());
        assertEquals(metadata.schema(), roundTripped.metadata().schema());
    }

    /**
     * A node predating {@code esql_external_source_read_schema} sends no schema slot, so the schema is read back from
     * {@code output} without its metadata columns.
     */
    public void testSchemaFromOutputBeforeReadSchemaVersion() throws IOException {
        TransportVersion before = TransportVersionUtils.getPreviousVersion(TransportVersion.fromName("esql_external_source_read_schema"));
        List<Attribute> output = List.of(
            referenceAttribute("id", DataType.LONG),
            new MetadataAttribute(Source.EMPTY, MetadataAttribute.INDEX, DataType.KEYWORD, false),
            referenceAttribute("name", DataType.KEYWORD)
        );
        List<DatasetField> schema = List.of(datasetColumn("id", DataType.LONG, false), datasetColumn("name", DataType.KEYWORD, false));
        SimpleSourceMetadata metadata = new SimpleSourceMetadata(schema, "csv", "s3://bucket/x.csv", null, null, Map.of(), Map.of());
        ExternalRelation original = new ExternalRelation(
            randomSource(),
            metadata.location(),
            metadata,
            output,
            FileList.UNRESOLVED,
            Map.of()
        );

        ExternalRelation roundTripped = copyInstance(original, before);

        assertEquals(output, roundTripped.output());
        assertEquals(schema, roundTripped.metadata().schema());
    }

    /**
     * An analyzed relation plans with attributes built from the schema's fields, so its {@code output} and its
     * {@code metadata.schema()} describe the same columns and {@link ExternalRelation#writeTo} writes both lists.
     * Both must read back with the names, types and nullability they were written with. A column carries its field only
     * until it is written, so what is read back is the plain reference of each.
     */
    public void testAnalyzedOutputAndSchemaRoundTrip() throws IOException {
        List<DatasetField> schema = ExternalSchema.fieldsOf(randomFieldAttributes(1, 5, false));
        List<Attribute> output = Analyzer.datasetFieldsAsAttributes(Source.EMPTY, schema);
        SimpleSourceMetadata metadata = new SimpleSourceMetadata(schema, "csv", "s3://bucket/x.csv", null, null, Map.of(), Map.of());
        ExternalRelation original = new ExternalRelation(
            randomSource(),
            metadata.location(),
            metadata,
            output,
            FileList.UNRESOLVED,
            Map.of()
        );

        ExternalRelation roundTripped = copyInstance(original, TransportVersion.current());

        assertThat(output, everyItem(instanceOf(DatasetFieldAttribute.class)));
        assertThat(roundTripped.output(), equalTo(plainReferences(output)));
        assertThat(roundTripped.metadata().schema(), equalTo(schema));
        assertThat(ExternalSchema.fieldsOf(roundTripped.output()), equalTo(roundTripped.metadata().schema()));
    }

    /**
     * A schema column the relation outputs is written as that output attribute, which the stream writes once. That holds for
     * a column that says its field and for the plain reference a relation read back from the wire has, so both relations
     * write the same bytes. An output that is not the column of the schema's field is written apart from it, which is longer.
     */
    public void testSchemaColumnIsWrittenAsItsOutputAttribute() throws IOException {
        DatasetField answers = DatasetField.list("answers", true, datasetColumn("e", DataType.KEYWORD, true));
        List<DatasetField> schema = List.of(datasetColumn("id", DataType.LONG, false), answers);
        List<Attribute> output = Analyzer.datasetFieldsAsAttributes(Source.EMPTY, schema);
        int written = wireBytes(relationOf(schema, output)).length();
        assertThat(wireBytes(relationOf(schema, plainReferences(output))).length(), equalTo(written));
        assertThat(wireBytes(copyInstance(relationOf(schema, output), TransportVersion.current())).length(), equalTo(written));

        // a column of another field under the same name, type and nullability
        DatasetField otherAnswers = DatasetField.list("answers", true, datasetColumn("e", DataType.LONG, true));
        List<Attribute> otherField = List.of(output.get(0), DatasetFieldAttribute.column(Source.EMPTY, otherAnswers));
        assertThat(wireBytes(relationOf(schema, otherField)).length(), greaterThan(written));
        // a column of the field whose nullability is no longer the field's, with and without the field
        List<Attribute> otherNullability = List.of(output.get(0).withNullability(Nullability.TRUE), output.get(1));
        assertThat(wireBytes(relationOf(schema, otherNullability)).length(), greaterThan(written));
        assertThat(wireBytes(relationOf(schema, plainReferences(otherNullability))).length(), greaterThan(written));

        // whichever way it is written, the schema reads back the same
        for (List<Attribute> columns : List.of(output, plainReferences(output), otherField, otherNullability)) {
            ExternalRelation roundTripped = copyInstance(relationOf(schema, columns), TransportVersion.current());
            assertThat(
                roundTripped.metadata().schema(),
                equalTo(List.of(datasetColumn("id", DataType.LONG, false), datasetColumn("answers", DataType.UNSUPPORTED, true)))
            );
            assertThat(roundTripped.output(), equalTo(plainReferences(columns)));
        }
    }

    private static ExternalRelation relationOf(List<DatasetField> schema, List<Attribute> output) {
        SimpleSourceMetadata metadata = new SimpleSourceMetadata(schema, "parquet", "s3://b/x.parquet", null, null, Map.of(), Map.of());
        return new ExternalRelation(Source.EMPTY, metadata.location(), metadata, output, FileList.UNRESOLVED, Map.of());
    }

    private BytesReference wireBytes(ExternalRelation relation) throws IOException {
        BytesStreamOutput out = new BytesStreamOutput();
        out.setTransportVersion(TransportVersion.current());
        new PlanStreamOutput(out, configuration()).writeNamedWriteable(relation);
        return out.bytes();
    }

    /** Each attribute as the plain reference it is written as. */
    private static List<Attribute> plainReferences(List<Attribute> attributes) {
        return attributes.stream()
            .<Attribute>map(
                a -> new ReferenceAttribute(a.source(), a.qualifier(), a.name(), a.dataType(), a.nullable(), a.id(), a.synthetic())
            )
            .toList();
    }

    /**
     * A list column, in {@code output} or only in the schema, reads back as a plain reference of the same name, type and
     * nullability: its field is not sent.
     */
    public void testListColumnReadsBackWithoutItsField() throws IOException {
        List<DatasetField> schema = List.of(
            datasetColumn("id", DataType.LONG, false),
            DatasetField.list("answers", true, datasetColumn("e", DataType.KEYWORD, true)),
            DatasetField.list("tags", true, datasetColumn("e", DataType.KEYWORD, true))
        );
        List<Attribute> output = Analyzer.datasetFieldsAsAttributes(Source.EMPTY, schema.subList(0, 2));
        SimpleSourceMetadata metadata = new SimpleSourceMetadata(schema, "parquet", "s3://b/x.parquet", null, null, Map.of(), Map.of());
        ExternalRelation original = new ExternalRelation(
            Source.EMPTY,
            metadata.location(),
            metadata,
            output,
            FileList.UNRESOLVED,
            Map.of()
        );

        TransportVersion v96 = TransportVersion.fromId(9610007); // initial_9.6.1
        for (TransportVersion version : List.of(TransportVersion.current(), v96)) {
            ExternalRelation roundTripped = copyInstance(original, version);

            Attribute answers = output.get(1);
            assertThat(
                roundTripped.output(),
                equalTo(
                    List.of(
                        new ReferenceAttribute(Source.EMPTY, null, "id", DataType.LONG, Nullability.FALSE, output.get(0).id(), false),
                        new ReferenceAttribute(Source.EMPTY, null, "answers", DataType.UNSUPPORTED, Nullability.TRUE, answers.id(), false)
                    )
                )
            );
            assertThat(
                roundTripped.metadata().schema(),
                equalTo(
                    List.of(
                        datasetColumn("id", DataType.LONG, false),
                        datasetColumn("answers", DataType.UNSUPPORTED, true),
                        datasetColumn("tags", DataType.UNSUPPORTED, true)
                    )
                )
            );
        }
    }

    /**
     * {@code METADATA _file.path} puts a metadata attribute in {@code output} under the name of a real schema column. The
     * schema slot must still carry the physical column, not the metadata attribute standing in its place: the read-back
     * schema cannot tell the two apart, but a reader keeping the slot as attributes drops virtual ones.
     */
    public void testMetadataColumnDoesNotStandInForSchemaColumn() throws IOException {
        List<DatasetField> schema = List.of(
            datasetColumn("id", DataType.LONG, false),
            datasetColumn(FileMetadataColumns.PATH, DataType.KEYWORD, true)
        );
        Attribute filePath = new ExternalMetadataAttribute(Source.EMPTY, FileMetadataColumns.PATH, DataType.KEYWORD);
        List<Attribute> output = List.of(referenceAttribute("id", DataType.LONG), filePath);
        SimpleSourceMetadata metadata = new SimpleSourceMetadata(schema, "csv", "s3://bucket/x.csv", null, null, Map.of(), Map.of());
        ExternalRelation original = new ExternalRelation(
            randomSource(),
            metadata.location(),
            metadata,
            output,
            FileList.UNRESOLVED,
            Map.of()
        );

        ExternalRelation roundTripped = copyInstance(original, TransportVersion.current());

        assertThat(roundTripped.metadata().schema(), equalTo(schema));
        assertThat(roundTripped.output().get(1), instanceOf(ExternalMetadataAttribute.class));
        assertThat(roundTripped.output(), equalTo(output));

        BytesStreamOutput out = new BytesStreamOutput();
        out.setTransportVersion(TransportVersion.current());
        new PlanStreamOutput(out, configuration()).writeNamedWriteable(original);
        StreamInput in = new NamedWriteableAwareStreamInput(out.bytes().streamInput(), getNamedWriteableRegistry());
        in.setTransportVersion(TransportVersion.current());
        PlanStreamInput pin = new PlanStreamInput(in, in.namedWriteableRegistry(), configuration(), new TestNameIdMapper());
        assertThat(pin.readString(), equalTo(ExternalRelation.ENTRY.name));
        Source.readFrom(pin);
        pin.readString();
        pin.readString();
        pin.readNamedWriteableCollectionAsList(Attribute.class);
        pin.readGenericValue();
        pin.readGenericValue();
        List<Attribute> slot = pin.readNamedWriteableCollectionAsList(Attribute.class);
        assertThat(slot.get(1), instanceOf(ReferenceAttribute.class));
    }

    /** The declared read-instructions ride the wire on a node supporting {@code dataset_declared_schema}. */
    public void testDeclaredReadSpecSurvivesRoundTripWhenSupported() throws IOException {
        DeclaredReadSpec spec = DeclaredReadSpec.of(Map.of("id", "emp_no"));
        List<Attribute> output = randomFieldAttributes(1, 3, false);
        SimpleSourceMetadata metadata = new SimpleSourceMetadata(
            ExternalSchema.fieldsOf(output),
            "csv",
            "s3://bucket/x.csv",
            null,
            null,
            Map.of(),
            Map.of()
        );
        ExternalRelation original = new ExternalRelation(
            randomSource(),
            metadata.location(),
            metadata,
            output,
            FileList.UNRESOLVED,
            Map.of(),
            null,
            List.of(),
            spec
        );
        ExternalRelation roundTripped = copyInstance(original, TransportVersion.current());
        assertThat(roundTripped.declaredReadSpec(), equalTo(spec));
    }

    /**
     * Serializing a NON-empty spec toward a node predating {@code dataset_declared_schema} is rejected loudly rather
     * than silently dropped — dropping it would return wrong rows (physical names) on the old node.
     */
    public void testDeclaredReadSpecRejectedForOlderTransportVersion() throws IOException {
        DeclaredReadSpec spec = DeclaredReadSpec.of(Map.of("id", "emp_no"));
        TransportVersion before = TransportVersionUtils.getPreviousVersion(TransportVersion.fromName("dataset_declared_schema"));
        List<Attribute> output = randomFieldAttributes(1, 3, false, before);
        SimpleSourceMetadata metadata = new SimpleSourceMetadata(
            ExternalSchema.fieldsOf(output),
            "csv",
            "s3://bucket/x.csv",
            null,
            null,
            Map.of(),
            Map.of()
        );
        ExternalRelation original = new ExternalRelation(
            randomSource(),
            metadata.location(),
            metadata,
            output,
            FileList.UNRESOLVED,
            Map.of(),
            null,
            List.of(),
            spec
        );
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> copyInstance(original, before));
        assertThat(e.getMessage(), containsString("not supported on all nodes"));
    }

    /**
     * An EMPTY spec toward a node predating {@code dataset_declared_schema} must still serialize cleanly — only a
     * NON-empty spec is rejected. Guards the {@code else if (isEmpty() == false)} branch against an always-throw regression.
     */
    public void testEmptyDeclaredReadSpecSerializesToOlderTransportVersion() throws IOException {
        TransportVersion before = TransportVersionUtils.getPreviousVersion(TransportVersion.fromName("dataset_declared_schema"));
        List<Attribute> output = randomFieldAttributes(1, 3, false, before);
        SimpleSourceMetadata metadata = new SimpleSourceMetadata(
            ExternalSchema.fieldsOf(output),
            "csv",
            "s3://bucket/x.csv",
            null,
            null,
            Map.of(),
            Map.of()
        );
        // Six-arg constructor => default (NONE) spec.
        ExternalRelation original = new ExternalRelation(
            randomSource(),
            metadata.location(),
            metadata,
            output,
            FileList.UNRESOLVED,
            Map.of()
        );
        ExternalRelation roundTripped = copyInstance(original, before);
        assertThat(roundTripped.declaredReadSpec(), equalTo(DeclaredReadSpec.NONE));
    }

    /**
     * The paged-listing flag survives a round trip; the continuation object does not.
     */
    public void testPagedListingFlagSurvivesRoundTripWithoutContinuation() throws IOException {
        ExternalRelation original = randomExternalRelation().withPagedListing(true);
        ExternalRelation roundTripped = copyInstance(original, TransportVersion.current());
        assertThat(roundTripped.pagedListing(), equalTo(true));
        assertThat(roundTripped.listingContinuation(), equalTo(null));
    }

    public void testPagedListingRejectedForOlderTransportVersion() throws IOException {
        TransportVersion before = TransportVersionUtils.getPreviousVersion(TransportVersion.fromName("esql_external_paged_listing"));
        List<Attribute> output = randomFieldAttributes(1, 3, false, before);
        SimpleSourceMetadata metadata = new SimpleSourceMetadata(
            ExternalSchema.fieldsOf(output),
            "csv",
            "s3://bucket/x.csv",
            null,
            null,
            Map.of(),
            Map.of()
        );
        ExternalRelation original = new ExternalRelation(
            randomSource(),
            metadata.location(),
            metadata,
            output,
            FileList.UNRESOLVED,
            Map.of()
        ).withPagedListing(true);
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> copyInstance(original, before));
        assertThat(e.getMessage(), containsString("paged listing is not supported"));
    }

    /**
     * A 9.6 node reads the schema slot as attributes, so the relation still writes it as attributes carrying each column's
     * name, type and nullability, whether or not the column is also in {@code output}.
     */
    public void testSchemaSlotDecodesAsAttributesOn96() throws IOException {
        TransportVersion v96 = TransportVersion.fromId(9610007); // initial_9.6.1, the 9.6 upper bound
        List<DatasetField> schema = List.of(
            datasetColumn("id", DataType.LONG, false),
            datasetColumn("name", DataType.KEYWORD, true),
            datasetColumn("score", DataType.DOUBLE, true)
        );
        List<Attribute> output = List.of(referenceAttribute("id", DataType.LONG));
        SimpleSourceMetadata metadata = new SimpleSourceMetadata(schema, "csv", "s3://bucket/x.csv", null, null, Map.of(), Map.of());
        ExternalRelation relation = new ExternalRelation(
            Source.EMPTY,
            metadata.location(),
            metadata,
            output,
            FileList.UNRESOLVED,
            Map.of()
        );

        BytesStreamOutput out = new BytesStreamOutput();
        out.setTransportVersion(v96);
        new PlanStreamOutput(out, configuration()).writeNamedWriteable(relation);
        StreamInput in = new NamedWriteableAwareStreamInput(out.bytes().streamInput(), getNamedWriteableRegistry());
        in.setTransportVersion(v96);
        PlanStreamInput pin = new PlanStreamInput(in, in.namedWriteableRegistry(), configuration(), new TestNameIdMapper());

        // Read the stream the way a 9.6 node's ExternalRelation.readFrom does, up to and including the schema slot.
        assertThat(pin.readString(), equalTo(ExternalRelation.ENTRY.name));
        Source.readFrom(pin);
        pin.readString();
        pin.readString();
        List<Attribute> outputRead = pin.readNamedWriteableCollectionAsList(Attribute.class);
        pin.readGenericValue();
        pin.readGenericValue();
        List<Attribute> slot = pin.readNamedWriteableCollectionAsList(Attribute.class);

        assertThat(slot.stream().map(Attribute::name).toList(), equalTo(List.of("id", "name", "score")));
        assertThat(slot.stream().map(Attribute::dataType).toList(), equalTo(List.of(DataType.LONG, DataType.KEYWORD, DataType.DOUBLE)));
        assertThat(
            slot.stream().map(Attribute::nullable).toList(),
            equalTo(List.of(Nullability.FALSE, Nullability.TRUE, Nullability.TRUE))
        );
        assertThat(slot, everyItem(instanceOf(ReferenceAttribute.class)));
        assertThat("a column in output is written as that output attribute", slot.get(0).id(), equalTo(outputRead.get(0).id()));
        assertSame("a column in output reads back as the output's own instance", outputRead.get(0), slot.get(0));
    }
}
