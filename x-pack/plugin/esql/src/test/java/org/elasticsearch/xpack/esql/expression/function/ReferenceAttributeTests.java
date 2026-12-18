/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.xpack.esql.core.expression.DatasetFieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.DatasetNestedAttribute;
import org.elasticsearch.xpack.esql.core.expression.DatasetValueAttribute;
import org.elasticsearch.xpack.esql.core.expression.IndexNestedAttribute;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.NestedEsField;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.ListDatasetField;
import org.elasticsearch.xpack.esql.expression.AbstractNamedExpressionSerializationTests;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToText;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamOutput;

import java.io.IOException;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.expression.function.ReferenceAttributeTestUtils.randomReferenceAttribute;
import static org.hamcrest.Matchers.containsString;

public class ReferenceAttributeTests extends AbstractNamedExpressionSerializationTests<ReferenceAttribute> {
    @Override
    protected ReferenceAttribute createTestInstance() {
        return randomReferenceAttribute(false);
    }

    @Override
    protected ReferenceAttribute mutateInstance(ReferenceAttribute instance) {
        Source source = instance.source();
        String qualifier = instance.qualifier();
        String name = instance.name();
        DataType type = instance.dataType();
        Nullability nullability = instance.nullable();
        NameId id = instance.id();
        boolean synthetic = instance.synthetic();
        String valuesAnalyzer = instance.valuesAnalyzer();
        switch (between(0, 6)) {
            case 0 -> qualifier = randomAlphaOfLength(qualifier == null ? 3 : qualifier.length() + 1);
            case 1 -> name = randomAlphaOfLength(name.length() + 1);
            case 2 -> type = randomValueOtherThan(type, () -> randomFrom(DataType.types()));
            case 3 -> nullability = randomValueOtherThan(nullability, () -> randomFrom(Nullability.values()));
            case 4 -> id = new NameId();
            case 5 -> synthetic = false == synthetic;
            case 6 -> valuesAnalyzer = randomAlphaOfLength(valuesAnalyzer == null ? 3 : valuesAnalyzer.length() + 1);
        }
        return new ReferenceAttribute(source, qualifier, name, type, nullability, id, synthetic, valuesAnalyzer);
    }

    @Override
    protected ReferenceAttribute mutateNameId(ReferenceAttribute instance) {
        return (ReferenceAttribute) instance.withId(new NameId());
    }

    /**
     * Ensures {@code withQualifier} applies the new qualifier rather than returning
     * the unchanged attribute, and still avoids cloning when the qualifier is equal.
     */
    public void testWithQualifier() {
        ReferenceAttribute attribute = randomReferenceAttribute(false);
        String newQualifier = randomValueOtherThan(attribute.qualifier(), () -> randomBoolean() ? null : randomAlphaOfLength(5));
        assertEquals(newQualifier, attribute.withQualifier(newQualifier).qualifier());
        assertSame(attribute, attribute.withQualifier(attribute.qualifier()));
    }

    private static ReferenceAttribute analyzedReference(String valuesAnalyzer) {
        return new ReferenceAttribute(Source.EMPTY, null, "t", DataType.TEXT, Nullability.FALSE, new NameId(), false, valuesAnalyzer);
    }

    public void testSerializationPreservesValuesAnalyzer() throws IOException {
        ReferenceAttribute attribute = analyzedReference("whitespace");
        ReferenceAttribute copy = copyInstance(attribute);
        assertEquals("whitespace", copy.valuesAnalyzer());
        assertEquals(attribute, copy);
    }

    public void testBackcompatSerializationWithoutValuesAnalyzer() throws IOException {
        TransportVersion oldVersion = TransportVersionUtils.getPreviousVersion(ToText.ESQL_TO_TEXT_VALUES_ANALYZER);
        ReferenceAttribute attribute = analyzedReference(null);
        ReferenceAttribute copy = copyInstance(attribute, oldVersion);
        assertNull(copy.valuesAnalyzer());
        assertEquals(attribute, copy);
    }

    public void testBackcompatSerializationRejectsValuesAnalyzer() {
        TransportVersion oldVersion = TransportVersionUtils.getPreviousVersion(ToText.ESQL_TO_TEXT_VALUES_ANALYZER);
        ReferenceAttribute attribute = analyzedReference("whitespace");
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> copyInstance(attribute, oldVersion));
        assertThat(e.getMessage(), containsString("with a values analyzer is not supported in peer node's version [" + oldVersion + "]"));
    }

    /**
     * Every {@code withName}/{@code withId}/... helper routes through {@code clone}, whose signature does not
     * include the values analyzer; dropping it there would silently change how the column's values are analyzed.
     */
    public void testCloneHelpersPreserveValuesAnalyzer() {
        ReferenceAttribute attribute = analyzedReference("whitespace");
        assertEquals("whitespace", ((ReferenceAttribute) attribute.withName("renamed")).valuesAnalyzer());
        assertEquals("whitespace", ((ReferenceAttribute) attribute.withId(new NameId())).valuesAnalyzer());
        assertEquals("whitespace", ((ReferenceAttribute) attribute.withQualifier("q")).valuesAnalyzer());
    }

    /**
     * A dataset column that carries its field is written as the reference it extends, so a peer reads that reference,
     * without the field.
     */
    public void testDatasetNestedAttributeIsWrittenAsReferenceAttribute() throws IOException {
        ListDatasetField field = DatasetField.list("answers", true, DatasetField.value("e", DataType.KEYWORD, true));
        NameId id = new NameId();
        ReferenceAttribute column = new DatasetNestedAttribute(
            Source.EMPTY,
            null,
            "answers",
            field,
            "answers",
            Nullability.TRUE,
            id,
            false
        );
        ReferenceAttribute reference = new ReferenceAttribute(Source.EMPTY, null, "answers", field.dataType(), Nullability.TRUE, id, false);
        TransportVersion oldVersion = TransportVersionUtils.getPreviousVersion(ToText.ESQL_TO_TEXT_VALUES_ANALYZER);
        for (TransportVersion version : List.of(TransportVersion.current(), oldVersion)) {
            assertEquals(wireBytes(reference, version), wireBytes(column, version));
            assertEquals(reference, copyInstance(column, version));
        }
    }

    /** A dataset's value column is written the same way: the bytes are those of the plain reference, on any version. */
    public void testDatasetFieldAttributeIsWrittenAsReferenceAttribute() throws IOException {
        DatasetField field = DatasetField.value("id", DataType.LONG, false);
        ReferenceAttribute column = DatasetFieldAttribute.column(Source.EMPTY, field);
        assertEquals(DatasetValueAttribute.class, column.getClass());
        ReferenceAttribute reference = new ReferenceAttribute(
            Source.EMPTY,
            null,
            "id",
            DataType.LONG,
            Nullability.FALSE,
            column.id(),
            false
        );
        assertEquals(reference.getWriteableName(), column.getWriteableName());
        TransportVersion oldVersion = TransportVersionUtils.getPreviousVersion(ToText.ESQL_TO_TEXT_VALUES_ANALYZER);
        for (TransportVersion version : List.of(TransportVersion.current(), oldVersion)) {
            assertEquals(wireBytes(reference, version), wireBytes(column, version));
            ReferenceAttribute copy = copyInstance(column, version);
            assertEquals(ReferenceAttribute.class, copy.getClass());
            assertEquals(reference, copy);
        }
    }

    /** The column of an index's nested parent is written the same way, so a peer reads a reference without the field. */
    public void testIndexNestedAttributeIsWrittenAsReferenceAttribute() throws IOException {
        NestedEsField field = new NestedEsField(
            new EsField("items", DataType.UNSUPPORTED, Map.of(), false, EsField.TimeSeriesFieldType.NONE),
            Map.of("qty", new EsField("qty", DataType.LONG, Map.of(), true, EsField.TimeSeriesFieldType.NONE))
        );
        NameId id = new NameId();
        ReferenceAttribute column = new IndexNestedAttribute(Source.EMPTY, null, "items", field, "items", Nullability.TRUE, id, false);
        ReferenceAttribute reference = new ReferenceAttribute(
            Source.EMPTY,
            null,
            "items",
            field.getDataType(),
            Nullability.TRUE,
            id,
            false
        );
        assertEquals(wireBytes(reference, TransportVersion.current()), wireBytes(column, TransportVersion.current()));
        assertEquals(reference, copyInstance(column, TransportVersion.current()));
    }

    private BytesReference wireBytes(ReferenceAttribute attribute, TransportVersion version) throws IOException {
        BytesStreamOutput out = new BytesStreamOutput();
        out.setTransportVersion(version);
        new PlanStreamOutput(out, configuration()).writeNamedWriteable(attribute);
        return out.bytes();
    }

    @Override
    protected boolean equalityIgnoresId() {
        return false;
    }
}
