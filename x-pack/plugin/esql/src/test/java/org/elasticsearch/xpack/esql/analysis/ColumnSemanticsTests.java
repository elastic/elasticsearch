/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.analysis;

import org.elasticsearch.index.IndexMode;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.index.EsIndex;
import org.elasticsearch.xpack.esql.index.FieldSemantics;
import org.elasticsearch.xpack.esql.index.IndexResolution;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.UnmappedFieldsAttribute;
import org.elasticsearch.xpack.esql.plan.logical.UnmappedFieldsPattern;
import org.elasticsearch.xpack.esql.plan.logical.local.EmptyLocalSupplier;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;

import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.anEmptyMap;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasKey;
import static org.hamcrest.Matchers.not;

/**
 * Which columns of the leaves of a plan {@link ColumnSemantics#collect} links to a field. Reads of a dataset are covered,
 * through {@code DESCRIBE}, in {@link AnalyzerExternalTests}.
 */
public class ColumnSemanticsTests extends ESTestCase {

    private static final String INDEX = "idx";

    /**
     * A field attribute is linked by the field it reads, not by its name, which differs for a synthetic attribute.
     */
    public void testIndexFieldIsReadByItsFieldName() {
        FieldAttribute synthetic = new FieldAttribute(
            Source.EMPTY,
            null,
            null,
            "$$emp_no$converted",
            new EsField("emp_no", DataType.INTEGER, Map.of(), true, EsField.TimeSeriesFieldType.NONE),
            true
        );
        FieldSemantics empNo = FieldSemantics.from("emp_no", DataType.INTEGER);

        Map<NameId, FieldSemantics> semantics = collect(indexRead(synthetic), Map.of("emp_no", empNo));

        assertThat(semantics.get(synthetic.id()), equalTo(empNo));
    }

    /**
     * Only a field attribute of an index reads a field: a {@code METADATA} column and the unmapped-fields column read none,
     * even when the index has a field of the same name.
     */
    public void testIndexColumnsOtherThanFieldsReadNoField() {
        FieldAttribute empNo = field("emp_no");
        Attribute index = (Attribute) MetadataAttribute.create(Source.EMPTY, MetadataAttribute.INDEX);
        Attribute unmapped = new UnmappedFieldsAttribute(Source.EMPTY, UnmappedFieldsPattern.ALL);
        Map<String, FieldSemantics> fields = Map.of(
            "emp_no",
            FieldSemantics.from("emp_no", DataType.INTEGER),
            MetadataAttribute.INDEX,
            FieldSemantics.from(MetadataAttribute.INDEX, DataType.KEYWORD),
            UnmappedFieldsAttribute.ATTRIBUTE_NAME,
            FieldSemantics.from(UnmappedFieldsAttribute.ATTRIBUTE_NAME, DataType.KEYWORD)
        );

        Map<NameId, FieldSemantics> semantics = collect(indexRead(empNo, index, unmapped), fields);

        assertThat(semantics, hasKey(empNo.id()));
        assertThat(semantics, not(hasKey(index.id())));
        assertThat(semantics, not(hasKey(unmapped.id())));
    }

    /**
     * A read of an index with no resolution reads no field.
     */
    public void testIndexWithoutResolutionReadsNoField() {
        assertThat(ColumnSemantics.collect(indexRead(field("emp_no")), List.of()), anEmptyMap());
    }

    /**
     * A leaf that is neither an index nor a dataset, such as the rows of {@code ROW}, reads no field.
     */
    public void testOtherLeafReadsNoField() {
        ReferenceAttribute empNo = new ReferenceAttribute(Source.EMPTY, null, "emp_no", DataType.INTEGER);
        LocalRelation row = new LocalRelation(Source.EMPTY, List.of(empNo), EmptyLocalSupplier.EMPTY);

        assertThat(collect(row, Map.of("emp_no", FieldSemantics.from("emp_no", DataType.INTEGER))), anEmptyMap());
    }

    private static FieldAttribute field(String name) {
        return new FieldAttribute(
            Source.EMPTY,
            name,
            new EsField(name, DataType.INTEGER, Map.of(), true, EsField.TimeSeriesFieldType.NONE)
        );
    }

    private static EsRelation indexRead(Attribute... output) {
        return new EsRelation(Source.EMPTY, INDEX, IndexMode.STANDARD, Map.of(), Map.of(), Map.of(), List.of(output));
    }

    /**
     * {@link ColumnSemantics#collect} over {@code plan}, with {@link #INDEX} resolved to an index whose fields have {@code fields}.
     */
    private static Map<NameId, FieldSemantics> collect(LogicalPlan plan, Map<String, FieldSemantics> fields) {
        EsIndex index = new EsIndex(INDEX, Map.of(), Map.of(), Map.of(), Map.of(), fields);
        return ColumnSemantics.collect(plan, List.of(IndexResolution.valid(index)));
    }
}
