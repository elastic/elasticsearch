/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.ExternalMetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;

import java.util.List;
import java.util.Set;

public class ExternalPlanColumnsTests extends ESTestCase {

    public void testField() {
        assertEquals(DatasetField.value("a", DataType.LONG, true), ExternalPlanColumns.field(attr("a", DataType.LONG, Nullability.TRUE)));
        assertEquals(
            DatasetField.value("b", DataType.KEYWORD, false),
            ExternalPlanColumns.field(attr("b", DataType.KEYWORD, Nullability.FALSE))
        );
    }

    public void testFieldsKeepOrder() {
        assertEquals(
            List.of(DatasetField.value("z", DataType.LONG, true), DatasetField.value("a", DataType.KEYWORD, true)),
            ExternalPlanColumns.fields(List.of(attr("z", DataType.LONG, Nullability.TRUE), attr("a", DataType.KEYWORD, Nullability.TRUE)))
        );
    }

    public void testDataAttributesOfFiltersMetadata() {
        Attribute name = attr("name");
        Attribute age = attr("age");
        Attribute index = new MetadataAttribute(Source.EMPTY, "_index", DataType.KEYWORD, false);
        Attribute id = new MetadataAttribute(Source.EMPTY, "_id", DataType.KEYWORD, false);

        ExternalSchema filtered = ExternalPlanColumns.dataAttributesOf(List.of(name, age, index, id));

        assertEquals("relative order preserved", List.of("name", "age"), filtered.attributes().stream().map(Attribute::name).toList());
    }

    public void testDataAttributesOfEmptyInput() {
        assertTrue(ExternalPlanColumns.dataAttributesOf(List.of()).isEmpty());
    }

    public void testDataAttributesOfPureMetadata() {
        ExternalSchema filtered = ExternalPlanColumns.dataAttributesOf(
            List.of(
                new MetadataAttribute(Source.EMPTY, "_index", DataType.KEYWORD, false),
                new MetadataAttribute(Source.EMPTY, "_id", DataType.KEYWORD, false)
            )
        );
        assertTrue("all metadata, nothing survives", filtered.isEmpty());
    }

    /**
     * Bound external metadata is a {@link ExternalMetadataAttribute}, not a {@link MetadataAttribute}. The data-only view
     * must drop it the same way, or split discovery counts the name as a projected physical column. Dropped, so it is never
     * turned into a field a reader would be asked for.
     */
    public void testDataAttributesOfStripsExternalMetadata() {
        Attribute id = attr("id");
        Attribute filePath = new ExternalMetadataAttribute(Source.EMPTY, FileMetadataColumns.PATH, DataType.KEYWORD);
        Attribute index = new ExternalMetadataAttribute(Source.EMPTY, "_index", DataType.KEYWORD);

        ExternalSchema filtered = ExternalPlanColumns.dataAttributesOf(List.of(id, filePath, index));

        assertEquals(List.of(id), filtered.attributes());
        assertEquals(List.of(DatasetField.value("id", DataType.KEYWORD, true)), ExternalPlanColumns.fields(filtered.attributes()));
    }

    public void testDataAttributesOfExcludesVirtualAndPartitionColumns() {
        Attribute id = attr("id");
        Attribute index = new MetadataAttribute(Source.EMPTY, "_index", DataType.KEYWORD, false);
        Attribute region = attr("region");
        Attribute value = attr("value");

        ExternalSchema filtered = ExternalPlanColumns.dataAttributesOf(List.of(id, index, region, value), Set.of("region"));

        assertEquals("relative order preserved", List.of("id", "value"), filtered.attributes().stream().map(Attribute::name).toList());
    }

    public void testDataAttributesOfSingleArgEqualsEmptyPartitionSet() {
        List<Attribute> attributes = List.of(attr("a"), attr("b"));
        assertEquals(ExternalPlanColumns.dataAttributesOf(attributes), ExternalPlanColumns.dataAttributesOf(attributes, Set.of()));
    }

    private static Attribute attr(String name) {
        return attr(name, DataType.KEYWORD, Nullability.TRUE);
    }

    private static Attribute attr(String name, DataType type, Nullability nullability) {
        return new ReferenceAttribute(Source.EMPTY, null, name, type, nullability, null, false);
    }
}
