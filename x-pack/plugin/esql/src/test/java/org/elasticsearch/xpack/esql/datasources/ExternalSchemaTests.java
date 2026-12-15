/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.analysis.Analyzer;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.ExternalMetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.datasetColumn;

public class ExternalSchemaTests extends ESTestCase {

    /** A struct is not a column: a source gives its fields as columns, so a schema with one at the top is refused. */
    public void testStructColumnIsRefused() {
        DatasetField struct = DatasetField.struct("addr", true, Map.of("city", DatasetField.value("city", DataType.KEYWORD, true)));
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> new ExternalSchema(List.of(struct)));
        assertEquals("column [addr] is a struct: a source gives a struct's fields as columns", e.getMessage());
        IllegalStateException asAttribute = expectThrows(
            IllegalStateException.class,
            () -> Analyzer.datasetFieldAsAttribute(Source.EMPTY, struct)
        );
        assertEquals("field [addr] is a struct, which is not a column", asAttribute.getMessage());
        // A list holding that struct is a column.
        assertEquals(1, new ExternalSchema(List.of(DatasetField.list("addrs", true, struct))).size());
    }

    public void testNamesCacheMirrorsAttributes() {
        ExternalSchema s = schema("name", "age", "city");
        assertEquals(Set.of("name", "age", "city"), s.names());
        assertEquals(3, s.size());
        assertFalse(s.isEmpty());
        assertEquals("name", s.get(0).name());
        assertEquals("city", s.get(2).name());
    }

    public void testEmptyConstantIsCanonical() {
        assertTrue(ExternalSchema.EMPTY.isEmpty());
        assertEquals(0, ExternalSchema.EMPTY.size());
        assertEquals(Set.of(), ExternalSchema.EMPTY.names());
        assertEquals("two empty schemas are equal", ExternalSchema.EMPTY, new ExternalSchema(List.of()));
    }

    public void testIteratorPreservesOrder() {
        ExternalSchema s = schema("a", "b", "c");
        StringBuilder sb = new StringBuilder();
        for (DatasetField attr : s) {
            sb.append(attr.name()).append(',');
        }
        assertEquals("a,b,c,", sb.toString());
    }

    public void testEqualityIsContentBased() {
        // Attribute equality includes the per-instance id, so reuse the same Attribute objects
        // on both sides of the equality — schema equality delegates to the list's equals.
        DatasetField name = datasetColumn("name", DataType.KEYWORD, true);
        DatasetField age = datasetColumn("age", DataType.KEYWORD, true);
        DatasetField city = datasetColumn("city", DataType.KEYWORD, true);
        ExternalSchema s1 = new ExternalSchema(List.of(name, age));
        ExternalSchema s2 = new ExternalSchema(List.of(name, age));
        ExternalSchema s3 = new ExternalSchema(List.of(name, city));
        assertEquals("same content equal", s1, s2);
        assertEquals("same content hash equal", s1.hashCode(), s2.hashCode());
        assertNotEquals("different content not equal", s1, s3);
    }

    public void testConstructorDefensiveCopy() {
        // Mutating the input list after construction must not affect the schema.
        List<DatasetField> mutable = new ArrayList<>();
        mutable.add(datasetColumn("name", DataType.KEYWORD, true));
        mutable.add(datasetColumn("age", DataType.KEYWORD, true));
        ExternalSchema s = new ExternalSchema(mutable);
        mutable.add(datasetColumn("evil", DataType.KEYWORD, true));
        assertEquals(2, s.size());
        assertFalse(s.names().contains("evil"));
    }

    public void testDataAttributesOfFiltersMetadata() {
        Attribute name = attr("name");
        Attribute age = attr("age");
        Attribute index = new MetadataAttribute(Source.EMPTY, "_index", DataType.KEYWORD, false);
        Attribute id = new MetadataAttribute(Source.EMPTY, "_id", DataType.KEYWORD, false);

        ExternalSchema filtered = ExternalSchema.dataAttributesOf(List.of(name, age, index, id));

        assertEquals("metadata attributes stripped", 2, filtered.size());
        assertEquals("relative order preserved", List.of("name", "age"), filtered.attributes().stream().map(DatasetField::name).toList());
        assertFalse(filtered.names().contains("_index"));
        assertFalse(filtered.names().contains("_id"));
    }

    public void testDataAttributesOfEmptyInput() {
        ExternalSchema filtered = ExternalSchema.dataAttributesOf(List.of());
        assertTrue(filtered.isEmpty());
    }

    public void testDataAttributesOfPureData() {
        ExternalSchema filtered = ExternalSchema.dataAttributesOf(List.of(attr("a"), attr("b")));
        assertEquals(2, filtered.size());
        assertEquals(Set.of("a", "b"), filtered.names());
    }

    public void testDataAttributesOfPureMetadata() {
        ExternalSchema filtered = ExternalSchema.dataAttributesOf(
            List.of(
                new MetadataAttribute(Source.EMPTY, "_index", DataType.KEYWORD, false),
                new MetadataAttribute(Source.EMPTY, "_id", DataType.KEYWORD, false)
            )
        );
        assertTrue("all metadata, nothing survives", filtered.isEmpty());
    }

    /**
     * Bound external metadata is a {@link ExternalMetadataAttribute}, not a {@link MetadataAttribute}.
     * The data-only view must drop it the same way, or split discovery counts the name as a
     * projected physical column.
     */
    public void testDataAttributesOfStripsExternalMetadata() {
        Attribute id = attr("id");
        Attribute filePath = new ExternalMetadataAttribute(Source.EMPTY, FileMetadataColumns.PATH, DataType.KEYWORD);
        Attribute index = new ExternalMetadataAttribute(Source.EMPTY, "_index", DataType.KEYWORD);

        ExternalSchema filtered = ExternalSchema.dataAttributesOf(List.of(id, filePath, index));

        assertEquals(1, filtered.size());
        assertEquals("id", filtered.get(0).name());
        assertFalse(filtered.names().contains(FileMetadataColumns.PATH));
        assertFalse(filtered.names().contains("_index"));
    }

    public void testDataAttributesOfExcludesPartitionColumns() {
        // Hive partition columns are appended after the data columns by the resolver. The data-only
        // view must drop them so its width matches the file-backed ColumnMapping.
        Attribute id = attr("id");
        Attribute value = attr("value");
        Attribute year = attr("year");

        ExternalSchema filtered = ExternalSchema.dataAttributesOf(List.of(id, value, year), Set.of("year"));

        assertEquals("partition column dropped", 2, filtered.size());
        assertEquals(List.of("id", "value"), filtered.attributes().stream().map(DatasetField::name).toList());
        assertFalse(filtered.names().contains("year"));
    }

    public void testDataAttributesOfExcludesVirtualAndPartitionColumns() {
        // Both classes of non-data column must be stripped together: virtual (metadata) and partition.
        Attribute id = attr("id");
        Attribute index = new MetadataAttribute(Source.EMPTY, "_index", DataType.KEYWORD, false);
        Attribute region = attr("region");
        Attribute value = attr("value");

        ExternalSchema filtered = ExternalSchema.dataAttributesOf(List.of(id, index, region, value), Set.of("region"));

        assertEquals("virtual and partition columns dropped", 2, filtered.size());
        assertEquals("relative order preserved", List.of("id", "value"), filtered.attributes().stream().map(DatasetField::name).toList());
        assertFalse(filtered.names().contains("_index"));
        assertFalse(filtered.names().contains("region"));
    }

    public void testDataAttributesOfShadowedCollisionExcludesPartition() {
        // Collision shape: a partition key 'year' shadows a same-named physical column. On the data
        // node the resolver already dropped the physical 'year' and appended the partition 'year' at
        // the tail, so the data-only view must exclude it to agree with the file-backed mapping width.
        Attribute id = attr("id");
        Attribute value = attr("value");
        Attribute yearPartition = attr("year");

        ExternalSchema filtered = ExternalSchema.dataAttributesOf(List.of(id, value, yearPartition), Set.of("year"));

        assertEquals("colliding partition column excluded", 2, filtered.size());
        assertEquals(List.of("id", "value"), filtered.attributes().stream().map(DatasetField::name).toList());
    }

    public void testDataAttributesOfSingleArgEqualsEmptyPartitionSet() {
        List<Attribute> attributes = List.of(attr("a"), attr("b"));
        assertEquals(
            "single-arg overload is the empty-partition-set case",
            ExternalSchema.dataAttributesOf(attributes),
            ExternalSchema.dataAttributesOf(attributes, Set.of())
        );
    }

    public void testDataAttributesOfEmptyPartitionSetKeepsAllData() {
        // A partition-column set that does not match any attribute name leaves the data columns intact.
        List<Attribute> attributes = List.of(attr("a"), attr("b"));
        ExternalSchema filtered = ExternalSchema.dataAttributesOf(attributes, Set.of("does_not_exist"));
        assertEquals(2, filtered.size());
        assertEquals(Set.of("a", "b"), filtered.names());
    }

    public void testWithoutPartitionColumnsEmptyInput() {
        assertTrue(ExternalSchema.withoutPartitionColumns(List.of(), Set.of("year")).isEmpty());
    }

    public void testWithoutPartitionColumnsExcludesPartitionColumns() {
        // Hive partition columns are appended after the data columns by the resolver. The data-only
        // view must drop them so its width matches the file-backed ColumnMapping.
        DatasetField id = datasetColumn("id", DataType.KEYWORD, true);
        DatasetField value = datasetColumn("value", DataType.KEYWORD, true);
        DatasetField year = datasetColumn("year", DataType.KEYWORD, true);

        ExternalSchema filtered = ExternalSchema.withoutPartitionColumns(List.of(id, value, year), Set.of("year"));

        assertEquals("partition column dropped", 2, filtered.size());
        assertEquals(List.of("id", "value"), filtered.attributes().stream().map(DatasetField::name).toList());
        assertFalse(filtered.names().contains("year"));
    }

    public void testWithoutPartitionColumnsShadowedCollision() {
        // A physical 'year' shadowed by the partition key 'year', plus the partition 'year' itself: both are dropped
        // by name, and the remaining columns keep their order.
        DatasetField id = datasetColumn("id", DataType.KEYWORD, true);
        DatasetField yearPhysical = datasetColumn("year", DataType.KEYWORD, true);
        DatasetField value = datasetColumn("value", DataType.KEYWORD, true);
        DatasetField yearPartition = datasetColumn("year", DataType.KEYWORD, true);

        ExternalSchema filtered = ExternalSchema.withoutPartitionColumns(List.of(id, yearPhysical, value, yearPartition), Set.of("year"));

        assertEquals(List.of(id, value), filtered.attributes());
    }

    public void testWithoutPartitionColumnsUnmatchedSetKeepsAllData() {
        // A partition-column set that does not match any attribute name leaves the data columns intact.
        List<DatasetField> attributes = List.of(datasetColumn("a", DataType.KEYWORD, true), datasetColumn("b", DataType.KEYWORD, true));
        ExternalSchema filtered = ExternalSchema.withoutPartitionColumns(attributes, Set.of("does_not_exist"));
        assertEquals(2, filtered.size());
        assertEquals(Set.of("a", "b"), filtered.names());
    }

    public void testFieldsOfKeepsNameTypeNullabilityAndOrder() {
        List<Attribute> attributes = List.of(
            new ReferenceAttribute(Source.EMPTY, null, "z", DataType.KEYWORD, Nullability.TRUE, null, false),
            new ReferenceAttribute(Source.EMPTY, null, "a", DataType.LONG, Nullability.FALSE, null, false)
        );
        assertEquals(
            List.of(DatasetField.value("z", DataType.KEYWORD, true), DatasetField.value("a", DataType.LONG, false)),
            ExternalSchema.fieldsOf(attributes)
        );
        assertEquals(List.of(), ExternalSchema.fieldsOf(List.of()));
    }

    /** An attribute without a nullability becomes a nullable field. */
    public void testFieldsOfMissingNullabilityIsNullable() {
        Attribute attribute = new ReferenceAttribute(Source.EMPTY, null, "a", DataType.LONG, null, null, false);
        assertEquals(List.of(DatasetField.value("a", DataType.LONG, true)), ExternalSchema.fieldsOf(List.of(attribute)));
    }

    private static ExternalSchema schema(String... names) {
        return new ExternalSchema(Arrays.stream(names).map(name -> datasetColumn(name, DataType.KEYWORD, true)).toList());
    }

    private static Attribute attr(String name) {
        return new ReferenceAttribute(Source.EMPTY, null, name, DataType.KEYWORD, Nullability.TRUE, null, false);
    }
}
