/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;

public class ExternalSchemaTests extends ESTestCase {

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
        for (Attribute attr : s) {
            sb.append(attr.name()).append(',');
        }
        assertEquals("a,b,c,", sb.toString());
    }

    public void testEqualityIsByNameTypeAndNullability() {
        // Each attr(...) call makes a new id: schemas of the same columns are equal whatever their attributes' ids.
        ExternalSchema s1 = new ExternalSchema(List.of(attr("name"), attr("age")));
        ExternalSchema s2 = new ExternalSchema(List.of(attr("name"), attr("age")));
        assertEquals("same columns equal", s1, s2);
        assertEquals("same columns hash equal", s1.hashCode(), s2.hashCode());
        assertNotEquals("different name", s1, new ExternalSchema(List.of(attr("name"), attr("city"))));
        assertNotEquals("different order", s1, new ExternalSchema(List.of(attr("age"), attr("name"))));
        Attribute ageLong = new ReferenceAttribute(Source.EMPTY, null, "age", DataType.LONG, Nullability.TRUE, null, false);
        assertNotEquals("different type", s1, new ExternalSchema(List.of(attr("name"), ageLong)));
        Attribute ageNonNull = new ReferenceAttribute(Source.EMPTY, null, "age", DataType.KEYWORD, Nullability.FALSE, null, false);
        assertNotEquals("different nullability", s1, new ExternalSchema(List.of(attr("name"), ageNonNull)));
    }

    public void testConstructorDefensiveCopy() {
        // Mutating the input list after construction must not affect the schema.
        List<Attribute> mutable = new ArrayList<>();
        mutable.add(attr("name"));
        mutable.add(attr("age"));
        ExternalSchema s = new ExternalSchema(mutable);
        mutable.add(attr("evil"));
        assertEquals(2, s.size());
        assertFalse(s.names().contains("evil"));
    }

    public void testWithoutPartitionColumnsEmptyInput() {
        assertTrue(ExternalSchema.withoutPartitionColumns(List.of(), Set.of("year")).isEmpty());
    }

    public void testWithoutPartitionColumnsExcludesPartitionColumns() {
        // Hive partition columns are appended after the data columns by the resolver. The data-only
        // view must drop them so its width matches the file-backed ColumnMapping.
        Attribute id = attr("id");
        Attribute value = attr("value");
        Attribute year = attr("year");

        ExternalSchema filtered = ExternalSchema.withoutPartitionColumns(List.of(id, value, year), Set.of("year"));

        assertEquals("partition column dropped", 2, filtered.size());
        assertEquals(List.of("id", "value"), filtered.attributes().stream().map(Attribute::name).toList());
        assertFalse(filtered.names().contains("year"));
    }

    public void testWithoutPartitionColumnsShadowedCollision() {
        // Collision shape: a partition key 'year' shadows a same-named physical column. On the data
        // node the resolver already dropped the physical 'year' and appended the partition 'year' at
        // the tail, so the data-only view must exclude it to agree with the file-backed mapping width.
        Attribute id = attr("id");
        Attribute value = attr("value");
        Attribute yearPartition = attr("year");

        ExternalSchema filtered = ExternalSchema.withoutPartitionColumns(List.of(id, value, yearPartition), Set.of("year"));

        assertEquals("colliding partition column excluded", 2, filtered.size());
        assertEquals(List.of("id", "value"), filtered.attributes().stream().map(Attribute::name).toList());
    }

    public void testWithoutPartitionColumnsUnmatchedSetKeepsAllData() {
        // A partition-column set that does not match any attribute name leaves the data columns intact.
        List<Attribute> attributes = List.of(attr("a"), attr("b"));
        ExternalSchema filtered = ExternalSchema.withoutPartitionColumns(attributes, Set.of("does_not_exist"));
        assertEquals(2, filtered.size());
        assertEquals(Set.of("a", "b"), filtered.names());
    }

    /** By name only: a virtual column is the planner's to drop, before it ever reaches a schema. */
    public void testWithoutPartitionColumnsKeepsVirtualColumns() {
        Attribute index = new MetadataAttribute(Source.EMPTY, "_index", DataType.KEYWORD, false);
        ExternalSchema filtered = ExternalSchema.withoutPartitionColumns(List.of(attr("a"), index), Set.of());
        assertEquals(Set.of("a", "_index"), filtered.names());
    }

    private static ExternalSchema schema(String... names) {
        return new ExternalSchema(Arrays.stream(names).<Attribute>map(ExternalSchemaTests::attr).toList());
    }

    private static Attribute attr(String name) {
        return new ReferenceAttribute(Source.EMPTY, null, name, DataType.KEYWORD, Nullability.TRUE, null, false);
    }
}
