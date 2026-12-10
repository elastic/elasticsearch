/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;

import java.util.List;

import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;

public class SchemaAttributeBridgeTests extends ESTestCase {

    private static Attribute attribute(String name, DataType type, Nullability nullability) {
        return new ReferenceAttribute(Source.EMPTY, null, name, type, nullability, null, false);
    }

    public void testFieldKeepsNameTypeAndNullability() {
        assertThat(
            SchemaAttributeBridge.field(attribute("a", DataType.KEYWORD, Nullability.TRUE)),
            equalTo(DatasetField.value("a", DataType.KEYWORD, true))
        );
        assertThat(
            SchemaAttributeBridge.field(attribute("b", DataType.LONG, Nullability.FALSE)),
            equalTo(DatasetField.value("b", DataType.LONG, false))
        );
    }

    /** An attribute without a nullability becomes nullable: a field claims never-null only where the attribute does. */
    public void testMissingNullabilityIsNullable() {
        assertTrue(SchemaAttributeBridge.field(attribute("a", DataType.LONG, null)).nullable());
    }

    public void testFieldsKeepOrder() {
        List<Attribute> attributes = List.of(
            attribute("z", DataType.KEYWORD, Nullability.TRUE),
            attribute("a", DataType.LONG, Nullability.FALSE),
            attribute("m", DataType.DOUBLE, null)
        );
        assertThat(
            SchemaAttributeBridge.fields(attributes),
            equalTo(
                List.of(
                    DatasetField.value("z", DataType.KEYWORD, true),
                    DatasetField.value("a", DataType.LONG, false),
                    DatasetField.value("m", DataType.DOUBLE, true)
                )
            )
        );
        assertThat(SchemaAttributeBridge.fields(List.of()), empty());
    }

    public void testAttributeKeepsNameTypeAndNullability() {
        Attribute nullable = SchemaAttributeBridge.attribute(DatasetField.value("a", DataType.KEYWORD, true));
        Attribute nonNull = SchemaAttributeBridge.attribute(DatasetField.value("b", DataType.LONG, false));

        assertThat(nullable, instanceOf(ReferenceAttribute.class));
        assertThat(nullable.name(), equalTo("a"));
        assertThat(nullable.dataType(), equalTo(DataType.KEYWORD));
        assertThat(nullable.nullable(), equalTo(Nullability.TRUE));
        assertThat(nonNull.nullable(), equalTo(Nullability.FALSE));
        assertFalse("a schema column is one a query can name", nonNull.synthetic());
    }

    /** Each call makes attributes with ids of their own, in the fields' order. */
    public void testAttributesKeepOrderWithFreshIds() {
        List<DatasetField> fields = List.of(DatasetField.value("z", DataType.KEYWORD, true), DatasetField.value("a", DataType.LONG, false));

        List<Attribute> first = SchemaAttributeBridge.attributes(fields);
        List<Attribute> second = SchemaAttributeBridge.attributes(fields);

        assertThat(first.stream().map(Attribute::name).toList(), equalTo(List.of("z", "a")));
        for (int i = 0; i < first.size(); i++) {
            assertNotEquals(first.get(i).id(), second.get(i).id());
        }
        assertThat(SchemaAttributeBridge.fields(first), equalTo(fields));
        assertThat(SchemaAttributeBridge.attributes(List.of()), empty());
    }

    /** Two schemas compare by each column's name, type and nullability, never by attribute id. */
    public void testSameColumns() {
        List<Attribute> a = List.of(attribute("id", DataType.LONG, Nullability.FALSE), attribute("n", DataType.KEYWORD, Nullability.TRUE));
        List<Attribute> sameColumnsOtherIds = List.of(
            attribute("id", DataType.LONG, Nullability.FALSE),
            attribute("n", DataType.KEYWORD, null)
        );

        assertTrue(SchemaAttributeBridge.sameColumns(a, a));
        assertTrue(SchemaAttributeBridge.sameColumns(a, sameColumnsOtherIds));
        assertThat(SchemaAttributeBridge.columnsHashCode(a), equalTo(SchemaAttributeBridge.columnsHashCode(sameColumnsOtherIds)));
        assertThat(SchemaAttributeBridge.columnsHashCode(a), equalTo(SchemaAttributeBridge.fields(a).hashCode()));

        assertFalse(SchemaAttributeBridge.sameColumns(a, List.of(a.get(0))));
        assertFalse(SchemaAttributeBridge.sameColumns(a, List.of(a.get(0), attribute("n", DataType.KEYWORD, Nullability.FALSE))));
        assertFalse(SchemaAttributeBridge.sameColumns(a, List.of(a.get(0), attribute("n", DataType.TEXT, Nullability.TRUE))));
        assertFalse(SchemaAttributeBridge.sameColumns(a, List.of(a.get(0), attribute("m", DataType.KEYWORD, Nullability.TRUE))));

        assertTrue(SchemaAttributeBridge.sameColumns(null, null));
        assertFalse(SchemaAttributeBridge.sameColumns(a, null));
        assertFalse(SchemaAttributeBridge.sameColumns(null, a));
        assertThat(SchemaAttributeBridge.columnsHashCode(null), equalTo(0));
    }
}
