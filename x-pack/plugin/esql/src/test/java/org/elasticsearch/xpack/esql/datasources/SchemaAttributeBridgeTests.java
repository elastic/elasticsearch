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
}
