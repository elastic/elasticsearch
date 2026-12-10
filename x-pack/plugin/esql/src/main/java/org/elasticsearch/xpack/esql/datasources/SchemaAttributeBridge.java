/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;

import java.util.ArrayList;
import java.util.List;

/**
 * Converts schema attributes to {@link DatasetField}s while dataset schema discovery still produces attributes.
 */
public final class SchemaAttributeBridge {

    private SchemaAttributeBridge() {}

    /** The field for one schema attribute; nullable unless the attribute says {@link Nullability#FALSE}. */
    static DatasetField field(Attribute attribute) {
        return DatasetField.value(attribute.name(), attribute.dataType(), attribute.nullable() != Nullability.FALSE);
    }

    /** {@link #field} of each schema attribute, in order. */
    public static List<DatasetField> fields(List<? extends Attribute> attributes) {
        List<DatasetField> fields = new ArrayList<>(attributes.size());
        for (Attribute attribute : attributes) {
            fields.add(field(attribute));
        }
        return fields;
    }
}
