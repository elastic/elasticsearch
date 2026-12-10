/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;

import java.util.ArrayList;
import java.util.List;

/**
 * Turns the columns of a dataset's schema into the attributes a query plans with. A {@link DatasetField} describes a column
 * of the source; an attribute is that column as one query refers to it, with an id of its own. Discovery works on fields
 * and mints attributes here, so every schema attribute a dataset hands to the plan is built the same way.
 */
public final class DatasetAttributes {
    private DatasetAttributes() {}

    /**
     * A new attribute for {@code field}, with a fresh id each call. It takes the field's name, type and nullability; what a
     * field's children, collection flag or conflict mean to a query is not decided here yet.
     */
    public static Attribute mint(DatasetField field) {
        return new ReferenceAttribute(Source.EMPTY, null, field.name(), field.type(), field.nullability(), null, false);
    }

    /** One new attribute per column, in order. */
    public static List<Attribute> mint(List<DatasetField> columns) {
        List<Attribute> attributes = new ArrayList<>(columns.size());
        for (DatasetField column : columns) {
            attributes.add(mint(column));
        }
        return attributes;
    }
}
