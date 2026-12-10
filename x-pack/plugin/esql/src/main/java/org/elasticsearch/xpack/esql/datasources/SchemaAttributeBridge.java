/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.analysis.Analyzer;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;

import java.util.List;

/**
 * Temporary conversions between schema attributes and DatasetFields, used only until dataset schema discovery stops using
 * attributes; deleted by the rename. A field is nullable unless the attribute says {@link Nullability#FALSE}: an attribute
 * that carries no nullability becomes a nullable field, never a non-null one. Each conversion delegates to the permanent
 * one: {@link AsyncExternalSourceOperatorFactory#readFields} from attributes, {@link Analyzer#datasetFieldsAsAttributes}
 * to attributes.
 */
public final class SchemaAttributeBridge {

    private SchemaAttributeBridge() {}

    /** The field for one schema attribute: its name, type and nullability. */
    public static DatasetField field(Attribute attribute) {
        return AsyncExternalSourceOperatorFactory.readField(attribute);
    }

    /** {@link #field} of each schema attribute, in order. */
    public static List<DatasetField> fields(List<? extends Attribute> attributes) {
        return AsyncExternalSourceOperatorFactory.readFields(attributes);
    }

    /**
     * Whether two schemas hold the same columns, by each column's {@link #field}: name, type and nullability, not attribute
     * id. Both {@code null} counts as equal.
     */
    public static boolean sameColumns(@Nullable List<? extends Attribute> a, @Nullable List<? extends Attribute> b) {
        if (a == b) {
            return true;
        }
        if (a == null || b == null || a.size() != b.size()) {
            return false;
        }
        for (int i = 0; i < a.size(); i++) {
            if (field(a.get(i)).equals(field(b.get(i))) == false) {
                return false;
            }
        }
        return true;
    }

    /** A hash consistent with {@link #sameColumns}: the hash of the schema's fields as a list, or 0 for {@code null}. */
    public static int columnsHashCode(@Nullable List<? extends Attribute> attributes) {
        if (attributes == null) {
            return 0;
        }
        int hash = 1;
        for (Attribute attribute : attributes) {
            hash = 31 * hash + field(attribute).hashCode();
        }
        return hash;
    }

    /**
     * The schema attribute for one field, with an id of its own. Never synthetic: a schema column is one a query can name,
     * and name resolution skips synthetic attributes.
     */
    public static Attribute attribute(DatasetField field) {
        return Analyzer.datasetFieldsAsAttributes(Source.EMPTY, List.of(field)).getFirst();
    }

    /** {@link #attribute} of each field, in order. */
    public static List<Attribute> attributes(List<DatasetField> fields) {
        return Analyzer.datasetFieldsAsAttributes(Source.EMPTY, fields);
    }
}
