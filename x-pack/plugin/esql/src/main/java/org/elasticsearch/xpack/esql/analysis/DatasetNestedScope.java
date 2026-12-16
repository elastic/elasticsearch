/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis;

import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.NestedScopeField;
import org.elasticsearch.xpack.esql.core.type.UnsupportedEsField;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * Builds the private nested schema that {@code NESTED_ANY} binds to from a dataset's list-of-struct columns, the dataset
 * counterpart of what field caps give an indexed relation. A dataset's own list column stays an unsupported column of the query.
 */
final class DatasetNestedScope {
    private DatasetNestedScope() {}

    /**
     * The private schema attributes of each list of structs among {@code schema} whose column is in {@code columns}, or none when
     * the schema has no such list. A list whose element is not a struct has no fields to read, so it gets no scope.
     */
    static List<Attribute> attributes(Source source, List<DatasetField> schema, Set<String> columns) {
        Map<String, EsField> collections = new TreeMap<>();
        for (DatasetField field : schema) {
            DatasetField element = field.element();
            if (element != null && element.kind() == DatasetField.Kind.STRUCT && columns.contains(field.name())) {
                collections.put(
                    field.name(),
                    new NestedScopeField(
                        field.name(),
                        DataType.SOURCE,
                        children(field.name(), element.children()),
                        field.name(),
                        NestedScopeField.Kind.COLLECTION,
                        null,
                        null
                    )
                );
            }
        }
        if (collections.isEmpty()) {
            return List.of();
        }
        EsField namespace = new EsField(NestedScopeField.NAMESPACE, DataType.OBJECT, collections, false, EsField.TimeSeriesFieldType.NONE);
        return Analyzer.mappingAsAttributes(source, Map.of(NestedScopeField.NAMESPACE, namespace));
    }

    private static Map<String, EsField> children(String path, Map<String, DatasetField> fields) {
        Map<String, EsField> children = new TreeMap<>();
        for (DatasetField field : fields.values()) {
            children.put(field.name(), child(path, field));
        }
        return children;
    }

    private static NestedScopeField child(String path, DatasetField field) {
        return switch (field.kind()) {
            case STRUCT -> new NestedScopeField(
                field.name(),
                DataType.OBJECT,
                children(path, field.children()),
                path,
                NestedScopeField.Kind.OBJECT,
                null,
                null
            );
            case VALUE -> value(path, field, field.dataType() == DataType.UNSUPPORTED ? unsupported(field, "unsupported") : leaf(field));
            case LIST -> value(path, field, unsupported(field, "list"));
            case MAP -> value(path, field, unsupported(field, "map"));
        };
    }

    private static EsField leaf(DatasetField field) {
        return new EsField(field.name(), field.dataType(), Map.of(), true, EsField.TimeSeriesFieldType.NONE);
    }

    private static UnsupportedEsField unsupported(DatasetField field, String originalType) {
        return new UnsupportedEsField(field.name(), List.of(originalType));
    }

    private static NestedScopeField value(String path, DatasetField field, EsField leaf) {
        return new NestedScopeField(field.name(), leaf.getDataType(), Map.of(), path, NestedScopeField.Kind.VALUE, null, leaf);
    }
}
