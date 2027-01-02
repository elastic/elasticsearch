/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.common.collection;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.IndexNestedAttribute;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.NestedAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.ChildTypes;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.NestedEsField;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * The fields of the objects of a {@link CollectionContainer}, in the order of the container's blocks. A packed collection holds
 * only values, so whoever reads one passes the schema it was written with, which the plan knows.
 * <p>
 * A child is named as in {@link ChildTypes}: by its dotted path below one object, {@code qty} or {@code dims.w}. A child of the
 * {@link DataType#NESTED} type is itself a collection, with a schema of its own, so a schema is a tree.
 * </p>
 */
public record CollectionSchema(List<Child> children) implements ChildTypes {
    /**
     * The key of the {@code _meta} of a response column whose rows hold the collections of this schema, for the {@link #tree}.
     */
    public static final String CHILDREN_METADATA = "children";

    /**
     * @throws IllegalArgumentException if two children share a name
     */
    public CollectionSchema {
        children = List.copyOf(children);
        Set<String> seen = new HashSet<>();
        for (Child child : children) {
            if (seen.add(child.name()) == false) {
                throw new IllegalArgumentException("a collection schema has more than one child [" + child.name() + "]");
            }
        }
    }

    public static CollectionSchema of(Child... children) {
        return new CollectionSchema(List.of(children));
    }

    /**
     * The schema of the value of {@code field}, the parent of nested objects: each of its child fields, of its type, in the order of
     * {@link NestedEsField#childFields}. A nested object below it and a child of the unsupported type, as one the branches of a merge
     * give different types, hold no values and are left out.
     */
    public static CollectionSchema ofValue(NestedEsField field) {
        List<Child> children = new ArrayList<>();
        for (Map.Entry<String, EsField> child : field.childFields().entrySet()) {
            DataType type = child.getValue().getDataType();
            if (type != DataType.NESTED && type != DataType.UNSUPPORTED) {
                children.add(Child.of(child.getKey(), type));
            }
        }
        return new CollectionSchema(children);
    }

    /**
     * The schema of the value of {@code column}, as {@link #ofValue(NestedEsField)} gives it, or {@code null} where the column
     * holds no value: a parent of nested objects holds one where its field carries the children it is read with.
     */
    @Nullable
    public static CollectionSchema ofValue(Attribute column) {
        if (column instanceof FieldAttribute field && field.field() instanceof NestedEsField nested) {
            return ofValue(nested);
        }
        if (column instanceof IndexNestedAttribute nested) {
            return ofValue(nested.field());
        }
        return null;
    }

    /**
     * The {@code _meta} of each of {@code columns} that holds a value, by its id: the {@link #tree} of the schema of its value under
     * {@link #CHILDREN_METADATA}, so a reader of the response knows the children of the objects it holds.
     */
    public static Map<NameId, Map<String, Object>> columnMetadata(List<Attribute> columns) {
        Map<NameId, Map<String, Object>> metadata = new HashMap<>();
        for (Attribute column : columns) {
            CollectionSchema schema = ofValue(column);
            if (schema != null) {
                metadata.put(column.id(), Map.of(CHILDREN_METADATA, schema.tree()));
            }
        }
        return metadata;
    }

    /**
     * The {@link #tree} that the {@code _meta} of a response column carries, see {@link #columnMetadata}, or {@code null} where the
     * column's values hold no collections.
     */
    @Nullable
    public static List<Map<String, Object>> treeOf(@Nullable Map<String, Object> meta) {
        if (meta == null || meta.get(CHILDREN_METADATA) instanceof List<?> == false) {
            return null;
        }
        // columnMetadata puts the tree there, and the generic map serialization of _meta keeps its lists and maps
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> tree = (List<Map<String, Object>>) meta.get(CHILDREN_METADATA);
        return tree;
    }

    /**
     * Each child as its {@code name} and {@code type}, and a {@link DataType#NESTED} child with the {@code children} of its own
     * schema, in the order of the children. A struct would be described the same way, with a type of its own.
     */
    public List<Map<String, Object>> tree() {
        List<Map<String, Object>> tree = new ArrayList<>(children.size());
        for (Child child : children) {
            Map<String, Object> node = new LinkedHashMap<>();
            node.put("name", child.name());
            node.put("type", child.type().outputType());
            if (child.schema() != null) {
                node.put(CHILDREN_METADATA, child.schema().tree());
            }
            tree.add(node);
        }
        return tree;
    }

    /**
     * The schema of the collections of {@code column}, built from its field alone, so an index and a dataset give it the same
     * way, whatever the column is named. A child is in the order of {@link NestedAttribute#children}, with the type of its
     * attribute; a path that more than one field has is {@link DataType#UNSUPPORTED}. These are the types that
     * {@code MapLike#childTypesOf} gives for the column's children. An index's nested field is sent without
     * its children, see {@link org.elasticsearch.xpack.esql.core.type.NestedEsField}, so the coordinator builds the schema.
     */
    public static CollectionSchema from(NestedAttribute<?> column) {
        List<Child> children = new ArrayList<>();
        column.children(Source.EMPTY).forEach((path, attribute) -> {
            if (attribute.dataType() == DataType.NESTED) {
                NestedAttribute<?> nested = NestedAttribute.of(attribute);
                if (nested == null) {
                    throw new IllegalStateException("the nested child [" + path + "] of [" + column.name() + "] has no field");
                }
                children.add(Child.nested(path, from(nested)));
            } else {
                children.add(Child.of(path, attribute.dataType()));
            }
        });
        return new CollectionSchema(children);
    }

    @Override
    @Nullable
    public DataType childType(String path) {
        for (Child child : children) {
            if (child.name().equals(path)) {
                return child.type();
            }
        }
        return null;
    }

    /**
     * One field of the objects.
     *
     * @param schema the schema of the objects of a {@link DataType#NESTED} child, {@code null} for any other child
     */
    public record Child(String name, DataType type, @Nullable CollectionSchema schema) {
        /**
         * @throws IllegalArgumentException if a {@link DataType#NESTED} child has no schema, or another child has one
         */
        public Child {
            Objects.requireNonNull(name, "name");
            Objects.requireNonNull(type, "type");
            if (type == DataType.NESTED && schema == null) {
                throw new IllegalArgumentException("the nested child [" + name + "] needs the schema of its elements");
            }
            if (type != DataType.NESTED && schema != null) {
                throw new IllegalArgumentException(
                    "the child [" + name + "] of type [" + type.typeName() + "] has no elements to describe"
                );
            }
        }

        /** A child that holds values of {@code type}. */
        public static Child of(String name, DataType type) {
            return new Child(name, type, null);
        }

        /** A child that holds a collection of objects of {@code schema}. */
        public static Child nested(String name, CollectionSchema schema) {
            return new Child(name, DataType.NESTED, schema);
        }
    }
}
