/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.core.expression;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.ChildTypes;
import org.elasticsearch.xpack.esql.core.type.NestedEsField;
import org.elasticsearch.xpack.esql.core.type.SchemaField;
import org.elasticsearch.xpack.esql.core.type.UnsupportedEsField;

import java.util.List;
import java.util.SortedMap;
import java.util.TreeMap;

/**
 * A column whose value has children that a schema defines, such as a dataset's list of structs or the parent of an index's
 * nested objects. It carries the field of its source, so that what is below the column stays with it when a query renames or
 * copies it.
 * <p>
 * It is an interface because having children says nothing about what else a column is. A dataset's list or map is a
 * {@link DatasetNestedAttribute}. A rename or a copy of the parent of an index's nested objects is an
 * {@link IndexNestedAttribute}; that parent as a relation gives it stays a {@link FieldAttribute} whose field is a
 * {@link NestedEsField}, and {@link #of} gives its nested view.
 * <p>
 * A source says its field and where that is, whether the column can be expanded, the fields below one element,
 * and how one of those becomes an attribute. What follows from them is the same for every source and is written here.
 *
 * @param <F> the field class of the source
 */
public sealed interface NestedAttribute<F extends SchemaField<F>> permits IndexNestedAttribute, DatasetNestedAttribute {

    /** The name of the column in the query. */
    String name();

    /** The field keeps its own name when the attribute is renamed. */
    F field();

    /**
     * Where the field is in its source: the names from the top down to it, joined by dots. It is the field's own name for a
     * column of the source, and {@code items.parts} for the list {@code parts} below an element of {@code items}, whatever
     * the query renamed either column to.
     */
    String fieldPath();

    /** What answers for the types of the children, which is the field. */
    ChildTypes childTypes();

    /** Whether the column holds elements with fields of their own, which is the column a query can expand. */
    default boolean isExpandable() {
        return field().isCollection();
    }

    /**
     * The fields below one element, by their dotted path below it: {@code qty}, and {@code dims.w} for a value inside the
     * struct {@code dims}. A list, a map or a nested object below the element is one field, and what is below it is its own.
     * A path has more than one field when two fields of the element share it.
     */
    SortedMap<String, List<F>> childFields();

    /**
     * The attribute that stands for the field at {@code path} below one element, under {@code name}. What kind of attribute
     * that is, is up to the source. A list, a map or a nested object below the element is a {@link NestedAttribute} whose
     * {@link #fieldPath} is this one's and {@code path}.
     */
    Attribute attributeOf(Source source, String name, String path, F field);

    /**
     * This column as a reference under a new name, which a rename or a copy gives, as for any column. It still carries the
     * field and where it is in the source.
     */
    ReferenceAttribute asReference(Source source, String name, Nullability nullability, @Nullable NameId id, boolean synthetic);

    /**
     * The attributes that stand for what is below one element, one for each path of {@link #childFields}, named after this
     * column: {@code i.qty} for a column a query renamed to {@code i}. What a source reads for a child is {@link #fieldPath}
     * and the child's path, not the column's name.
     * <p>
     * A path that more than one field has cannot be told apart by its name. It is an unsupported attribute that names the
     * types and says why. Each call gives new attributes.
     */
    default SortedMap<String, Attribute> children(Source source) {
        SortedMap<String, Attribute> children = new TreeMap<>();
        childFields().forEach((path, fields) -> {
            String childName = name() + "." + path;
            children.put(
                path,
                fields.size() == 1 ? attributeOf(source, childName, path, fields.getFirst()) : ambiguous(source, childName, fields)
            );
        });
        return children;
    }

    private UnsupportedAttribute ambiguous(Source source, String childName, List<F> fields) {
        List<String> types = fields.stream().map(field -> field.dataType().typeName()).distinct().sorted().toList();
        String message = "Cannot use field [" + childName + "]: [" + name() + "] has more than one field of that name";
        return new UnsupportedAttribute(source, childName, new UnsupportedEsField(childName, types), message);
    }

    /** The field at {@code path} below one element, or {@code null} when there is none or more than one. */
    @Nullable
    default F childField(String path) {
        List<F> fields = childFields().get(path);
        return fields != null && fields.size() == 1 ? fields.getFirst() : null;
    }

    /**
     * The nested view of {@code attribute}, or {@code null} when it is no nested column: the attribute itself when it is a
     * {@link NestedAttribute}, and for the parent of an index's nested objects as a relation gives it, a reference with the
     * same name, id, nullability and field, at the field's full name in the index.
     */
    @Nullable
    static NestedAttribute<?> of(Attribute attribute) {
        if (attribute instanceof NestedAttribute<?> nested) {
            return nested;
        }
        if (attribute instanceof FieldAttribute parent && parent.field() instanceof NestedEsField field) {
            return new IndexNestedAttribute(
                parent.source(),
                parent.qualifier(),
                parent.name(),
                field,
                parent.fieldName().string(),
                parent.nullable(),
                parent.id(),
                parent.synthetic()
            );
        }
        return null;
    }
}
