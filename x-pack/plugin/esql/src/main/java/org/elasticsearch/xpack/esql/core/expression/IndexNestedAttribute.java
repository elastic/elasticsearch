/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.core.expression;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.ChildTypes;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.NestedEsField;

import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.SortedMap;
import java.util.TreeMap;

/**
 * A rename or a copy of the parent of an index's nested objects: a {@link ReferenceAttribute} that is a
 * {@link NestedAttribute}. It holds the {@link NestedEsField} of the parent it was made from, and that parent's full name in
 * the index.
 * <p>
 * The parent as a relation gives it is not one of these. It stays a {@link FieldAttribute}, which is treated as final, and
 * what marks it is that its field is a {@link NestedEsField}. {@link NestedAttribute#of} gives this view of it.
 * <p>
 * It is written as the {@link ReferenceAttribute} it extends: a plan read back from the wire has that attribute, without
 * the field.
 */
public final class IndexNestedAttribute extends ReferenceAttribute implements NestedAttribute<EsField> {
    private final NestedEsField field;
    private final String fieldPath;
    private volatile SortedMap<String, List<EsField>> lazyChildFields;

    /**
     * @param fieldPath the full name of the nested object in the index, as {@code orders.items} is: an {@link EsField} is
     *                  named by its last part only, so the path is not read from the field
     */
    public IndexNestedAttribute(
        Source source,
        @Nullable String qualifier,
        String name,
        NestedEsField field,
        String fieldPath,
        Nullability nullability,
        @Nullable NameId id,
        boolean synthetic
    ) {
        super(source, qualifier, name, field.getDataType(), nullability, id, synthetic);
        this.field = field;
        this.fieldPath = fieldPath;
    }

    @Override
    public boolean isCollection() {
        return field.isCollection();
    }

    /** A copy of the parent holds its nested objects, as the parent does. A copy that holds none is a plain reference. */
    @Override
    public boolean isAlwaysNull() {
        return false;
    }

    @Override
    public SortedMap<String, List<EsField>> childFields() {
        SortedMap<String, List<EsField>> childFields = lazyChildFields;
        if (childFields == null) {
            SortedMap<String, List<EsField>> fields = new TreeMap<>();
            field.childFields().forEach((path, child) -> fields.put(path, List.of(child)));
            lazyChildFields = childFields = Collections.unmodifiableSortedMap(fields);
        }
        return childFields;
    }

    /**
     * An attribute with the type the mapping gives the field. A field of a type a query cannot use is the unsupported
     * attribute an index's column of that field is, which says why. A field whose type conflicts across indices stays a
     * {@link FieldAttribute} that holds the conflicting field, as an index's column of it does, so that a use without a cast
     * is reported with the types, see {@link FieldAttribute#flagTypeConflicts}. It is given the name of what holds the
     * field in the index, which the attribute a cast makes of a conflicting field takes its field name from, whatever the
     * query renamed the column to. A nested object below this one is an {@link IndexNestedAttribute}.
     * <p>
     * No command builds the children of an index's nested parent from here yet. What a shard loads for a child is for the
     * planning of that read, from {@link #childField} and {@link #fieldPath}.
     */
    @Override
    public Attribute attributeOf(Source source, String name, String path, EsField child) {
        if (child instanceof NestedEsField inner) {
            return new IndexNestedAttribute(source, null, name, inner, fieldPath + "." + path, Nullability.TRUE, null, false);
        }
        String parent = field.childParent(path);
        String parentPath = parent == null ? fieldPath : fieldPath + "." + parent;
        FieldAttribute mapped = FieldAttribute.ofMappedField(source, parentPath, name, child, false);
        return mapped instanceof UnsupportedAttribute || mapped.hasTypeConflicts()
            ? mapped
            : new ReferenceAttribute(source, null, name, child.getDataType(), Nullability.TRUE, null, false);
    }

    /** The field keeps its own name when the attribute is renamed. */
    @Override
    public NestedEsField field() {
        return field;
    }

    @Override
    public String fieldPath() {
        return fieldPath;
    }

    @Override
    public ChildTypes childTypes() {
        return field;
    }

    @Override
    public ReferenceAttribute asReference(Source source, String name, Nullability nullability, @Nullable NameId id, boolean synthetic) {
        return (ReferenceAttribute) clone(source, null, name, dataType(), nullability, id, synthetic);
    }

    @Override
    public Attribute withDataType(DataType type) {
        throw new UnsupportedOperationException("IndexNestedAttribute obtains its type from the contained NestedEsField.");
    }

    @Override
    protected int innerHashCode(boolean ignoreIds) {
        return Objects.hash(super.innerHashCode(ignoreIds), field, fieldPath);
    }

    @Override
    protected boolean innerEquals(Object o, boolean ignoreIds) {
        var other = (IndexNestedAttribute) o;
        return super.innerEquals(other, ignoreIds) && Objects.equals(field, other.field) && Objects.equals(fieldPath, other.fieldPath);
    }

    @Override
    protected Attribute clone(
        Source source,
        String qualifier,
        String name,
        DataType dataType,
        Nullability nullability,
        NameId id,
        boolean synthetic
    ) {
        return new IndexNestedAttribute(source, qualifier, name, field(), fieldPath(), nullability, id, synthetic);
    }

    @Override
    protected NodeInfo<ReferenceAttribute> info() {
        return NodeInfo.create(this, IndexNestedAttribute::new, qualifier(), name(), field(), fieldPath(), nullable(), id(), synthetic());
    }
}
