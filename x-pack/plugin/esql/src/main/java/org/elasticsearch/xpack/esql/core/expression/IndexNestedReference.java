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
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;

import java.util.List;
import java.util.Objects;
import java.util.SortedMap;
import java.util.TreeMap;

/**
 * A rename or a copy of the parent of an index's nested objects: a {@link ReferenceAttribute} that is a
 * {@link NestedAttribute}. It holds the {@link EsField} of the parent it was made from, and that parent's full name in the
 * index.
 * <p>
 * The parent as a relation gives it is not one of these. It stays a {@link FieldAttribute}, which is treated as final, and
 * what marks it as the parent of nested objects is its field. {@link #children(Source, String, String, EsField)} gives the
 * children of either.
 * <p>
 * It is written as the {@link ReferenceAttribute} it extends: a plan read back from the wire has that attribute, without
 * the field.
 */
public final class IndexNestedReference extends ReferenceAttribute implements NestedAttribute {
    private final EsField field;
    private final String sourcePath;

    /**
     * @param sourcePath the full name of the nested object in the index, as {@code orders.items} is: an {@link EsField} is
     *                   named by its last part only, so the path is not read from the field
     */
    public IndexNestedReference(
        Source source,
        @Nullable String qualifier,
        String name,
        EsField field,
        String sourcePath,
        Nullability nullability,
        @Nullable NameId id,
        boolean synthetic
    ) {
        super(source, qualifier, name, field.getDataType(), nullability, id, synthetic);
        this.field = field;
        this.sourcePath = sourcePath;
    }

    @Override
    public SortedMap<String, List<Attribute>> children(Source source) {
        return children(source, name(), sourcePath(), field());
    }

    /**
     * One column for each field of the nested object at {@code sourcePath}, named after the column {@code column} and typed
     * as the columns of an index are, see {@link FieldAttribute#forEachMappedField}: a small number is widened and an
     * unsupported type is an unsupported attribute. A nested object below another is not told apart from the other fields.
     * <p>
     * A column says what a child is called and what type it has, not how it is read: the field to load for the child at a
     * path is {@code sourcePath} and that path, whatever the query renamed the column to.
     */
    public static SortedMap<String, List<Attribute>> children(Source source, String column, String sourcePath, EsField field) {
        SortedMap<String, List<Attribute>> children = new TreeMap<>();
        int relative = sourcePath.length() + 1;
        FieldAttribute.forEachMappedField(source, sourcePath, field.children(), mapped -> {
            String path = mapped.name().substring(relative);
            String name = column + "." + path;
            // An unsupported child keeps what the mapping said of it, under the child's name
            Attribute child = mapped instanceof UnsupportedAttribute unsupported
                ? unsupported.withName(name)
                : new ReferenceAttribute(source, null, name, mapped.dataType(), Nullability.TRUE, null, false);
            children.put(path, List.of(child));
        });
        return children;
    }

    /** The field keeps its own name when the attribute is renamed. */
    @Override
    public EsField field() {
        return field;
    }

    @Override
    public String sourcePath() {
        return sourcePath;
    }

    @Override
    public ReferenceAttribute copy(Source source, String name, Nullability nullability, @Nullable NameId id, boolean synthetic) {
        return (ReferenceAttribute) clone(source, null, name, dataType(), nullability, id, synthetic);
    }

    @Override
    public Attribute withDataType(DataType type) {
        throw new UnsupportedOperationException(
            getClass().getSimpleName() + " obtains its type from the contained " + field.getClass().getSimpleName() + "."
        );
    }

    @Override
    protected int innerHashCode(boolean ignoreIds) {
        return Objects.hash(super.innerHashCode(ignoreIds), field, sourcePath);
    }

    @Override
    protected boolean innerEquals(Object o, boolean ignoreIds) {
        var other = (IndexNestedReference) o;
        return super.innerEquals(other, ignoreIds) && Objects.equals(field, other.field) && Objects.equals(sourcePath, other.sourcePath);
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
        return new IndexNestedReference(source, qualifier, name, field(), sourcePath(), nullability, id, synthetic);
    }

    @Override
    protected NodeInfo<ReferenceAttribute> info() {
        return NodeInfo.create(this, IndexNestedReference::new, qualifier(), name(), field(), sourcePath(), nullable(), id(), synthetic());
    }
}
