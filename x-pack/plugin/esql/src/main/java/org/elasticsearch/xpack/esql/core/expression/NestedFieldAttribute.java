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
import java.util.SortedMap;
import java.util.TreeMap;

/**
 * The parent of an index's nested objects, as the relation gives it: a {@link FieldAttribute} that is a
 * {@link NestedAttribute}. The fields of one nested object are the children of its {@link EsField}. A rename or a copy of it
 * is a {@link NestedReferenceAttribute} with the same field.
 * <p>
 * It is written as the {@link FieldAttribute} it extends.
 */
public final class NestedFieldAttribute extends FieldAttribute implements NestedAttribute {

    public NestedFieldAttribute(
        Source source,
        @Nullable String parentName,
        @Nullable String qualifier,
        String name,
        EsField field,
        Nullability nullability,
        @Nullable NameId id,
        boolean synthetic
    ) {
        super(source, parentName, qualifier, name, field, nullability, id, synthetic);
    }

    /** The full name of the nested object in the index, which is the name of a field attribute. */
    @Override
    public String sourcePath() {
        return fieldName().string();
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
    static SortedMap<String, List<Attribute>> children(Source source, String column, String sourcePath, EsField field) {
        SortedMap<String, List<Attribute>> children = new TreeMap<>();
        int relative = sourcePath.length() + 1;
        forEachMappedField(source, sourcePath, field.children(), mapped -> {
            String path = mapped.name().substring(relative);
            String name = column + "." + path;
            Attribute child = mapped instanceof UnsupportedAttribute unsupported
                ? new UnsupportedAttribute(
                    source,
                    name,
                    unsupported.field(),
                    unsupported.hasCustomMessage() ? unsupported.unresolvedMessage() : null
                )
                : new ReferenceAttribute(source, null, name, mapped.dataType(), Nullability.TRUE, null, false);
            children.put(path, List.of(child));
        });
        return children;
    }

    @Override
    public ReferenceAttribute copy(Source source, String name, Nullability nullability, @Nullable NameId id, boolean synthetic) {
        return new NestedReferenceAttribute(source, null, name, field(), sourcePath(), nullability, id, synthetic);
    }

    @Override
    protected Attribute clone(
        Source source,
        String qualifier,
        String name,
        DataType type,
        Nullability nullability,
        NameId id,
        boolean synthetic
    ) {
        return new NestedFieldAttribute(source, parentName(), qualifier, name, field(), nullability, id, synthetic);
    }

    @Override
    protected NodeInfo<? extends Expression> info() {
        return NodeInfo.create(this, NestedFieldAttribute::new, parentName(), qualifier(), name(), field(), nullable(), id(), synthetic());
    }
}
