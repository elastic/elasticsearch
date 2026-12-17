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
import org.elasticsearch.xpack.esql.core.type.NestedEsField;
import org.elasticsearch.xpack.esql.core.type.UnsupportedEsField;

import java.util.Objects;

/**
 * A copy of the column of a nested collection, made by an {@code EVAL} or a {@code RENAME}. It carries the path of the mapped nested
 * object and the field of that column, which carries the children while the plan is analyzed, see {@link NestedEsField}. So the
 * collection and its children are read from the column wherever it was copied to, as from the mapped column itself.
 * <p>
 * It is written as the {@link ReferenceAttribute} it extends: a plan read back from the wire has that attribute, without the
 * collection.
 */
public final class NestedCollectionAttribute extends ReferenceAttribute {
    private final String path;
    private final EsField field;

    public NestedCollectionAttribute(
        Source source,
        @Nullable String qualifier,
        String name,
        String path,
        EsField field,
        Nullability nullability,
        @Nullable NameId id,
        boolean synthetic
    ) {
        super(source, qualifier, name, field.getDataType(), nullability, id, synthetic);
        this.path = path;
        this.field = field;
    }

    /**
     * The copy {@code name} of {@code column} if that is the column of a nested collection: the mapped column of a nested object or a
     * copy of one. {@code null} for any other column.
     */
    @Nullable
    static NestedCollectionAttribute copyOf(
        Expression column,
        Source source,
        String name,
        Nullability nullability,
        NameId id,
        boolean synthetic
    ) {
        String path;
        EsField field;
        if (column instanceof NestedCollectionAttribute copy) {
            path = copy.path;
            field = copy.field;
        } else if (column instanceof FieldAttribute mapped && mapped.dataType() == DataType.NESTED) {
            path = mapped.name();
            field = mapped.field();
        } else {
            return null;
        }
        return new NestedCollectionAttribute(source, null, name, path, field, nullability, id, synthetic);
    }

    /**
     * Whether {@code column} is the mapped column of a nested object. Where a node does not know the nested type yet, field discovery
     * gives that column as an unsupported field of the original type nested.
     */
    public static boolean isMappedCollection(Expression column) {
        if (column instanceof UnsupportedAttribute unsupported) {
            return unsupported.field() instanceof UnsupportedEsField field && field.getOriginalTypes().contains(DataType.NESTED.esType());
        }
        return column instanceof FieldAttribute field && field.dataType() == DataType.NESTED;
    }

    /** The path of the mapped nested object, which stays when the column is copied or renamed. */
    public String path() {
        return path;
    }

    /** The field of the mapped column: while the plan is analyzed, a {@link NestedEsField} that carries the children. */
    public EsField field() {
        return field;
    }

    @Override
    public Attribute withDataType(DataType type) {
        throw new UnsupportedOperationException("NestedCollectionAttribute obtains its type from the field of its collection.");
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
        return new NestedCollectionAttribute(source, qualifier, name, path, field, nullability, id, synthetic);
    }

    @Override
    protected NodeInfo<ReferenceAttribute> info() {
        return NodeInfo.create(this, NestedCollectionAttribute::new, qualifier(), name(), path, field, nullable(), id(), synthetic());
    }

    @Override
    protected int innerHashCode(boolean ignoreIds) {
        return Objects.hash(super.innerHashCode(ignoreIds), path, field);
    }

    @Override
    protected boolean innerEquals(Object o, boolean ignoreIds) {
        var other = (NestedCollectionAttribute) o;
        return super.innerEquals(other, ignoreIds) && path.equals(other.path) && Objects.equals(field, other.field);
    }
}
