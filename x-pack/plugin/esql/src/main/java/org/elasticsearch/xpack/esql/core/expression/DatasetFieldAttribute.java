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
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.SortedMap;
import java.util.TreeMap;

/**
 * A dataset column that is a list or a map: the {@link NestedAttribute} whose field is a {@link DatasetField}.
 */
public final class DatasetFieldAttribute extends ReferenceAttribute implements NestedAttribute {
    private final DatasetField field;
    private final String sourcePath;

    public DatasetFieldAttribute(
        Source source,
        @Nullable String qualifier,
        String name,
        DatasetField field,
        String sourcePath,
        Nullability nullability,
        @Nullable NameId id,
        boolean synthetic
    ) {
        super(source, qualifier, name, field.dataType(), nullability, id, synthetic);
        this.field = field;
        this.sourcePath = sourcePath;
        assert field.kind() == DatasetField.Kind.LIST || field.kind() == DatasetField.Kind.MAP : field;
    }

    /**
     * The column a query plans with for a field of a dataset's schema. A list or a map carries its field. It is not synthetic:
     * a dataset's columns are user-addressable, and name resolution skips synthetic attributes.
     */
    public static ReferenceAttribute column(Source source, DatasetField field) {
        return column(source, field, field.name(), field.name());
    }

    /** The nullability of the column {@link #column} builds for a field. */
    public static Nullability nullability(DatasetField field) {
        return field.nullable() ? Nullability.TRUE : Nullability.FALSE;
    }

    private static ReferenceAttribute column(Source source, DatasetField field, String name, String sourcePath) {
        Nullability nullability = nullability(field);
        return switch (field.kind()) {
            case VALUE, STRUCT -> new ReferenceAttribute(source, null, name, field.dataType(), nullability, null, false);
            case LIST, MAP -> new DatasetFieldAttribute(source, null, name, field, sourcePath, nullability, null, false);
        };
    }

    /**
     * A list of structs has children. A list of values or of lists, and a map, have none. A list or a map below the element is
     * a {@link DatasetFieldAttribute} whose {@link #sourcePath} starts with this one's, so it gives its own children the same way.
     */
    @Override
    public SortedMap<String, List<Attribute>> children(Source source) {
        SortedMap<String, List<Attribute>> children = new TreeMap<>();
        DatasetField element = field().element();
        if (element == null || element.kind() != DatasetField.Kind.STRUCT) {
            return children;
        }
        element.leaves().forEach((path, fields) -> {
            List<Attribute> columns = new ArrayList<>(fields.size());
            for (DatasetField leaf : fields) {
                // Nullable whatever the field says: a row whose list has no elements has no value for it
                columns.add(column(source, leaf.withNullability(true), name() + "." + path, sourcePath() + "." + path));
            }
            children.put(path, columns);
        });
        return children;
    }

    /** The field keeps its own name when the attribute is renamed. */
    @Override
    public DatasetField field() {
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
        var other = (DatasetFieldAttribute) o;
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
        return new DatasetFieldAttribute(source, qualifier, name, field(), sourcePath(), nullability, id, synthetic);
    }

    @Override
    protected NodeInfo<ReferenceAttribute> info() {
        return NodeInfo.create(this, DatasetFieldAttribute::new, qualifier(), name(), field(), sourcePath(), nullable(), id(), synthetic());
    }
}
