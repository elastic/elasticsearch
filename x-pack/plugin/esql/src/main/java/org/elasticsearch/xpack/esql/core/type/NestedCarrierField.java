/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.core.type;

import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;

import java.util.Map;
import java.util.Objects;

/**
 * One of the element columns a dataset's reader carries beside its rows for a {@code NESTED_EXPAND} of the collection
 * at {@link #path()}. The scan carries them to the expansion as an index's scan carries {@code _doc}. It exists only in
 * the local physical plan of the node that reads, so it is never serialized.
 */
public final class NestedCarrierField extends EsField {

    /** Which block of a collection's element columns this is; see {@code NestedElementColumns}. */
    public enum Role {
        /** Each row's number of elements; {@link DataType#INTEGER}. */
        ELEMENTS,
        /** One leaf's values across the row's elements; the leaf's type. */
        VALUES,
        /** How many values each element has of one leaf; {@link DataType#INTEGER}. */
        COUNTS
    }

    private final String path;
    @Nullable
    private final String leaf;
    private final Role role;

    /**
     * @param path the collection's name in the files
     * @param leaf the leaf, relative to {@code path}, for {@link Role#VALUES} and {@link Role#COUNTS}; {@code null} for
     *             {@link Role#ELEMENTS}
     */
    public NestedCarrierField(String name, DataType type, String path, @Nullable String leaf, Role role) {
        super(name, type, Map.of(), false, TimeSeriesFieldType.NONE);
        if ((leaf == null) != (role == Role.ELEMENTS)) {
            throw new IllegalArgumentException("only the [" + Role.ELEMENTS + "] column of [" + path + "] has no leaf");
        }
        this.path = path;
        this.leaf = leaf;
        this.role = role;
    }

    /** The element column {@code attribute} is, or {@code null} when it is none. */
    @Nullable
    public static NestedCarrierField of(Attribute attribute) {
        return attribute instanceof FieldAttribute field && field.field() instanceof NestedCarrierField carrier ? carrier : null;
    }

    public String path() {
        return path;
    }

    @Nullable
    public String leaf() {
        return leaf;
    }

    public Role role() {
        return role;
    }

    @Override
    public EsField withProperties(Map<String, EsField> properties) {
        if (properties.isEmpty() == false) {
            throw new IllegalArgumentException("nested element column [" + getName() + "] has no properties");
        }
        return this;
    }

    @Override
    public EsField withDataType(DataType esDataType) {
        return esDataType == getDataType() ? this : new NestedCarrierField(getName(), esDataType, path, leaf, role);
    }

    @Override
    public void writeTo(StreamOutput out) {
        throw new UnsupportedOperationException("nested element columns exist only in the plan of the node that reads them");
    }

    @Override
    public boolean equals(Object obj) {
        if (super.equals(obj) == false) {
            return false;
        }
        NestedCarrierField other = (NestedCarrierField) obj;
        return path.equals(other.path) && Objects.equals(leaf, other.leaf) && role == other.role;
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), path, leaf, role);
    }
}
