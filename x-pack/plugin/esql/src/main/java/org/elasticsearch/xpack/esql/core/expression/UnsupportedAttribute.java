/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.core.expression;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.capabilities.Unresolvable;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.NodeStringMapper;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.UnsupportedEsField;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamInput;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamOutput;

import java.io.IOException;
import java.util.List;
import java.util.Objects;

/**
 * Unsupported attribute that has been found yet cannot be used except in special conditions (currently only in projections to allow it to
 * flow through the engine).
 * As such the field is marked as unresolved (so the verifier can pick up its usage outside project).
 */
public final class UnsupportedAttribute extends FieldAttribute implements Unresolvable {
    public static final NamedWriteableRegistry.Entry ENTRY = new NamedWriteableRegistry.Entry(
        Attribute.class,
        "UnsupportedAttribute",
        UnsupportedAttribute::readFrom
    );
    public static final NamedWriteableRegistry.Entry NAMED_EXPRESSION_ENTRY = new NamedWriteableRegistry.Entry(
        NamedExpression.class,
        ENTRY.name,
        UnsupportedAttribute::readFrom
    );
    public static final NamedWriteableRegistry.Entry EXPRESSION_ENTRY = new NamedWriteableRegistry.Entry(
        Expression.class,
        ENTRY.name,
        UnsupportedAttribute::readFrom
    );

    public static final TransportVersion ESQL_UNSUPPORTED_ATTRIBUTE_ALWAYS_NULL = TransportVersion.fromName(
        "esql_unsupported_attribute_always_null"
    );

    private final boolean hasCustomMessage; // TODO remove me and just use message != null?
    private final String message;
    private final boolean alwaysNull;

    private static String errorMessage(String name, UnsupportedEsField field) {
        return "Cannot use field [" + name + "] with unsupported type [" + String.join(",", field.getOriginalTypes()) + "]";
    }

    public UnsupportedAttribute(Source source, String name, UnsupportedEsField field) {
        this(source, name, field, null);
    }

    public UnsupportedAttribute(Source source, String name, UnsupportedEsField field, @Nullable String customMessage) {
        this(source, name, field, customMessage, null);
    }

    public UnsupportedAttribute(Source source, String name, UnsupportedEsField field, @Nullable String customMessage, @Nullable NameId id) {
        this(source, null, name, field, customMessage, id);
    }

    public UnsupportedAttribute(
        Source source,
        @Nullable String qualifier,
        String name,
        UnsupportedEsField field,
        @Nullable String customMessage,
        @Nullable NameId id
    ) {
        this(source, qualifier, name, field, customMessage, id, false);
    }

    public UnsupportedAttribute(
        Source source,
        @Nullable String qualifier,
        String name,
        UnsupportedEsField field,
        @Nullable String customMessage,
        @Nullable NameId id,
        boolean alwaysNull
    ) {
        super(source, null, qualifier, name, field, Nullability.TRUE, id, false);
        this.hasCustomMessage = customMessage != null;
        this.message = customMessage == null ? errorMessage(name(), field) : customMessage;
        this.alwaysNull = alwaysNull;
    }

    /**
     * A field of a type ES|QL does not support. Its values are never read, so it is {@link #isAlwaysNull() always null}.
     */
    public static UnsupportedAttribute ofUnsupportedType(Source source, String name, UnsupportedEsField field) {
        return new UnsupportedAttribute(source, null, name, field, null, null, true);
    }

    private static UnsupportedAttribute innerReadFrom(StreamInput in) throws IOException {
        Source source = Source.readFrom((PlanStreamInput) in);
        String qualifier = readQualifier((PlanStreamInput) in, in.getTransportVersion());
        String name = ((PlanStreamInput) in).readCachedString();
        UnsupportedEsField field = EsField.readFrom(in);
        String message = in.readOptionalString();
        NameId id = NameId.readFrom((PlanStreamInput) in);
        boolean alwaysNull = in.getTransportVersion().supports(ESQL_UNSUPPORTED_ATTRIBUTE_ALWAYS_NULL) && in.readBoolean();

        return new UnsupportedAttribute(source, qualifier, name, field, message, id, alwaysNull);
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        if (((PlanStreamOutput) out).writeAttributeCacheHeader(this)) {
            Source.EMPTY.writeTo(out);
            checkAndSerializeQualifier((PlanStreamOutput) out, out.getTransportVersion());
            ((PlanStreamOutput) out).writeCachedString(name());
            field().writeTo(out);
            out.writeOptionalString(hasCustomMessage ? message : null);
            id().writeTo(out);
            if (out.getTransportVersion().supports(ESQL_UNSUPPORTED_ATTRIBUTE_ALWAYS_NULL)) {
                out.writeBoolean(alwaysNull);
            }
        }
    }

    public static UnsupportedAttribute readFrom(StreamInput in) throws IOException {
        return ((PlanStreamInput) in).readAttributeWithCache(UnsupportedAttribute::innerReadFrom);
    }

    @Override
    public String getWriteableName() {
        return ENTRY.name;
    }

    @Override
    public boolean resolved() {
        return false;
    }

    @Override
    public UnsupportedEsField field() {
        return (UnsupportedEsField) super.field();
    }

    @Override
    public FieldName fieldName() {
        FieldName fieldName = lazyFieldName;
        if (fieldName == null) {
            // The super fieldName uses parents to compute the path; this class ignores parents, so we need to rely on the name instead.
            // Using field().getName() would be wrong: for subfields like parent.subfield that would return only the last part, subfield.
            fieldName = new FieldName(name());
            lazyFieldName = fieldName;
        }
        return fieldName;
    }

    @Override
    protected NodeInfo<FieldAttribute> info() {
        return NodeInfo.create(
            this,
            UnsupportedAttribute::new,
            qualifier(),
            name(),
            field(),
            hasCustomMessage ? message : null,
            id(),
            alwaysNull
        );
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
        return new UnsupportedAttribute(source, qualifier, name, field(), hasCustomMessage ? message : null, id, alwaysNull);
    }

    protected String label() {
        return "!";
    }

    @Override
    public void nodeString(StringBuilder sb, NodeStringFormat format, NodeStringMapper mapper) {
        sb.append('!');
        if (qualifier() != null) {
            sb.append(mapper.column(qualifier())).append('.');
        }
        sb.append(mapper.column(name()));
    }

    @Override
    public String unresolvedMessage() {
        return message;
    }

    public boolean hasCustomMessage() {
        return hasCustomMessage;
    }

    /**
     * Whether this column is {@code null} in every row, so it cannot tell rows apart. Only set where that is known: a field of a
     * type ES|QL does not support, a column the {@code EQL} command cannot extract, and a merge whose inputs either have such a
     * column or lack the column. Any other unsupported column, such as a type conflict between subqueries, may hold values, and
     * is {@code false} by default.
     */
    public boolean isAlwaysNull() {
        return alwaysNull;
    }

    /**
     * This column with {@link #isAlwaysNull()} set to {@code alwaysNull}, or this instance when it is already set that way.
     */
    public UnsupportedAttribute withAlwaysNull(boolean alwaysNull) {
        if (alwaysNull == this.alwaysNull) {
            return this;
        }
        return new UnsupportedAttribute(source(), qualifier(), name(), field(), hasCustomMessage ? message : null, id(), alwaysNull);
    }

    @Override
    protected int innerHashCode(boolean ignoreIds) {
        return Objects.hash(super.innerHashCode(ignoreIds), hasCustomMessage, message, alwaysNull);
    }

    @Override
    protected boolean innerEquals(Object o, boolean ignoreIds) {
        var other = (UnsupportedAttribute) o;
        return super.innerEquals(other, ignoreIds)
            && hasCustomMessage == other.hasCustomMessage
            && Objects.equals(message, other.message)
            && alwaysNull == other.alwaysNull;
    }

    /**
     * This contains all the underlying ES types.
     * On a type conflict this will have many elements, some or all of which may be actually supported types.
     */
    public List<String> originalTypes() {
        return field().getOriginalTypes();
    }
}
