/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.core.expression;

import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.NodeStringMapper;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamInput;

import java.io.IOException;
import java.util.List;

import static java.util.Collections.singletonList;

/**
 * An {@code Alias} is a {@code NamedExpression} that gets renamed to something else through the Alias.
 * <p>
 * For example, in the statement {@code 5 + 2 AS x}, {@code x} is an alias which is points to {@code ADD(5, 2)}.
 * And in {@code SELECT col AS x} "col" is a named expression that gets renamed to "x" through an alias.
 * <p>
 * Note on equality: The id is respected in {@link #equals(Object)} for Alias because the {@link ReferenceAttribute}
 * created by {@link #toAttribute()} uses it.
 */
public final class Alias extends NamedExpression {
    public static final NamedWriteableRegistry.Entry ENTRY = new NamedWriteableRegistry.Entry(NamedExpression.class, "Alias", Alias::new);

    private final Expression child;

    /**
     * Postpone attribute creation until it is actually created.
     * Being immutable, create only one instance.
     */
    private Attribute lazyAttribute;

    public Alias(Source source, String name, Expression child) {
        this(source, name, child, null);
    }

    public Alias(Source source, String name, Expression child, @Nullable NameId id) {
        this(source, name, child, id, false);
    }

    public Alias(Source source, String name, Expression child, @Nullable NameId id, boolean synthetic) {
        super(source, name, singletonList(child), id, synthetic);
        this.child = child;
    }

    @Deprecated
    /**
     * Old constructor from when this had a qualifier string. Still needed to not break serialization.
     */
    private Alias(Source source, String name, String qualifier, Expression child, @Nullable NameId id, boolean synthetic) {
        this(source, name, child, id, synthetic);
    }

    public Alias(StreamInput in) throws IOException {
        this(
            Source.readFrom((PlanStreamInput) in),
            in.readString(),
            in.readOptionalString(),
            in.readNamedWriteable(Expression.class),
            NameId.readFrom((PlanStreamInput) in),
            in.readBoolean()
        );
    }

    public Alias withId(NameId id) {
        return new Alias(source(), name(), child(), id, synthetic());
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        Source.EMPTY.writeTo(out);
        out.writeString(name());
        // We used to write the qualifier here. We can still do if needed in the future.
        out.writeOptionalString(null);
        out.writeNamedWriteable(child());
        id().writeTo(out);
        out.writeBoolean(synthetic());
    }

    @Override
    public String getWriteableName() {
        return ENTRY.name;
    }

    @Override
    protected NodeInfo<Alias> info() {
        return NodeInfo.create(this, Alias::new, name(), child, id(), synthetic());
    }

    public Alias replaceChild(Expression child) {
        // these "nop" replacements can occur on attribute map resolutions having the default return same as the lookup key
        return child == this.child ? this : new Alias(source(), name(), child, id(), synthetic());
    }

    @Override
    public Alias replaceChildren(List<Expression> newChildren) {
        return new Alias(source(), name(), newChildren.get(0), id(), synthetic());
    }

    public Expression child() {
        return child;
    }

    @Override
    public Nullability nullable() {
        return child.nullable();
    }

    @Override
    protected TypeResolution resolveType() {
        return child.resolveType();
    }

    @Override
    public DataType dataType() {
        return child.dataType();
    }

    @Override
    public Attribute toAttribute() {
        Attribute attribute = lazyAttribute;
        if (attribute == null) {
            if (resolved() == false) {
                attribute = new UnresolvedAttribute(source(), name());
            } else if (child instanceof NestedAttribute column) {
                // a renamed or copied nested column still carries its field, and stays the attribute of its source
                attribute = column.clone(source(), null, name(), column.dataType(), nullable(), id(), synthetic());
            } else if (child instanceof FieldAttribute parent && parent.dataType() == DataType.NESTED) {
                // a copy of the mapped parent of nested objects carries its field and where the parent is in the index
                attribute = new IndexNestedAttribute(source(), null, name(), parent.field(), parent.name(), nullable(), id(), synthetic());
            } else {
                // the values analyzer carries across the aliasing boundary just like the data type: covers
                // EVAL t = TO_TEXT(...) (child is the TO_TEXT) as well as RENAME t AS u and EVAL u = t (child is an
                // already-carrying reference)
                attribute = new ReferenceAttribute(
                    source(),
                    null,
                    name(),
                    dataType(),
                    nullable(),
                    id(),
                    synthetic(),
                    AnalyzedTextExpression.valuesAnalyzerOf(child)
                );
            }
            lazyAttribute = attribute;
        }
        return attribute;
    }

    @Override
    public String toString() {
        return child + " AS " + name() + "#" + id();
    }

    @Override
    public void nodeString(StringBuilder sb, NodeStringFormat format, NodeStringMapper mapper) {
        child.nodeString(sb, format, mapper);
        sb.append(" AS ").append(mapper.column(name())).append('#').append(id());
    }

    /**
     * If the given expression is an alias, return its child - otherwise return as is.
     */
    public static Expression unwrap(Expression e) {
        return e instanceof Alias as ? as.child() : e;
    }
}
