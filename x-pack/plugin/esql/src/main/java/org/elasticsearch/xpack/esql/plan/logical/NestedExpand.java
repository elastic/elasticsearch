/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.NestedEsField;
import org.elasticsearch.xpack.esql.core.type.NestedScopeField;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamInput;
import org.elasticsearch.xpack.esql.plan.physical.EsQueryExec;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * {@code NESTED_EXPAND} of a mapped nested field, whose objects are child documents. The parser only knows the field
 * name; analysis binds the nested path and one column per child field, or makes it a {@link DatasetNestedExpand}.
 */
public final class NestedExpand extends AbstractNestedExpand {
    public static final TransportVersion VERSION = TransportVersion.fromName("esql_nested_expand");
    public static final NamedWriteableRegistry.Entry ENTRY = new NamedWriteableRegistry.Entry(
        LogicalPlan.class,
        "NestedExpand",
        NestedExpand::new
    );

    @Nullable
    private final NamedExpression target;
    @Nullable
    private final String path;
    /**
     * The column whose value holds the nested objects when they are not child documents of the rows the plan reads, as the nested
     * parent of a {@code LOOKUP JOIN} index is, or {@code null} when they are read through the row's {@code _doc}.
     */
    @Nullable
    private final Attribute container;

    /** The parsed, unbound command. */
    public NestedExpand(Source source, LogicalPlan child, NamedExpression target) {
        this(source, child, target, null, List.of(), List.of());
    }

    public NestedExpand(
        Source source,
        LogicalPlan child,
        @Nullable NamedExpression target,
        @Nullable String path,
        List<Attribute> expanded,
        List<String> paths
    ) {
        this(source, child, target, path, expanded, paths, null);
    }

    public NestedExpand(
        Source source,
        LogicalPlan child,
        @Nullable NamedExpression target,
        @Nullable String path,
        List<Attribute> expanded,
        List<String> paths,
        @Nullable Attribute container
    ) {
        super(source, child, expanded, paths);
        this.target = target;
        this.path = path;
        this.container = container;
    }

    private NestedExpand(StreamInput in) throws IOException {
        this(
            Source.readFrom((PlanStreamInput) in),
            in.readNamedWriteable(LogicalPlan.class),
            null,
            in.readString(),
            in.readNamedWriteableCollectionAsList(Attribute.class),
            in.readStringCollectionAsList(),
            readContainer(in)
        );
    }

    /** The container a node that reads containers wrote, see {@link #writeContainer}. */
    @Nullable
    public static Attribute readContainer(StreamInput in) throws IOException {
        return in.getTransportVersion().supports(NestedEsField.ESQL_NESTED_CONTAINER)
            ? in.readOptionalNamedWriteable(Attribute.class)
            : null;
    }

    /** Writes the {@code container} of a command that reads nested objects, refusing a node that cannot read them from it. */
    public static void writeContainer(StreamOutput out, @Nullable Attribute container, String command) throws IOException {
        if (out.getTransportVersion().supports(NestedEsField.ESQL_NESTED_CONTAINER)) {
            out.writeOptionalNamedWriteable(container);
        } else if (container != null) {
            throw new IOException(command + " over a LOOKUP JOIN index requires nested container transport support");
        }
    }

    /** Reject older peers before writing the expansion. */
    public static void checkVersion(StreamOutput out) throws IOException {
        if (out.getTransportVersion().supports(VERSION) == false) {
            throw new IOException("NESTED_EXPAND requires nested expansion transport support");
        }
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        checkVersion(out);
        if (bound() == false) {
            throw new IllegalStateException("NESTED_EXPAND must be bound before serialization");
        }
        Source.EMPTY.writeTo(out);
        out.writeNamedWriteable(child());
        out.writeString(path);
        out.writeNamedWriteableCollection(expanded);
        out.writeStringCollection(paths);
        writeContainer(out, container, "NESTED_EXPAND");
    }

    @Override
    public String getWriteableName() {
        return ENTRY.name;
    }

    public boolean bound() {
        return path != null;
    }

    /** The field the user named; null once bound. */
    @Nullable
    public NamedExpression target() {
        return target;
    }

    public String path() {
        return path;
    }

    /** The column whose value holds the nested objects, or {@code null} when they are read through the row's {@code _doc}. */
    @Nullable
    public Attribute container() {
        return container;
    }

    @Override
    public NestedExpand with(List<Attribute> newExpanded, List<String> newPaths) {
        return new NestedExpand(source(), child(), target, path, newExpanded, newPaths, container);
    }

    @Override
    public boolean expressionsResolved() {
        return bound();
    }

    @Override
    protected AttributeSet computeReferences() {
        return container != null ? AttributeSet.of(container) : docAttributes(child().output());
    }

    /**
     * Whether {@code attribute} is one of the child columns a {@link NestedExpand} in {@code plan} produces.
     */
    public static boolean isExpandedChild(LogicalPlan plan, Attribute attribute) {
        return plan.anyMatch(
            p -> p instanceof NestedExpand expand && expand.expanded().stream().anyMatch(a -> a.id().equals(attribute.id()))
        );
    }

    public static AttributeSet docAttributes(List<Attribute> attributes) {
        List<Attribute> docs = new ArrayList<>();
        for (Attribute attribute : attributes) {
            if (EsQueryExec.isDocAttribute(attribute)) {
                docs.add(attribute);
            }
        }
        return AttributeSet.of(docs);
    }

    /**
     * The expanded collection's child fields leave the private nested schema as ordinary columns. Other collections keep
     * theirs, so a later NESTED_EXPAND can expand them.
     */
    @Override
    protected boolean replaces(Attribute attribute) {
        return attribute instanceof FieldAttribute field
            && field.field() instanceof NestedScopeField scope
            && (bound() == false || scope.path().equals(path) || scope.path().startsWith(path + "."));
    }

    @Override
    public NestedExpand replaceChild(LogicalPlan newChild) {
        return new NestedExpand(source(), newChild, target, path, expanded, paths, container);
    }

    @Override
    protected NodeInfo<NestedExpand> info() {
        return NodeInfo.create(this, NestedExpand::new, child(), target, path, expanded, paths, container);
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), target, path, container);
    }

    @Override
    public boolean equals(Object obj) {
        if (super.equals(obj) == false) {
            return false;
        }
        NestedExpand other = (NestedExpand) obj;
        return Objects.equals(target, other.target) && Objects.equals(path, other.path) && Objects.equals(container, other.container);
    }
}
