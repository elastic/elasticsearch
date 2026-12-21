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
        super(source, child, expanded, paths);
        this.target = target;
        this.path = path;
    }

    private NestedExpand(StreamInput in) throws IOException {
        this(
            Source.readFrom((PlanStreamInput) in),
            in.readNamedWriteable(LogicalPlan.class),
            null,
            in.readString(),
            in.readNamedWriteableCollectionAsList(Attribute.class),
            in.readStringCollectionAsList()
        );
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

    @Override
    public NestedExpand with(List<Attribute> newExpanded, List<String> newPaths) {
        return new NestedExpand(source(), child(), target, path, newExpanded, newPaths);
    }

    @Override
    public boolean expressionsResolved() {
        if (bound() == false) {
            return false;
        }
        String prefix = NestedScopeField.PREFIX + path + ".";
        for (Attribute attr : child().output()) {
            if (attr instanceof FieldAttribute field
                && field.field() instanceof NestedScopeField child
                && field.name().startsWith(prefix)) {
                if (child.conflict() != null) {
                    return false;
                }
                if (child.kind() == NestedScopeField.Kind.VALUE && child.path().equals(path)) {
                    String relative = field.name().substring(prefix.length());
                    if (paths().contains(relative) == false) {
                        return false;
                    }
                }
            }
        }
        return true;
    }

    @Override
    protected AttributeSet computeReferences() {
        return docAttributes(child().output());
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
        return new NestedExpand(source(), newChild, target, path, expanded, paths);
    }

    @Override
    protected NodeInfo<NestedExpand> info() {
        return NodeInfo.create(this, NestedExpand::new, child(), target, path, expanded, paths);
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), target, path);
    }

    @Override
    public boolean equals(Object obj) {
        if (super.equals(obj) == false) {
            return false;
        }
        NestedExpand other = (NestedExpand) obj;
        return Objects.equals(target, other.target) && Objects.equals(path, other.path);
    }
}
