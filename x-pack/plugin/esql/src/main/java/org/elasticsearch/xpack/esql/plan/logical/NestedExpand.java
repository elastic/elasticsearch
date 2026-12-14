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
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.NestedField;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamInput;
import org.elasticsearch.xpack.esql.plan.physical.EsQueryExec;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

import static org.elasticsearch.xpack.esql.expression.NamedExpressions.mergeOutputAttributes;

/**
 * Turns each parent row into one row per object of a mapped nested field, repeating the parent columns. A parent
 * without objects keeps one row with null child columns, as {@code MV_EXPAND} does. The parser only knows the field
 * name; analysis binds the nested path and one column per child field.
 */
public final class NestedExpand extends UnaryPlan implements SortAgnostic, DocPreserving {
    public static final TransportVersion VERSION = TransportVersion.fromName("esql_nested_expand");
    private static final TransportVersion COLLECTION = TransportVersion.fromName("esql_nested_expand_collection");
    public static final NamedWriteableRegistry.Entry ENTRY = new NamedWriteableRegistry.Entry(
        LogicalPlan.class,
        "NestedExpand",
        NestedExpand::new
    );

    @Nullable
    private final NamedExpression target;
    @Nullable
    private final String path;
    private final List<Attribute> expanded;
    private final List<String> paths;
    @Nullable
    private final Attribute collection;

    private volatile List<Attribute> output;

    /** The parsed, unbound command. */
    public NestedExpand(Source source, LogicalPlan child, NamedExpression target) {
        this(source, child, target, null, List.of(), List.of(), null);
    }

    public NestedExpand(
        Source source,
        LogicalPlan child,
        @Nullable NamedExpression target,
        @Nullable String path,
        List<Attribute> expanded,
        List<String> paths,
        @Nullable Attribute collection
    ) {
        super(source, child);
        this.target = target;
        this.path = path;
        this.expanded = List.copyOf(expanded);
        this.paths = List.copyOf(paths);
        this.collection = collection;
    }

    private NestedExpand(StreamInput in) throws IOException {
        this(
            Source.readFrom((PlanStreamInput) in),
            in.readNamedWriteable(LogicalPlan.class),
            null,
            in.readString(),
            in.readNamedWriteableCollectionAsList(Attribute.class),
            in.readStringCollectionAsList(),
            readCollection(in)
        );
    }

    /** Reject older peers before writing the expansion. */
    public static void checkVersion(StreamOutput out) throws IOException {
        if (out.getTransportVersion().supports(VERSION) == false) {
            throw new IOException("NESTED_EXPAND requires nested expansion transport support");
        }
    }

    /** Whether every node at {@code version} can read an expansion with a collection column. */
    public static boolean supportsCollection(TransportVersion version) {
        return version.supports(COLLECTION);
    }

    /** Reads the collection column a peer with {@code esql_nested_expand_collection} wrote; older peers never set one. */
    @Nullable
    public static Attribute readCollection(StreamInput in) throws IOException {
        return in.getTransportVersion().supports(COLLECTION) ? in.readOptionalNamedWriteable(Attribute.class) : null;
    }

    /**
     * Writes the collection column. An older peer has no code for a collection and would fail local planning with an
     * internal error for want of {@code _doc}, so refuse here with a request error instead. Without a collection an older
     * peer gets the bytes it read before.
     */
    public static void writeCollection(StreamOutput out, @Nullable Attribute collection) throws IOException {
        if (out.getTransportVersion().supports(COLLECTION)) {
            out.writeOptionalNamedWriteable(collection);
        } else if (collection != null) {
            throw new IllegalArgumentException(
                "NESTED_EXPAND over a dataset is not supported on all nodes in the cluster; retry after the upgrade"
            );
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
        writeCollection(out, collection);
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

    /** One column per child field, named by its full path. */
    public List<Attribute> expanded() {
        return expanded;
    }

    /** Each child field's path relative to the nested object. */
    public List<String> paths() {
        return paths;
    }

    /**
     * The dataset column whose values carry the elements, or {@code null} when the children are read through the parent
     * {@code _doc} of an index.
     */
    @Nullable
    public Attribute collection() {
        return collection;
    }

    @Override
    public boolean expressionsResolved() {
        return bound();
    }

    @Override
    protected AttributeSet computeReferences() {
        return references(collection, child().output());
    }

    /**
     * What the expansion reads: the collection column when it has one, so pruning keeps that column below it, else the
     * parent {@code _doc}.
     */
    public static AttributeSet references(@Nullable Attribute collection, List<Attribute> childOutput) {
        return collection != null ? AttributeSet.of(collection) : docAttributes(childOutput);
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

    @Override
    public List<Attribute> output() {
        if (output == null) {
            List<Attribute> result = new ArrayList<>();
            for (Attribute attribute : child().output()) {
                // The expanded collection's child fields leave the private nested schema as ordinary columns. Other
                // collections keep theirs, so a later NESTED_EXPAND can expand them.
                if (expandedScope(attribute) == false) {
                    result.add(attribute);
                }
            }
            output = mergeOutputAttributes(expanded, withoutCollection(result, collection));
        }
        return output;
    }

    /**
     * {@code attributes} without the collection column. Its elements become the expanded rows, so like an index's nested field
     * it is not a column after the expansion.
     */
    public static List<Attribute> withoutCollection(List<Attribute> attributes, @Nullable Attribute collection) {
        if (collection == null) {
            return attributes;
        }
        List<Attribute> result = new ArrayList<>(attributes.size());
        for (Attribute attribute : attributes) {
            if (attribute.id().equals(collection.id()) == false) {
                result.add(attribute);
            }
        }
        return result;
    }

    private boolean expandedScope(Attribute attribute) {
        NestedField scope = NestedField.of(attribute);
        return scope != null && expands(scope);
    }

    /**
     * Whether this expansion consumes {@code scope}: once bound, a field of the expanded collection or of one nested under it;
     * before that, any.
     */
    boolean expands(NestedField scope) {
        return bound() == false || scope.path().equals(path) || scope.path().startsWith(path + ".");
    }

    @Override
    public NestedExpand replaceChild(LogicalPlan newChild) {
        return new NestedExpand(source(), newChild, target, path, expanded, paths, collection);
    }

    @Override
    protected NodeInfo<NestedExpand> info() {
        return NodeInfo.create(this, NestedExpand::new, child(), target, path, expanded, paths, collection);
    }

    @Override
    public boolean skipTelemetry() {
        // Unadvertised. A FeatureMetric would change the _xpack/usage shape; add one before advertising the command.
        return true;
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), target, path, expanded, paths, collection);
    }

    @Override
    public boolean equals(Object obj) {
        if (super.equals(obj) == false) {
            return false;
        }
        NestedExpand other = (NestedExpand) obj;
        return Objects.equals(target, other.target)
            && Objects.equals(path, other.path)
            && expanded.equals(other.expanded)
            && paths.equals(other.paths)
            && Objects.equals(collection, other.collection);
    }
}
