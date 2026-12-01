/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.physical;

import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.MapType;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamInput;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;

import java.io.IOException;
import java.util.List;
import java.util.Objects;

import static org.elasticsearch.xpack.esql.expression.NamedExpressions.mergeOutputAttributes;

/**
 * Physical form of {@link NestedExpand}: appends one column per child field and repeats each parent once per object.
 */
public final class NestedExpandExec extends UnaryExec {
    public static final NamedWriteableRegistry.Entry ENTRY = new NamedWriteableRegistry.Entry(
        PhysicalPlan.class,
        "NestedExpandExec",
        NestedExpandExec::new
    );

    private final String path;
    private final List<Attribute> expanded;
    private final List<String> paths;
    /** PROTOTYPE (map type): which of {@link #paths} is the key of the structs, or {@code null}; see {@link NestedExpand#key()}. */
    @Nullable
    private final String key;

    public NestedExpandExec(Source source, PhysicalPlan child, String path, List<Attribute> expanded, List<String> paths) {
        this(source, child, path, expanded, paths, null);
    }

    public NestedExpandExec(
        Source source,
        PhysicalPlan child,
        String path,
        List<Attribute> expanded,
        List<String> paths,
        @Nullable String key
    ) {
        super(source, child);
        this.path = path;
        this.expanded = List.copyOf(expanded);
        this.paths = List.copyOf(paths);
        this.key = key;
    }

    private NestedExpandExec(StreamInput in) throws IOException {
        this(
            Source.readFrom((PlanStreamInput) in),
            in.readNamedWriteable(PhysicalPlan.class),
            in.readString(),
            in.readNamedWriteableCollectionAsList(Attribute.class),
            in.readStringCollectionAsList(),
            in.getTransportVersion().supports(MapType.VERSION) ? in.readOptionalString() : null
        );
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        NestedExpand.checkVersion(out);
        Source.EMPTY.writeTo(out);
        out.writeNamedWriteable(child());
        out.writeString(path);
        out.writeNamedWriteableCollection(expanded);
        out.writeStringCollection(paths);
        if (out.getTransportVersion().supports(MapType.VERSION)) {
            out.writeOptionalString(key);
        } else if (key != null) {
            throw new IllegalStateException("NESTED_EXPAND of structs with a key requires map type transport support");
        }
    }

    @Override
    public String getWriteableName() {
        return ENTRY.name;
    }

    public String path() {
        return path;
    }

    public List<Attribute> expanded() {
        return expanded;
    }

    public List<String> paths() {
        return paths;
    }

    @Nullable
    public String key() {
        return key;
    }

    @Override
    protected AttributeSet computeReferences() {
        // The operator reads child documents through the parent _doc, which is not one of its output columns.
        return NestedExpand.docAttributes(child().output());
    }

    @Override
    public List<Attribute> output() {
        return mergeOutputAttributes(expanded, child().output());
    }

    @Override
    protected NodeInfo<NestedExpandExec> info() {
        return NodeInfo.create(this, NestedExpandExec::new, child(), path, expanded, paths, key);
    }

    @Override
    public NestedExpandExec replaceChild(PhysicalPlan newChild) {
        return new NestedExpandExec(source(), newChild, path, expanded, paths, key);
    }

    @Override
    public int hashCode() {
        return Objects.hash(child(), path, expanded, paths, key);
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (obj == null || getClass() != obj.getClass()) {
            return false;
        }
        NestedExpandExec other = (NestedExpandExec) obj;
        return child().equals(other.child())
            && path.equals(other.path)
            && expanded.equals(other.expanded)
            && paths.equals(other.paths)
            && Objects.equals(key, other.key);
    }
}
