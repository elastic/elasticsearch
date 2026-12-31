/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.physical;

import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.plan.ExchangeRef;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalSupplier;

import java.io.IOException;
import java.util.List;
import java.util.Objects;

public class MergeExec extends PhysicalPlan {

    /**
     * Distinguishes a merge of distinct sources ({@link #UNION}) from a merge of branches that
     * re-read the same source ({@link #FORK}). Placement treats only UNION children as source
     * siblings: a one-split UNION leaf with siblings is worth hopping, while a FORK branch over
     * one dataset stays local even though its siblings still rotate.
     */
    public enum Kind {
        FORK,
        UNION,
        /**
         * The single child is a plan that several {@code FORK} branches read, which {@link #sharedId()} names. The branches each hold
         * one such merge, and the plan runs once for all of them, see {@code SubPlansExecutor}.
         */
        SHARED
    }

    private final List<Attribute> output;
    private final Kind kind;
    @Nullable
    private final String sharedId;

    /**
     * Full constructor. {@code kind} must be preserved across plan copies so a FORK merge
     * cannot become a UNION after a rewrite.
     */
    // initExchange only stores a field. A subclass cannot observe the node before it has an exchange.
    @SuppressWarnings("this-escape")
    public MergeExec(Source source, List<PhysicalPlan> children, List<Attribute> output, Kind kind) {
        this(source, children, output, kind, null);
    }

    /**
     * @param sharedId names the shared plan of a {@link Kind#SHARED} merge, which the merges of all the branches that read it have in
     *                 common; {@code null} for the other kinds
     */
    @SuppressWarnings("this-escape")
    public MergeExec(Source source, List<PhysicalPlan> children, List<Attribute> output, Kind kind, @Nullable String sharedId) {
        super(source, children);
        if (kind == null) {
            throw new IllegalArgumentException("kind must not be null");
        }
        this.output = output;
        this.kind = kind;
        this.sharedId = sharedId;
        // The hop that carries the children's pages to the coordinator. Every child's sink and the merge's source share it.
        initExchange(ExchangeRef.newExchange());
    }

    /**
     * Extracts the children as a list of suppliers. All children must be LocalSourceExec.
     */
    public List<LocalSupplier> suppliers() {
        return children().stream().map(LocalSourceExec.class::cast).map(LocalSourceExec::supplier).toList();
    }

    public Kind kind() {
        return kind;
    }

    @Nullable
    public String sharedId() {
        return sharedId;
    }

    @Override
    public String getWriteableName() {
        throw new UnsupportedOperationException("not serialized");
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        throw new UnsupportedOperationException("not serialized");
    }

    @Override
    public PhysicalPlan replaceChildren(List<PhysicalPlan> newChildren) {
        return passIdentityTo(new MergeExec(source(), newChildren, output(), kind, sharedId));
    }

    @Override
    protected NodeInfo<MergeExec> info() {
        return NodeInfo.create(this, MergeExec::new, children(), output, kind, sharedId);
    }

    /**
     * Keep the existing FORK and UNION plan output while retaining the shared ID in {@link #info()} for plan rewrites.
     */
    @Override
    public List<Object> nodeProperties() {
        List<Object> properties = super.nodeProperties();
        return sharedId == null ? properties.subList(0, properties.size() - 1) : properties;
    }

    @Override
    public List<Attribute> output() {
        return output;
    }

    @Override
    public int hashCode() {
        return Objects.hash(children(), kind, sharedId);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        MergeExec other = (MergeExec) o;
        return Objects.equals(this.children(), other.children()) && this.kind == other.kind && Objects.equals(sharedId, other.sharedId);
    }
}
