/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical;

import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;

import java.io.IOException;
import java.util.List;
import java.util.Objects;

/**
 * What a {@code FORK} branch reads in place of a plan it shares with sibling branches: the rows of the prefix named by
 * {@link #prefixId()} on the enclosing {@link WithSharedPrefix}.
 * <p>
 * The output carries the branch's own attributes for those rows, matching the shared prefix's output by position. Exists only
 * on the coordinator, between analysis and physical mapping.
 */
public final class SharedPrefixRef extends LeafPlan {

    private final String prefixId;
    private final List<Attribute> output;

    public SharedPrefixRef(Source source, String prefixId, List<Attribute> output) {
        super(source);
        this.prefixId = Objects.requireNonNull(prefixId);
        this.output = output;
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        throw new UnsupportedOperationException("not serialized");
    }

    @Override
    public String getWriteableName() {
        throw new UnsupportedOperationException("not serialized");
    }

    public String prefixId() {
        return prefixId;
    }

    @Override
    public List<Attribute> output() {
        return output;
    }

    @Override
    public boolean expressionsResolved() {
        return true;
    }

    @Override
    protected NodeInfo<SharedPrefixRef> info() {
        return NodeInfo.create(this, SharedPrefixRef::new, prefixId, output);
    }

    @Override
    public int hashCode() {
        return Objects.hash(SharedPrefixRef.class, prefixId, output);
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (obj == null || getClass() != obj.getClass()) {
            return false;
        }
        SharedPrefixRef other = (SharedPrefixRef) obj;
        return prefixId.equals(other.prefixId) && Objects.equals(output, other.output);
    }
}
