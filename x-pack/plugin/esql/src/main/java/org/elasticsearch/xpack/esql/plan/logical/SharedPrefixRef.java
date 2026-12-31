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
 * What a {@code FORK} branch reads in place of the plan it shares with the other branches: the rows of a {@link SharedPrefix}.
 * <p>
 * The output is the attributes the branch had for those rows, so the rest of the branch is as it was. They match the output of the
 * prefix by position, and there may be fewer of them: once the branches are optimized, the prefix is cut to the columns that any of
 * them reads.
 * <p>
 * The prefix is not a child, so the rules that walk the plan do not see it. A reference exists only on the coordinator, between the
 * analysis of the query and its mapping to a physical plan.
 */
public final class SharedPrefixRef extends LeafPlan {

    private final SharedPrefix prefix;
    private final List<Attribute> output;

    public SharedPrefixRef(Source source, SharedPrefix prefix, List<Attribute> output) {
        super(source);
        this.prefix = prefix;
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

    public SharedPrefix prefix() {
        return prefix;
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
        return NodeInfo.create(this, SharedPrefixRef::new, prefix, output);
    }

    @Override
    public int hashCode() {
        return Objects.hash(SharedPrefixRef.class, prefix, output);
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
        return prefix.equals(other.prefix) && Objects.equals(output, other.output);
    }
}
