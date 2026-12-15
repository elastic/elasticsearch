/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan;

import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.expression.Expression;

import java.io.IOException;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;

/**
 * Opaque immutable holder for optional source-level pruning conditions attached to a relation or
 * source execution node.
 * <p>
 * Intentionally does <em>not</em> implement {@link Expression} or {@link java.util.Collection}, so
 * {@link QueryPlan}'s generic expression traversals, semantic reference computation, folding, and
 * verification ignore it while {@link org.elasticsearch.xpack.esql.core.tree.NodeInfo} still
 * preserves and compares it across tree rewrites.
 */
public final class PruningConditions {

    public static final PruningConditions EMPTY = new PruningConditions(List.of());

    private final List<Expression> conditions;

    private PruningConditions(List<Expression> conditions) {
        this.conditions = conditions;
    }

    public static PruningConditions of(@Nullable List<Expression> conditions) {
        if (conditions == null || conditions.isEmpty()) {
            return EMPTY;
        }
        return new PruningConditions(List.copyOf(new LinkedHashSet<>(conditions)));
    }

    public List<Expression> conditions() {
        return conditions;
    }

    public boolean isEmpty() {
        return conditions.isEmpty();
    }

    public PruningConditions append(@Nullable List<Expression> extra) {
        if (extra == null || extra.isEmpty()) {
            return this;
        }
        if (conditions.isEmpty()) {
            return of(extra);
        }
        LinkedHashSet<Expression> merged = new LinkedHashSet<>(conditions);
        if (merged.addAll(extra) == false) {
            return this;
        }
        return new PruningConditions(List.copyOf(merged));
    }

    public void writeTo(StreamOutput out) throws IOException {
        out.writeNamedWriteableCollection(conditions);
    }

    public static PruningConditions readFrom(StreamInput in) throws IOException {
        return of(in.readNamedWriteableCollectionAsList(Expression.class));
    }

    @Override
    public boolean equals(Object obj) {
        return this == obj || (obj instanceof PruningConditions other && Objects.equals(conditions, other.conditions));
    }

    @Override
    public int hashCode() {
        return conditions.hashCode();
    }

    @Override
    public String toString() {
        return conditions.toString();
    }
}
