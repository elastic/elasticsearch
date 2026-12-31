/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical;

import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Binds one or more shared prefix plans to a {@code consumer} plan (typically a {@link Fork}) whose branches read them through
 * {@link SharedPrefixRef} leaves.
 * <p>
 * Keeping the shared plans as real children of this node means every tree walk after optimization ({@code QuerySnapshots},
 * {@code EsqlSession.collectPinnedReads}, {@code Into.readsRemoteCluster}, {@code EXPLAIN}, {@code PlanJsonLog}) sees their
 * relations and operators automatically, and {@code Mapper} maps each shared plan once.
 */
public final class WithSharedPrefix extends LogicalPlan implements ExecutesOn.Coordinator {

    private final LinkedHashMap<String, LogicalPlan> prefixes;

    public WithSharedPrefix(Source source, LogicalPlan consumer, LinkedHashMap<String, LogicalPlan> prefixes) {
        super(source, allChildren(consumer, prefixes));
        this.prefixes = new LinkedHashMap<>(prefixes);
    }

    private static List<LogicalPlan> allChildren(LogicalPlan consumer, Map<String, LogicalPlan> prefixes) {
        List<LogicalPlan> children = new ArrayList<>(1 + prefixes.size());
        children.add(Objects.requireNonNull(consumer));
        children.addAll(prefixes.values());
        return children;
    }

    public LogicalPlan consumer() {
        return children().getFirst();
    }

    public Map<String, LogicalPlan> prefixes() {
        return Collections.unmodifiableMap(prefixes);
    }

    @Override
    public List<Attribute> output() {
        return consumer().output();
    }

    @Override
    public AttributeSet references() {
        return AttributeSet.EMPTY;
    }

    @Override
    public boolean expressionsResolved() {
        return children().stream().allMatch(LogicalPlan::resolved);
    }

    @Override
    public LogicalPlan replaceChildren(List<LogicalPlan> newChildren) {
        if (newChildren.size() != 1 + prefixes.size()) {
            throw new IllegalArgumentException(
                "expected " + (1 + prefixes.size()) + " children (consumer + shared prefixes), got " + newChildren.size()
            );
        }
        LinkedHashMap<String, LogicalPlan> updated = new LinkedHashMap<>(prefixes.size());
        int index = 1;
        for (String id : prefixes.keySet()) {
            updated.put(id, newChildren.get(index++));
        }
        return passIdentityTo(new WithSharedPrefix(source(), newChildren.getFirst(), updated));
    }

    @Override
    public Object jsonPropertyValue(Object property) {
        // The prefix plans are already written as JSON children; show only their ids in properties.
        if (property == prefixes) {
            return List.copyOf(prefixes.keySet());
        }
        return super.jsonPropertyValue(property);
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        throw new UnsupportedOperationException("not serialized");
    }

    @Override
    public String getWriteableName() {
        throw new UnsupportedOperationException("not serialized");
    }

    @Override
    protected NodeInfo<WithSharedPrefix> info() {
        return NodeInfo.create(this, WithSharedPrefix::new, consumer(), prefixes);
    }

    @Override
    public int hashCode() {
        return Objects.hash(WithSharedPrefix.class, consumer(), prefixes);
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (obj == null || getClass() != obj.getClass()) {
            return false;
        }
        WithSharedPrefix other = (WithSharedPrefix) obj;
        return Objects.equals(consumer(), other.consumer()) && Objects.equals(prefixes, other.prefixes);
    }
}
