/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.eql.action;

import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.core.Nullable;

import java.util.Set;
import java.util.function.Consumer;

/**
 * A point in time EQL searches but never opens or closes. Its owner opens it unsliced, with an index filter EQL's filter implies;
 * EQL reports no shard counts for it, and searches only the {@code indices} its own pattern resolves to.
 */
public record ExternalPointInTime(BytesReference id, Consumer<BytesReference> idConsumer, @Nullable Set<String> indices) {

    public ExternalPointInTime {
        if (id == null) {
            throw new IllegalArgumentException("id must not be null");
        }
        if (idConsumer == null) {
            throw new IllegalArgumentException("idConsumer must not be null");
        }
    }

    public ExternalPointInTime(BytesReference id, Consumer<BytesReference> idConsumer) {
        this(id, idConsumer, null);
    }

    public ExternalPointInTime withIndices(Set<String> resolvedIndices) {
        return new ExternalPointInTime(id, idConsumer, Set.copyOf(resolvedIndices));
    }
}
