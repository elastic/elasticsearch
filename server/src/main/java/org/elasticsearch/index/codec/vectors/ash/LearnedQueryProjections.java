/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.vectors.ash;

import org.elasticsearch.common.CheckedSupplier;

import java.io.IOException;
import java.util.UUID;

/**
 * The int8 query projections of learned projection matrices, by id, so that the segments that use the same learned W, as
 * the segments of a shard that share W do, hold one query projection between them rather than one each. Seeded projections
 * are shared the same way by {@link SeededProjections}.
 * <p>
 * A learned W's id is a random UUID given to it when it is learned, and every segment that stores it stores the same W, so
 * the id identifies the projection across segments, shards and nodes.
 * <p>
 * Projections are held in a {@link WeakValueCache}: the readers that use one keep it in memory, and it is released once
 * none do.
 */
final class LearnedQueryProjections {

    private static final WeakValueCache<UUID, AshQueryProjection> PROJECTIONS = new WeakValueCache<>();

    private LearnedQueryProjections() {}

    /** Returns the query projection of the learned W with the given id, reading it with {@code reader} if none is held. */
    static AshQueryProjection get(UUID id, CheckedSupplier<AshQueryProjection, IOException> reader) throws IOException {
        return PROJECTIONS.get(id, reader);
    }
}
