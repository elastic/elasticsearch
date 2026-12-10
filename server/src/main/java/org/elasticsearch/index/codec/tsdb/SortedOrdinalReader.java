/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.tsdb;

import org.apache.lucene.index.NumericDocValues;
import org.elasticsearch.core.Nullable;

import java.io.IOException;

/**
 * Opens the ordinal doc values of one single-valued {@code Sorted} field (or the single-valued
 * representation of a {@code SortedSet} field).
 *
 * <p>Returned by {@link SortedOrdinalCodec#readOrdinalMeta} at segment-open time, bound to that field's
 * parsed metadata. The producer wraps the {@link NumericDocValues} into a {@code SortedDocValues} alongside
 * the terms dictionary it reads separately. One reader serves every producer instance of the segment,
 * merge instances included, so it must hold no mutable state.
 *
 * <p>A reader that composes another, such as one that falls back to a different layout for some fields, must
 * delegate both methods: the producer asks the reader, not the doc values it opened, for the prefetch.
 */
@FunctionalInterface
public interface SortedOrdinalReader {

    /**
     * Builds the per-doc ordinal doc values of the bound field.
     *
     * @param ctx    read state of the producer instance opening the doc values
     * @param maxOrd the number of terms of the field
     * @return per-doc ordinal doc values
     */
    NumericDocValues ordinals(OrdinalReadContext ctx, long maxOrd) throws IOException;

    /**
     * Builds a prefetch of the bound field's ordinals, which the producer drives before reading a batch of
     * documents so that it can then prefetch the terms those ordinals point to. It is independent of any doc
     * values {@link #ordinals} opened, and does not move them.
     *
     * @param ctx    read state of the producer instance that prefetches
     * @param maxOrd the number of terms of the field
     * @return the prefetch, or {@code null} if this layout's ordinals cannot be prefetched, which is the default
     */
    @Nullable
    default OrdinalsPrefetch ordinalsPrefetch(OrdinalReadContext ctx, long maxOrd) throws IOException {
        return null;
    }
}
