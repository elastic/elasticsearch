/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.read;

import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefVector;
import org.elasticsearch.compute.data.DirectBytesRefVector;
import org.elasticsearch.index.mapper.BlockLoader;

/**
 * Builds a dense block of {@code BytesRef}s from a byte array and int offsets array directly.
 */
public final class SingletonBytesRefBuilder implements BlockLoader.SingletonBytesRefBuilder {
    private final int count;
    private final BlockFactory blockFactory;
    private int[] offsets;
    private byte[] bytes;

    public SingletonBytesRefBuilder(int count, BlockFactory blockFactory) {
        this.count = count;
        this.blockFactory = blockFactory;
    }

    @Override
    public int[] offsets() {
        if (offsets != null) {
            throw new IllegalStateException("offsets were already requested");
        }
        return offsets = blockFactory.acquireInts(count + 1);
    }

    @Override
    public byte[] bytes(int size) {
        if (bytes != null) {
            throw new IllegalStateException("bytes were already requested");
        }
        return bytes = blockFactory.acquireBytes(size);
    }

    @Override
    public BlockLoader.Block build() {
        if (bytes == null || offsets == null) {
            throw new IllegalStateException("bytes/offsets were never requested");
        }
        BytesRefVector vector = blockFactory.newDirectBytesRefVector(bytes, offsets, count, DirectBytesRefVector.usedBytes(bytes, offsets));
        bytes = null;
        offsets = null;
        vector.enablePooling();
        return vector.asBlock();
    }

    @Override
    public BlockLoader.Builder appendNull() {
        throw new UnsupportedOperationException();
    }

    @Override
    public BlockLoader.Builder beginPositionEntry() {
        throw new UnsupportedOperationException();
    }

    @Override
    public BlockLoader.Builder endPositionEntry() {
        throw new UnsupportedOperationException();
    }

    @Override
    public void close() {
        if (offsets != null) {
            blockFactory.recycleInts(offsets);
            offsets = null;
        }
        if (bytes != null) {
            blockFactory.recycleBytes(bytes);
            bytes = null;
        }
    }
}
