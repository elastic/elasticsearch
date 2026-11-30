/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.parquet.read.dv;

import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.lucene.read.DelegatingBlockLoaderFactory;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.mapper.BlockLoader;

/**
 * The block factory that this plugin gives to the ES|QL reader. The blocks are short-lived and copied out at once, and a Lucene thread
 * has no ES|QL driver context to take a breaker from, so the spike uses a factory with no circuit breaker accounting. That is an
 * open risk: nothing here limits the memory that the reader uses for decoding.
 */
public final class ParquetBlocks {

    private static final BlockFactory FACTORY = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE)
        .breaker(new NoopCircuitBreaker("parquet"))
        .build();

    private ParquetBlocks() {}

    public static BlockFactory factory() {
        return FACTORY;
    }

    /**
     * The compute factory behind the block loader factory of an ES|QL driver, or {@code null} for another caller. With it the reader
     * builds the blocks of a batch read for the driver, so that they can be returned as they are and its breaker accounts for them.
     */
    @Nullable
    static BlockFactory computeFactory(BlockLoader.BlockFactory factory) {
        return factory instanceof DelegatingBlockLoaderFactory delegating ? delegating.blockFactory() : null;
    }
}
