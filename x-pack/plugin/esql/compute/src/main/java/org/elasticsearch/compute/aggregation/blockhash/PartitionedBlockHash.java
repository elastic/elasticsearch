/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.aggregation.blockhash;

import org.elasticsearch.common.util.BytesRefArray;
import org.elasticsearch.common.util.PartitionedHashTable;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.swisshash.SwissHashFactory;

/**
 * An extension of {@link BlockHash} to support partitioning.
 * This class should be removed once all {@link BlockHash} supports partitioning.
 */
public abstract class PartitionedBlockHash extends BlockHash implements PartitionedHashTable {
    protected PartitionedBlockHash(BlockFactory blockFactory) {
        super(blockFactory);
    }

    public static boolean supportPartitioning() {
        return SwissHashFactory.getInstance() != null;
    }

    /**
     * Estimates the bytes used by the active keys for deciding when to partition.
     */
    public abstract long estimatedBytesForPartitioning();

    /**
     * Estimates the bytes used by the active keys in a {@link BytesRefArray}
     */
    protected static long estimatedKeyBytes(BytesRefArray bytesRefs) {
        final long offsetBytes = bytesRefs.fixedLength() >= 0 ? 0 : bytesRefs.size() * Integer.BYTES;
        return bytesRefs.totalBytes() + offsetBytes;
    }

    public abstract void clear();

    /**
     * Key layout supported by raw partitioned scatter/combine for fixed-width hashes.
     */
    public enum RawKeyKind {
        LONG,
        INT,
        LONG_INT,
        FIXED_LONGS
    }

    /**
     * Describes how to scatter raw fixed-width key columns into partitions and re-ingest them in {@code FINAL}.
     */
    public record RawKeyLayout(
        RawKeyKind kind,
        int[] channels,
        ElementType[] types,
        int wordCount,
        int[] wordIdx,
        int[] bitShift,
        boolean trackNullMask
    ) {}

    /**
     * Whether this hash supports ingesting raw partitioned fixed-width keys directly in {@code FINAL}.
     */
    public boolean supportsRawPartitionedKeys() {
        return false;
    }

    /**
     * Returns the {@link RawKeyLayout} for raw partitioned scatter; callers must check {@link #supportsRawPartitionedKeys()}.
     */
    public RawKeyLayout rawKeyLayout() {
        throw new UnsupportedOperationException(getClass().getSimpleName() + " doesn't support raw partitioned keys");
    }

    /**
     * Inserts {@code rowCount} raw keys from one partition into this hash table and writes their group IDs to {@code outGroupIds}.
     */
    public void combineRawPartition(
        long[][] words,
        @Nullable boolean[] nullFlags,
        @Nullable long[] nullMasks,
        int rowCount,
        int[] outGroupIds
    ) {
        throw new UnsupportedOperationException(getClass().getSimpleName() + " doesn't support raw partitioned keys");
    }
}
