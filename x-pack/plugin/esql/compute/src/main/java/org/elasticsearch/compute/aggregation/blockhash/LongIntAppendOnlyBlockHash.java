/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.aggregation.blockhash;

import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.util.PartitionedHashTable.PartitionSplitter;
import org.elasticsearch.common.util.PartitionedHashTable.PartitionedHashKeys;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.LongVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.swisshash.LongLongAppendOnlyKeys;

final class LongIntAppendOnlyBlockHash extends AppendOnlyBlockHash {
    private final int longChannel;
    private final int intChannel;
    private final LongLongAppendOnlyKeys keys;

    LongIntAppendOnlyBlockHash(int longChannel, int intChannel, CircuitBreaker breaker) {
        this.longChannel = longChannel;
        this.intChannel = intChannel;
        this.keys = new LongLongAppendOnlyKeys(breaker);
    }

    @Override
    public boolean canAppend(Page page) {
        return page.<LongBlock>getBlock(longChannel).asVector() != null && page.<IntBlock>getBlock(intChannel).asVector() != null;
    }

    @Override
    public void append(Page page) {
        LongBlock longsBlock = page.getBlock(longChannel);
        LongVector longs = longsBlock.asVector();
        assert longs != null;
        IntBlock intsBlock = page.getBlock(intChannel);
        IntVector ints = intsBlock.asVector();
        assert ints != null;
        final int positions = longs.getPositionCount();
        keys.ensureCapacity(positions);
        for (int i = 0; i < positions; i++) {
            keys.append(longs.getLong(i), ints.getInt(i) & LongIntBlockHash.WIDEN);
        }
    }

    @Override
    public int numKeys() {
        return keys.size();
    }

    @Override
    public long estimatedBytesForPartitioning() {
        return (long) numKeys() * (Long.BYTES * 2);
    }

    @Override
    public PartitionedHashKeys splitPartition(CircuitBreaker breaker, PartitionSplitter partitionSplitter) {
        return new LongIntBlockHash.PartitionedHashKeysWithSeenBlocks(keys.splitPartition(breaker, partitionSplitter), false);
    }

    @Override
    public void clear() {
        keys.clear();
    }

    @Override
    public void close() {
        keys.close();
    }
}
