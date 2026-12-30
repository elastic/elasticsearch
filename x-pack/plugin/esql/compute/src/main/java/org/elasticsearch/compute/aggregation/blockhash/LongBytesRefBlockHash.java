/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.aggregation.blockhash;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.BitArray;
import org.elasticsearch.common.util.BytesRefArray;
import org.elasticsearch.common.util.BytesRefHashTable;
import org.elasticsearch.compute.aggregation.GroupingAggregatorFunction;
import org.elasticsearch.compute.aggregation.SeenGroupIds;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefArrayVector;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.BytesRefVector;
import org.elasticsearch.compute.data.IntArrayVector;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.LongVector;
import org.elasticsearch.compute.data.OrdinalBytesRefBlock;
import org.elasticsearch.compute.data.OrdinalBytesRefVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.core.ReleasableIterator;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.swisshash.BytesRefSwissHash;
import org.elasticsearch.swisshash.LongLongSwissHash;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.List;

/**
 * A specialized {@link BlockHash} for the two-key {@code (LONG, BYTES_REF)} (or {@code (BYTES_REF, LONG)})
 */
public final class LongBytesRefBlockHash extends PartitionedBlockHash {
    /**
     * Marks a dictionary entry the page does not reference. {@code bytesHash} ordinals start at 0 and a lookup miss is
     * {@code -1}, so neither can serve.
     */
    private static final int UNREFERENCED = Integer.MIN_VALUE;

    private final int longChannel;
    private final int bytesChannel;
    private boolean seenNulls;
    /** Whether a bytes key came in as a retained dictionary (a packed label set): its keys go out the same way. */
    private boolean retainedInput;
    private BytesRefHashTable bytesHash;
    private final int emitBatchSize;
    private LongIntBlockHash longIntHash;
    private BytesRefSwissHash packedKeysHash;
    private AddBytesBatchWork addBytesBatchWork = null;
    private final boolean reverseOutput;

    // number of adds/lookups that took ordinal path
    private long ordinalAdds;
    private long ordinalLookups;

    public LongBytesRefBlockHash(List<GroupSpec> specs, BlockFactory blockFactory, int emitBatchSize, boolean reverseOutput) {
        super(blockFactory);
        this.longChannel = reverseOutput ? specs.get(1).channel() : specs.get(0).channel();
        this.bytesChannel = reverseOutput ? specs.get(0).channel() : specs.get(1).channel();
        this.reverseOutput = reverseOutput;
        this.bytesHash = HashImplFactory.newBytesRefHash(blockFactory);
        boolean success = false;
        try {
            this.longIntHash = new LongIntBlockHash(specs, blockFactory, emitBatchSize, false);
            this.emitBatchSize = longIntHash.effectiveEmitBatchSize();
            success = true;
        } finally {
            if (success == false) {
                bytesHash.close();
            }
        }
    }

    @Override
    public void add(Page page, GroupingAggregatorFunction.AddInput addInput) {
        final BytesRefBlock bytesBlock = page.getBlock(bytesChannel);
        final BytesRefVector bytesVector = bytesBlock.asVector();
        final LongBlock longBlock = page.getBlock(longChannel);
        final LongVector longVector = longBlock.asVector();
        if (bytesVector != null) {
            try (var bytesOrds = addBytesVector(bytesVector)) {
                if (longVector != null) {
                    longIntHash.addVector(longVector, bytesOrds, addInput);
                } else {
                    longIntHash.addBlock(longBlock, bytesOrds.asBlock(), addInput);
                }
            }
        } else {
            try (var bytesOrds = addBytesBlock(bytesBlock)) {
                longIntHash.addBlock(longBlock, bytesOrds, addInput);
            }
        }
    }

    private IntVector addBytesVector(BytesRefVector bytesVector) {
        OrdinalBytesRefVector ordinals = bytesVector.asOrdinals();
        retainedInput |= ordinals != null && ordinals.isRetained();
        if (ordinals != null) {
            if (ordinals.isDense()) {
                ordinalAdds++;
                try (var dictHashOrds = addDictionary(ordinals.getDictionaryVector(), ordinals.getOrdinalsVector())) {
                    return mapOrdinalsVector(dictHashOrds, ordinals.getOrdinalsVector());
                }
            }
            IntVector bytesOrds = addRepeatedOrdinalsVector(ordinals);
            if (bytesOrds != null) {
                ordinalAdds++;
                return bytesOrds;
            }
        }
        return addBytesValues(bytesVector);
    }

    /**
     * Adds the vector values one by one, without looking for ordinals.
     */
    private IntVector addBytesValues(BytesRefVector bytesVector) {
        if (bytesHash instanceof BytesRefSwissHash swiss && swiss.shouldPrefetch()) {
            if (addBytesBatchWork == null) {
                addBytesBatchWork = new AddBytesBatchWork(blockFactory);
            }
            return addBytesBatchWork.addBytesVectorWithPrefetch(bytesVector, swiss);
        }
        int positions = bytesVector.getPositionCount();
        // Intentionally duplicated loops below so each receiver call site stays monomorphic.
        if (bytesVector instanceof BytesRefArrayVector av) {
            return addArrayBytesVector(av, positions);
        }
        if (bytesVector instanceof OrdinalBytesRefVector ov) {
            return addOrdinalBytesVector(ov, positions);
        }
        BytesRef scratch = new BytesRef();
        try (var builder = blockFactory.newIntVectorFixedBuilder(positions, true)) {
            for (int i = 0; i < positions; i++) {
                BytesRef v = bytesVector.getBytesRef(i, scratch);
                builder.appendInt(Math.toIntExact(hashOrdToGroup(bytesHash.add(v))));
            }
            return builder.build();
        }
    }

    private IntVector addArrayBytesVector(BytesRefArrayVector bytesVector, int positions) {
        BytesRef scratch = new BytesRef();
        try (var builder = blockFactory.newIntVectorFixedBuilder(positions, true)) {
            for (int i = 0; i < positions; i++) {
                BytesRef v = bytesVector.getBytesRef(i, scratch);
                builder.appendInt(Math.toIntExact(hashOrdToGroup(bytesHash.add(v))));
            }
            return builder.build();
        }
    }

    private IntVector addOrdinalBytesVector(OrdinalBytesRefVector bytesVector, int positions) {
        IntVector ords = bytesVector.getOrdinalsVector();
        BytesRefVector dict = bytesVector.getDictionaryVector();
        // Intentionally duplicated loops below so each receiver call site stays monomorphic.
        if (ords instanceof IntArrayVector ia && dict instanceof BytesRefArrayVector da) {
            return addOrdinalIntArrayBytesArray(ia, da, positions);
        }
        if (dict instanceof BytesRefArrayVector da) {
            return addOrdinalGenericIntBytesArray(ords, da, positions);
        }
        if (ords instanceof IntArrayVector ia) {
            return addOrdinalIntArrayGenericBytes(ia, dict, positions);
        }
        return addOrdinalGeneric(ords, dict, positions);
    }

    private IntVector addOrdinalIntArrayBytesArray(IntArrayVector ords, BytesRefArrayVector dict, int positions) {
        BytesRef scratch = new BytesRef();
        try (var builder = blockFactory.newIntVectorFixedBuilder(positions, true)) {
            for (int i = 0; i < positions; i++) {
                BytesRef v = dict.getBytesRef(ords.getInt(i), scratch);
                builder.appendInt(Math.toIntExact(hashOrdToGroup(bytesHash.add(v))));
            }
            return builder.build();
        }
    }

    private IntVector addOrdinalGenericIntBytesArray(IntVector ords, BytesRefArrayVector dict, int positions) {
        BytesRef scratch = new BytesRef();
        try (var builder = blockFactory.newIntVectorFixedBuilder(positions, true)) {
            for (int i = 0; i < positions; i++) {
                BytesRef v = dict.getBytesRef(ords.getInt(i), scratch);
                builder.appendInt(Math.toIntExact(hashOrdToGroup(bytesHash.add(v))));
            }
            return builder.build();
        }
    }

    private IntVector addOrdinalIntArrayGenericBytes(IntArrayVector ords, BytesRefVector dict, int positions) {
        BytesRef scratch = new BytesRef();
        try (var builder = blockFactory.newIntVectorFixedBuilder(positions, true)) {
            for (int i = 0; i < positions; i++) {
                BytesRef v = dict.getBytesRef(ords.getInt(i), scratch);
                builder.appendInt(Math.toIntExact(hashOrdToGroup(bytesHash.add(v))));
            }
            return builder.build();
        }
    }

    private IntVector addOrdinalGeneric(IntVector ords, BytesRefVector dict, int positions) {
        BytesRef scratch = new BytesRef();
        try (var builder = blockFactory.newIntVectorFixedBuilder(positions, true)) {
            for (int i = 0; i < positions; i++) {
                BytesRef v = dict.getBytesRef(ords.getInt(i), scratch);
                builder.appendInt(Math.toIntExact(hashOrdToGroup(bytesHash.add(v))));
            }
            return builder.build();
        }
    }

    private IntBlock addBytesBlock(BytesRefBlock bytesBlock) {
        OrdinalBytesRefBlock ordinals = bytesBlock.asOrdinals();
        retainedInput |= ordinals != null && ordinals.isRetained();
        if (ordinals != null) {
            if (ordinals.isDense()) {
                ordinalAdds++;
                try (var dictHashOrds = addDictionary(ordinals.getDictionaryVector(), ordinals.getOrdinalsBlock())) {
                    return mapOrdinalsBlock(dictHashOrds, ordinals.getOrdinalsBlock());
                }
            }
            IntBlock bytesOrds = addRepeatedOrdinalsBlock(ordinals);
            if (bytesOrds != null) {
                ordinalAdds++;
                return bytesOrds;
            }
        }
        final int positionCount = bytesBlock.getPositionCount();
        BytesRef scratch = new BytesRef();
        try (var builder = blockFactory.newIntBlockBuilder(positionCount, true)) {
            for (int p = 0; p < positionCount; p++) {
                int start = bytesBlock.getFirstValueIndex(p);
                int valueCount = bytesBlock.getValueCount(p);
                int end = start + valueCount;
                switch (valueCount) {
                    case 0 -> builder.appendNull();
                    case 1 -> {
                        var b = bytesBlock.getBytesRef(start, scratch);
                        builder.appendInt(Math.toIntExact(hashOrdToGroup(bytesHash.add(b))));
                    }
                    default -> {
                        // handling multi-valued
                        builder.beginPositionEntry();
                        for (int v = start; v < end; v++) {
                            var b = bytesBlock.getBytesRef(v, scratch);
                            builder.appendInt(Math.toIntExact(hashOrdToGroup(bytesHash.add(b))));
                        }
                        builder.endPositionEntry();
                    }
                }
            }
            return builder.build();
        }
    }

    /**
     * Hashes the dictionary entries {@code ords} references and returns their {@code bytesHash} ordinals, indexed by
     * dictionary ordinal. Entries no position references stay out of the hash: the dictionary can be shared with other
     * pages (a slice, a Parquet row-group dictionary), and its other entries would be hashed and kept for nothing.
     */
    private IntVector addDictionary(BytesRefVector dictionary, IntVector ords) {
        boolean[] referenced = new boolean[dictionary.getPositionCount()];
        return addDictionary(dictionary, referenced, DictionaryOrdinals.markReferenced(ords, referenced));
    }

    private IntVector addDictionary(BytesRefVector dictionary, IntBlock ords) {
        boolean[] referenced = new boolean[dictionary.getPositionCount()];
        return addDictionary(dictionary, referenced, DictionaryOrdinals.markReferenced(ords, referenced));
    }

    private IntVector addDictionary(BytesRefVector dictionary, boolean[] referenced, int referencedCount) {
        if (referencedCount == referenced.length) {
            // Nothing to leave out, so hash the dictionary as a plain vector and keep its prefetching.
            return addBytesValues(dictionary);
        }
        try (
            BytesRefVector values = DictionaryOrdinals.referencedValues(blockFactory, dictionary, referenced, referencedCount);
            IntVector valueOrds = addBytesValues(values)
        ) {
            int[] bytesOrds = new int[referenced.length];
            int v = 0;
            for (int ord = 0; ord < referenced.length; ord++) {
                bytesOrds[ord] = referenced[ord] ? valueOrds.getInt(v++) : UNREFERENCED;
            }
            return blockFactory.newIntArrayVector(bytesOrds, bytesOrds.length);
        }
    }

    /**
     * Adds an ordinals vector that is not dense but repeats its values, hashing each distinct value once.
     *
     * @return the {@code bytesHash} ordinals, or {@code null} if the vector should be hashed value by value
     */
    private IntVector addRepeatedOrdinalsVector(OrdinalBytesRefVector ordinals) {
        DictionaryOrdinals.Distinct distinct = DictionaryOrdinals.distinct(ordinals.getOrdinalsVector());
        if (distinct == null) {
            return null;
        }
        try (
            BytesRefVector values = distinct.values(blockFactory, ordinals.getDictionaryVector());
            IntVector bytesOrds = addBytesValues(values)
        ) {
            return distinct.mapLocalIds(blockFactory, bytesOrds);
        }
    }

    /**
     * Adds an ordinals block that is not dense but repeats its values, like {@link #addRepeatedOrdinalsVector}.
     *
     * @return the {@code bytesHash} ordinals, or {@code null} if the block should be hashed value by value
     */
    private IntBlock addRepeatedOrdinalsBlock(OrdinalBytesRefBlock ordinals) {
        IntBlock ords = ordinals.getOrdinalsBlock();
        DictionaryOrdinals.Distinct distinct = DictionaryOrdinals.distinct(ords);
        if (distinct == null) {
            return null;
        }
        final int positionCount = ords.getPositionCount();
        try (
            BytesRefVector values = distinct.values(blockFactory, ordinals.getDictionaryVector());
            IntVector bytesOrds = addBytesValues(values);
            var builder = blockFactory.newIntBlockBuilder(positionCount)
        ) {
            for (int p = 0; p < positionCount; p++) {
                int start = ords.getFirstValueIndex(p);
                int valueCount = ords.getValueCount(p);
                switch (valueCount) {
                    case 0 -> builder.appendNull();
                    case 1 -> builder.appendInt(bytesOrds.getInt(distinct.localId(p, ords.getInt(start))));
                    default -> {
                        int end = start + valueCount;
                        builder.beginPositionEntry();
                        for (int v = start; v < end; v++) {
                            builder.appendInt(bytesOrds.getInt(distinct.localId(p, ords.getInt(v))));
                        }
                        builder.endPositionEntry();
                    }
                }
            }
            return builder.build();
        }
    }

    /**
     * The {@code bytesHash} ordinal {@link #addDictionary} or {@link #lookupDictionary} found for a dictionary ordinal.
     */
    private static int bytesOrd(IntVector dictHashOrds, int dictOrd) {
        int bytesOrd = dictHashOrds.getInt(dictOrd);
        assert bytesOrd != UNREFERENCED : "dictionary ordinal [" + dictOrd + "] was not hashed";
        return bytesOrd;
    }

    private IntVector mapOrdinalsVector(IntVector dictHashOrds, IntVector ordinals) {
        if (ordinals.getPositionCount() > 0 && (dictHashOrds.isConstant() || ordinals.isConstant())) {
            return blockFactory.newConstantIntVector(bytesOrd(dictHashOrds, ordinals.getInt(0)), ordinals.getPositionCount());
        }
        try (var builder = blockFactory.newIntVectorFixedBuilder(ordinals.getPositionCount(), true)) {
            for (int p = 0; p < ordinals.getPositionCount(); p++) {
                int ord = bytesOrd(dictHashOrds, ordinals.getInt(p));
                builder.appendInt(p, ord);
            }
            return builder.build();
        }
    }

    private IntBlock mapOrdinalsBlock(IntVector dictHashOrds, IntBlock ordinals) {
        final int positionCount = ordinals.getPositionCount();
        try (var builder = blockFactory.newIntBlockBuilder(positionCount, true)) {
            for (int p = 0; p < positionCount; p++) {
                int valueCount = ordinals.getValueCount(p);
                int start = ordinals.getFirstValueIndex(p);
                int end = start + valueCount;
                switch (valueCount) {
                    case 0 -> builder.appendNull();
                    case 1 -> builder.appendInt(bytesOrd(dictHashOrds, ordinals.getInt(start)));
                    default -> {
                        builder.beginPositionEntry();
                        for (int v = start; v < end; v++) {
                            builder.appendInt(bytesOrd(dictHashOrds, ordinals.getInt(v)));
                        }
                        builder.endPositionEntry();
                    }
                }
            }
            return builder.build();
        }
    }

    @Override
    public ReleasableIterator<IntBlock> lookup(Page page, ByteSizeValue targetBlockSize) {
        BytesRefBlock bytesBlock = page.getBlock(bytesChannel);
        BytesRefVector bytesVector = bytesBlock.asVector();
        if (bytesVector != null) {
            try (IntVector intVector = lookupBytesVector(bytesVector)) {
                return longIntHash.lookup(page.getBlock(longChannel), intVector.asBlock(), targetBlockSize);
            }
        } else {
            try (IntBlock intBlock = lookupBytesBlock(bytesBlock)) {
                return longIntHash.lookup(page.getBlock(longChannel), intBlock, targetBlockSize);
            }
        }
    }

    /**
     * Like {@link #lookupBytesVector}, for a block.
     */
    IntBlock lookupBytesBlock(BytesRefBlock bytes) {
        final OrdinalBytesRefBlock ordinals = bytes.asOrdinals();
        if (ordinals != null && ordinals.isDense()) {
            ordinalLookups++;
            BytesRefVector dictionary = ordinals.getDictionaryVector();
            boolean[] referenced = new boolean[dictionary.getPositionCount()];
            DictionaryOrdinals.markReferenced(ordinals.getOrdinalsBlock(), referenced);
            try (var dictHashOrds = lookupDictionary(dictionary, referenced)) {
                return mapOrdinalsBlock(dictHashOrds, ordinals.getOrdinalsBlock());
            }
        }
        int positionCount = bytes.getPositionCount();
        BytesRef scratch = new BytesRef();
        try (var builder = blockFactory.newIntBlockBuilder(positionCount, true)) {
            for (int p = 0; p < positionCount; p++) {
                int start = bytes.getFirstValueIndex(p);
                int valueCount = bytes.getValueCount(p);
                int end = start + valueCount;
                switch (valueCount) {
                    case 0 -> builder.appendNull();
                    case 1 -> {
                        var b = bytes.getBytesRef(start, scratch);
                        builder.appendInt(Math.toIntExact(bytesHash.find(b)));
                    }
                    default -> {
                        // handling multi-valued
                        builder.beginPositionEntry();
                        for (int v = start; v < end; v++) {
                            var b = bytes.getBytesRef(v, scratch);
                            builder.appendInt(Math.toIntExact(bytesHash.find(b)));
                        }
                        builder.endPositionEntry();
                    }
                }
            }
            return builder.build();
        }
    }

    /**
     * Finds the {@code bytesHash} ordinal of each value, {@code -1} if absent.
     * <p>
     *     Unlike {@code add}, only {@link OrdinalBytesRefVector#isDense dense} pages take an ordinal path; others are
     *     probed per row, on purpose: going through their dictionary would cost the dictionary's size, not the page's
     *     (see {@link DictionaryOrdinals#markReferenced(IntVector, boolean[])}). Nor is the
     *     {@link DictionaryOrdinals#distinct(IntVector) repeated-ordinals} path mirrored: no production operator looks up
     *     through this hash ({@code RowInTableLookup} uses {@code PackedValuesBlockHash}).
     * </p>
     */
    IntVector lookupBytesVector(BytesRefVector bytes) {
        OrdinalBytesRefVector ordinals = bytes.asOrdinals();
        if (ordinals != null && ordinals.isDense()) {
            ordinalLookups++;
            BytesRefVector dictionary = ordinals.getDictionaryVector();
            boolean[] referenced = new boolean[dictionary.getPositionCount()];
            DictionaryOrdinals.markReferenced(ordinals.getOrdinalsVector(), referenced);
            try (var dictHashOrds = lookupDictionary(dictionary, referenced)) {
                return mapOrdinalsVector(dictHashOrds, ordinals.getOrdinalsVector());
            }
        }
        int positionCount = bytes.getPositionCount();
        BytesRef scratch = new BytesRef();
        try (var builder = blockFactory.newIntVectorFixedBuilder(positionCount, true)) {
            for (int p = 0; p < positionCount; p++) {
                var v = bytes.getBytesRef(p, scratch);
                builder.appendInt(Math.toIntExact(bytesHash.find(v)));
            }
            return builder.build();
        }
    }

    /**
     * Probes the {@code referenced} dictionary entries and returns what {@code bytesHash} found for each, {@code -1} if
     * absent, indexed by dictionary ordinal. Entries no position references are not probed.
     */
    private IntVector lookupDictionary(BytesRefVector dictionary, boolean[] referenced) {
        int[] bytesOrds = new int[referenced.length];
        BytesRef scratch = new BytesRef();
        for (int ord = 0; ord < referenced.length; ord++) {
            bytesOrds[ord] = referenced[ord] ? Math.toIntExact(bytesHash.find(dictionary.getBytesRef(ord, scratch))) : UNREFERENCED;
        }
        return blockFactory.newIntArrayVector(bytesOrds, bytesOrds.length);
    }

    @Override
    public Block[] getKeys(IntVector selected) {
        if (packedKeysHash != null) {
            assert longIntHash == null && bytesHash == null;
            return seenNulls ? unpackKeysWithNulls(selected) : unpackKeysWithoutNulls(selected);
        }
        Block[] keys = longIntHash.getKeys(selected);
        LongBlock longBlock = (LongBlock) keys[0];
        IntBlock intBlock = (IntBlock) keys[1];
        boolean success = false;
        try {
            IntVector intVector = intBlock.asVector();
            final BytesRefBlock bytesRefBlock;
            if (intVector != null) {
                // dense by the keys this page selects, not by every key in the hash: a page of a few rows over a large hash
                // still repeats its few keys
                boolean largeKeys = bytesHash.size() > 0
                    && estimatedKeyBytes(bytesHash.getBytesRefs()) / bytesHash.size() >= OrdinalBytesRefBlock.LARGE_ENTRY_BYTES;
                // a packed label set is too large to copy out per row, while small keys are cheap enough to keep the whole hash check
                if (largeKeys || retainedInput
                    ? OrdinalBytesRefBlock.isDense(selected.getPositionCount(), distinctOnPage(intVector))
                    : OrdinalBytesRefBlock.isDense(selected.getPositionCount(), bytesHash.size())) {
                    bytesRefBlock = readBytesOrdinals(intVector);
                    if (retainedInput) {
                        ((OrdinalBytesRefBlock) bytesRefBlock).retain();
                    }
                } else {
                    bytesRefBlock = readBytesVector(intVector);
                }
            } else {
                bytesRefBlock = readBytesBlock(intBlock);
            }
            intBlock.close();
            success = true;
            if (reverseOutput) {
                return new Block[] { bytesRefBlock, longBlock };
            } else {
                return new Block[] { longBlock, bytesRefBlock };
            }
        } finally {
            if (success == false) {
                Releasables.close(keys);
            }
        }
    }

    /** The number of distinct ords on the page, counted with a small open-addressing set sized to the page. */
    private static int distinctOnPage(IntVector ords) {
        int positions = ords.getPositionCount();
        int capacity = Integer.highestOneBit(Math.max(4, positions * 2 - 1)) << 1;
        int[] slots = new int[capacity];
        Arrays.fill(slots, -1);
        int mask = capacity - 1, distinct = 0;
        for (int p = 0; p < positions; p++) {
            int ord = ords.getInt(p);
            int i = (ord * 0x9E3779B9) >>> 1 & mask;
            while (slots[i] != -1 && slots[i] != ord) {
                i = (i + 1) & mask;
            }
            if (slots[i] == -1) {
                slots[i] = ord;
                distinct++;
            }
        }
        return distinct;
    }

    BytesRefBlock readBytesBlock(IntBlock ords) {
        BytesRef scratch = new BytesRef();
        try (var builder = blockFactory.newBytesRefBlockBuilder(ords.getPositionCount())) {
            for (int p = 0; p < ords.getPositionCount(); p++) {
                if (ords.isNull(p)) {
                    builder.appendNull();
                } else {
                    assert ords.getValueCount(p) == 1 : "expected single-valued ords; got " + ords;
                    final int ord = ords.getInt(ords.getFirstValueIndex(p));
                    builder.appendBytesRef(bytesHash.get(ord, scratch));
                }
            }
            return builder.build();
        }
    }

    BytesRefBlock readBytesVector(IntVector ords) {
        BytesRef scratch = new BytesRef();
        try (var builder = blockFactory.newBytesRefVectorBuilder(ords.getPositionCount())) {
            for (int p = 0; p < ords.getPositionCount(); p++) {
                builder.appendBytesRef(bytesHash.get(ords.getInt(p), scratch));
            }
            return builder.build().asBlock();
        }
    }

    BytesRefBlock readBytesOrdinals(IntVector oldOrds) {
        final long dictSize = bytesHash.size();
        blockFactory.adjustBreaker(dictSize * Integer.BYTES);
        IntVector newOrds = null;
        BytesRefVector dict = null;
        try {
            int nextOrd = 0;
            final int[] mappedOrds = new int[Math.toIntExact(dictSize)];
            Arrays.fill(mappedOrds, -1);
            try (var builder = blockFactory.newIntVectorFixedBuilder(oldOrds.getPositionCount())) {
                for (int i = 0; i < oldOrds.getPositionCount(); i++) {
                    int ord = oldOrds.getInt(i);
                    int newOrd = mappedOrds[ord];
                    if (newOrd == -1) {
                        newOrd = nextOrd++;
                        mappedOrds[ord] = newOrd;
                    }
                    builder.appendInt(i, newOrd);
                }
                newOrds = builder.build();
            }
            try (var builder = blockFactory.newBytesRefVectorBuilder(nextOrd)) {
                BytesRef scratch = new BytesRef();
                nextOrd = 0;
                for (int p = 0; p < oldOrds.getPositionCount(); p++) {
                    int ord = oldOrds.getInt(p);
                    if (mappedOrds[ord] == nextOrd) {
                        builder.appendBytesRef(bytesHash.get(ord, scratch));
                        nextOrd++;
                    }
                }
                dict = builder.build();
            }
            var result = new OrdinalBytesRefVector(newOrds, dict).asBlock();
            dict = null;
            newOrds = null;
            return result;
        } finally {
            blockFactory.adjustBreaker(-dictSize * Integer.BYTES);
            Releasables.close(newOrds, dict);
        }
    }

    @Override
    public IntVector nonEmpty() {
        if (packedKeysHash != null) {
            return blockFactory.newIntRangeVector(0, Math.toIntExact(packedKeysHash.size()));
        } else {
            return longIntHash.nonEmpty();
        }
    }

    @Override
    public int numKeys() {
        if (packedKeysHash != null) {
            return Math.toIntExact(packedKeysHash.size());
        } else {
            return longIntHash.numKeys();
        }
    }

    @Override
    public long estimatedBytesForPartitioning() {
        if (packedKeysHash != null) {
            return estimatedKeyBytes(packedKeysHash.getBytesRefs());
        }
        return estimatedKeyBytes(bytesHash.getBytesRefs()) + longIntHash.estimatedBytesForPartitioning();
    }

    @Override
    public BitArray seenGroupIds(BigArrays bigArrays) {
        if (packedKeysHash != null) {
            return new SeenGroupIds.Range(0, Math.toIntExact(packedKeysHash.size())).seenGroupIds(bigArrays);
        } else {
            return longIntHash.seenGroupIds(bigArrays);
        }
    }

    @Override
    public void close() {
        Releasables.close(packedKeysHash, bytesHash, longIntHash);
        if (addBytesBatchWork != null) {
            addBytesBatchWork.prefetchBarrier.flush();
        }
    }

    // for testing
    int effectiveEmitBatchSize() {
        return emitBatchSize;
    }

    long ordinalAdds() {
        return ordinalAdds;
    }

    long ordinalLookups() {
        return ordinalLookups;
    }

    long bytesHashSize() {
        return bytesHash == null ? 0 : bytesHash.size();
    }

    @Override
    public void ensureCapacity(int size) {
        if (packedKeysHash != null) {
            packedKeysHash.ensureCapacity(size);
        }
        if (longIntHash != null) {
            longIntHash.ensureCapacity(size);
        }
    }

    @Override
    public String toString() {
        final long ramBytesUsed;
        if (packedKeysHash != null) {
            ramBytesUsed = packedKeysHash.ramBytesUsed();
        } else {
            ramBytesUsed = bytesHash.ramBytesUsed() + longIntHash.hash.ramBytesUsed();
        }
        return "LongBytesRefBlockHash{keys=[LongKey[channel="
            + longChannel
            + "], BytesRefKey[channel="
            + bytesChannel
            + "]], entries="
            + numKeys()
            + ", size="
            + ramBytesUsed
            + "b, ordinalAdds="
            + ordinalAdds
            + ", ordinalLookups="
            + ordinalLookups
            + "}";
    }

    private static class AddBytesBatchWork {
        private static final int PREFETCH_BATCH = 64;
        private final PrefetchBarrier prefetchBarrier = new PrefetchBarrier();
        private final BlockFactory blockFactory;
        private final long[] batchHashes = new long[PREFETCH_BATCH];
        private final BytesRef[] batchKeys;

        AddBytesBatchWork(BlockFactory blockFactory) {
            this.blockFactory = blockFactory;
            batchKeys = new BytesRef[PREFETCH_BATCH];
            for (int i = 0; i < PREFETCH_BATCH; i++) {
                batchKeys[i] = new BytesRef();
            }
        }

        private IntVector addBytesVectorWithPrefetch(BytesRefVector vector, BytesRefSwissHash swiss) {
            int positions = vector.getPositionCount();
            // Intentionally duplicated loops below so each receiver call site stays monomorphic.
            if (vector instanceof BytesRefArrayVector av) {
                return addArrayBytesVectorWithPrefetch(av, positions, swiss);
            }
            if (vector instanceof OrdinalBytesRefVector ov) {
                return addOrdinalBytesVectorWithPrefetch(ov, positions, swiss);
            }
            return addGenericBytesVectorWithPrefetch(vector, positions, swiss);
        }

        private IntVector addArrayBytesVectorWithPrefetch(BytesRefArrayVector vector, int positions, BytesRefSwissHash swiss) {
            int dummy = 0;
            try (var builder = blockFactory.newIntVectorFixedBuilder(positions, true)) {
                for (int offset = 0; offset < positions; offset += PREFETCH_BATCH) {
                    int batchSize = Math.min(PREFETCH_BATCH, positions - offset);
                    for (int i = 0; i < batchSize; i++) {
                        vector.getBytesRef(offset + i, batchKeys[i]);
                        batchHashes[i] = BytesRefSwissHash.hash64(batchKeys[i]);
                        dummy ^= swiss.prefetch(batchHashes[i]);
                    }
                    for (int i = 0; i < batchSize; i++) {
                        final long id = swiss.addWithHash(batchKeys[i], batchHashes[i]);
                        builder.appendInt(Math.toIntExact(hashOrdToGroup(id)));
                    }
                }
                clearBatchKeys();
                prefetchBarrier.consume(dummy);
                return builder.build();
            }
        }

        private IntVector addOrdinalBytesVectorWithPrefetch(OrdinalBytesRefVector vector, int positions, BytesRefSwissHash swiss) {
            IntVector ords = vector.getOrdinalsVector();
            BytesRefVector dict = vector.getDictionaryVector();
            // Intentionally duplicated loops below so each receiver call site stays monomorphic.
            if (ords instanceof IntArrayVector ia && dict instanceof BytesRefArrayVector da) {
                return addOrdinalIntArrayBytesArrayWithPrefetch(ia, da, positions, swiss);
            }
            if (dict instanceof BytesRefArrayVector da) {
                return addOrdinalGenericIntBytesArrayWithPrefetch(ords, da, positions, swiss);
            }
            if (ords instanceof IntArrayVector ia) {
                return addOrdinalIntArrayGenericBytesWithPrefetch(ia, dict, positions, swiss);
            }
            return addOrdinalGenericWithPrefetch(ords, dict, positions, swiss);
        }

        private IntVector addOrdinalIntArrayBytesArrayWithPrefetch(
            IntArrayVector ords,
            BytesRefArrayVector dict,
            int positions,
            BytesRefSwissHash swiss
        ) {
            int dummy = 0;
            try (var builder = blockFactory.newIntVectorFixedBuilder(positions, true)) {
                for (int offset = 0; offset < positions; offset += PREFETCH_BATCH) {
                    int batchSize = Math.min(PREFETCH_BATCH, positions - offset);
                    for (int i = 0; i < batchSize; i++) {
                        dict.getBytesRef(ords.getInt(offset + i), batchKeys[i]);
                        batchHashes[i] = BytesRefSwissHash.hash64(batchKeys[i]);
                        dummy ^= swiss.prefetch(batchHashes[i]);
                    }
                    for (int i = 0; i < batchSize; i++) {
                        final long id = swiss.addWithHash(batchKeys[i], batchHashes[i]);
                        builder.appendInt(Math.toIntExact(hashOrdToGroup(id)));
                    }
                }
                clearBatchKeys();
                prefetchBarrier.consume(dummy);
                return builder.build();
            }
        }

        private IntVector addOrdinalGenericIntBytesArrayWithPrefetch(
            IntVector ords,
            BytesRefArrayVector dict,
            int positions,
            BytesRefSwissHash swiss
        ) {
            int dummy = 0;
            try (var builder = blockFactory.newIntVectorFixedBuilder(positions, true)) {
                for (int offset = 0; offset < positions; offset += PREFETCH_BATCH) {
                    int batchSize = Math.min(PREFETCH_BATCH, positions - offset);
                    for (int i = 0; i < batchSize; i++) {
                        dict.getBytesRef(ords.getInt(offset + i), batchKeys[i]);
                        batchHashes[i] = BytesRefSwissHash.hash64(batchKeys[i]);
                        dummy ^= swiss.prefetch(batchHashes[i]);
                    }
                    for (int i = 0; i < batchSize; i++) {
                        final long id = swiss.addWithHash(batchKeys[i], batchHashes[i]);
                        builder.appendInt(Math.toIntExact(hashOrdToGroup(id)));
                    }
                }
                clearBatchKeys();
                prefetchBarrier.consume(dummy);
                return builder.build();
            }
        }

        private IntVector addOrdinalIntArrayGenericBytesWithPrefetch(
            IntArrayVector ords,
            BytesRefVector dict,
            int positions,
            BytesRefSwissHash swiss
        ) {
            int dummy = 0;
            try (var builder = blockFactory.newIntVectorFixedBuilder(positions, true)) {
                for (int offset = 0; offset < positions; offset += PREFETCH_BATCH) {
                    int batchSize = Math.min(PREFETCH_BATCH, positions - offset);
                    for (int i = 0; i < batchSize; i++) {
                        dict.getBytesRef(ords.getInt(offset + i), batchKeys[i]);
                        batchHashes[i] = BytesRefSwissHash.hash64(batchKeys[i]);
                        dummy ^= swiss.prefetch(batchHashes[i]);
                    }
                    for (int i = 0; i < batchSize; i++) {
                        final long id = swiss.addWithHash(batchKeys[i], batchHashes[i]);
                        builder.appendInt(Math.toIntExact(hashOrdToGroup(id)));
                    }
                }
                clearBatchKeys();
                prefetchBarrier.consume(dummy);
                return builder.build();
            }
        }

        private IntVector addOrdinalGenericWithPrefetch(IntVector ords, BytesRefVector dict, int positions, BytesRefSwissHash swiss) {
            int dummy = 0;
            try (var builder = blockFactory.newIntVectorFixedBuilder(positions, true)) {
                for (int offset = 0; offset < positions; offset += PREFETCH_BATCH) {
                    int batchSize = Math.min(PREFETCH_BATCH, positions - offset);
                    for (int i = 0; i < batchSize; i++) {
                        dict.getBytesRef(ords.getInt(offset + i), batchKeys[i]);
                        batchHashes[i] = BytesRefSwissHash.hash64(batchKeys[i]);
                        dummy ^= swiss.prefetch(batchHashes[i]);
                    }
                    for (int i = 0; i < batchSize; i++) {
                        final long id = swiss.addWithHash(batchKeys[i], batchHashes[i]);
                        builder.appendInt(Math.toIntExact(hashOrdToGroup(id)));
                    }
                }
                clearBatchKeys();
                prefetchBarrier.consume(dummy);
                return builder.build();
            }
        }

        private IntVector addGenericBytesVectorWithPrefetch(BytesRefVector vector, int positions, BytesRefSwissHash swiss) {
            int dummy = 0;
            try (var builder = blockFactory.newIntVectorFixedBuilder(positions, true)) {
                for (int offset = 0; offset < positions; offset += PREFETCH_BATCH) {
                    int batchSize = Math.min(PREFETCH_BATCH, positions - offset);
                    for (int i = 0; i < batchSize; i++) {
                        vector.getBytesRef(offset + i, batchKeys[i]);
                        batchHashes[i] = BytesRefSwissHash.hash64(batchKeys[i]);
                        dummy ^= swiss.prefetch(batchHashes[i]);
                    }
                    for (int i = 0; i < batchSize; i++) {
                        final long id = swiss.addWithHash(batchKeys[i], batchHashes[i]);
                        builder.appendInt(Math.toIntExact(hashOrdToGroup(id)));
                    }
                }
                clearBatchKeys();
                prefetchBarrier.consume(dummy);
                return builder.build();
            }
        }

        private void clearBatchKeys() {
            for (int i = 0; i < PREFETCH_BATCH; i++) {
                batchKeys[i].bytes = BytesRef.EMPTY_BYTES;
                batchKeys[i].offset = 0;
                batchKeys[i].length = 0;
            }
        }
    }

    @Override
    public void clear() {
        if (longIntHash != null) {
            longIntHash.clear();
        }
        if (bytesHash != null) {
            bytesHash.clear();
        }
        if (packedKeysHash != null) {
            packedKeysHash.clear();
        }
        seenNulls = false;
        ordinalAdds = 0;
        ordinalLookups = 0;
    }

    private record PartitionedHashKeysWithSeenNull(PartitionedHashKeys delegate, boolean seenNull) implements PartitionedHashKeys {
        @Override
        public int keysInPartition(int partition) {
            return delegate.keysInPartition(partition);
        }

        @Override
        public void releasePartition(CircuitBreaker breaker, int partition) {
            delegate.releasePartition(breaker, partition);
        }

        @Override
        public void releaseAll(CircuitBreaker breaker) {
            delegate.releaseAll(breaker);
        }
    }

    @Override
    public PartitionedHashKeys splitPartition(CircuitBreaker breaker, PartitionSplitter partitionSplitter) {
        if (longIntHash != null
            && longIntHash.hash instanceof LongLongSwissHash longSwiss
            && bytesHash instanceof BytesRefSwissHash bytesSwiss) {
            try (BytesRefArray packedKeys = longIntHash.seenBlocks ? packKeysWithNulls(longSwiss) : packKeysWithoutNulls(longSwiss)) {
                PartitionedHashKeys partitioned = bytesSwiss.splitPartition(breaker, packedKeys, partitionSplitter);
                return new PartitionedHashKeysWithSeenNull(partitioned, longIntHash.seenBlocks);
            }
        }
        throw new UnsupportedOperationException(getClass().getSimpleName() + " doesn't support partitioning");
    }

    @Override
    public boolean combinePartition(PartitionedHashKeys keys, int partitionIndex, int[] resultIds) {
        if (bytesHash != null) {
            if (longIntHash.numKeys() > 0 || bytesHash.size() > 0) {
                throw new IllegalStateException("pending old keys while trying to combine partition");
            }
            longIntHash.close();
            longIntHash = null;
            if (bytesHash instanceof BytesRefSwissHash bytesSwiss) {
                packedKeysHash = bytesSwiss;
                bytesHash = null;
            } else {
                throw new UnsupportedOperationException(getClass().getSimpleName() + " doesn't support partitioning");
            }
        }
        assert packedKeysHash != null;
        PartitionedHashKeysWithSeenNull withSeenNull = (PartitionedHashKeysWithSeenNull) keys;
        seenNulls |= withSeenNull.seenNull;
        return packedKeysHash.combinePartition(withSeenNull.delegate, partitionIndex, resultIds);
    }

    private static final VarHandle LONG_HANDLE = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.nativeOrder());
    private static final int PACKED_PREFIX_LENGTH = 1 + Long.BYTES;
    private static final byte BYTES_NULL = 1;
    private static final byte LONG_NULL = 2;

    BytesRefArray packKeysWithoutNulls(LongLongSwissHash longHash) {
        final int numKeys = numKeys();
        BytesRefArray dict = bytesHash.getBytesRefs();
        final byte[] prefix = new byte[PACKED_PREFIX_LENGTH];
        final BytesRef prefixBytes = new BytesRef(prefix);
        final long bytesHint = numKeys * (PACKED_PREFIX_LENGTH + (dict.size() > 0 ? dict.totalBytes() / dict.size() : 0));
        BytesRef scratch = new BytesRef();
        var out = new BytesRefArray(numKeys, blockFactory.bigArrays(), bytesHint);
        boolean success = false;
        try {
            for (int id = 0; id < numKeys; id++) {
                long key1 = longHash.getKey1(id);
                long key2 = longHash.getKey2(id);
                LONG_HANDLE.set(prefix, 1, key1);
                dict.get((int) key2, scratch);
                out.append(prefixBytes, scratch);
            }
            success = true;
            return out;
        } finally {
            if (success == false) {
                out.close();
            }
        }
    }

    BytesRefArray packKeysWithNulls(LongLongSwissHash longHash) {
        final int numKeys = numKeys();
        BytesRefArray dict = bytesHash.getBytesRefs();
        final byte[] prefix = new byte[PACKED_PREFIX_LENGTH];
        final BytesRef prefixBytes = new BytesRef(prefix);
        final long bytesHint = numKeys * (PACKED_PREFIX_LENGTH + (dict.size() > 0 ? dict.totalBytes() / dict.size() : 0));
        BytesRef scratch = new BytesRef();
        var out = new BytesRefArray(numKeys, blockFactory.bigArrays(), bytesHint);
        boolean success = false;
        try {
            for (int id = 0; id < numKeys; id++) {
                long key1 = longHash.getKey1(id);
                long key2 = longHash.getKey2(id);
                byte flags = 0;
                if ((key2 & LongIntBlockHash.LONG_NULL_MASK) != 0) {
                    flags |= LONG_NULL;
                }
                final boolean bytesNull = (key2 & LongIntBlockHash.INT_NULL_MASK) != 0;
                if (bytesNull) {
                    flags |= BYTES_NULL;
                }
                prefix[0] = flags;
                LONG_HANDLE.set(prefix, 1, key1);
                if (bytesNull) {
                    out.append(prefixBytes);
                } else {
                    dict.get((int) (key2 & LongIntBlockHash.WIDEN), scratch);
                    out.append(prefixBytes, scratch);
                }
            }
            success = true;
            return out;
        } finally {
            if (success == false) {
                out.close();
            }
        }
    }

    private Block[] unpackKeysWithoutNulls(IntVector selected) {
        final int positions = selected.getPositionCount();
        final BytesRefArray keys = packedKeysHash.getBytesRefs();
        final BytesRef scratch = new BytesRef();
        LongVector longs = null;
        try (
            var longBuilder = blockFactory.newLongVectorFixedBuilder(positions);
            var bytesBuilder = blockFactory.newBytesRefVectorBuilder(positions)
        ) {
            for (int i = 0; i < positions; i++) {
                keys.get(selected.getInt(i), scratch);
                longBuilder.appendLong(i, (long) LONG_HANDLE.get(scratch.bytes, scratch.offset + 1));
                scratch.offset += PACKED_PREFIX_LENGTH;
                scratch.length -= PACKED_PREFIX_LENGTH;
                bytesBuilder.appendBytesRef(scratch);
            }
            longs = longBuilder.build();
            BytesRefVector bytes = bytesBuilder.build();
            Block[] result = reverseOutput
                ? new Block[] { bytes.asBlock(), longs.asBlock() }
                : new Block[] { longs.asBlock(), bytes.asBlock() };
            longs = null;
            return result;
        } finally {
            Releasables.close(longs);
        }
    }

    private Block[] unpackKeysWithNulls(IntVector selected) {
        final int positions = selected.getPositionCount();
        final BytesRefArray keys = packedKeysHash.getBytesRefs();
        final BytesRef scratch = new BytesRef();
        LongBlock longs = null;
        try (
            var longBuilder = blockFactory.newLongBlockBuilder(positions);
            var bytesBuilder = blockFactory.newBytesRefBlockBuilder(positions)
        ) {
            for (int i = 0; i < positions; i++) {
                keys.get(selected.getInt(i), scratch);
                final byte flags = scratch.bytes[scratch.offset];
                if ((flags & LONG_NULL) == 0) {
                    longBuilder.appendLong((long) LONG_HANDLE.get(scratch.bytes, scratch.offset + 1));
                } else {
                    longBuilder.appendNull();
                }
                if ((flags & BYTES_NULL) == 0) {
                    scratch.offset += PACKED_PREFIX_LENGTH;
                    scratch.length -= PACKED_PREFIX_LENGTH;
                    bytesBuilder.appendBytesRef(scratch);
                } else {
                    assert scratch.length == PACKED_PREFIX_LENGTH : "null bytes key must have no payload; got " + scratch.length;
                    bytesBuilder.appendNull();
                }
            }
            longs = longBuilder.build();
            BytesRefBlock bytes = bytesBuilder.build();
            Block[] result = reverseOutput ? new Block[] { bytes, longs } : new Block[] { longs, bytes };
            longs = null;
            return result;
        } finally {
            Releasables.close(longs);
        }
    }

}
