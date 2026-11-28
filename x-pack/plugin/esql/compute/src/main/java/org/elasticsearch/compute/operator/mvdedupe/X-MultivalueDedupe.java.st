/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.operator.mvdedupe;

import org.apache.lucene.util.ArrayUtil;
$if(BytesRef)$
import org.apache.lucene.util.BytesRef;
$endif$
import org.elasticsearch.common.util.$Hash$Table;
import org.elasticsearch.compute.aggregation.GroupingAggregatorFunction;
import org.elasticsearch.compute.aggregation.blockhash.BlockHash;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
$if(int)$
import org.elasticsearch.compute.data.IntBlock;

$elseif(long)$
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.LongBlock;

$elseif(DoubleRange)$
import org.elasticsearch.compute.data.DoubleRangeBlock;
import org.elasticsearch.compute.data.DoubleRangeBlockBuilder.DoubleRange;
import org.elasticsearch.compute.data.IntBlock;

$else$
import org.elasticsearch.compute.data.$Type$Block;
import org.elasticsearch.compute.data.IntBlock;
$endif$

import java.util.Arrays;

/**
 * Removes duplicate values from multivalued positions.
 * This class is generated. Edit {@code X-MultivalueDedupe.java.st} instead.
 */
public class MultivalueDedupe$Type$ {
    /**
     * The number of entries before we switch from and {@code n^2} strategy
     * with low overhead to an {@code n*log(n)} strategy with higher overhead.
     * The choice of number has been experimentally derived.
     */
$if(BytesRef)$
    static final int ALWAYS_COPY_MISSING = 20;  // TODO BytesRef should try adding to the hash *first* and then comparing.
$elseif(DoubleRange)$
    static final int ALWAYS_COPY_MISSING = 20;
$elseif(double)$
    static final int ALWAYS_COPY_MISSING = 110;
$else$
    static final int ALWAYS_COPY_MISSING = 300;
$endif$

    /**
     * The {@link Block} being deduplicated.
     */
    final $Type$Block block;
    /**
     * Oversized array of values that contains deduplicated values after
     * running {@link #copyMissing} and sorted values after calling
     * {@link #copyAndSort}
     */
    $type$[] work = new $type$[ArrayUtil.oversize(2, $BYTES$)];
    /**
     * After calling {@link #copyMissing} or {@link #copyAndSort} this is
     * the number of values in {@link #work} for the current position.
     */
    int w;
    /**
     * After {@link #copyMissingSkippingNullElements}, the index in {@link #work} at which the position's first
     * {@code null} element falls, or {@code -1} if it holds none. The other copy methods reset it.
     */
    int nullAt = -1;

    public MultivalueDedupe$Type$($Type$Block block) {
        this.block = block;
$if(BytesRef)$
        // TODO very large numbers might want a hash based implementation - and for BytesRef that might not be that big
        fillWork(0, work.length);
$elseif(DoubleRange)$
        fillWork(0, work.length);
$endif$
    }

    /**
     * Remove duplicate values from each position and write the results to a
     * {@link Block} using an adaptive algorithm based on the size of the input list.
     */
    public $Type$Block dedupeToBlockAdaptive(BlockFactory blockFactory) {
        if (block.mvDeduplicated()) {
            block.incRef();
            return block;
        }
        try ($Type$Block.Builder builder = blockFactory.new$Type$BlockBuilder(block.getPositionCount())) {
            boolean nullElements = block.mayHaveNullElements();
            for (int p = 0; p < block.getPositionCount(); p++) {
                if (block.isNull(p)) {
                    builder.appendNull();
                    continue;
                }
                int count = block.getValueCount(p);
                int first = block.getFirstValueIndex(p);
                if (nullElements && block.nullElementCount(p) > 0) {
                    copyMissingSkippingNullElements(first, count);
                    writeUniquedWorkWithNull(builder);
                    continue;
                }
                switch (count) {
$if(BytesRef)$
                    case 1 -> builder.appendBytesRef(block.getBytesRef(first, work[0]));
$elseif(DoubleRange)$
                    case 1 -> builder.appendDoubleRange(block.getDoubleRange(first, work[0]));
$else$
                    case 1 -> builder.append$Type$(block.get$Type$(first));
$endif$
                    default -> {
                        /*
                         * It's better to copyMissing when there are few unique values
                         * and better to copy and sort when there are many unique values.
                         * The more duplicate values there are the more comparatively worse
                         * copyAndSort is. But we don't know how many unique values there
                         * because our job is to find them. So we use the count of values
                         * as a proxy that is fast to test. It's not always going to be
                         * optimal but it has the nice property of being quite quick on
                         * short lists and not n^2 levels of terrible on long ones.
                         *
                         * It'd also be possible to make a truly hybrid mechanism that
                         * switches from copyMissing to copyUnique once it collects enough
                         * unique values. The trouble is that the switch is expensive and
                         * makes kind of a "hole" in the performance of that mechanism where
                         * you may as well have just gone with either of the two other
                         * strategies. So we just don't try it for now.
                         */
                        if (count < ALWAYS_COPY_MISSING) {
                            copyMissing(first, count);
                            writeUniquedWork(builder);
                        } else {
                            copyAndSort(first, count);
                            deduplicatedSortedWork(builder);
                        }
                    }
                }
            }
            return builder.build();
        }
    }

    /**
     * Remove duplicate values from each position and write the results to a
     * {@link Block} using an algorithm with very low overhead but {@code n^2}
     * case complexity for larger. Prefer {@link #dedupeToBlockAdaptive}
     * which picks based on the number of elements at each position.
     */
    public $Type$Block dedupeToBlockUsingCopyAndSort(BlockFactory blockFactory) {
        if (block.mvDeduplicated()) {
            block.incRef();
            return block;
        }
        try ($Type$Block.Builder builder = blockFactory.new$Type$BlockBuilder(block.getPositionCount())) {
            boolean nullElements = block.mayHaveNullElements();
            for (int p = 0; p < block.getPositionCount(); p++) {
                if (block.isNull(p)) {
                    builder.appendNull();
                    continue;
                }
                int count = block.getValueCount(p);
                int first = block.getFirstValueIndex(p);
                if (nullElements && block.nullElementCount(p) > 0) {
                    copyMissingSkippingNullElements(first, count);
                    writeUniquedWorkWithNull(builder);
                    continue;
                }
                switch (count) {
$if(BytesRef)$
                    case 1 -> builder.appendBytesRef(block.getBytesRef(first, work[0]));
$elseif(DoubleRange)$
                    case 1 -> builder.appendDoubleRange(block.getDoubleRange(first, work[0]));
$else$
                    case 1 -> builder.append$Type$(block.get$Type$(first));
$endif$
                    default -> {
                        copyAndSort(first, count);
                        deduplicatedSortedWork(builder);
                    }
                }
            }
            return builder.build();
        }
    }

    /**
     * Remove duplicate values from each position and write the results to a
     * {@link Block} using an algorithm that sorts all values. It has a higher
     * overhead for small numbers of values at each position than
     * {@link #dedupeToBlockUsingCopyMissing} for large numbers of values the
     * performance is dominated by the {@code n*log n} sort. Prefer
     * {@link #dedupeToBlockAdaptive} unless you need the results sorted.
     */
    public $Type$Block dedupeToBlockUsingCopyMissing(BlockFactory blockFactory) {
        if (block.mvDeduplicated()) {
            block.incRef();
            return block;
        }
        try ($Type$Block.Builder builder = blockFactory.new$Type$BlockBuilder(block.getPositionCount())) {
            boolean nullElements = block.mayHaveNullElements();
            for (int p = 0; p < block.getPositionCount(); p++) {
                if (block.isNull(p)) {
                    builder.appendNull();
                    continue;
                }
                int count = block.getValueCount(p);
                int first = block.getFirstValueIndex(p);
                if (nullElements && block.nullElementCount(p) > 0) {
                    copyMissingSkippingNullElements(first, count);
                    writeUniquedWorkWithNull(builder);
                    continue;
                }
                switch (count) {
$if(BytesRef)$
                    case 1 -> builder.appendBytesRef(block.getBytesRef(first, work[0]));
$elseif(DoubleRange)$
                    case 1 -> builder.appendDoubleRange(block.getDoubleRange(first, work[0]));
$else$
                    case 1 -> builder.append$Type$(block.get$Type$(first));
$endif$
                    default -> {
                        copyMissing(first, count);
                        writeUniquedWork(builder);
                    }
                }
            }
            return builder.build();
        }
    }

    /**
     * Sort values from each position and write the results to a {@link Block}.
     */
    public $Type$Block sortToBlock(BlockFactory blockFactory, boolean ascending) {
        try ($Type$Block.Builder builder = blockFactory.new$Type$BlockBuilder(block.getPositionCount())) {
            boolean nullElements = block.mayHaveNullElements();
            for (int p = 0; p < block.getPositionCount(); p++) {
                if (block.isNull(p)) {
                    builder.appendNull();
                    continue;
                }
                int count = block.getValueCount(p);
                int first = block.getFirstValueIndex(p);
                if (nullElements && block.nullElementCount(p) > 0) {
                    int nulls = copySkippingNullElementsAndSort(first, count);
                    writeSortedWorkWithNulls(builder, ascending, nulls);
                    continue;
                }
                switch (count) {
$if(BytesRef)$
                    case 1 -> builder.appendBytesRef(block.getBytesRef(first, work[0]));
$elseif(DoubleRange)$
                    case 1 -> builder.appendDoubleRange(block.getDoubleRange(first, work[0]));
$else$
                    case 1 -> builder.append$Type$(block.get$Type$(first));
$endif$
                    default -> {
                        copyAndSort(first, count);
                        writeSortedWork(builder, ascending);
                    }
                }
            }
            return builder.build();
        }
    }

    /**
     * Dedupe values, add them to the hash, and build an {@link IntBlock} of
     * their hashes. This block is suitable for passing as the grouping block
     * to a {@link GroupingAggregatorFunction}.
     */
    public MultivalueDedupe.HashResult hashAdd(BlockFactory blockFactory, $Hash$Table hash) {
        try (IntBlock.Builder builder = blockFactory.newIntBlockBuilder(block.getPositionCount())) {
            boolean sawNull = false;
            boolean nullElements = block.mayHaveNullElements();
            for (int p = 0; p < block.getPositionCount(); p++) {
                if (block.isNull(p)) {
                    sawNull = true;
                    builder.appendInt(0);
                    continue;
                }
                int count = block.getValueCount(p);
                int first = block.getFirstValueIndex(p);
                if (nullElements && block.nullElementCount(p) > 0) {
                    // a null element groups as null does: into the null group, beside the position's values
                    sawNull = true;
                    copyMissingSkippingNullElements(first, count);
                    hashAddUniquedWorkWithNull(hash, builder);
                    continue;
                }
                switch (count) {
                    case 1 -> {
$if(BytesRef)$
                        BytesRef v = block.getBytesRef(first, work[0]);
$elseif(DoubleRange)$
                        DoubleRange v = block.getDoubleRange(first, work[0]);
$else$
                        $type$ v = block.get$Type$(first);
$endif$
                        hashAdd(builder, hash, v);
                    }
                    default -> {
                        if (count < ALWAYS_COPY_MISSING) {
                            copyMissing(first, count);
                            hashAddUniquedWork(hash, builder);
                        } else {
                            copyAndSort(first, count);
                            hashAddSortedWork(hash, builder);
                        }
                    }
                }
            }
            return new MultivalueDedupe.HashResult(builder.build(), sawNull);
        }
    }

    /**
     * Dedupe values and build an {@link IntBlock} of their hashes. This block is
     * suitable for passing as the grouping block to a {@link GroupingAggregatorFunction}.
     */
    public IntBlock hashLookup(BlockFactory blockFactory, $Hash$Table hash) {
        try (IntBlock.Builder builder = blockFactory.newIntBlockBuilder(block.getPositionCount())) {
            boolean nullElements = block.mayHaveNullElements();
            for (int p = 0; p < block.getPositionCount(); p++) {
                if (block.isNull(p)) {
                    builder.appendInt(0);
                    continue;
                }
                int count = block.getValueCount(p);
                int first = block.getFirstValueIndex(p);
                if (nullElements && block.nullElementCount(p) > 0) {
                    copyMissingSkippingNullElements(first, count);
                    hashLookupUniquedWorkWithNull(hash, builder);
                    continue;
                }
                switch (count) {
                    case 1 -> {
$if(BytesRef)$
                        BytesRef v = block.getBytesRef(first, work[0]);
$elseif(DoubleRange)$
                        DoubleRange v = block.getDoubleRange(first, work[0]);
$else$
                        $type$ v = block.get$Type$(first);
$endif$
                        hashLookupSingle(builder, hash, v);
                    }
                    default -> {
                        if (count < ALWAYS_COPY_MISSING) {
                            copyMissing(first, count);
                            hashLookupUniquedWork(hash, builder);
                        } else {
                            copyAndSort(first, count);
                            hashLookupSortedWork(hash, builder);
                        }
                    }
                }
            }
            return builder.build();
        }
    }

    /**
     * Build a {@link BatchEncoder} which deduplicates values at each position
     * and then encodes the results into a {@code byte[]} which can be used for
     * things like hashing many fields together.
     */
    public BatchEncoder batchEncoder(int batchSize) {
        block.incRef();
        return new BatchEncoder.$Type$s(batchSize) {
            @Override
            protected void readNextBatch() {
                int position = firstPosition();
                if (w > 0 || nullAt >= 0) {
                    // The last block didn't fit so we have to *make* it fit; a pending [null] has w == 0 and nullAt == 0
$if(BytesRef)$
                    ensureCapacity(workSize(), w + (nullAt >= 0 ? 1 : 0));
$else$
                    ensureCapacity(w + (nullAt >= 0 ? 1 : 0));
$endif$
                    startPosition();
                    encodeUniquedWork(this);
                    endPosition();
                    position++;
                }
                boolean nullElements = block.mayHaveNullElements();
                for (; position < block.getPositionCount(); position++) {
                    if (block.isNull(position)) {
                        encodeNull();
                        continue;
                    }
                    int count = block.getValueCount(position);
                    int first = block.getFirstValueIndex(position);
                    if (nullElements && block.nullElementCount(position) > 0) {
                        // a null element encodes as a null position does: as an empty value, beside the values
                        copyMissingSkippingNullElements(first, count);
$if(BytesRef)$
                        if (hasCapacity(workSize(), w + 1)) {
$else$
                        if (hasCapacity(w + 1)) {
$endif$
                            startPosition();
                            encodeUniquedWork(this);
                            endPosition();
                            continue;
                        }
                        return;
                    }
                    switch (count) {
                        case 1 -> {
$if(BytesRef)$
                            BytesRef v = block.getBytesRef(first, work[0]);
                            if (hasCapacity(v.length, 1)) {
$elseif(DoubleRange)$
                            DoubleRange v = block.getDoubleRange(first, work[0]);
                            if (hasCapacity(1)) {
$else$
                            $type$ v = block.get$Type$(first);
                            if (hasCapacity(1)) {
$endif$
                                startPosition();
                                encode(v);
                                endPosition();
                            } else {
                                work[0] = v;
                                w = 1;
                                nullAt = -1;
                                return;
                            }
                        }
                        default -> {
                            if (count < ALWAYS_COPY_MISSING) {
                                copyMissing(first, count);
                            } else {
                                copyAndSort(first, count);
                                convertSortedWorkToUnique();
                            }
$if(BytesRef)$
                            if (hasCapacity(workSize(), w)) {
$else$
                            if (hasCapacity(w)) {
$endif$
                                startPosition();
                                encodeUniquedWork(this);
                                endPosition();
                            } else {
                                return;
                            }
                        }
                    }
                }
            }

$if(BytesRef)$
            private int workSize() {
                int size = 0;
                for (int i = 0; i < w; i++) {
                    size += work[i].length;
                }
                return size;
            }
$endif$

            @Override
            public void close() {
                block.decRef();
            }
        };
    }

    /**
     * Copy all value from the position into {@link #work} and then
     * sorts it {@code n * log(n)}.
     */
    void copyAndSort(int first, int count) {
        grow(count);
        int end = first + count;
        nullAt = -1;

        w = 0;
        for (int i = first; i < end; i++) {
$if(BytesRef)$
            work[w] = block.getBytesRef(i, work[w]);
            w++;
$elseif(DoubleRange)$
            block.getDoubleRange(i, work[w]);
            w++;
$else$
            work[w++] = block.get$Type$(i);
$endif$
        }

        Arrays.sort(work, 0, w);
    }

    /**
     * Fill {@link #work} with the unique values in the position by scanning
     * all fields already copied {@code n^2}.
     */
    void copyMissing(int first, int count) {
        grow(count);
        int end = first + count;
        nullAt = -1;

$if(BytesRef)$
        work[0] = block.getBytesRef(first, work[0]);
$elseif(DoubleRange)$
        block.getDoubleRange(first, work[0]);
$else$
        work[0] = block.get$Type$(first);
$endif$
        w = 1;
        i: for (int i = first + 1; i < end; i++) {
$if(BytesRef)$
            $type$ v = block.getBytesRef(i, work[w]);
$elseif(DoubleRange)$
            DoubleRange v = block.getDoubleRange(i, work[w]);
$else$
            $type$ v = block.get$Type$(i);
$endif$
            for (int j = 0; j < w; j++) {
$if(BytesRef)$
                if (v.equals(work[j])) {
$elseif(DoubleRange)$
                if (v.equals(work[j])) {
$else$
                if (v == work[j]) {
$endif$
                    continue i;
                }
            }
            work[w++] = v;
        }
    }

    /**
     * Writes an already deduplicated {@link #work} to a {@link $Type$Block.Builder}.
     */
    private void writeUniquedWork($Type$Block.Builder builder) {
        if (w == 1) {
            builder.append$Type$(work[0]);
            return;
        }
        builder.beginPositionEntry();
        for (int i = 0; i < w; i++) {
            builder.append$Type$(work[i]);
        }
        builder.endPositionEntry();
    }

    /**
     * Writes a sorted {@link #work} to a {@link $Type$Block.Builder}, skipping duplicates.
     */
    private void deduplicatedSortedWork($Type$Block.Builder builder) {
        builder.beginPositionEntry();
        $type$ prev = work[0];
        builder.append$Type$(prev);
        for (int i = 1; i < w; i++) {
$if(BytesRef)$
            if (false == prev.equals(work[i])) {
$elseif(DoubleRange)$
            if (false == prev.equals(work[i])) {
$else$
            if (prev != work[i]) {
$endif$
                prev = work[i];
                builder.append$Type$(prev);
            }
        }
        builder.endPositionEntry();
    }

    /**
     * Writes a {@link #work} to a {@link $Type$Block.Builder}.
     */
    private void writeSortedWork($Type$Block.Builder builder, boolean ascending) {
        builder.beginPositionEntry();
        for (int i = 0; i < w; i++) {
            if (ascending) {
                builder.append$Type$(work[i]);
            } else {
                builder.append$Type$(work[w - i - 1]);
            }
        }
        builder.endPositionEntry();
    }

    /**
     * Writes an already deduplicated {@link #work} to a hash.
     */
    private void hashAddUniquedWork($Hash$Table hash, IntBlock.Builder builder) {
        if (w == 1) {
            hashAdd(builder, hash, work[0]);
            return;
        }
        builder.beginPositionEntry();
        for (int i = 0; i < w; i++) {
            hashAdd(builder, hash, work[i]);
        }
        builder.endPositionEntry();
    }

    /**
     * Writes a sorted {@link #work} to a hash, skipping duplicates.
     */
    private void hashAddSortedWork($Hash$Table hash, IntBlock.Builder builder) {
        if (w == 1) {
            hashAdd(builder, hash, work[0]);
            return;
        }
        builder.beginPositionEntry();
        $type$ prev = work[0];
        hashAdd(builder, hash, prev);
        for (int i = 1; i < w; i++) {
            if (false == valuesEqual(prev, work[i])) {
                prev = work[i];
                hashAdd(builder, hash, prev);
            }
        }
        builder.endPositionEntry();
    }

    /**
     * Looks up an already deduplicated {@link #work} to a hash.
     */
    private void hashLookupUniquedWork($Hash$Table hash, IntBlock.Builder builder) {
        if (w == 1) {
            hashLookupSingle(builder, hash, work[0]);
            return;
        }

        int i = 1;
        long firstLookup = hashLookup(hash, work[0]);
        while (firstLookup < 0) {
            if (i >= w) {
                // Didn't find any values
                builder.appendNull();
                return;
            }
            firstLookup = hashLookup(hash, work[i]);
            i++;
        }

        /*
         * Step 2 - find the next unique value in the hash
         */
        boolean foundSecond = false;
        while (i < w) {
            long nextLookup = hashLookup(hash, work[i]);
            if (nextLookup >= 0) {
                builder.beginPositionEntry();
                appendFound(builder, firstLookup);
                appendFound(builder, nextLookup);
                i++;
                foundSecond = true;
                break;
            }
            i++;
        }

        /*
         * Step 3a - we didn't find a second value, just emit the first one
         */
        if (false == foundSecond) {
            appendFound(builder, firstLookup);
            return;
        }

        /*
         * Step 3b - we found a second value, search for more
         */
        while (i < w) {
            long nextLookup = hashLookup(hash, work[i]);
            if (nextLookup >= 0) {
                appendFound(builder, nextLookup);
            }
            i++;
        }
        builder.endPositionEntry();
    }

    /**
     * Looks up a sorted {@link #work} to a hash, skipping duplicates.
     */
    private void hashLookupSortedWork($Hash$Table hash, IntBlock.Builder builder) {
        if (w == 1) {
            hashLookupSingle(builder, hash, work[0]);
            return;
        }

        /*
         * Step 1 - find the first unique value in the hash
         *   i will contain the next value to probe
         *   prev will contain the first value in the array contained in the hash
         *   firstLookup will contain the first value in the hash
         */
        int i = 1;
        $type$ prev = work[0];
        long firstLookup = hashLookup(hash, prev);
        while (firstLookup < 0) {
            if (i >= w) {
                // Didn't find any values
                builder.appendNull();
                return;
            }
            prev = work[i];
            firstLookup = hashLookup(hash, prev);
            i++;
        }

        /*
         * Step 2 - find the next unique value in the hash
         */
        boolean foundSecond = false;
        while (i < w) {
            if (false == valuesEqual(prev, work[i])) {
                long nextLookup = hashLookup(hash, work[i]);
                if (nextLookup >= 0) {
                    prev = work[i];
                    builder.beginPositionEntry();
                    appendFound(builder, firstLookup);
                    appendFound(builder, nextLookup);
                    i++;
                    foundSecond = true;
                    break;
                }
            }
            i++;
        }

        /*
         * Step 3a - we didn't find a second value, just emit the first one
         */
        if (false == foundSecond) {
            appendFound(builder, firstLookup);
            return;
        }

        /*
         * Step 3b - we found a second value, search for more
         */
        while (i < w) {
            if (false == valuesEqual(prev, work[i])) {
                long nextLookup = hashLookup(hash, work[i]);
                if (nextLookup >= 0) {
                    prev = work[i];
                    appendFound(builder, nextLookup);
                }
            }
            i++;
        }
        builder.endPositionEntry();
    }

    /**
     * Writes a deduplicated {@link #work} to a {@link BatchEncoder.$Type$s}.
     */
    private void encodeUniquedWork(BatchEncoder.$Type$s encoder) {
        for (int i = 0; i < w; i++) {
            encoder.encode(work[i]);
        }
        if (nullAt >= 0) {
            encoder.encodeNullValue();
        }
    }

    /**
     * {@link #copyMissing} for a position holding {@code null} elements: fills {@link #work} with its unique values,
     * skipping the {@code null} elements, and records in {@link #nullAt} where the first one falls. {@code n^2}, as
     * {@link #copyMissing}, whatever the count: positions holding {@code null} elements are not on the fast path.
     */
    void copyMissingSkippingNullElements(int first, int count) {
        grow(count);
        int end = first + count;
        w = 0;
        nullAt = -1;
        i: for (int i = first; i < end; i++) {
            if (block.isNullElement(i)) {
                if (nullAt < 0) {
                    nullAt = w;
                }
                continue;
            }
$if(BytesRef)$
            $type$ v = block.getBytesRef(i, work[w]);
$elseif(DoubleRange)$
            DoubleRange v = block.getDoubleRange(i, work[w]);
$else$
            $type$ v = block.get$Type$(i);
$endif$
            for (int j = 0; j < w; j++) {
                if (valuesEqual(v, work[j])) {
                    continue i;
                }
            }
            work[w++] = v;
        }
    }

    /**
     * {@link #copyAndSort} for a position holding {@code null} elements: sorts its values, keeping duplicates and
     * skipping the {@code null} elements, and returns how many there were.
     */
    int copySkippingNullElementsAndSort(int first, int count) {
        grow(count);
        int end = first + count;
        w = 0;
        nullAt = -1;
        int nulls = 0;
        for (int i = first; i < end; i++) {
            if (block.isNullElement(i)) {
                nulls++;
                continue;
            }
$if(BytesRef)$
            work[w] = block.getBytesRef(i, work[w]);
            w++;
$elseif(DoubleRange)$
            block.getDoubleRange(i, work[w]);
            w++;
$else$
            work[w++] = block.get$Type$(i);
$endif$
        }
        Arrays.sort(work, 0, w);
        return nulls;
    }

    /** Writes {@link #work} with one {@code null} element at {@link #nullAt}, where the position's first one was. */
    private void writeUniquedWorkWithNull($Type$Block.Builder builder) {
        builder.beginPositionEntry();
        for (int i = 0; i < w; i++) {
            if (i == nullAt) {
                builder.appendNullElement();
            }
            builder.append$Type$(work[i]);
        }
        if (nullAt == w) {
            builder.appendNullElement();
        }
        builder.endPositionEntry();
    }

    /** Writes a sorted {@link #work} and {@code nulls} {@code null} elements, last ascending and first descending, as SORT places nulls. */
    private void writeSortedWorkWithNulls($Type$Block.Builder builder, boolean ascending, int nulls) {
        builder.beginPositionEntry();
        if (ascending == false) {
            for (int n = 0; n < nulls; n++) {
                builder.appendNullElement();
            }
        }
        for (int i = 0; i < w; i++) {
            builder.append$Type$(ascending ? work[i] : work[w - i - 1]);
        }
        if (ascending) {
            for (int n = 0; n < nulls; n++) {
                builder.appendNullElement();
            }
        }
        builder.endPositionEntry();
    }

    /** Adds {@link #work} to the hash beside the null group, {@code 0}, which a {@code null} element joins. */
    private void hashAddUniquedWorkWithNull($Hash$Table hash, IntBlock.Builder builder) {
        if (w == 0) {
            builder.appendInt(0);
            return;
        }
        builder.beginPositionEntry();
        builder.appendInt(0);
        for (int i = 0; i < w; i++) {
            hashAdd(builder, hash, work[i]);
        }
        builder.endPositionEntry();
    }

    /** Looks {@link #work} up in the hash beside the null group, {@code 0}, which a {@code null} element joins. */
    private void hashLookupUniquedWorkWithNull($Hash$Table hash, IntBlock.Builder builder) {
        if (w == 0) {
            builder.appendInt(0);
            return;
        }
        builder.beginPositionEntry();
        builder.appendInt(0);
        for (int i = 0; i < w; i++) {
            long found = hashLookup(hash, work[i]);
            if (found >= 0) {
                appendFound(builder, found);
            }
        }
        builder.endPositionEntry();
    }

    /**
     * Converts {@link #work} from sorted array to a deduplicated array.
     */
    private void convertSortedWorkToUnique() {
        $type$ prev = work[0];
        int end = w;
        w = 1;
        for (int i = 1; i < end; i++) {
            if (false == valuesEqual(prev, work[i])) {
$if(BytesRef)$
                prev = work[i];
                work[w].bytes = prev.bytes;
                work[w].offset = prev.offset;
                work[w].length = prev.length;
                w++;
            }
$elseif(DoubleRange)$
                prev = work[i];
                work[w].reset(prev.from(), prev.to());
                w++;
            }
$else$
                prev = work[i];
                work[w++] = prev;
            }
$endif$
        }
    }

    private void grow(int size) {
$if(BytesRef)$
        int prev = work.length;
        work = ArrayUtil.grow(work, size);
        fillWork(prev, work.length);
$elseif(DoubleRange)$
        int prev = work.length;
        work = ArrayUtil.grow(work, size);
        fillWork(prev, work.length);
$else$
        work = ArrayUtil.grow(work, size);
$endif$
    }

$if(BytesRef)$
    private void fillWork(int from, int to) {
        for (int i = from; i < to; i++) {
            work[i] = new BytesRef();
        }
    }

$elseif(DoubleRange)$
    private void fillWork(int from, int to) {
        for (int i = from; i < to; i++) {
            work[i] = new DoubleRange();
        }
    }

$endif$
    private void hashAdd(IntBlock.Builder builder, $Hash$Table hash, $type$ v) {
$if(double)$
        appendFound(builder, hash.add(Double.doubleToLongBits(v)));
$elseif(DoubleRange)$
        appendFound(builder, hash.add(Double.doubleToLongBits(v.from()), Double.doubleToLongBits(v.to())));
$else$
        appendFound(builder, hash.add(v));
$endif$
    }

    private long hashLookup($Hash$Table hash, $type$ v) {
$if(double)$
        return hash.find(Double.doubleToLongBits(v));
$elseif(DoubleRange)$
        return hash.find(Double.doubleToLongBits(v.from()), Double.doubleToLongBits(v.to()));
$else$
        return hash.find(v);
$endif$
    }

    private void hashLookupSingle(IntBlock.Builder builder, $Hash$Table hash, $type$ v) {
        long found = hashLookup(hash, v);
        if (found >= 0) {
            appendFound(builder, found);
        } else {
            builder.appendNull();
        }
    }

    private void appendFound(IntBlock.Builder builder, long found) {
        builder.appendInt(Math.toIntExact(BlockHash.hashOrdToGroupNullReserved(found)));
    }

    private static boolean valuesEqual($type$ lhs, $type$ rhs) {
$if(BytesRef)$
        return lhs.equals(rhs);
$elseif(DoubleRange)$
        return lhs.equals(rhs);
$else$
        return lhs == rhs;
$endif$
    }
}
