/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefVector;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.OrdinalBytesRefBlock;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;

import java.util.List;

/**
 * Shared, null-safe concatenation of the per-run/per-bucket {@link Block} chunks produced by the
 * sparse decode paths ({@link PageColumnReader#readBatchSparse} and
 * {@link ParquetColumnExtractor}). Every chunk in a call belongs to the same logical column and
 * therefore shares one {@link ElementType}; the only variation is that an all-null run arrives as a
 * {@link ElementType#NULL} {@code ConstantNullBlock}.
 *
 * <p>The subtlety this helper exists to remove: resolving the builder's element type from the
 * <em>first</em> chunk is wrong when that first chunk is an all-null run. A
 * {@code ConstantNullBlock.Builder} rejects any non-null {@code copyFrom}, so a null-leading run
 * followed by a run with values throws {@code "can't append non-null values to a null block"}. We
 * instead resolve the type from the first non-{@code NULL} chunk, so chunk ordering cannot poison
 * the builder. Typed builders already append nulls for any {@code ConstantNullBlock} chunk, so
 * every mixed ordering (null-leading, null-trailing, interleaved) round-trips correctly.
 *
 * <p>Keyword chunks that are all {@link OrdinalBytesRefBlock}s over one dictionary vector (one
 * column chunk shares a single vector across its batches) and dense over it stay ordinal: only
 * the ordinals are copied, see {@code concatSharedDictionary}. A single constant run (the decoder
 * emits one for any run of one repeated value, including every one-row run) prevents that and
 * the chunks are copied value by value.
 *
 * <p>Ownership contract: on success every input chunk is closed (for a single chunk, that chunk is
 * returned unchanged) and the caller owns the returned block. If replacement allocation fails, this
 * helper closes nothing — the caller's existing catch/finally is responsible for releasing the
 * chunks (see {@link PageColumnReader#readBatchSparse} and {@link ParquetColumnExtractor}). Once the
 * replacement is allocated and release of multiple inputs begins, {@link #concat} closes every
 * input chunk (and the replacement if any input close fails) before rethrowing; callers whose own
 * cleanup handler still holds the input collection must use {@link #concatKeepInputs} and clear
 * their collection before releasing inputs.
 */
final class BlockChunks {

    private BlockChunks() {}

    /**
     * Concatenates {@code chunks} (all belonging to one column) into a single block whose position
     * count is the sum of each chunk's positions. The result size is derived entirely from the chunks:
     * the typed path's {@code build()} count and the all-null path's
     * {@link BlockFactory#newConstantNullBlock ConstantNullBlock} both use that same summed size, so
     * the two paths cannot diverge. Callers that need a hard output-size invariant assert it themselves
     * against their chunk list (see {@link PageColumnReader#readBatchSparse}); the gather path
     * ({@link ParquetColumnExtractor#stitchAndGather}) deliberately concatenates only the unique
     * per-bucket positions and expands duplicates afterwards, so no fixed count fits here. A fail-fast
     * assert fires if two genuinely different (non-{@code NULL}) element types reach the same concat,
     * which would indicate an upstream decode bug rather than a benign null run.
     *
     * <p>Closes every input chunk on success; if allocation fails, leaves all inputs open for the
     * caller. If closing any input fails after allocation, closes all remaining inputs and the
     * replacement before rethrowing. A single chunk is handed back as the result, transferring its
     * ownership the same way.
     */
    static Block concat(List<Block> chunks, BlockFactory blockFactory) {
        Releasable[] inputs = chunks.size() > 1 ? chunks.toArray(Releasable[]::new) : null;
        Block result = concatKeepInputs(chunks, blockFactory);
        if (inputs != null) {
            ParquetReadFailures.closeConsumedOrReleaseReplacement(result, inputs);
        }
        return result;
    }

    /**
     * Allocates and populates the concatenated block without closing {@code chunks} (for a single
     * chunk, returns that chunk unchanged). On throw nothing has been returned and every input
     * chunk remains open for the caller to release.
     */
    static Block concatKeepInputs(List<Block> chunks, BlockFactory blockFactory) {
        assert chunks.isEmpty() == false : "concat requires at least one chunk";
        if (chunks.size() == 1) {
            return chunks.get(0);
        }

        int total = 0;
        ElementType type = ElementType.NULL;
        for (Block b : chunks) {
            total += b.getPositionCount();
            ElementType et = b.elementType();
            if (et != ElementType.NULL) {
                assert type == ElementType.NULL || type == et : "mixed element types " + type + " vs " + et;
                type = et;
            }
        }

        if (type == ElementType.NULL) {
            return blockFactory.newConstantNullBlock(total);
        }

        if (type == ElementType.BYTES_REF) {
            // Chunks cut from one column chunk share its dictionary vector; keep them ordinal instead
            // of copying every value's bytes. Null when the chunks are not all ordinal over that one
            // dictionary (plain pages, constant runs, another chunk's dictionary) or the merge would
            // be sparse over it: copy values below.
            Block merged = concatSharedDictionary(chunks, blockFactory);
            if (merged != null) {
                return merged;
            }
        }

        try (Block.Builder builder = type.newBlockBuilder(total, blockFactory)) {
            for (Block chunk : chunks) {
                builder.copyFrom(chunk, 0, chunk.getPositionCount());
            }
            return builder.build();
        }
    }

    /**
     * Concatenates the chunks into one ordinal block by copying only their ordinals, when every
     * chunk is either an {@link OrdinalBytesRefBlock} over the same dictionary instance or an
     * all-null {@code ConstantNullBlock}, and the merged values are dense over that dictionary
     * ({@link OrdinalBytesRefBlock#isDense}, counting values rather than positions as its instance
     * form does). A sparse result is copied instead: consumers with a dictionary fast path do work
     * proportional to the dictionary, and a sparse block is cheap to copy. Dictionaries are
     * compared by identity only, as comparing contents costs as much as the copy this avoids.
     * Returns {@code null}, having allocated nothing, when the chunks do not qualify. Closes no
     * chunk; on success the result holds its own dictionary reference.
     */
    @Nullable
    private static OrdinalBytesRefBlock concatSharedDictionary(List<Block> chunks, BlockFactory blockFactory) {
        BytesRefVector dictionary = null;
        Block.MvOrdering mvOrdering = null;
        int estimatedValues = 0;
        long nonNullValues = 0;
        for (Block chunk : chunks) {
            // An all-null chunk holds no values; an ordinal chunk's count is read once, as it may scan nulls.
            int chunkValues = 0;
            if (chunk instanceof OrdinalBytesRefBlock ordinal) {
                BytesRefVector chunkDictionary = ordinal.getDictionaryVector();
                if (dictionary == null) {
                    dictionary = chunkDictionary;
                    mvOrdering = ordinal.mvOrdering();
                } else if (dictionary != chunkDictionary) {
                    return null;
                } else if (mvOrdering != ordinal.mvOrdering()) {
                    mvOrdering = Block.MvOrdering.UNORDERED;
                }
                chunkValues = ordinal.getOrdinalsBlock().getTotalValueCount();
                nonNullValues += chunkValues;
            } else if (chunk.elementType() != ElementType.NULL) {
                return null;
            }
            // A null position still takes a slot in the builder, a multivalued one takes one per value.
            estimatedValues += Math.max(chunk.getPositionCount(), chunkValues);
        }
        if (dictionary == null || OrdinalBytesRefBlock.isDense(nonNullValues, dictionary.getPositionCount()) == false) {
            return null;
        }
        IntBlock mergedOrdinals;
        try (IntBlock.Builder builder = blockFactory.newIntBlockBuilder(estimatedValues)) {
            for (Block chunk : chunks) {
                // An all-null chunk appends nulls; ordinals without nulls or multivalues are copied in bulk.
                Block source = chunk instanceof OrdinalBytesRefBlock ordinal ? ordinal.getOrdinalsBlock() : chunk;
                builder.copyFrom(source, 0, source.getPositionCount());
            }
            mergedOrdinals = builder.mvOrdering(mvOrdering).build();
        }
        // Nothing below can throw, so the dictionary ref is handed to the result as soon as it is taken.
        dictionary.incRef();
        return new OrdinalBytesRefBlock(mergedOrdinals, dictionary);
    }
}
