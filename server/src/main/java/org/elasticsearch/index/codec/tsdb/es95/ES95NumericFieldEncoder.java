/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.tsdb.es95;

import org.apache.lucene.store.ByteBuffersDataOutput;
import org.apache.lucene.store.IndexOutput;
import org.elasticsearch.index.codec.tsdb.NumericFieldWriter;
import org.elasticsearch.index.codec.tsdb.pipeline.PipelineDescriptor;
import org.elasticsearch.index.codec.tsdb.pipeline.numeric.NumericBlockEncoder;
import org.elasticsearch.index.codec.tsdb.pipeline.numeric.NumericEncoder;

import java.io.IOException;

/**
 * Per-field encoder for the ES95 TSDB format.
 *
 * <p>ES95 differs from ES819 in that the encoding pipeline is selected per field
 * at write time by a {@link org.elasticsearch.index.codec.tsdb.pipeline.PipelineConfigResolver},
 * rather than being fixed for the whole format. Two pieces of output therefore depend on
 * the same per-field resolution:
 * <ul>
 *   <li>the {@link NumericBlockEncoder} that encodes each value block, and</li>
 *   <li>the {@link PipelineDescriptor} written into the field's metadata header so the
 *       reader can reconstruct the matching pipeline at search time.</li>
 * </ul>
 *
 * <p>This class bundles both outputs behind a single per-field handle built from one
 * {@link NumericEncoder} (i.e. one pipeline resolution). It implements
 * {@link NumericFieldWriter.Encoder} so it can be returned from
 * {@code NumericFieldWriter.encoder(FieldContext)} and used to drive per-block encoding,
 * while exposing {@link #descriptor()} to the ES95 writer for the metadata write that
 * follows. Keeping the block encoder and descriptor in lockstep here prevents the field's
 * metadata from drifting from the bytes it describes.
 *
 * <p>ES819 has no equivalent because its pipeline is implicit: there is no per-field
 * descriptor to persist, so a bare {@code Encoder} lambda suffices.
 */
final class ES95NumericFieldEncoder implements NumericFieldWriter.Encoder {

    private final NumericBlockEncoder blockEncoder;
    private final PipelineDescriptor descriptor;

    ES95NumericFieldEncoder(final NumericEncoder numericEncoder) {
        this.blockEncoder = numericEncoder.newBlockEncoder();
        this.descriptor = numericEncoder.descriptor();
    }

    @Override
    public void encodeBlock(final long[] values, final int blockSize, final IndexOutput data) throws IOException {
        blockEncoder.encode(values, blockSize, data);
    }

    /**
     * Encodes the last block of a field, of which only the first {@code count} values are real. The reader never
     * returns the values past {@code count}, so they can hold anything. Filling them with zeros, as the shared
     * writer does for other formats, widens the block's range whenever the real values are far from zero: a
     * partial {@code @timestamp} block packs at 32 bits per value instead of 0.
     *
     * <p>This tries each {@link TailPadding} and writes whichever encodes smallest. Zero padding is one of the
     * candidates, so the block is never larger than before. Encoding the block several times may update
     * per-block caches in the pipeline stages (e.g. ALP's exponent cache); that is harmless because no block of
     * this field follows the last one.
     */
    void encodeLastBlock(final long[] values, int count, int blockSize, final IndexOutput data) throws IOException {
        assert count >= 1 && count <= blockSize : "count [" + count + "] must be in [1, " + blockSize + "]";
        final long[] padded = new long[blockSize];
        final ByteBuffersDataOutput candidate = new ByteBuffersDataOutput();
        byte[] best = null;
        for (TailPadding padding : TailPadding.values()) {
            System.arraycopy(values, 0, padded, 0, count);
            padding.fill(padded, count);
            candidate.reset();
            blockEncoder.encode(padded, blockSize, candidate);
            if (best == null || candidate.size() < best.length) {
                best = candidate.toArrayCopy();
            }
        }
        data.writeBytes(best, best.length);
    }

    PipelineDescriptor descriptor() {
        return descriptor;
    }

    /** Ways to fill the unused slots of a field's last block. */
    enum TailPadding {
        /** Zeros: what every format wrote before. */
        ZERO,
        /** Repeat the last real value: best for gauges, whose range it leaves unchanged. */
        REPEAT_LAST,
        /** Continue the last step: best for timestamps and counters, where a constant-stride run stays constant-stride. */
        CONTINUE_STEP;

        void fill(final long[] block, int count) {
            final long last = block[count - 1];
            final long step = count >= 2 ? last - block[count - 2] : 0;
            for (int i = count; i < block.length; i++) {
                // NOTE: CONTINUE_STEP may overflow and wrap; the padded values are never read back, so any
                // long is valid, and a wrapped block simply loses the size comparison.
                block[i] = switch (this) {
                    case ZERO -> 0L;
                    case REPEAT_LAST -> last;
                    case CONTINUE_STEP -> last + step * (i - count + 1);
                };
            }
        }
    }
}
