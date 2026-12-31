/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.zstd;

import org.apache.lucene.codecs.compressing.CompressionMode;
import org.apache.lucene.codecs.compressing.Compressor;
import org.apache.lucene.codecs.compressing.Decompressor;
import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.store.AlreadyClosedException;
import org.apache.lucene.store.ByteBuffersDataInput;
import org.apache.lucene.store.DataInput;
import org.apache.lucene.store.DataOutput;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.util.ArrayUtil;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.lucene.store.IndexInputUtils;
import org.elasticsearch.zstd.Zstd;

import java.io.IOException;
import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.ValueLayout;

public class ZstdCompressionMode extends CompressionMode {
    private final int level;
    private final boolean fullReach;

    public ZstdCompressionMode(int level) {
        this(level, false);
    }

    /**
     * @param level     the zstd compression level
     * @param fullReach whether the match window spans the whole input, see {@link Zstd#compressWithFullReach}. It only
     *                  changes inputs that are larger than the window of level 1, and it is only available at level 1.
     */
    public ZstdCompressionMode(int level, boolean fullReach) {
        if (fullReach && level != 1) {
            throw new IllegalArgumentException("full reach requires level 1, got level [" + level + "]");
        }
        this.level = level;
        this.fullReach = fullReach;
    }

    @Override
    public Compressor newCompressor() {
        return new ZstdCompressor(level, fullReach);
    }

    @Override
    public Decompressor newDecompressor() {
        return new ZstdDecompressor();
    }

    @Override
    public String toString() {
        return fullReach ? "ZSTD(level=" + level + ", fullReach)" : "ZSTD(level=" + level + ")";
    }

    private static final class ZstdCompressor extends Compressor {

        final int level;
        final boolean fullReach;

        private ZstdCompressor(int level, boolean fullReach) {
            this.level = level;
            this.fullReach = fullReach;
        }

        @Override
        public void compress(ByteBuffersDataInput buffersInput, DataOutput out) throws IOException {
            final Zstd zstd = Zstd.instance();

            final int srcLen = Math.toIntExact(buffersInput.length());
            if (srcLen == 0) {
                return;
            }

            final int compressBound = zstd.compressBound(srcLen);

            // NOTE: We are allocating/deallocating heap buffers on each call. We could save allocations by reusing these buffers, though
            // this would come at the expense of higher permanent memory usage. Benchmarks suggested that there is some performance to save
            // there, but it wouldn't be a game changer either.
            // Also note that calls to #compress implicitly allocate memory under the hood for e.g. hash tables and chain tables that help
            // identify duplicate strings. So if we wanted to avoid allocating memory on every compress call, we should also look into
            // reusing compression contexts, which are not small and would increase permanent memory usage as well.
            final byte[] src = new byte[srcLen];
            buffersInput.readBytes(src, 0, srcLen);
            final byte[] dest = new byte[compressBound];

            final int compressedLen = fullReach
                ? zstd.compressWithFullReach(dest, 0, compressBound, src, 0, srcLen)
                : zstd.compress(dest, 0, compressBound, src, 0, srcLen, level);
            out.writeVInt(compressedLen);
            out.writeBytes(dest, 0, compressedLen);
        }

        @Override
        public void close() throws IOException {}
    }

    static final class ZstdDecompressor extends Decompressor {

        // we can safely store and share a single Zstd instance, since we only use thread-safe decompress
        static final Zstd ZSTD = Zstd.instance();

        private ZstdDecompressor() {}

        @Override
        public void decompress(DataInput in, int originalLength, int offset, int length, BytesRef bytes) throws IOException {
            if (originalLength == 0) {
                bytes.offset = 0;
                bytes.length = 0;
                return;
            }
            final int compressedLength = in.readVInt();
            if (bytes.bytes.length >= originalLength || isFullDecompress(offset, length, originalLength)) {
                bytes.bytes = ArrayUtil.growNoCopy(bytes.bytes, originalLength);
                decompressDirect(in, compressedLength, originalLength, offset, length, bytes);
            } else {
                decompressSlice(in, compressedLength, originalLength, offset, length, bytes);
            }
        }

        private static boolean isFullDecompress(int offset, int length, int originalLength) {
            return offset == 0 && length == originalLength;
        }

        /** Decompress directly into bytes.bytes, then set offset/length view. */
        void decompressDirect(DataInput in, int cLen, int origLen, int off, int len, BytesRef bytes) throws IOException {
            MemorySegment dst = MemorySegment.ofArray(bytes.bytes).asSlice(0, origLen);
            int decompressedLen = decompressInput(in, cLen, dst);
            checkLength(decompressedLen, origLen, in);
            bytes.offset = off;
            bytes.length = len;
        }

        /** Decompress into a temporary off-heap buffer, copy only the needed range into bytes.bytes. */
        void decompressSlice(DataInput in, int cLen, int origLen, int off, int len, BytesRef bytes) throws IOException {
            try (Arena arena = Arena.ofConfined()) {
                MemorySegment tmp = arena.allocate(origLen);
                int decompressedLen = decompressInput(in, cLen, tmp);
                checkLength(decompressedLen, origLen, in);
                bytes.bytes = ArrayUtil.growNoCopy(bytes.bytes, len);
                MemorySegment.copy(tmp, ValueLayout.JAVA_BYTE, off, bytes.bytes, 0, len);
                bytes.offset = 0;
                bytes.length = len;
            }
        }

        static int decompressInput(DataInput in, int compressedLength, MemorySegment dst) throws IOException {
            if (in instanceof IndexInput indexIn && IndexInputUtils.canUseSegmentSlices(indexIn)) {
                try (Arena arena = Arena.ofConfined()) {
                    return IndexInputUtils.withSlice(
                        indexIn,
                        compressedLength,
                        len -> arena.allocate(len, ValueLayout.JAVA_LONG.byteAlignment()),
                        src -> ZSTD.decompress(dst, src)
                    );
                } catch (@SuppressWarnings("unused") AlreadyClosedException e) {
                    // Region evicted mid-read — fall through to copy path
                }
            }
            return copyAndDecompress(in, compressedLength, dst);
        }

        static int copyAndDecompress(DataInput in, int compressedLength, MemorySegment dst) throws IOException {
            byte[] src = new byte[compressedLength];
            in.readBytes(src, 0, compressedLength);
            return ZSTD.decompress(dst, MemorySegment.ofArray(src));
        }

        static void checkLength(int decompressedLen, int originalLength, DataInput in) throws CorruptIndexException {
            if (decompressedLen != originalLength) {
                throw new CorruptIndexException("Expected " + originalLength + " decompressed bytes, got " + decompressedLen, in);
            }
        }

        @Override
        public Decompressor clone() {
            return new ZstdDecompressor();
        }
    }
}
