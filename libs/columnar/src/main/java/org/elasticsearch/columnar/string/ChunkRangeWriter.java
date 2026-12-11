/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.columnar.string;

import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.BytesRefBuilder;

import java.io.IOException;
import java.util.Arrays;

/**
 * Writes the region of {@link ChunkRangeSkip}, or settles that the column keeps none. An ascending column keeps none
 * and records no verdict, also where its nulls or multi-valued documents keep a search from bisecting it. For any
 * other column {@link SkipEligibility} decides once all slots have arrived.
 *
 * <p>Whether to keep the region is known only at the end and takes every entry to answer, so the entries are held on
 * the heap until then: at most three arrays of {@link ChunkRangeSkip#MAX_SHARED_BYTES} plus
 * {@link AdaptivePlainSkip#boundBytes()} bytes per compressed chunk of the column.
 */
final class ChunkRangeWriter implements PlainSkipKind.Writer {

    private final long numValues;
    private final int boundBytes;
    private final SkipEligibility eligibility;
    private final ValueOrder order = new ValueOrder();
    private final BytesRefBuilder minimum = new BytesRefBuilder();
    private final BytesRefBuilder maximum = new BytesRefBuilder();
    private final ProbeSampler probeSampler;

    private long[] firstSlots = new long[16];
    private int[] firstDocs = new int[16];
    private byte[] flags = new byte[16];
    private byte[][] lowers = new byte[16][];
    private byte[][] uppers = new byte[16][];
    private byte[][] probes = new byte[16][];
    private int entries;
    private boolean entryOpen;
    private boolean entryHasValue;
    private int ownerChunk = -1;
    private long nextAddress;

    ChunkRangeWriter(long numValues, StringColumnOptions options) {
        this.numValues = numValues;
        this.boundBytes = options.adaptivePlainSkip().boundBytes();
        this.eligibility = options.adaptivePlainSkip().eligibility();
        this.probeSampler = new ProbeSampler(ChunkRangeSkip.MAX_SHARED_BYTES + boundBytes);
    }

    @Override
    public void add(long address, int doc, int chunk, BytesRef value, boolean repeat) {
        if (address != nextAddress) {
            throw new IllegalStateException("slot [" + address + "] arrived when [" + nextAddress + "] was expected");
        }
        if (chunk < ownerChunk) {
            throw new IllegalStateException("slot [" + address + "] is owned by the chunk [" + chunk + "] after [" + ownerChunk + "]");
        }
        nextAddress++;
        if (chunk != ownerChunk) {
            sealEntry();
            startEntry(address, doc);
            ownerChunk = chunk;
        }
        if (value == null) {
            return;
        }
        probeSampler.offer(value);
        if (repeat && entryHasValue) {
            return;
        }
        if (repeat == false) {
            order.accept(value);
        }
        if (entryHasValue == false) {
            minimum.copyBytes(value);
            maximum.copyBytes(value);
            entryHasValue = true;
        } else if (value.compareTo(minimum.get()) < 0) {
            minimum.copyBytes(value);
        } else if (value.compareTo(maximum.get()) > 0) {
            maximum.copyBytes(value);
        }
    }

    @Override
    public void addRepeat(long address, int doc, int chunk, BytesRef previous) {
        add(address, doc, chunk, previous, true);
    }

    @Override
    public boolean ascending() {
        return order.ascending();
    }

    @Override
    public StringColumnMetadata.Plain.Skipper finish(IndexOutput skipIndex) throws IOException {
        if (nextAddress != numValues) {
            throw new IllegalStateException("took [" + nextAddress + "] slots for [" + numValues + "] expected");
        }
        sealEntry();
        if (order.ascending()) {
            return null;
        }
        return switch (eligibility.assess(entries, lowers, uppers, probes)) {
            case KEEP -> append(skipIndex);
            case REJECT -> StringColumnMetadata.Plain.Skipper.REJECTION;
            case UNDECIDED -> null;
        };
    }

    @Override
    public void close() {}

    private void startEntry(long slot, int doc) {
        if (entries == firstSlots.length) {
            final int size = entries * 2;
            firstSlots = Arrays.copyOf(firstSlots, size);
            firstDocs = Arrays.copyOf(firstDocs, size);
            flags = Arrays.copyOf(flags, size);
            lowers = Arrays.copyOf(lowers, size);
            uppers = Arrays.copyOf(uppers, size);
            probes = Arrays.copyOf(probes, size);
        }
        firstSlots[entries] = slot;
        firstDocs[entries] = doc;
        entryOpen = true;
        entryHasValue = false;
    }

    private void sealEntry() {
        if (entryOpen == false) {
            return;
        }
        final int entry = entries++;
        entryOpen = false;
        probes[entry] = probeSampler.take();
        if (entryHasValue == false) {
            flags[entry] = ChunkRangeSkip.NO_VALUES;
            return;
        }
        final BytesRef min = minimum.get();
        final BytesRef max = maximum.get();
        final int length = Math.min(sharedLength(min, max), ChunkRangeSkip.MAX_SHARED_BYTES) + boundBytes;
        lowers[entry] = prefix(min, length);
        if (max.length <= length) {
            uppers[entry] = prefix(max, length);
            return;
        }
        int end = length;
        while (end > 0 && max.bytes[max.offset + end - 1] == (byte) 0xFF) {
            end--;
        }
        if (end == 0) {
            flags[entry] = ChunkRangeSkip.UNBOUNDED_ABOVE;
            return;
        }
        final byte[] rounded = prefix(max, end);
        rounded[end - 1]++;
        uppers[entry] = rounded;
    }

    private StringColumnMetadata.Plain.Skipper append(IndexOutput skipIndex) throws IOException {
        final long offset = skipIndex.getFilePointer();
        long payload = 0;
        for (int e = 0; e < entries; e++) {
            final int shared = sharedLength(lowers[e], uppers[e]);
            final int lower = lowers[e] == null ? 0 : lowers[e].length - shared;
            final int upper = uppers[e] == null ? 0 : uppers[e].length - shared;
            skipIndex.writeLong(firstSlots[e]);
            skipIndex.writeInt(firstDocs[e]);
            skipIndex.writeByte(flags[e]);
            skipIndex.writeShort((short) shared);
            skipIndex.writeShort((short) lower);
            skipIndex.writeShort((short) upper);
            skipIndex.writeLong(payload);
            payload += shared + lower + upper;
        }
        for (int e = 0; e < entries; e++) {
            final int shared = sharedLength(lowers[e], uppers[e]);
            if (lowers[e] != null) {
                skipIndex.writeBytes(lowers[e], 0, lowers[e].length);
            }
            if (uppers[e] != null) {
                skipIndex.writeBytes(uppers[e], shared, uppers[e].length - shared);
            }
        }
        return new StringColumnMetadata.Plain.Skipper(ChunkRangeSkip.ID, offset, entries, payload);
    }

    private static byte[] prefix(BytesRef value, int length) {
        return Arrays.copyOfRange(value.bytes, value.offset, value.offset + Math.min(value.length, length));
    }

    private static int sharedLength(BytesRef left, BytesRef right) {
        final int mismatch = Arrays.mismatch(
            left.bytes,
            left.offset,
            left.offset + left.length,
            right.bytes,
            right.offset,
            right.offset + right.length
        );
        return mismatch < 0 ? left.length : mismatch;
    }

    private static int sharedLength(byte[] lower, byte[] upper) {
        if (lower == null || upper == null) {
            return 0;
        }
        final int mismatch = Arrays.mismatch(lower, upper);
        return mismatch < 0 ? lower.length : mismatch;
    }
}
