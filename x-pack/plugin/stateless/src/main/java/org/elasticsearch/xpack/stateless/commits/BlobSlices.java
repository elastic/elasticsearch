/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.commits;

import org.elasticsearch.core.IOUtils;
import org.elasticsearch.core.Streams;
import org.elasticsearch.index.snapshots.blobstore.SlicedInputStream;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.NavigableMap;
import java.util.Objects;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.UnaryOperator;

import static org.elasticsearch.common.io.Streams.limitStream;

/// A blob that is made of slices, and the reads of it. The first slice is at offset 0, and each of the others starts where the previous
/// one ends.
///
/// The slices are appended while the blob is built, and the blob is frozen once it is complete. A frozen blob does not change, which the
/// streams of a range need. [#append] and [#freeze] are synchronized, so they do not run concurrently, while the reads can run alongside
/// them. [#openStream] and [#writeRange] do not need the blob to be frozen: [#writeRange] can write a range that is within the slices
/// appended so far. [#openRange] needs it frozen.
final class BlobSlices {

    private final NavigableMap<Long, BlobSliceInputStreamProvider> providersByOffset = new ConcurrentSkipListMap<>();
    private final AtomicLong length = new AtomicLong();
    private final UnaryOperator<BlobSliceInputStreamProvider> providerWrapper;
    private volatile boolean frozen;

    BlobSlices() {
        this(UnaryOperator.identity());
    }

    /// @param providerWrapper applied to the provider of a slice each time [#openStream] or [#openRange] opens it, to change how its
    ///                        stream is opened. [#writeRange] reads the slices as they are.
    BlobSlices(UnaryOperator<BlobSliceInputStreamProvider> providerWrapper) {
        this.providerWrapper = Objects.requireNonNull(providerWrapper);
    }

    /// Appends a slice at the end of the blob, which is as long as its slices.
    ///
    /// @throws IllegalStateException if the blob is frozen
    synchronized void append(BlobSliceInputStreamProvider reader) {
        if (frozen) {
            throw new IllegalStateException("the blob is frozen");
        }
        assert reader.length() > 0 : "empty slice";
        final long offset = length.get();
        assert providersByOffset.isEmpty() ? offset == 0 : endOfLastSlice() == offset
            : "the slice at [" + offset + "] must start where the previous one ends [" + endOfLastSlice() + "]";
        final var previous = providersByOffset.put(offset, reader);
        assert previous == null : "there is a slice at [" + offset + "] already";
        length.set(offset + reader.length());
    }

    private long endOfLastSlice() {
        final var last = providersByOffset.lastEntry();
        return last == null ? 0L : last.getKey() + last.getValue().length();
    }

    long length() {
        return length.get();
    }

    /// Completes the blob: no slice is appended from now on.
    synchronized void freeze() {
        frozen = true;
    }

    boolean isFrozen() {
        return frozen;
    }

    /// A read-only view of the providers of the slices, by increasing offset, which reflects the slices that are appended after it is
    /// returned.
    Collection<BlobSliceInputStreamProvider> providers() {
        return Collections.unmodifiableCollection(providersByOffset.values());
    }

    /// A stream of the whole blob, of the slices that are appended when it is created. A slice is opened when the stream reaches it, or
    /// when the stream is reset into it.
    InputStream openStream() {
        final List<BlobSliceInputStreamProvider> providers = List.copyOf(providersByOffset.values());
        return new SlicedInputStream(providers.size()) {
            @Override
            protected InputStream openSlice(int slice) throws IOException {
                return providerWrapper.apply(providers.get(slice)).getInputStream();
            }
        };
    }

    /// A stream of the bytes of a range of the frozen blob. If the range starts inside a slice and contains the end of that slice, the
    /// slice is opened from its start with [BlobSliceInputStreamProvider#getInputStream()] and the bytes before the range are skipped, so
    /// that a slice that verifies itself when it is read to its end is verified. Otherwise it is opened at the offset of the range.
    ///
    /// @throws IllegalStateException if the blob is not frozen
    InputStream openRange(long offset, long length) {
        if (frozen == false) {
            throw new IllegalStateException("the blob is not frozen");
        }
        final long blobLength = this.length.get();
        final var rangeSlices = List.copyOf(slicesOf(offset, length).entrySet());
        return limitStream(new SlicedInputStream(rangeSlices.size()) {
            @Override
            protected InputStream openSlice(int n) throws IOException {
                final var slice = rangeSlices.get(n);
                return openSliceOfRange(blobLength, providerWrapper.apply(slice.getValue()), slice.getKey(), n, offset, length);
            }
        }, length);
    }

    private InputStream openSliceOfRange(
        long blobLength,
        BlobSliceInputStreamProvider reader,
        long sliceOffset,
        int n,
        long offset,
        long length
    ) throws IOException {
        final long skipBytes = Math.max(0L, offset - sliceOffset);
        assert skipBytes == 0 || n == 0 : "can be non-zero only for the first entry, but got: " + skipBytes + " for slice " + n;
        final InputStream stream;
        if (skipBytes > 0) {
            // make sure that we validate the checksum of any file we reach the end of. To do this we need to read from the
            // beginning of this file even when we're starting at an offset. We do want to avoid reading skipped bytes if we are
            // not reaching the end of the file in this slice to minimize overread, so we only read skipped bytes if the end of the
            // first file in this slice is contained in the slice.
            final long chunkEnd = offset + length;
            final Long higherKey = providersByOffset.higherKey(offset);
            final long fileEnd = higherKey == null ? blobLength : higherKey;
            final boolean overread = fileEnd <= chunkEnd;
            stream = overread ? reader.getInputStream() : reader.getInputStream(skipBytes, Long.MAX_VALUE);
            if (overread) {
                try {
                    stream.skipNBytes(skipBytes);
                } catch (IOException | RuntimeException e) {
                    IOUtils.closeWhileHandlingException(stream);
                    throw e;
                }
            }
        } else {
            stream = reader.getInputStream();
        }
        assert stream.markSupported();
        return stream;
    }

    /// Writes the bytes of a range of the blob to the output, which is not closed. The checksums of the files are not verified.
    void writeRange(long offset, long length, OutputStream output) throws IOException {
        final var rangeSlices = slicesOf(offset, length);
        long remainingBytesToRead = length;
        for (var entry : rangeSlices.entrySet()) {
            if (remainingBytesToRead <= 0) {
                break;
            }
            long skipBytes = Math.max(0, offset - entry.getKey()); // can be non-zero only for the first entry
            try (var inputStream = entry.getValue().getInputStream(skipBytes, remainingBytesToRead)) {
                remainingBytesToRead -= Streams.copy(inputStream, output, false);
            }
        }
        assert remainingBytesToRead == 0 : "remaining bytes to read " + remainingBytesToRead;
    }

    private NavigableMap<Long, BlobSliceInputStreamProvider> slicesOf(long offset, long length) {
        return providersByOffset.subMap(
            providersByOffset.floorKey(offset),
            true,
            // could have been offset + length - 1, but we avoid an `if` that we'd
            // otherwise need to avoid a NPE for the case of an empty range at offset 0.
            providersByOffset.floorKey(offset + length),
            true
        );
    }
}
