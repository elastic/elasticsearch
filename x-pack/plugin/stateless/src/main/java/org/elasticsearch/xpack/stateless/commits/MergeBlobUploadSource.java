/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.commits;

import org.apache.lucene.index.MergePolicy;
import org.apache.lucene.index.SegmentCommitInfo;
import org.apache.lucene.store.AlreadyClosedException;
import org.apache.lucene.util.IORunnable;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.unit.ByteSizeUnit;
import org.elasticsearch.core.AbstractRefCounted;
import org.elasticsearch.core.CheckedSupplier;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.shard.ShardId;

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.List;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;

/// The merge blob of a merged segment to upload: its [MergeBlobHeader], the replicated bytes and the files of the segment, read from the
/// directory of the segment.
///
/// The files are read by name each time a stream is opened, so no file of the segment is kept open between reads, and the files of an
/// aborted merge can be deleted. The files must not change while the blob is uploaded. A file is verified against its checksum when a
/// stream reads it to its end, also when the stream is of a range that starts in the middle of the file, but not when its bytes are
/// written with [#getBytesByRange]. A file that is gone fails the read that reaches it, and a file that is already being read is not
/// affected by that.
///
/// Once the merge is aborted every read fails with a [MergePolicy.MergeAbortedException], so that an upload in flight does not hold the
/// aborted merge until it is done. The abort is checked when a slice is opened and every megabyte that a stream reads, but not when bytes
/// are skipped, so a skip that has to read a file to verify it, which is not interrupted, takes up to the time to read the file before
/// the abort is noticed. A stream opened after the last reference is released fails with an [AlreadyClosedException]. Every stream holds a
/// reference until it is closed, and closing it again has no effect.
final class MergeBlobUploadSource extends AbstractRefCounted implements BlobUploadSource {

    private static final long ABORT_CHECK_INTERVAL_IN_BYTES = ByteSizeUnit.MB.toBytes(1);

    private final MergeBlobHeader header;
    private final BlobSlices slices;
    private final IORunnable abortCheck;

    private MergeBlobUploadSource(MergeBlobHeader header, BlobSlices slices, IORunnable abortCheck) {
        this.header = header;
        this.slices = slices;
        this.abortCheck = abortCheck;
    }

    /// Creates the source of the blob of a segment, which starts with the reference of the caller. The blob has the files of the segment,
    /// which are laid out by increasing length, and is named after the id of the segment.
    ///
    /// @param segment                           the segment, whose files are complete and are read from its directory. The files must exist
    ///                                          when this is called, also if the merge is already aborted
    /// @param timestampFieldValueRange          the range of the values of the timestamp field in the segment, to store in the header, or
    ///                                          `null` if the segment has none
    /// @param useInternalFilesReplicatedContent whether to replicate in the blob the bytes that are read when the files are opened
    /// @param cacheRegionSizeInBytes            the size of a cache region, to decide which bytes are replicated
    /// @param estimatedMaxHeaderSizeInBytes     an estimation of the size of the header, as in [ReplicatedContent]
    /// @param isMergeAborted                    whether the merge is aborted, which fails the reads
    static MergeBlobUploadSource create(
        ShardId shardId,
        long primaryTerm,
        SegmentCommitInfo segment,
        @Nullable TimestampFieldValueRange timestampFieldValueRange,
        boolean useInternalFilesReplicatedContent,
        int cacheRegionSizeInBytes,
        int estimatedMaxHeaderSizeInBytes,
        BooleanSupplier isMergeAborted
    ) throws IOException {
        return create(
            shardId,
            primaryTerm,
            segment,
            timestampFieldValueRange,
            useInternalFilesReplicatedContent,
            cacheRegionSizeInBytes,
            estimatedMaxHeaderSizeInBytes,
            isMergeAborted,
            ABORT_CHECK_INTERVAL_IN_BYTES
        );
    }

    /// As [#create(ShardId, long, SegmentCommitInfo, TimestampFieldValueRange, boolean, int, int, BooleanSupplier)], with the number of
    /// bytes that a stream reads between two checks of whether the merge is aborted.
    static MergeBlobUploadSource create(
        ShardId shardId,
        long primaryTerm,
        SegmentCommitInfo segment,
        @Nullable TimestampFieldValueRange timestampFieldValueRange,
        boolean useInternalFilesReplicatedContent,
        int cacheRegionSizeInBytes,
        int estimatedMaxHeaderSizeInBytes,
        BooleanSupplier isMergeAborted,
        long abortCheckIntervalInBytes
    ) throws IOException {
        final var directory = segment.info.dir;
        final var blob = new MergeBlob(MergeBlob.blobName(segment.info.getId()), primaryTerm);
        final var files = new TreeSet<InternalFile>();
        long filesLength = 0;
        for (String fileName : segment.info.files()) {
            final long fileLength = directory.fileLength(fileName);
            files.add(new InternalFile(fileName, fileLength));
            filesLength = Math.addExact(filesLength, fileLength);
        }
        final var replicatedContent = useInternalFilesReplicatedContent
            ? ReplicatedContent.create(files, filesLength, directory, cacheRegionSizeInBytes, 0, estimatedMaxHeaderSizeInBytes)
            : ReplicatedContent.EMPTY;
        final var header = MergeBlobHeader.create(shardId, blob, List.copyOf(files), replicatedContent.header(), timestampFieldValueRange);
        final var headerOutput = new BytesStreamOutput();
        header.writeToBlob(headerOutput);
        final BytesReference headerBytes = headerOutput.bytes();
        assert headerBytes.length() == header.headerSizeInBytes() : headerBytes.length() + " != " + header.headerSizeInBytes();

        final IORunnable abortCheck = () -> {
            if (isMergeAborted.getAsBoolean()) {
                throw new MergePolicy.MergeAbortedException(shardId + " merge of [" + blob + "] is aborted");
            }
        };
        final var slices = new BlobSlices();
        slices.append(new AbortableSliceReader(new HeaderBytesReader(headerBytes), abortCheck, abortCheckIntervalInBytes));
        for (var replicatedRangeReader : replicatedContent.readers()) {
            slices.append(new AbortableSliceReader(replicatedRangeReader, abortCheck, abortCheckIntervalInBytes));
        }
        assert slices.length() == header.contentOffset() : slices.length() + " != " + header.contentOffset();
        for (var file : files) {
            final var fileReader = new FileSliceReader(file.name(), directory, file.length());
            slices.append(new AbortableSliceReader(fileReader, abortCheck, abortCheckIntervalInBytes));
        }
        assert slices.length() == header.blobLength() : slices.length() + " != " + header.blobLength();
        slices.freeze();
        return new MergeBlobUploadSource(header, slices, abortCheck);
    }

    @Override
    protected void closeInternal() {}

    @Override
    public ShardId shardId() {
        return header.shardId();
    }

    @Override
    public MergeBlob blob() {
        return header.blob();
    }

    @Override
    public long length() {
        return header.blobLength();
    }

    @Override
    public InputStream openStream() throws IOException {
        return openWithReference(slices::openStream);
    }

    @Override
    public boolean supportsRangedStreams() {
        return true;
    }

    @Override
    public InputStream openRangedStream(long offset, long length) throws IOException {
        assert offset >= 0 && length >= 0 && offset + length <= length() : "invalid range [" + offset + ", " + length + "]";
        return openWithReference(() -> slices.openRange(offset, length));
    }

    @Override
    public void getBytesByRange(long offset, long length, OutputStream output) throws IOException {
        assert offset >= 0 && length >= 0 && offset + length <= length() : "invalid range [" + offset + ", " + length + "]";
        acquire();
        try {
            slices.writeRange(offset, length, output);
        } finally {
            decRef();
        }
    }

    private InputStream openWithReference(CheckedSupplier<InputStream, IOException> opener) throws IOException {
        acquire();
        boolean success = false;
        try {
            abortCheck.run();
            final var stream = new ReleasingInputStream(opener.get());
            success = true;
            return stream;
        } finally {
            if (success == false) {
                decRef();
            }
        }
    }

    private void acquire() {
        if (tryIncRef() == false) {
            throw new AlreadyClosedException(shardId() + " cannot read [" + blob() + "], the source is closed");
        }
    }

    /// A reader of a slice whose streams fail once the merge is aborted: when they are opened and, every `abortCheckIntervalInBytes` bytes,
    /// when they are read.
    private record AbortableSliceReader(BlobSliceInputStreamProvider reader, IORunnable abortCheck, long abortCheckIntervalInBytes)
        implements
            BlobSliceInputStreamProvider {

        @Override
        public long length() {
            return reader.length();
        }

        @Override
        public InputStream getInputStream(long offset, long length) throws IOException {
            abortCheck.run();
            return new AbortableStream(reader.getInputStream(offset, length), abortCheck, abortCheckIntervalInBytes);
        }

        @Override
        public InputStream getInputStream() throws IOException {
            abortCheck.run();
            return new AbortableStream(reader.getInputStream(), abortCheck, abortCheckIntervalInBytes);
        }
    }

    private static final class AbortableStream extends FilterInputStream {

        private final IORunnable abortCheck;
        private final long abortCheckIntervalInBytes;
        private long bytesReadSinceCheck;

        private AbortableStream(InputStream in, IORunnable abortCheck, long abortCheckIntervalInBytes) {
            super(in);
            this.abortCheck = abortCheck;
            this.abortCheckIntervalInBytes = abortCheckIntervalInBytes;
        }

        @Override
        public int read() throws IOException {
            checkIfDue();
            final int b = super.read();
            if (b != -1) {
                bytesReadSinceCheck++;
            }
            return b;
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            checkIfDue();
            final int read = super.read(b, off, len);
            if (read > 0) {
                bytesReadSinceCheck += read;
            }
            return read;
        }

        private void checkIfDue() throws IOException {
            if (bytesReadSinceCheck >= abortCheckIntervalInBytes) {
                bytesReadSinceCheck = 0;
                abortCheck.run();
            }
        }
    }

    /// Releases the reference of the stream when it is closed, once.
    private final class ReleasingInputStream extends FilterInputStream {

        private final AtomicBoolean closed = new AtomicBoolean();

        private ReleasingInputStream(InputStream in) {
            super(in);
        }

        @Override
        public void close() throws IOException {
            if (closed.compareAndSet(false, true)) {
                try {
                    super.close();
                } finally {
                    decRef();
                }
            }
        }
    }

    private record HeaderBytesReader(BytesReference bytes) implements BlobSliceInputStreamProvider {

        @Override
        public long length() {
            return bytes.length();
        }

        @Override
        public InputStream getInputStream(long offset, long length) throws IOException {
            return bytes.slice(Math.toIntExact(offset), Math.toIntExact(Math.min(length, bytes.length() - offset))).streamInput();
        }

        @Override
        public InputStream getInputStream() throws IOException {
            return bytes.streamInput();
        }
    }
}
