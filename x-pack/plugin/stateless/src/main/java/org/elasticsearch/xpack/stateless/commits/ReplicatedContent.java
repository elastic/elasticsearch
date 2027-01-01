/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.commits;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.lucene.index.IndexFileNames;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.elasticsearch.common.lucene.store.InputStreamIndexInput;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.index.store.LuceneFilesExtensions;
import org.elasticsearch.index.store.Store;
import org.elasticsearch.xpack.stateless.cache.Lucene90CompoundEntriesReader;
import org.elasticsearch.xpack.stateless.commits.InternalFilesReplicatedRanges.InternalFileReplicatedRange;

import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.SequencedCollection;
import java.util.function.LongPredicate;

import static org.elasticsearch.xpack.stateless.commits.InternalFilesReplicatedRanges.REPLICATED_CONTENT_FOOTER_SIZE;
import static org.elasticsearch.xpack.stateless.commits.InternalFilesReplicatedRanges.REPLICATED_CONTENT_HEADER_SIZE;
import static org.elasticsearch.xpack.stateless.commits.InternalFilesReplicatedRanges.REPLICATED_CONTENT_MAX_SINGLE_FILE_SIZE;

/**
 * This class creates a replicated content section that can be later added to the VBCC.
 * Captured data includes both:
 * - internal file replicated ranges (using corresponding readers)
 * - header required to interpret them
 */
class ReplicatedContent {

    private static final Logger logger = LogManager.getLogger(ReplicatedContent.class);

    static final ReplicatedContent EMPTY = new ReplicatedContent();

    static final LongPredicate ALWAYS_REPLICATE = (ignored) -> true;

    private final List<InternalFileReplicatedRange> ranges = new ArrayList<>();
    private final List<InternalFileRangeReader> readers = new ArrayList<>();

    private ReplicatedContent() {}

    /**
     * Creates the replicated content of a blob that is written in cache regions, or {@link #EMPTY} if it is not needed.
     * <p>
     * The blob starts with a header, followed by the replicated content and the files. The replicated content copies the bytes that are
     * read when the files are opened (headers, footers) to the start of the blob, so that they are in the same cache region as the header
     * and opening the files does not need to read from the object store. This is useless if the header and all the files fit in the same
     * region, and for the files that are already in the same region as the header, which are not replicated.
     * <p>
     * The size of the header is not known before the replicated content is, so it is estimated.
     *
     * @param internalFiles                 the files of the blob. The iteration order is the order in which they are laid out in the blob,
     *                                     and the replicated positions depend on it
     * @param internalFilesSizeInBytes      the sum of the sizes of the files
     * @param directory                     the directory to read the files from
     * @param cacheRegionSizeInBytes        the size of a cache region
     * @param startPositionInRegion         the position of the start of the blob (its header) relative to the start of its cache region,
     *                                      which is {@code 0} if the blob is stored on its own
     * @param estimatedMaxHeaderSizeInBytes an estimation of the size of the header, which is {@code 0} to replicate the content of all the
     *                                      files when replication is needed, including those in the same region as the header
     */
    static ReplicatedContent create(
        SequencedCollection<InternalFile> internalFiles,
        long internalFilesSizeInBytes,
        Directory directory,
        int cacheRegionSizeInBytes,
        int startPositionInRegion,
        int estimatedMaxHeaderSizeInBytes
    ) {
        // Approximate position of the end of the header + replicated content (using the estimated max. header size as a hint)
        int estimatedHeaderEnd = Math.addExact(startPositionInRegion, estimatedMaxHeaderSizeInBytes);

        // Approximate position of the end of the blob
        var estimatedEnd = Math.addExact(estimatedHeaderEnd, internalFilesSizeInBytes);

        // Check if the header and internal files completely fit into the same region, in which case there is no need for replicated content
        if (estimatedEnd < cacheRegionSizeInBytes) {
            return EMPTY;
        }

        LongPredicate shouldReplicate;
        if (estimatedMaxHeaderSizeInBytes != 0) {
            // Replicate content for internal files that are not in the same region as the header
            shouldReplicate = (offset) -> cacheRegionSizeInBytes <= (estimatedHeaderEnd + offset);
        } else {
            shouldReplicate = ALWAYS_REPLICATE; // Keep previous behavior
        }
        return create(true, internalFiles, directory, shouldReplicate);
    }

    public static ReplicatedContent create(
        boolean useInternalFilesReplicatedContent,
        Collection<InternalFile> internalFiles,
        Directory directory,
        LongPredicate shouldReplicate
    ) {
        if (useInternalFilesReplicatedContent == false) {
            return EMPTY;
        }

        // It is not possible to know the absolute position in CC since header and replicated content can not be materialized yet.
        // So targetContentOffset is the offset of the data after the header and the replicated ranges.
        long targetContentOffset = 0;
        var content = new ReplicatedContent();
        for (var internalFile : internalFiles) {
            long nextContentOffset = targetContentOffset + internalFile.length();
            if (shouldReplicate.test(nextContentOffset)) {
                if (internalFile.length() <= REPLICATED_CONTENT_MAX_SINGLE_FILE_SIZE) {
                    content.append(internalFile.name(), directory, targetContentOffset, 0, (short) internalFile.length(), false);
                } else {
                    boolean isCompoundSegmentsFile = LuceneFilesExtensions.fromFile(internalFile.name()) == LuceneFilesExtensions.CFS;
                    content.append(
                        internalFile.name(),
                        directory,
                        targetContentOffset,
                        0,
                        REPLICATED_CONTENT_HEADER_SIZE,
                        isCompoundSegmentsFile
                    );
                    if (isCompoundSegmentsFile) {
                        var entries = readSortedCompoundEntries(directory, correspondingCfeFilename(internalFile.name()));
                        for (var entry : entries) {
                            if (entry.length() <= REPLICATED_CONTENT_MAX_SINGLE_FILE_SIZE) {
                                content.append(
                                    internalFile.name(),
                                    directory,
                                    targetContentOffset,
                                    entry.offset(),
                                    (short) entry.length(),
                                    false
                                );
                            } else {
                                content.append(
                                    internalFile.name(),
                                    directory,
                                    targetContentOffset,
                                    entry.offset(),
                                    REPLICATED_CONTENT_HEADER_SIZE,
                                    false
                                );
                                content.append(
                                    internalFile.name(),
                                    directory,
                                    targetContentOffset,
                                    entry.offset() + entry.length() - REPLICATED_CONTENT_FOOTER_SIZE,
                                    REPLICATED_CONTENT_FOOTER_SIZE,
                                    false
                                );
                            }
                        }
                    }
                    content.append(
                        internalFile.name(),
                        directory,
                        targetContentOffset,
                        internalFile.length() - REPLICATED_CONTENT_FOOTER_SIZE,
                        REPLICATED_CONTENT_FOOTER_SIZE,
                        false
                    );
                }
            }
            targetContentOffset = nextContentOffset;
        }

        assert content.assertContentLength();
        return content;
    }

    private boolean assertContentLength() {
        var declaredContentLength = ranges.stream().mapToLong(InternalFileReplicatedRange::length).sum();
        var copiedContentLength = readers.stream().mapToLong(InternalFileRangeReader::rangeLength).sum();
        assert declaredContentLength == copiedContentLength;
        return true;
    }

    private static String correspondingCfeFilename(String cfsFilename) {
        assert LuceneFilesExtensions.fromFile(cfsFilename) == LuceneFilesExtensions.CFS;
        return cfsFilename.substring(0, cfsFilename.length() - 3) + LuceneFilesExtensions.CFE.getExtension();
    }

    private static List<Lucene90CompoundEntriesReader.FileEntry> readSortedCompoundEntries(Directory directory, String filename) {
        try {
            var entries = Lucene90CompoundEntriesReader.readEntries(directory, filename).values();
            return entries.stream().sorted(Comparator.comparingLong(Lucene90CompoundEntriesReader.FileEntry::offset)).toList();
        } catch (IOException e) {
            logger.warn(() -> "Failed to parse [" + filename + "] entries", e);
            assert false;
            return List.of();
        }
    }

    private void append(
        String filename,
        Directory directory,
        long internalFileOffset,
        long fileOffset,
        short length,
        boolean forceNewRange
    ) {
        appendRange(internalFileOffset + fileOffset, length, forceNewRange);
        appendReader(filename, directory, fileOffset, length);
    }

    private void appendRange(long blobContentOffset, short length, boolean forceNewRange) {
        assert ranges.isEmpty() || ranges.getLast().position() <= blobContentOffset;
        if (forceNewRange
            || ranges.isEmpty()
            || ranges.getLast().position() + ranges.getLast().length() < blobContentOffset
            || computeMergedLength(ranges.getLast(), blobContentOffset, length) >= Short.MAX_VALUE) {
            assert ranges.isEmpty() || ranges.getLast().position() + ranges.getLast().length() <= blobContentOffset;
            ranges.add(new InternalFileReplicatedRange(blobContentOffset, length));
        } else {
            var last = ranges.removeLast();
            ranges.add(
                new InternalFileReplicatedRange(
                    last.position(),
                    (short) computeMergedLength(last, blobContentOffset, length) // above condition guards from overflow
                )
            );
        }
    }

    private static long computeMergedLength(InternalFileReplicatedRange range, long otherRangeOffset, short otherRangeLength) {
        return Math.max(range.position() + range.length(), otherRangeOffset + otherRangeLength) - range.position();
    }

    private void appendReader(String filename, Directory directory, long fileOffset, short length) {
        if (readers.isEmpty()
            || Objects.equals(readers.getLast().filename, filename) == false
            || readers.getLast().rangeOffset() + readers.getLast().rangeLength() < fileOffset) {
            readers.add(new InternalFileRangeReader(filename, directory, fileOffset, length));
        } else {
            var last = readers.removeLast();
            readers.add(
                new InternalFileRangeReader(
                    filename,
                    directory,
                    last.rangeOffset(),
                    Math.max(last.rangeOffset() + last.rangeLength(), fileOffset + length) - last.rangeOffset()
                )
            );
        }
    }

    InternalFilesReplicatedRanges header() {
        return InternalFilesReplicatedRanges.from(Collections.unmodifiableList(ranges));
    }

    List<InternalFileRangeReader> readers() {
        return Collections.unmodifiableList(readers);
    }

    /**
     * Internal data range reader for the range of the internal file, that will be replicated in the beginning of a CC
     */
    record InternalFileRangeReader(String filename, Directory directory, long rangeOffset, long rangeLength)
        implements
            BlobSliceInputStreamProvider {

        @Override
        public long length() {
            return rangeLength;
        }

        private InputStream createInputStream(long offset, long length, IOContext context) throws IOException {
            long fileLength = rangeOffset + rangeLength;
            long fileOffset = rangeOffset + offset;
            assert fileOffset < fileLength
                : "offset [" + rangeOffset + "+" + offset + "] more than file length [" + rangeOffset + "+" + rangeLength + "]";
            long fileBytesToRead = Math.min(Math.min(length, rangeLength), fileLength - fileOffset);
            IndexInput input = directory.openInput(filename, context);
            try {
                input.seek(fileOffset);
                return new InputStreamIndexInput(input, fileBytesToRead) {
                    @Override
                    public void close() throws IOException {
                        IOUtils.close(super::close, input);
                    }
                };
            } catch (IOException e) {
                IOUtils.closeWhileHandlingException(input);
                throw e;
            }
        }

        @Override
        public InputStream getInputStream(long offset, long length) throws IOException {
            var ioContext = filename.startsWith(IndexFileNames.SEGMENTS)
                ? IOContext.READONCE
                : IOContext.DEFAULT.withHints(Store.ReadOnceAnyThread.INSTANCE);
            return createInputStream(offset, length, ioContext);
        }

        @Override
        public InputStream getInputStream() throws IOException {
            return createInputStream(0L, Long.MAX_VALUE, IOContext.READONCE);
        }
    }
}
