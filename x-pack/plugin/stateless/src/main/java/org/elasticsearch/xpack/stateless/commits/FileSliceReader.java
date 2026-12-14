/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.commits;

import org.apache.lucene.index.IndexFileNames;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.FilterDirectory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.ReadOnceHint;
import org.elasticsearch.common.lucene.store.InputStreamIndexInput;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.index.store.Store;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.xpack.stateless.lucene.IndexDirectory;

import java.io.IOException;
import java.io.InputStream;

/// Reads the slice of a blob that is a file of a directory.
///
/// @param length the length of the file
record FileSliceReader(String filename, Directory directory, long length) implements BlobSliceReader {

    private static final Logger logger = LogManager.getLogger(FileSliceReader.class);

    /// Acquires a reference to the local copy of the file, which keeps it on disk until the reference is released, if [#directory] is, or
    /// wraps, an [IndexDirectory] (see [IndexDirectory#tryAcquireLocalFileRef]). Otherwise the reference does nothing.
    Releasable acquireLocalRef() {
        Directory dir = directory;
        while (dir instanceof IndexDirectory == false && dir instanceof FilterDirectory filterDirectory) {
            dir = filterDirectory.getDelegate();
        }
        if (dir instanceof IndexDirectory indexDir) {
            return indexDir.tryAcquireLocalFileRef(filename);
        }
        return () -> {};
    }

    @Override
    public InputStream getInputStream(long offset, long maxLength) throws IOException {
        long fileLength = directory.fileLength(filename);
        assert offset < fileLength : "offset [" + offset + "] more than file length [" + fileLength + "]";
        long fileBytesToRead = Math.min(maxLength, fileLength - offset);
        // withHints replaces all existing hints, so re-include ReadOnceHint for segments files so that
        // non-IndexDirectory wrappers (e.g. MockDirectoryWrapper in tests) see the context they require.
        var ioContext = filename.startsWith(IndexFileNames.SEGMENTS)
            ? IOContext.READONCE.withHints(ReadOnceHint.INSTANCE, IndexDirectory.PreferLocalHint.INSTANCE)
            : IOContext.DEFAULT.withHints(IndexDirectory.PreferLocalHint.INSTANCE);
        IndexInput input = directory.openInput(filename, ioContext);
        try {
            input.seek(offset);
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

    /// Produce an input stream for an index file that updates a running checksum as it is read, and validates it against the Lucene
    /// footer when it is read to the end.
    ///
    /// @return an input stream for this instance's filename
    /// @throws IOException on an IO error opening the file (and the stream may throw CorruptIndexException on read)
    @Override
    public InputStream getInputStream() throws IOException {
        var ioContext = filename.startsWith(IndexFileNames.SEGMENTS)
            ? IOContext.READONCE.withHints(ReadOnceHint.INSTANCE, IndexDirectory.PreferLocalHint.INSTANCE)
            : IOContext.DEFAULT.withHints(IndexDirectory.PreferLocalHint.INSTANCE);
        Store.VerifyingIndexInput input = new Store.VerifyingIndexInput(directory.openInput(filename, ioContext));
        logger.trace("opening validating input for {}", filename);

        return new InputStreamIndexInput(input, input.length()) {
            @Override
            public int read() throws IOException {
                int ret = super.read();
                verifyAtEnd();
                return ret;
            }

            @Override
            public int read(byte[] b, int off, int len) throws IOException {
                int ret = super.read(b, off, len);
                verifyAtEnd();
                return ret;
            }

            @Override
            public void close() throws IOException {
                IOUtils.close(super::close, input);
            }

            void verifyAtEnd() throws IOException {
                if (input.getFilePointer() == input.length()) {
                    input.verify();
                }
            }
        };
    }
}
