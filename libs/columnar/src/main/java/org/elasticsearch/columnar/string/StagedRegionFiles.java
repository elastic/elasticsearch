/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.columnar.string;

import org.apache.lucene.store.Directory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.util.IOUtils;

import java.io.Closeable;
import java.io.IOException;

/**
 * The two temporary files in which the writer of a skip region keeps its directory and its payload until the region is
 * complete, because the directory cannot go to the skip index before the payload is known. {@link #appendTo} copies both
 * to the skip index, directory first. {@link #close} removes both files, whether or not they were copied, so a writer that
 * fails or is closed unfinished leaves nothing behind.
 */
final class StagedRegionFiles implements Closeable {

    private final Directory directory;
    private final IndexOutput directoryOutput;
    private final IndexOutput payloadOutput;
    private final String directoryName;
    private final String payloadName;
    private boolean outputsClosed;

    private StagedRegionFiles(Directory directory, IndexOutput directoryOutput, IndexOutput payloadOutput) {
        this.directory = directory;
        this.directoryOutput = directoryOutput;
        this.payloadOutput = payloadOutput;
        this.directoryName = directoryOutput.getName();
        this.payloadName = payloadOutput.getName();
    }

    /** Creates both files. If the second cannot be created, the first is removed. */
    static StagedRegionFiles create(Directory directory, IOContext context, String dataName, String directorySuffix, String payloadSuffix)
        throws IOException {
        final IndexOutput directoryOutput = directory.createTempOutput(dataName, directorySuffix, context);
        IndexOutput payloadOutput = null;
        try {
            payloadOutput = directory.createTempOutput(dataName, payloadSuffix, context);
        } finally {
            if (payloadOutput == null) {
                IOUtils.closeWhileHandlingException(directoryOutput);
                IOUtils.deleteFilesIgnoringExceptions(directory, directoryOutput.getName());
            }
        }
        return new StagedRegionFiles(directory, directoryOutput, payloadOutput);
    }

    IndexOutput directory() {
        return directoryOutput;
    }

    IndexOutput payload() {
        return payloadOutput;
    }

    /** Closes both outputs and appends the directory, then the payload, to {@code skipIndex}. */
    void appendTo(IndexOutput skipIndex) throws IOException {
        closeOutputs();
        append(directoryName, skipIndex);
        append(payloadName, skipIndex);
    }

    @Override
    public void close() throws IOException {
        try {
            closeOutputs();
        } finally {
            IOUtils.deleteFilesIgnoringExceptions(directory, directoryName, payloadName);
        }
    }

    private void append(String staged, IndexOutput skipIndex) throws IOException {
        try (IndexInput in = directory.openInput(staged, IOContext.READONCE)) {
            skipIndex.copyBytes(in, in.length());
        }
    }

    private void closeOutputs() throws IOException {
        if (outputsClosed == false) {
            outputsClosed = true;
            IOUtils.close(directoryOutput, payloadOutput);
        }
    }
}
