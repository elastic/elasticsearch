/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.repositories.azure;

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;

import static org.elasticsearch.core.Strings.format;

/**
 * Computes the {@link Crc64} of the bytes read through it, so that an upload can be checked against the CRC-64 Azure computed over
 * the bytes it received.
 * <p>
 * It sits directly on the stream we upload from, before any code that turns the bytes into request buffers, so the value covers the
 * bytes we meant to send and any mistake made after reading them shows up as a mismatch. {@link #mark} and {@link #reset} restore
 * the CRC along with the position, for uploads that retry by resetting a shared stream. Every method is synchronized: the stream may
 * be read from several threads one after another, and the result is read on yet another thread once Azure has answered.
 */
final class Crc64InputStream extends FilterInputStream {

    private final long length;
    private long crc;
    private long bytesRead;
    private long markedCrc;
    private long markedBytesRead;
    private boolean finished;

    /**
     * @param length the number of bytes the upload will read from {@code in}
     */
    Crc64InputStream(InputStream in, long length) {
        super(in);
        this.length = length;
    }

    @Override
    public synchronized int read() throws IOException {
        ensureNotFinished();
        final int b = super.read();
        if (b >= 0) {
            crc = Crc64.update(crc, new byte[] { (byte) b }, 0, 1);
            bytesRead += 1;
        }
        return b;
    }

    @Override
    public synchronized int read(byte[] b, int off, int len) throws IOException {
        ensureNotFinished();
        final int n = super.read(b, off, len);
        if (n > 0) {
            crc = Crc64.update(crc, b, off, n);
            bytesRead += n;
        }
        return n;
    }

    @Override
    public long skip(long n) {
        // skipped bytes would be uploaded without being hashed
        throw new UnsupportedOperationException("skip is not supported");
    }

    @Override
    public synchronized void mark(int readlimit) {
        super.mark(readlimit);
        markedCrc = crc;
        markedBytesRead = bytesRead;
    }

    @Override
    public synchronized void reset() throws IOException {
        ensureNotFinished();
        super.reset();
        crc = markedCrc;
        bytesRead = markedBytesRead;
    }

    /**
     * Returns the CRC-64 of the bytes read so far, and stops any further reads, so a late read by an abandoned attempt cannot take
     * bytes that belong to whatever is uploaded next from the same stream.
     *
     * @throws IOException if anything other than exactly {@code length} bytes were read
     */
    synchronized long finish() throws IOException {
        finished = true;
        if (bytesRead != length) {
            throw new IOException(format("upload read %d bytes from its stream, expected %d", bytesRead, length));
        }
        return crc;
    }

    private void ensureNotFinished() throws IOException {
        if (finished) {
            throw new IOException("stream was already uploaded and checked");
        }
    }
}
