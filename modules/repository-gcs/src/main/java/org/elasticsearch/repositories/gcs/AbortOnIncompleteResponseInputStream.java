/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.repositories.gcs;

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;

// Apache HTTP client 5 that the GCP client is based on attempts to drain the remaining response content on stream close
// in order to save the connection for reuse.
// This is not ideal since it is unnecessary work and draining can fail and throw, complicating our code.
// So we use this stream implementation that closes the connection in this case without draining.
// It is similar to `abort` logic in `EofSensorInputStream` from the HTTP client which we can't access because Google
// library hides details from us.
public final class AbortOnIncompleteResponseInputStream extends FilterInputStream {
    private final long length;
    private final Runnable closeConnection;

    private long bytesRead;
    private boolean eof;

    AbortOnIncompleteResponseInputStream(InputStream in, long length, Runnable closeConnection) {
        super(in);

        this.length = length;
        this.closeConnection = closeConnection;

        this.bytesRead = 0;
        this.eof = false;
    }

    @Override
    public int read() throws IOException {
        final int resultByte = in.read();
        if (resultByte == -1) {
            eof = true;
        } else {
            bytesRead++;
        }
        return resultByte;
    }

    @Override
    public int read(byte[] b, int off, int len) throws IOException {
        final int resultBytesRead = in.read(b, off, len);
        if (resultBytesRead == -1) {
            eof = true;
        } else {
            bytesRead += resultBytesRead;
        }
        return resultBytesRead;
    }

    @Override
    public long skip(long n) throws IOException {
        final long skipped = in.skip(n);
        bytesRead += skipped;
        return skipped;
    }

    @Override
    public void close() throws IOException {
        if (isFullyConsumed()) {
            in.close();
        } else {
            closeConnection.run();
        }
    }

    public boolean isFullyConsumed() {
        return eof || (length >= 0 && bytesRead >= length);
    }

    long length() {
        return length;
    }
}
