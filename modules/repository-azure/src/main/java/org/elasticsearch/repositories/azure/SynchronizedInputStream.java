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

/// Synchronizes `read`, `mark` and `reset`. The Azure SDK reads the stream from different threads and retries by calling `reset`, so this
/// keeps `reset` from running while a canceled attempt is still inside `read`, and also makes the stream state visible across threads.
public class SynchronizedInputStream extends FilterInputStream {

    public SynchronizedInputStream(InputStream in) {
        super(in);
    }

    @Override
    public synchronized int read(byte[] b, int off, int len) throws IOException {
        return super.read(b, off, len);
    }

    @Override
    public synchronized int read() throws IOException {
        return super.read();
    }

    @Override
    public synchronized void mark(int readlimit) {
        super.mark(readlimit);
    }

    @Override
    public synchronized void reset() throws IOException {
        super.reset();
    }
}
