/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.commits;

import java.io.IOException;
import java.io.InputStream;

/// Provides the streams of a slice of a blob, such as a file or the header, which the sources of a blob lay out one after the other.
interface BlobSliceInputStreamProvider {
    /// The number of bytes of the slice. Always more than 0.
    long length();

    /// Get the [InputStream] for reading the slice.
    ///
    /// @param offset the number of bytes to skip in the slice before starting to read it.
    /// @param length the max number of bytes to read. Passing in a value larger than the remaining size of the slice is the same as
    ///               passing in the remaining size.
    InputStream getInputStream(long offset, long length) throws IOException;

    /// Get the [InputStream] for reading the entire slice. If the slice is a whole Lucene file, the stream verifies the checksum of
    /// the file when it is read to the end.
    InputStream getInputStream() throws IOException;
}
