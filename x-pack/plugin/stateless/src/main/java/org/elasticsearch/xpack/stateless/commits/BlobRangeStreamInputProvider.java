/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.commits;

import org.elasticsearch.common.io.stream.StreamInput;

import java.io.IOException;

/// An object that allows reading a blob at a given offset efficiently
/// (i.e. issuing a new call to the blob store API instead of reading all the bytes until the requested offset)
@FunctionalInterface
public interface BlobRangeStreamInputProvider {
    StreamInput readBlobAtOffset(String blobName, long offset, long length) throws IOException;
}
