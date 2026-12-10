/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.lance;

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;

/** Range access to one immutable object; byte offsets in the Lance footer are absolute. */
interface LanceInput extends Closeable {
    int MAX_PAGE_READ_BYTES = 16 * 1024 * 1024;

    long length() throws IOException;

    void read(long offset, ByteBuffer destination) throws IOException;

    @Override
    default void close() throws IOException {}

    default ByteBuffer bytes(long offset, int size) throws IOException {
        return bytes(offset, size, MAX_PAGE_READ_BYTES);
    }

    default ByteBuffer bytes(long offset, int size, int maxBytes) throws IOException {
        long length = length();
        if (offset < 0 || size < 0 || offset > length - size || size > maxBytes) {
            throw new IOException("Invalid or oversized Lance read at offset [" + offset + "] of [" + size + "] bytes");
        }
        ByteBuffer result = ByteBuffer.allocate(size).order(ByteOrder.LITTLE_ENDIAN);
        if (size != 0) {
            read(offset, result);
            if (result.hasRemaining()) {
                throw new IOException("Short Lance range read");
            }
        }
        return result.flip();
    }

    static int count(long value, String name) throws IOException {
        if (value < 0 || value > Integer.MAX_VALUE) {
            throw new IOException("Invalid Lance " + name + " [" + value + "]");
        }
        return (int) value;
    }

    static void magic(ByteBuffer footer) throws IOException {
        if (footer.getInt(footer.limit() - 4) != 0x434e414c) {
            throw new IOException("Missing Lance footer magic");
        }
    }
}
