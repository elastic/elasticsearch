/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.repositories.azure;

import org.elasticsearch.test.ESTestCase;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;

public class Crc64InputStreamTests extends ESTestCase {

    public void testCrcOfBytesRead() throws IOException {
        final byte[] bytes = randomByteArrayOfLength(between(0, 1 << 16));
        final Crc64InputStream stream = new Crc64InputStream(new ByteArrayInputStream(bytes), bytes.length);
        readFully(stream, bytes.length);
        assertThat(stream.finish(), equalTo(Crc64.update(0L, bytes, 0, bytes.length)));
    }

    public void testResetRestartsTheCrc() throws IOException {
        final byte[] bytes = randomByteArrayOfLength(between(1, 1 << 16));
        final Crc64InputStream stream = new Crc64InputStream(new ByteArrayInputStream(bytes), bytes.length);
        stream.mark(Integer.MAX_VALUE);
        readFully(stream, between(1, bytes.length));
        stream.reset();
        readFully(stream, bytes.length);
        assertThat(stream.finish(), equalTo(Crc64.update(0L, bytes, 0, bytes.length)));
    }

    public void testStaleReadAfterResetFails() throws IOException {
        // an abandoned attempt that reads after the next attempt has reset the shared stream would take bytes from that next attempt
        final byte[] bytes = randomByteArrayOfLength(between(2, 1 << 16));
        final Crc64InputStream stream = new Crc64InputStream(new ByteArrayInputStream(bytes), bytes.length - 1);
        stream.mark(Integer.MAX_VALUE);
        stream.reset();
        readFully(stream, bytes.length - 1);
        assertThat(stream.read(), equalTo(bytes[bytes.length - 1] & 0xff));
        assertThat(expectThrows(IOException.class, stream::finish).getMessage(), containsString("read " + bytes.length + " bytes"));
    }

    public void testShortReadFails() throws IOException {
        final byte[] bytes = randomByteArrayOfLength(between(1, 1 << 16));
        final Crc64InputStream stream = new Crc64InputStream(new ByteArrayInputStream(bytes), bytes.length);
        readFully(stream, between(0, bytes.length - 1));
        assertThat(expectThrows(IOException.class, stream::finish).getMessage(), containsString("expected " + bytes.length));
    }

    public void testNoReadsAfterFinish() throws IOException {
        final byte[] bytes = randomByteArrayOfLength(between(0, 1 << 16));
        final Crc64InputStream stream = new Crc64InputStream(new ByteArrayInputStream(bytes), bytes.length);
        stream.mark(Integer.MAX_VALUE);
        readFully(stream, bytes.length);
        stream.finish();
        expectThrows(IOException.class, stream::read);
        expectThrows(IOException.class, () -> stream.read(new byte[1], 0, 1));
        expectThrows(IOException.class, stream::reset);
    }

    public void testBulkReadsAreHashed() throws IOException {
        // readAllBytes and transferTo come from InputStream and read through read(byte[], int, int), so the bytes are hashed. If a
        // JDK ever sent them straight to the wrapped stream, the bytes would skip the CRC and this test would fail.
        final byte[] bytes = randomByteArrayOfLength(between(1, 1 << 16));

        final Crc64InputStream readAll = new Crc64InputStream(new ByteArrayInputStream(bytes), bytes.length);
        assertArrayEquals(bytes, readAll.readAllBytes());
        assertThat(readAll.finish(), equalTo(Crc64.update(0L, bytes, 0, bytes.length)));

        final Crc64InputStream transfer = new Crc64InputStream(new ByteArrayInputStream(bytes), bytes.length);
        final ByteArrayOutputStream out = new ByteArrayOutputStream();
        assertThat(transfer.transferTo(out), equalTo((long) bytes.length));
        assertArrayEquals(bytes, out.toByteArray());
        assertThat(transfer.finish(), equalTo(Crc64.update(0L, bytes, 0, bytes.length)));
    }

    public void testSkipIsNotSupported() {
        final Crc64InputStream stream = new Crc64InputStream(new ByteArrayInputStream(new byte[1]), 1);
        expectThrows(UnsupportedOperationException.class, () -> stream.skip(1));
    }

    private static void readFully(Crc64InputStream stream, int length) throws IOException {
        int remaining = length;
        while (remaining > 0) {
            if (randomBoolean()) {
                assertThat(stream.read(), greaterThanOrEqualTo(0));
                remaining -= 1;
            } else {
                final int n = stream.read(new byte[remaining], 0, between(1, remaining));
                assertThat(n, greaterThan(0));
                remaining -= n;
            }
        }
    }
}
