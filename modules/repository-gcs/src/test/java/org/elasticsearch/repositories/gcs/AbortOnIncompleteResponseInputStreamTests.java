/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.repositories.gcs;

import org.elasticsearch.test.ESTestCase;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicBoolean;

public class AbortOnIncompleteResponseInputStreamTests extends ESTestCase {
    public void testFullRead() throws IOException {
        testFullRead(true);
    }

    public void testFullReadUnknownLength() throws IOException {
        testFullRead(false);
    }

    public void testPartialRead() throws IOException {
        testPartialRead(true);
    }

    public void testPartialReadUnknownLength() throws IOException {
        testPartialRead(false);
    }

    public void testExactLength() throws IOException {
        int dataLength = randomIntBetween(0, 2048);
        int dataLengthToRead = dataLength / 2;
        byte[] data = randomData(dataLength);

        var connectionClosed = new AtomicBoolean(false);
        var wrapped = new CloseTrackingStream(data);
        var stream = new AbortOnIncompleteResponseInputStream(wrapped, dataLengthToRead, () -> connectionClosed.set(true));

        byte[] destination = new byte[dataLengthToRead];
        int bytesRead = 0;
        int offset = 0;

        while (bytesRead < dataLengthToRead) {
            if (randomBoolean()) {
                int len = randomIntBetween(0, 100);
                if (len + bytesRead > dataLengthToRead) {
                    len = dataLengthToRead - bytesRead;
                }
                int read = stream.read(destination, offset, len);
                bytesRead += read;
                offset += read;
            } else {
                int byteRead = stream.read();
                assertNotEquals(-1, byteRead);

                destination[offset] = (byte) byteRead;
                bytesRead++;
                offset++;
            }
        }

        assertArrayEquals(Arrays.copyOfRange(data, 0, dataLengthToRead), destination);

        stream.close();

        assertTrue(wrapped.closed);
        assertFalse(connectionClosed.get());
    }

    public void testEmpty() throws IOException {
        var connectionClosed = new AtomicBoolean(false);
        var wrapped = new CloseTrackingStream(new byte[0]);
        var stream = new AbortOnIncompleteResponseInputStream(wrapped, 0, () -> connectionClosed.set(true));

        assertTrue(stream.isFullyConsumed());

        stream.close();

        assertTrue(wrapped.closed);
        assertFalse(connectionClosed.get());
    }

    public void testSkip() throws IOException {
        int dataLength = randomIntBetween(0, 2048);
        byte[] data = randomData(dataLength);

        var connectionClosed = new AtomicBoolean(false);
        var wrapped = new CloseTrackingStream(data);
        var stream = new AbortOnIncompleteResponseInputStream(wrapped, dataLength, () -> connectionClosed.set(true));

        stream.skip(dataLength);
        assertTrue(stream.isFullyConsumed());

        stream.close();

        assertTrue(wrapped.closed);
        assertFalse(connectionClosed.get());
    }

    private void testFullRead(boolean lengthKnown) throws IOException {
        int dataLength = randomIntBetween(0, 2048);
        var connectionClosed = new AtomicBoolean(false);
        var wrapped = new CloseTrackingStream(randomData(dataLength));
        var stream = new AbortOnIncompleteResponseInputStream(wrapped, lengthKnown ? dataLength : -1, () -> connectionClosed.set(true));

        if (randomBoolean()) {
            stream.readAllBytes();
        } else {
            int read;
            do {
                if (randomBoolean()) {
                    var dest = new byte[randomIntBetween(0, 100)];
                    read = stream.read(dest);
                } else {
                    read = stream.read();
                }
            } while (read != -1);
        }
        assertTrue(stream.isFullyConsumed());

        stream.close();

        assertTrue(wrapped.closed);
        assertFalse(connectionClosed.get());
    }

    private void testPartialRead(boolean lengthKnown) throws IOException {
        int dataLength = randomIntBetween(1, 2048);
        var connectionClosed = new AtomicBoolean(false);
        var wrapped = new CloseTrackingStream(randomData(dataLength));
        var stream = new AbortOnIncompleteResponseInputStream(wrapped, lengthKnown ? dataLength : -1, () -> connectionClosed.set(true));

        int toRead = randomIntBetween(0, dataLength - 1);
        int bytesRead = 0;
        while (bytesRead < toRead) {
            if (randomBoolean()) {
                int bufferSize = randomIntBetween(0, 100);
                if (bytesRead + bufferSize > toRead) {
                    bufferSize = toRead - bytesRead;
                }
                var dest = new byte[bufferSize];
                bytesRead += stream.read(dest);
            } else {
                stream.read();
                bytesRead++;
            }
        }
        assertFalse(stream.isFullyConsumed());

        stream.close();

        assertFalse(wrapped.closed);
        assertTrue(connectionClosed.get());
    }

    private byte[] randomData(int length) {
        var result = new byte[length];
        for (int i = 0; i < length; i++) {
            result[i] = randomByte();
        }
        return result;
    }

    private static class CloseTrackingStream extends ByteArrayInputStream {
        boolean closed = false;

        CloseTrackingStream(byte[] buf) {
            super(buf);
        }

        @Override
        public void close() throws IOException {
            closed = true;
            super.close();
        }
    }
}
