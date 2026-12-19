/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.repositories.azure;

import fixture.azure.AzureHttpHandler;

import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.bytes.CompositeBytesReference;
import org.elasticsearch.test.ESTestCase;

import java.nio.charset.StandardCharsets;

import static org.hamcrest.Matchers.equalTo;

public class Crc64Tests extends ESTestCase {

    public void testKnownValues() {
        // the check value of CRC-64/NVME in the catalogue of parametrised CRC algorithms
        final byte[] check = "123456789".getBytes(StandardCharsets.US_ASCII);
        assertThat(Crc64.update(0L, check, 0, check.length), equalTo(0xAE8B14860A799888L));
        assertThat(Crc64.toBase64(0xAE8B14860A799888L), equalTo("iJh5CoYUi64="));
        // the value Azure returns for an empty body
        assertThat(Crc64.update(0L, new byte[0], 0, 0), equalTo(0L));
        assertThat(Crc64.toBase64(0L), equalTo("AAAAAAAAAAA="));
    }

    public void testMatchesTheFixture() {
        // the fixture computes the CRC-64 it returns with its own one-byte-at-a-time code
        for (int length : new int[] { 0, 1, 7, 8, 9, 15, 16, 17, between(18, 1 << 16) }) {
            final byte[] bytes = randomByteArrayOfLength(length);
            final int offset = between(0, 8);
            final byte[] padded = new byte[offset + length + between(0, 8)];
            System.arraycopy(bytes, 0, padded, offset, length);
            assertThat(
                "length " + length,
                Crc64.toBase64(Crc64.update(0L, padded, offset, length)),
                equalTo(AzureHttpHandler.contentCrc64(new BytesArray(bytes)))
            );
        }
    }

    public void testEveryLengthAroundTheBlocks() {
        // the four-stream loop starts at two 32-byte blocks and leaves a partial block and words to the simpler loops
        final byte[] bytes = randomByteArrayOfLength(between(300, 1000));
        for (int length = 0; length <= 300; length++) {
            final int offset = between(0, bytes.length - length);
            assertThat(
                "length " + length + " at offset " + offset,
                Crc64.toBase64(Crc64.update(0L, bytes, offset, length)),
                equalTo(AzureHttpHandler.contentCrc64(new BytesArray(bytes, offset, length)))
            );
        }
    }

    public void testUpdateInPieces() {
        final byte[] bytes = randomByteArrayOfLength(between(0, 1 << 16));
        long crc = 0L;
        int position = 0;
        while (position < bytes.length) {
            final int length = between(0, bytes.length - position);
            crc = Crc64.update(crc, bytes, position, length);
            position += length;
        }
        assertThat(crc, equalTo(Crc64.update(0L, bytes, 0, bytes.length)));
    }

    public void testOfBytesReference() {
        final byte[] first = randomByteArrayOfLength(between(0, 1 << 12));
        final byte[] second = randomByteArrayOfLength(between(0, 1 << 12));
        final BytesReference bytes = CompositeBytesReference.of(new BytesArray(first), new BytesArray(second));
        assertThat(Crc64.of(bytes), equalTo(Crc64.update(Crc64.update(0L, first, 0, first.length), second, 0, second.length)));
    }
}
