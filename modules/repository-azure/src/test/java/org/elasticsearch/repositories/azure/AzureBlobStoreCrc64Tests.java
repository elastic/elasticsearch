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
import fixture.azure.MockAzureBlobStore;

import com.sun.net.httpserver.Filter;
import com.sun.net.httpserver.HttpExchange;

import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.common.blobstore.BlobContainer;
import org.elasticsearch.common.blobstore.OptionalBytesReference;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.Streams;
import org.elasticsearch.common.unit.ByteSizeUnit;
import org.elasticsearch.core.SuppressForbidden;
import org.elasticsearch.rest.RestStatus;
import org.junit.Before;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntFunction;

import static org.elasticsearch.repositories.blobstore.BlobStoreTestUtil.randomPurpose;
import static org.hamcrest.Matchers.equalTo;

/**
 * Corrupts upload bodies on their way to the Azure fixture the way elastic/elasticsearch#159805 did, by sending one 64 KB buffer twice
 * and dropping the next so the length stays right, and checks that no upload path stores such a body. From where the repository
 * compares checksums, this is the same as our own stream-to-buffer code corrupting the body before the SDK sends it.
 */
@SuppressForbidden(reason = "uses HttpServer to emulate Azure storage")
public class AzureBlobStoreCrc64Tests extends AbstractAzureServerTestCase {

    private static final int CHUNK_SIZE = ByteSizeUnit.KB.toIntBytes(64);
    private static final String BLOB_NAME = "blob";

    /** What the server does with one attempt of an upload request. */
    private enum Fault {
        NONE,
        /** stores a corrupted copy of the body */
        CORRUPT,
        /** reads the body, then closes the connection without answering, so the client retries */
        DROP,
        /** reads the body, then answers 500 without storing it, so the client retries */
        FAIL,
        /** reads the body, then answers 201 without storing it or returning its CRC-64 */
        NO_CRC_HEADER,
        /** reads the body, then answers 201 without storing it, returning the CRC-64 of a corrupted copy */
        WRONG_CRC_HEADER
    }

    private AzureHttpHandler handler;
    private final Map<String, AtomicInteger> attempts = new ConcurrentHashMap<>();
    /** The fault for the n-th attempt (counting from 1) of every Put Block or Put Blob request. */
    private volatile IntFunction<Fault> faults = attempt -> Fault.NONE;

    @Before
    public void createHandler() {
        handler = new AzureHttpHandler(ACCOUNT, CONTAINER, null, MockAzureBlobStore.LeaseExpiryPredicate.NEVER_EXPIRE);
        httpServer.createContext("/", handler).getFilters().add(new FaultInjectingFilter());
    }

    /** Applies {@link #faults} to every Put Block and Put Blob request on its way to the fixture. */
    @SuppressForbidden(reason = "uses HttpServer to emulate Azure storage")
    private class FaultInjectingFilter extends Filter {
        @Override
        public void doFilter(HttpExchange exchange, Chain chain) throws IOException {
            if (isPutBlockOrPutBlob(exchange) == false) {
                chain.doFilter(exchange);
                return;
            }
            final int attempt = attempts.computeIfAbsent(exchange.getRequestURI().toString(), k -> new AtomicInteger()).incrementAndGet();
            final BytesReference body = Streams.readFully(exchange.getRequestBody());
            switch (faults.apply(attempt)) {
                case NONE -> {
                    exchange.setStreams(body.streamInput(), null);
                    chain.doFilter(exchange);
                }
                case CORRUPT -> {
                    exchange.setStreams(corrupt(body).streamInput(), null);
                    chain.doFilter(exchange);
                }
                case DROP -> exchange.close();
                case FAIL -> {
                    AzureHttpHandler.sendError(exchange, RestStatus.INTERNAL_SERVER_ERROR);
                    exchange.close();
                }
                case NO_CRC_HEADER -> sendCreated(exchange);
                case WRONG_CRC_HEADER -> {
                    exchange.getResponseHeaders().add("x-ms-content-crc64", AzureHttpHandler.contentCrc64(corrupt(body)));
                    sendCreated(exchange);
                }
            }
        }

        @Override
        public String description() {
            return "injects upload faults";
        }
    }

    /** The ways to write a blob, all of which check the CRC-64 of what Azure stored. */
    private enum Write {
        ATOMIC_PROVIDER(true),
        ATOMIC_STREAM(true),
        /** a non-atomic write, whose blob nothing uses until the write returns, so a single Put Blob may be stored before the check */
        STREAM(true),
        BYTES(false),
        METADATA(false);

        final boolean streamed;

        Write(boolean streamed) {
            this.streamed = streamed;
        }

        void write(BlobContainer container, byte[] data) throws IOException {
            switch (this) {
                case ATOMIC_PROVIDER -> container.writeBlobAtomic(
                    randomPurpose(),
                    BLOB_NAME,
                    data.length,
                    (offset, length) -> new ByteArrayInputStream(data, Math.toIntExact(offset), Math.toIntExact(length)),
                    false,
                    Runnable::run
                );
                case ATOMIC_STREAM -> container.writeBlobAtomic(
                    randomPurpose(),
                    BLOB_NAME,
                    new ByteArrayInputStream(data),
                    data.length,
                    false
                );
                case STREAM -> container.writeBlob(randomPurpose(), BLOB_NAME, new ByteArrayInputStream(data), data.length, false);
                case BYTES -> container.writeBlob(randomPurpose(), BLOB_NAME, new BytesArray(data), false);
                case METADATA -> container.writeMetadataBlob(randomPurpose(), BLOB_NAME, false, false, out -> out.write(data));
            }
        }
    }

    public void testCorruptedUploadIsNotStored() throws IOException {
        final BlobContainer container = createBlobContainer(between(1, 3));
        final byte[] previous = maybeWritePreviousBlob(container);
        faults = randomCorruption();
        final Write write = randomValueOtherThan(Write.STREAM, () -> randomFrom(Write.values()));
        assertCrcCheckFailed(() -> write.write(container, randomBlobBytes()));
        assertBlobIs(container, previous);
    }

    public void testCorruptedNonAtomicStreamWriteFails() {
        // the corrupted blob may have been stored, but the write fails before its caller could use it
        final BlobContainer container = createBlobContainer(between(1, 3));
        faults = randomCorruption();
        assertCrcCheckFailed(() -> Write.STREAM.write(container, randomBlobBytes()));
    }

    public void testRetryAfterFailedAttemptSucceeds() throws IOException {
        // each attempt of a streamed upload reads its body again, and only the latest attempt's bytes may count
        final BlobContainer container = createBlobContainer(between(1, 3));
        faults = attempt -> attempt == 1 ? randomFrom(Fault.DROP, Fault.FAIL) : Fault.NONE;
        final byte[] data = randomBlobBytes();
        randomFrom(Write.values()).write(container, data);
        assertBlobIs(container, data);
    }

    public void testStreamedUploadWithoutMatchingResponseCrcFails() {
        // a streamed body's CRC-64 is only known once it has been sent, so the one Azure returns is required and must match
        final BlobContainer container = createBlobContainer(between(1, 3));
        faults = attempt -> randomFrom(Fault.NO_CRC_HEADER, Fault.WRONG_CRC_HEADER);
        final Write write = randomValueOtherThanMany(w -> w.streamed == false, () -> randomFrom(Write.values()));
        assertCrcCheckFailed(() -> write.write(container, randomBlobBytes()));
    }

    public void testInMemoryUploadWithWrongResponseCrcFails() {
        // Azure checks the CRC-64 we send with an in-memory body, but we still compare the one it returns
        final BlobContainer container = createBlobContainer(between(1, 3));
        faults = attempt -> Fault.WRONG_CRC_HEADER;
        final Write write = randomValueOtherThanMany(w -> w.streamed, () -> randomFrom(Write.values()));
        assertCrcCheckFailed(() -> write.write(container, randomBlobBytes()));
    }

    public void testCorruptedRegisterUploadIsNotStored() {
        // a register value is a few bytes in memory, sent with its CRC-64 so that Azure refuses a corrupted body
        final BlobContainer container = createBlobContainer(between(1, 3));
        final String key = randomIdentifier();
        final BytesReference previous = randomBoolean() ? BytesArray.EMPTY : new BytesArray(randomByteArrayOfLength(between(1, 32)));
        if (previous.length() > 0) {
            assertThat(compareAndExchangeRegister(container, key, BytesArray.EMPTY, previous), equalTo(BytesArray.EMPTY));
            attempts.clear(); // so the faults count only the attempts of the write under test
        }
        faults = attempt -> Fault.CORRUPT;
        final BytesReference updated = new BytesArray(randomByteArrayOfLength(between(1, 32)));
        assertCrcCheckFailed(expectThrows(Exception.class, () -> compareAndExchangeRegister(container, key, previous, updated)));
        faults = attempt -> Fault.NONE;
        final PlainActionFuture<OptionalBytesReference> current = new PlainActionFuture<>();
        container.getRegister(randomPurpose(), key, current);
        assertThat(current.actionGet().bytesReference(), equalTo(previous));
    }

    /** Every attempt is corrupted, or the first is clean but fails so that the client sends the body again, corrupted. */
    private static IntFunction<Fault> randomCorruption() {
        return randomBoolean() ? attempt -> Fault.CORRUPT : attempt -> attempt == 1 ? Fault.FAIL : Fault.CORRUPT;
    }

    /** Up to three times the 1 MB single-part threshold and block size, so both single-block and multi-block uploads are covered. */
    private static byte[] randomBlobBytes() {
        return randomByteArrayOfLength(between(2 * CHUNK_SIZE, ByteSizeUnit.MB.toIntBytes(3)));
    }

    private byte[] maybeWritePreviousBlob(BlobContainer container) throws IOException {
        if (randomBoolean()) {
            return null;
        }
        final byte[] previous = randomByteArrayOfLength(between(1, CHUNK_SIZE));
        container.writeBlob(randomPurpose(), BLOB_NAME, new BytesArray(previous), false);
        attempts.clear(); // so the faults count only the attempts of the write under test
        return previous;
    }

    private static void assertBlobIs(BlobContainer container, byte[] expected) throws IOException {
        assertThat(container.blobExists(randomPurpose(), BLOB_NAME), equalTo(expected != null));
        if (expected != null) {
            try (InputStream stream = container.readBlob(randomPurpose(), BLOB_NAME)) {
                assertArrayEquals(expected, stream.readAllBytes());
            }
        }
    }

    private static BytesReference compareAndExchangeRegister(
        BlobContainer container,
        String key,
        BytesReference expected,
        BytesReference updated
    ) {
        final PlainActionFuture<OptionalBytesReference> witness = new PlainActionFuture<>();
        container.compareAndExchangeRegister(randomPurpose(), key, expected, updated, witness);
        return witness.actionGet().bytesReference();
    }

    private static void assertCrcCheckFailed(ThrowingRunnable upload) {
        assertCrcCheckFailed(expectThrows(IOException.class, upload));
    }

    private static void assertCrcCheckFailed(Exception e) {
        for (Throwable cause = e; cause != null; cause = cause.getCause()) {
            if (cause.getMessage() != null && cause.getMessage().contains("failed its CRC-64 check")) {
                return;
            }
        }
        throw new AssertionError("expected the upload to fail its CRC-64 check", e);
    }

    private static boolean isPutBlockOrPutBlob(HttpExchange exchange) {
        if ("PUT".equals(exchange.getRequestMethod()) == false) {
            return false;
        }
        final String query = exchange.getRequestURI().getRawQuery();
        if (query != null && query.contains("blockid=")) {
            return true;
        }
        return (query == null || query.contains("comp=") == false)
            && exchange.getRequestHeaders().containsKey("x-ms-blob-type")
            && exchange.getRequestHeaders().containsKey("x-ms-copy-source") == false;
    }

    private static void sendCreated(HttpExchange exchange) throws IOException {
        exchange.sendResponseHeaders(RestStatus.CREATED.getStatus(), -1);
        exchange.close();
    }

    /** Sends one 64 KB chunk twice in place of the next, keeping the length, or flips a byte of a body too short for that. */
    private static BytesReference corrupt(BytesReference body) {
        final byte[] bytes = BytesReference.toBytes(body);
        if (bytes.length >= 2 * CHUNK_SIZE) {
            final int chunk = between(0, bytes.length / CHUNK_SIZE - 2);
            System.arraycopy(bytes, chunk * CHUNK_SIZE, bytes, (chunk + 1) * CHUNK_SIZE, CHUNK_SIZE);
        } else if (bytes.length > 0) {
            bytes[between(0, bytes.length - 1)] ^= 1;
        }
        return new BytesArray(bytes);
    }
}
