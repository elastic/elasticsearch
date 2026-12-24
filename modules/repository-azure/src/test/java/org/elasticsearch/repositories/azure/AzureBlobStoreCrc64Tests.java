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
import reactor.core.Exceptions;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import com.azure.core.http.HttpHeaders;
import com.azure.core.http.rest.Response;
import com.azure.core.http.rest.SimpleResponse;
import com.azure.storage.blob.specialized.BlockBlobAsyncClient;
import com.sun.net.httpserver.Filter;
import com.sun.net.httpserver.HttpExchange;

import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.common.blobstore.BlobContainer;
import org.elasticsearch.common.blobstore.OperationPurpose;
import org.elasticsearch.common.blobstore.OptionalBytesReference;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.Streams;
import org.elasticsearch.common.unit.ByteSizeUnit;
import org.elasticsearch.core.SuppressForbidden;
import org.elasticsearch.repositories.RepositoriesMetrics;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.telemetry.InstrumentType;
import org.elasticsearch.telemetry.Measurement;
import org.elasticsearch.telemetry.RecordingMeterRegistry;
import org.junit.Before;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.IntFunction;

import static org.elasticsearch.repositories.blobstore.BlobStoreTestUtil.randomPurpose;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.oneOf;

/**
 * Corrupts upload bodies the way elastic/elasticsearch#159805 did: one 64 KB buffer is sent twice and the next one is dropped, so the
 * length stays right. Most tests corrupt the body on its way to the Azure fixture, so the bytes leave ES correct, and check that no
 * upload path stores such a body. {@link #testCorruptedFluxIsCaught} corrupts the buffers the SDK sends instead, so the bytes leave ES
 * already wrong, as in #159805. The check sees both the same way, because it takes the CRC-64 as we read the stream, before the bytes
 * go into the buffers.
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
        /** reads the body, then closes the connection without an answer, so the client retries */
        DROP,
        /** reads the body, then answers 500 without storing it, so the client retries */
        FAIL,
        /** reads the body, then answers 201 without storing it or returning its CRC-64 */
        NO_CRC_HEADER,
        /** reads the body, then answers 201 without storing it, and returns the CRC-64 of a corrupted copy */
        WRONG_CRC_HEADER
    }

    private final RecordingMeterRegistry meterRegistry = new RecordingMeterRegistry();
    private AzureHttpHandler handler;
    private final Map<String, AtomicInteger> attempts = new ConcurrentHashMap<>();
    /** The fault for the n-th attempt (counting from 1) of every Put Block or Put Blob request. */
    private volatile IntFunction<Fault> faults = attempt -> Fault.NONE;
    /** Random choices made on the server's threads, seeded from the test so that a failing seed reproduces them. */
    private Random serverRandom;

    @Before
    public void createHandler() {
        repositoriesMetrics = new AzureRepositoriesMetrics(new RepositoriesMetrics(meterRegistry));
        serverRandom = new Random(randomLong());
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
                    exchange.getResponseHeaders().add(AzureHttpHandler.X_MS_CONTENT_CRC64, AzureHttpHandler.contentCrc64(corrupt(body)));
                    sendCreated(exchange);
                }
            }
        }

        @Override
        public String description() {
            return "injects upload faults";
        }
    }

    /** The ways to write a blob. All of them check the CRC-64 of what Azure stored. */
    private enum Write {
        ATOMIC_PROVIDER,
        ATOMIC_STREAM,
        /** a non-atomic write. Nothing uses its blob until the write returns, so a single Put Blob can be stored before the check */
        STREAM,
        BYTES,
        METADATA;

        /** Whether the body is in memory, so its CRC-64 goes in the request and Azure refuses a corrupted body. */
        boolean sendsCrc() {
            return this == BYTES || this == METADATA;
        }

        void write(BlobContainer container, OperationPurpose purpose, byte[] data) throws IOException {
            switch (this) {
                case ATOMIC_PROVIDER -> container.writeBlobAtomic(
                    purpose,
                    BLOB_NAME,
                    data.length,
                    (offset, length) -> new ByteArrayInputStream(data, Math.toIntExact(offset), Math.toIntExact(length)),
                    false,
                    Runnable::run
                );
                case ATOMIC_STREAM -> container.writeBlobAtomic(purpose, BLOB_NAME, new ByteArrayInputStream(data), data.length, false);
                case STREAM -> container.writeBlob(purpose, BLOB_NAME, new ByteArrayInputStream(data), data.length, false);
                case BYTES -> container.writeBlob(purpose, BLOB_NAME, new BytesArray(data), false);
                case METADATA -> container.writeMetadataBlob(purpose, BLOB_NAME, false, false, out -> out.write(data));
            }
        }
    }

    public void testCorruptedUploadIsNotStored() throws IOException {
        final BlobContainer container = createBlobContainer(between(1, 3));
        final byte[] previous = maybeWritePreviousBlob(container);
        faults = randomCorruption();
        final Write write = randomValueOtherThan(Write.STREAM, () -> randomFrom(Write.values()));
        final OperationPurpose purpose = randomPurpose();
        assertCrcCheckFailed(() -> write.write(container, purpose, randomBlobBytes()));
        assertBlobIs(container, previous);
        // a body in memory sends its CRC-64, so Azure rejects it; a streamed body is stored, and its CRC-64 is compared
        assertFailuresCounted(purpose, write.sendsCrc() ? "rejected" : "mismatch");
    }

    public void testCorruptedNonAtomicStreamWriteFails() {
        // the corrupted blob may be stored, but the write fails before its caller can use it
        final BlobContainer container = createBlobContainer(between(1, 3));
        faults = randomCorruption();
        final OperationPurpose purpose = randomPurpose();
        assertCrcCheckFailed(() -> Write.STREAM.write(container, purpose, randomBlobBytes()));
        assertFailuresCounted(purpose, "mismatch");
    }

    public void testRetryAfterFailedAttemptSucceeds() throws IOException {
        // each attempt of a streamed upload reads its body again, and only the bytes of the latest attempt count
        final BlobContainer container = createBlobContainer(between(1, 3));
        final Fault firstAttempt = randomFrom(Fault.DROP, Fault.FAIL);
        faults = attempt -> attempt == 1 ? firstAttempt : Fault.NONE;
        final byte[] data = randomBlobBytes();
        randomFrom(Write.values()).write(container, randomPurpose(), data);
        assertBlobIs(container, data);
        assertThat(failureMeasurements(), empty());
    }

    public void testUploadWithoutMatchingResponseCrcFails() {
        // every upload needs Azure to return the CRC-64 of what it stored, and it must match ours
        final BlobContainer container = createBlobContainer(between(1, 3));
        final Fault fault = randomFrom(Fault.NO_CRC_HEADER, Fault.WRONG_CRC_HEADER);
        faults = attempt -> fault;
        final OperationPurpose purpose = randomPurpose();
        assertCrcCheckFailed(() -> randomFrom(Write.values()).write(container, purpose, randomBlobBytes()));
        assertFailuresCounted(purpose, fault == Fault.NO_CRC_HEADER ? "missing" : "mismatch");
    }

    public void testCorruptedRegisterUploadIsNotStored() {
        // a register value is a few bytes in memory, sent with its CRC-64 so Azure refuses a corrupted body
        final BlobContainer container = createBlobContainer(between(1, 3));
        final String key = randomIdentifier();
        final BytesReference previous = randomBoolean() ? BytesArray.EMPTY : new BytesArray(randomByteArrayOfLength(between(1, 32)));
        if (previous.length() > 0) {
            assertThat(compareAndExchangeRegister(container, randomPurpose(), key, BytesArray.EMPTY, previous), equalTo(BytesArray.EMPTY));
            attempts.clear(); // so the faults only count attempts of the write under test
        }
        faults = attempt -> Fault.CORRUPT;
        final BytesReference updated = new BytesArray(randomByteArrayOfLength(between(1, 32)));
        final OperationPurpose purpose = randomPurpose();
        assertCrcCheckFailed(expectThrows(Exception.class, () -> compareAndExchangeRegister(container, purpose, key, previous, updated)));
        assertFailuresCounted(purpose, "rejected");
        faults = attempt -> Fault.NONE;
        final PlainActionFuture<OptionalBytesReference> current = new PlainActionFuture<>();
        container.getRegister(randomPurpose(), key, current);
        assertThat(current.actionGet().bytesReference(), equalTo(previous));
    }

    public void testRegisterUploadWithoutMatchingResponseCrcFails() {
        // a register sends its CRC-64, but in case that header did not reach Azure, its answer must also carry the same CRC-64
        final BlobContainer container = createBlobContainer(between(1, 3));
        final String key = randomIdentifier();
        final Fault fault = randomFrom(Fault.NO_CRC_HEADER, Fault.WRONG_CRC_HEADER);
        faults = attempt -> fault;
        final OperationPurpose purpose = randomPurpose();
        final BytesReference updated = new BytesArray(randomByteArrayOfLength(between(1, 32)));
        assertCrcCheckFailed(
            expectThrows(Exception.class, () -> compareAndExchangeRegister(container, purpose, key, BytesArray.EMPTY, updated))
        );
        assertFailuresCounted(purpose, fault == Fault.NO_CRC_HEADER ? "missing" : "mismatch");
        // these faults answer without storing anything. A server that drops the header instead would store the value, and the call
        // would still fail
        faults = attempt -> Fault.NONE;
        final PlainActionFuture<OptionalBytesReference> current = new PlainActionFuture<>();
        container.getRegister(randomPurpose(), key, current);
        assertThat(current.actionGet().bytesReference(), equalTo(BytesArray.EMPTY));
    }

    public void testBodyNotReadInFullIsCounted() {
        // Azure answered, but our body did not read exactly its length. A stream that ends early fails the request instead, and
        // AttemptScopedStream stops reads by an abandoned attempt, so we cannot make this happen reliably over the wire. This test calls
        // the check directly, with an answer that carries the right CRC-64 for the whole body.
        final AzureBlobStore blobStore = ((AzureBlobContainer) createBlobContainer(between(1, 3))).getBlobStore();
        final byte[] data = randomBlobBytes();
        final AzureBlobStore.UploadBody body = AzureBlobStore.markedStreamBody(new ByteArrayInputStream(data), data.length);
        body.flux().take(1).blockLast(); // only the first buffer is read
        final HttpHeaders headers = new HttpHeaders().set(
            AzureHttpHandler.X_MS_CONTENT_CRC64,
            AzureHttpHandler.contentCrc64(new BytesArray(data))
        );
        final Mono<Response<Void>> answer = Mono.just(new SimpleResponse<>(null, RestStatus.CREATED.getStatus(), headers, null));

        final OperationPurpose purpose = randomPurpose();
        final Throwable e = Exceptions.unwrap(
            expectThrows(RuntimeException.class, () -> blobStore.sendChecked(purpose, BLOB_NAME, "upload", body, answer).block())
        );
        assertThat(e, instanceOf(IOException.class));
        assertThat(e.getMessage(), containsString("failed its CRC-64 check"));
        assertThat(e.getMessage(), containsString("expected " + data.length));
        final List<Measurement> measurements = failureMeasurements();
        assertThat(measurements, hasSize(1));
        assertEquals(1L, measurements.get(0).getLong());
        assertEquals(failureAttributes(purpose, "read"), measurements.get(0).attributes());
    }

    /**
     * In #159805 we read the right bytes, but the buffers we gave the SDK held one of them twice and missed the next one. This corrupts
     * the buffers of a stream body in the same way and sends them as one block, through the checked path that atomic and multi-block
     * writes use, and checks that the block fails.
     */
    public void testCorruptedFluxIsCaught() {
        final AzureBlobStore blobStore = ((AzureBlobContainer) createBlobContainer(between(1, 3))).getBlobStore();
        final byte[] data = randomBlobBytes();
        final AzureBlobStore.UploadBody body = randomBoolean()
            ? AzureBlobStore.providerBody(
                BLOB_NAME,
                (offset, length) -> new ByteArrayInputStream(data, Math.toIntExact(offset), Math.toIntExact(length)),
                0L,
                data.length,
                0
            )
            : AzureBlobStore.markedStreamBody(new ByteArrayInputStream(data), data.length);
        final int repeated = between(0, data.length / CHUNK_SIZE - 2); // the next buffer is a full one too, so the length stays right
        final AzureBlobStore.UploadBody corrupted = new AzureBlobStore.UploadBody(
            repeatBufferAndDropTheNext(body.flux(), repeated),
            body.length(),
            body.crcBeforeSending(),
            body.crcOfRead()
        );

        final OperationPurpose purpose = randomPurpose();
        try (var client = blobStore.getAzureBlobServiceClientClient(purpose)) {
            final BlockBlobAsyncClient blockClient = client.getAsyncClient()
                .getBlobContainerAsyncClient(CONTAINER)
                .getBlobAsyncClient(BLOB_NAME)
                .getBlockBlobAsyncClient();
            final String blockId = Base64.getEncoder().encodeToString(randomByteArrayOfLength(15)); // like the block ids we make
            assertCrcCheckFailed(
                expectThrows(
                    Exception.class,
                    () -> blobStore.stageBlockChecked(purpose, blockClient, BLOB_NAME, blockId, corrupted).block()
                )
            );
        }
        // Azure stored the corrupted bytes in the block and returned their CRC-64, which differs from the CRC-64 of what we read
        assertThat(failureMeasurements(), hasSize(1));
        assertFailuresCounted(purpose, "mismatch");
    }

    /** Sends buffer {@code index} twice and drops the one after it, like the race fixed in #159805. Each subscription starts again. */
    private static Flux<ByteBuffer> repeatBufferAndDropTheNext(Flux<ByteBuffer> buffers, int index) {
        return Flux.defer(() -> {
            final AtomicReference<ByteBuffer> copy = new AtomicReference<>();
            return buffers.index().map(indexed -> {
                final long i = indexed.getT1();
                final ByteBuffer buffer = indexed.getT2();
                if (i == index) {
                    copy.set(ByteBuffer.allocate(buffer.remaining()).put(buffer.duplicate()).flip());
                } else if (i == index + 1) {
                    assertEquals("both buffers are full", copy.get().remaining(), buffer.remaining());
                    return copy.get();
                }
                return buffer;
            });
        });
    }

    /** Either every attempt is corrupted, or the first is clean but fails, so the client sends the body again, corrupted. */
    private static IntFunction<Fault> randomCorruption() {
        return randomBoolean() ? attempt -> Fault.CORRUPT : attempt -> attempt == 1 ? Fault.FAIL : Fault.CORRUPT;
    }

    /** Up to three times the 1 MB single-part threshold and block size, so we test both single-block and multi-block uploads. */
    private static byte[] randomBlobBytes() {
        return randomByteArrayOfLength(between(2 * CHUNK_SIZE, ByteSizeUnit.MB.toIntBytes(3)));
    }

    private byte[] maybeWritePreviousBlob(BlobContainer container) throws IOException {
        if (randomBoolean()) {
            return null;
        }
        final byte[] previous = randomByteArrayOfLength(between(1, CHUNK_SIZE));
        container.writeBlob(randomPurpose(), BLOB_NAME, new BytesArray(previous), false);
        attempts.clear(); // so the faults only count attempts of the write under test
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
        OperationPurpose purpose,
        String key,
        BytesReference expected,
        BytesReference updated
    ) {
        final PlainActionFuture<OptionalBytesReference> witness = new PlainActionFuture<>();
        container.compareAndExchangeRegister(purpose, key, expected, updated, witness);
        return witness.actionGet().bytesReference();
    }

    private List<Measurement> failureMeasurements() {
        return meterRegistry.getRecorder()
            .getMeasurements(InstrumentType.LONG_COUNTER, AzureRepositoriesMetrics.METRIC_UPLOAD_CRC64_FAILURES_TOTAL);
    }

    /** Checks that the failed checks were counted, each with one of {@code reasons}, the repository name and {@code purpose}. */
    private void assertFailuresCounted(OperationPurpose purpose, String... reasons) {
        final List<Measurement> measurements = failureMeasurements();
        assertThat(measurements, not(empty()));
        for (Measurement measurement : measurements) {
            final Object reason = measurement.attributes().get(AzureRepositoriesMetrics.CRC64_FAILURE_REASON);
            assertThat(reason, oneOf((Object[]) reasons));
            assertEquals(failureAttributes(purpose, (String) reason), measurement.attributes());
        }
    }

    private static Map<String, Object> failureAttributes(OperationPurpose purpose, String reason) {
        return Map.of(
            AzureRepositoriesMetrics.CRC64_FAILURE_REASON,
            reason,
            AzureRepositoriesMetrics.REPOSITORY_NAME,
            "repository", // the name AbstractAzureServerTestCase gives its repository
            AzureRepositoriesMetrics.PURPOSE,
            purpose.getKey()
        );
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

    /** Sends one 64 KB chunk twice instead of the next one, keeping the length. A body too short for that gets one byte flipped. */
    private BytesReference corrupt(BytesReference body) {
        final byte[] bytes = BytesReference.toBytes(body);
        if (bytes.length >= 2 * CHUNK_SIZE) {
            final int chunk = serverRandom.nextInt(bytes.length / CHUNK_SIZE - 1);
            System.arraycopy(bytes, chunk * CHUNK_SIZE, bytes, (chunk + 1) * CHUNK_SIZE, CHUNK_SIZE);
        } else if (bytes.length > 0) {
            bytes[serverRandom.nextInt(bytes.length)] ^= 1;
        }
        return new BytesArray(bytes);
    }
}
