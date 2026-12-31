/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.gcs;

import com.google.api.client.http.HttpHeaders;
import com.google.api.client.http.HttpResponseException;
import com.google.cloud.ReadChannel;
import com.google.cloud.storage.Blob;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageException;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.datasources.spi.DirectBufferFactory;
import org.elasticsearch.xpack.esql.datasources.spi.DirectReadBuffer;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalClientException;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalObjectChangedException;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalUnavailableException;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObjectMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;

import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.hamcrest.Matchers.instanceOf;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * Unit tests for GcsStorageObject.
 * Tests constructor validation, accessor methods, cached metadata behavior,
 * stream operations, readBytes, readBytesAsync, and error handling.
 */
public class GcsStorageObjectTests extends ESTestCase {

    private static final DirectBufferFactory FACTORY = DirectBufferFactory.forBreaker(NoopCircuitBreaker.INSTANCE);

    private final Storage mockStorage = mock(Storage.class);

    public void testConstructorNullStorageThrows() {
        StoragePath path = StoragePath.of("gs://bucket/key");
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> new GcsStorageObject(null, "bucket", "key", path));
        assertEquals("storage cannot be null", e.getMessage());
    }

    public void testConstructorNullBucketThrows() {
        StoragePath path = StoragePath.of("gs://bucket/key");
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> new GcsStorageObject(mockStorage, null, "key", path)
        );
        assertEquals("bucket cannot be null or empty", e.getMessage());
    }

    public void testConstructorEmptyBucketThrows() {
        StoragePath path = StoragePath.of("gs://bucket/key");
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> new GcsStorageObject(mockStorage, "", "key", path));
        assertEquals("bucket cannot be null or empty", e.getMessage());
    }

    public void testConstructorNullObjectNameThrows() {
        StoragePath path = StoragePath.of("gs://bucket/key");
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> new GcsStorageObject(mockStorage, "bucket", null, path)
        );
        assertEquals("objectName cannot be null", e.getMessage());
    }

    public void testConstructorNullPathThrows() {
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> new GcsStorageObject(mockStorage, "bucket", "key", null)
        );
        assertEquals("path cannot be null", e.getMessage());
    }

    public void testPathReturnsConstructorPath() {
        StoragePath path = StoragePath.of("gs://my-bucket/data/file.parquet");
        GcsStorageObject obj = new GcsStorageObject(mockStorage, "my-bucket", "data/file.parquet", path);
        assertEquals(path, obj.path());
    }

    public void testBucketAndObjectNameAccessors() {
        StoragePath path = StoragePath.of("gs://my-bucket/data/file.parquet");
        GcsStorageObject obj = new GcsStorageObject(mockStorage, "my-bucket", "data/file.parquet", path);
        assertEquals("my-bucket", obj.bucket());
        assertEquals("data/file.parquet", obj.objectName());
    }

    public void testConstructorWithLength() throws IOException {
        StoragePath path = StoragePath.of("gs://my-bucket/data/file.parquet");
        GcsStorageObject obj = new GcsStorageObject(mockStorage, "my-bucket", "data/file.parquet", path, 1024L);
        assertEquals(1024L, obj.length());
    }

    public void testConstructorWithLengthAndLastModified() throws IOException {
        StoragePath path = StoragePath.of("gs://my-bucket/data/file.parquet");
        Instant now = Instant.now();
        GcsStorageObject obj = new GcsStorageObject(mockStorage, "my-bucket", "data/file.parquet", path, 1024L, now);
        assertEquals(1024L, obj.length());
        assertEquals(now, obj.lastModified());
    }

    public void testToString() {
        StoragePath path = StoragePath.of("gs://my-bucket/data/file.parquet");
        GcsStorageObject obj = new GcsStorageObject(mockStorage, "my-bucket", "data/file.parquet", path);
        assertEquals("GcsStorageObject[file.parquet]", obj.toString());
    }

    public void testNewStreamWithNegativePositionThrows() {
        StoragePath path = StoragePath.of("gs://my-bucket/data/file.parquet");
        GcsStorageObject obj = new GcsStorageObject(mockStorage, "my-bucket", "data/file.parquet", path);
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> obj.newStream(-1, 100));
        assertEquals("position must be non-negative, got: -1", e.getMessage());
    }

    public void testNewStreamWithNegativeLengthThrows() {
        StoragePath path = StoragePath.of("gs://my-bucket/data/file.parquet");
        GcsStorageObject obj = new GcsStorageObject(mockStorage, "my-bucket", "data/file.parquet", path);
        // -1 is now the READ_TO_END open-ended sentinel; a different non-positive length is still invalid.
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> obj.newStream(0, -2));
        assertEquals("length must be positive or READ_TO_END, got: -2", e.getMessage());
    }

    public void testNewStreamOpensReader() throws IOException {
        ReadChannel mockReader = mock(ReadChannel.class);
        when(mockStorage.reader(any(BlobId.class))).thenReturn(mockReader);

        StoragePath path = StoragePath.of("gs://my-bucket/data/file.parquet");
        GcsStorageObject obj = new GcsStorageObject(mockStorage, "my-bucket", "data/file.parquet", path);

        try (InputStream stream = obj.newStream()) {
            assertNotNull(stream);
        }
        verify(mockStorage).reader(BlobId.of("my-bucket", "data/file.parquet"));
    }

    public void testNewStreamRangeOpensReaderWithSeekAndLimit() throws IOException {
        ReadChannel mockReader = mock(ReadChannel.class);
        when(mockStorage.reader(any(BlobId.class))).thenReturn(mockReader);

        StoragePath path = StoragePath.of("gs://my-bucket/data/file.parquet");
        GcsStorageObject obj = new GcsStorageObject(mockStorage, "my-bucket", "data/file.parquet", path);

        try (InputStream stream = obj.newStream(10, 50)) {
            assertNotNull(stream);
        }
        verify(mockReader).seek(10);
        verify(mockReader).limit(60);
    }

    /**
     * The GCS client reports a 416 as {@code -1} from the first {@code ReadChannel.read}, not as a status from
     * {@code reader()}. An empty start at byte 0 is an empty object, and the length is pinned before the
     * {@code -1} is returned.
     */
    public void testClosedRange416AtStartIsAnEmptyObject() throws IOException {
        ReadChannel mockReader = mock(ReadChannel.class);
        when(mockReader.read(any(ByteBuffer.class))).thenReturn(-1);
        when(mockStorage.reader(any(BlobId.class))).thenReturn(mockReader);

        StoragePath path = StoragePath.of("gs://my-bucket/data/file.parquet");
        GcsStorageObject obj = new GcsStorageObject(mockStorage, "my-bucket", "data/file.parquet", path);

        try (InputStream stream = obj.newStream(0, 32)) {
            assertEquals(-1, stream.read());
        }
        assertEquals(0L, obj.knownLength());
        assertTrue(obj.exists());
    }

    /** An empty start of a closed range past byte 0 is a failed range, and it does not pin a length. */
    public void testClosedRange416PastStartFails() throws IOException {
        ReadChannel mockReader = mock(ReadChannel.class);
        when(mockReader.read(any(ByteBuffer.class))).thenReturn(-1);
        when(mockStorage.reader(any(BlobId.class))).thenReturn(mockReader);

        StoragePath path = StoragePath.of("gs://my-bucket/data/file.parquet");
        GcsStorageObject obj = new GcsStorageObject(mockStorage, "my-bucket", "data/file.parquet", path);

        try (InputStream stream = obj.newStream(10, 32)) {
            ExternalClientException e = expectThrows(ExternalClientException.class, stream::read);
            assertTrue(e.getMessage().contains("416"));
        }
        assertEquals(StorageObject.READ_TO_END, obj.knownLength());
    }

    /** A 416 from the metadata GET is not an empty object. That status belongs to the range read. */
    public void testMetadata416DoesNotLookLikeAnEmptyObject() {
        when(mockStorage.get(any(BlobId.class))).thenThrow(new StorageException(416, "Range Not Satisfiable"));

        StoragePath path = StoragePath.of("gs://my-bucket/data/file.parquet");
        GcsStorageObject obj = new GcsStorageObject(mockStorage, "my-bucket", "data/file.parquet", path);

        expectThrows(IOException.class, () -> obj.newStream(0, 32));
        assertEquals(StorageObject.READ_TO_END, obj.knownLength());
    }

    /** The metadata GET that pins the generation also publishes the object size for the retry layer. */
    public void testRangedOpenPublishesKnownLengthFromTheBlob() throws IOException {
        Blob blob = mock(Blob.class);
        when(blob.getGeneration()).thenReturn(1L);
        when(blob.getSize()).thenReturn(24L);
        when(mockStorage.get(any(BlobId.class))).thenReturn(blob);
        ReadChannel mockReader = mock(ReadChannel.class);
        when(mockStorage.reader(any(BlobId.class), any())).thenReturn(mockReader);

        StoragePath path = StoragePath.of("gs://my-bucket/data/file.parquet");
        GcsStorageObject obj = new GcsStorageObject(mockStorage, "my-bucket", "data/file.parquet", path);
        assertEquals(StorageObject.READ_TO_END, obj.knownLength());

        obj.newStream(0, 1024).close();
        assertEquals(24L, obj.knownLength());
    }

    /** A generation seeded from a listing does not carry a size; the ranged open still publishes one. */
    public void testRangedOpenPublishesSizeWhenGenerationWasSeeded() throws IOException {
        Blob blob = mock(Blob.class);
        when(blob.getGeneration()).thenReturn(7L);
        when(blob.getSize()).thenReturn(24L);
        when(mockStorage.get(any(BlobId.class))).thenReturn(blob);
        ReadChannel mockReader = mock(ReadChannel.class);
        when(mockStorage.reader(any(BlobId.class), any())).thenReturn(mockReader);

        StoragePath path = StoragePath.of("gs://my-bucket/data/file.parquet");
        GcsStorageObject obj = new GcsStorageObject(mockStorage, "my-bucket", "data/file.parquet", path);
        obj.seedVersion("7");
        assertEquals(StorageObject.READ_TO_END, obj.knownLength());

        obj.newStream(0, 1024).close();
        assertEquals(24L, obj.knownLength());
    }

    public void testNewStreamWraps404AsObjectNotFound() {
        when(mockStorage.reader(any(BlobId.class))).thenThrow(new StorageException(404, "Not Found"));

        StoragePath path = StoragePath.of("gs://my-bucket/data/file.parquet");
        GcsStorageObject obj = new GcsStorageObject(mockStorage, "my-bucket", "data/file.parquet", path);

        ExternalClientException e = expectThrows(ExternalClientException.class, obj::newStream);
        assertTrue(e.getMessage().contains("External data object not found"));
        assertTrue(e.getMessage().contains(path.objectName()));
    }

    public void testNewStreamWrapsOtherStorageExceptionAsIOException() {
        // A non-retryable, non-404/412 status (here 400) is a client-class failure: wrapped as IOException
        // (which the external source operator maps to 400).
        when(mockStorage.reader(any(BlobId.class))).thenThrow(new StorageException(400, "Bad Request"));

        StoragePath path = StoragePath.of("gs://my-bucket/data/file.parquet");
        GcsStorageObject obj = new GcsStorageObject(mockStorage, "my-bucket", "data/file.parquet", path);

        IOException e = expectThrows(IOException.class, obj::newStream);
        assertTrue(e.getMessage().contains("Failed to read object from"));
    }

    public void testGenerationMatch412IsObjectChanged() throws IOException {
        Blob mockBlob = mock(Blob.class);
        when(mockBlob.getGeneration()).thenReturn(7L);
        when(mockBlob.getSize()).thenReturn(3L);
        when(mockStorage.get(any(BlobId.class))).thenReturn(mockBlob);
        ReadChannel mockReader = mock(ReadChannel.class);
        when(mockStorage.reader(any(BlobId.class), any())).thenReturn(mockReader)
            .thenThrow(new StorageException(412, "Precondition Failed"));

        StoragePath path = StoragePath.of("gs://my-bucket/data/file.parquet");
        GcsStorageObject obj = new GcsStorageObject(mockStorage, "my-bucket", "data/file.parquet", path);

        try (InputStream stream = obj.newStream()) {
            assertNotNull(stream);
        }
        ExternalObjectChangedException thrown = expectThrows(ExternalObjectChangedException.class, () -> obj.newStream(1, 1));
        assertEquals(RestStatus.SERVICE_UNAVAILABLE, ExceptionsHelper.status(thrown));
        assertEquals("7", obj.contentGeneration());
    }

    /**
     * A transient failure of the pin GET must fail the open so the whole open is retried, rather than
     * being silently downgraded to an unpinned read.
     */
    public void testTransientlyFailedGenerationPinDoesNotOpenUnpinnedReader() {
        when(mockStorage.get(any(BlobId.class))).thenThrow(new StorageException(500, "Internal Error"));
        ReadChannel mockReader = mock(ReadChannel.class);
        when(mockStorage.reader(any(BlobId.class))).thenReturn(mockReader);

        StoragePath path = StoragePath.of("gs://my-bucket/data/file.parquet");
        GcsStorageObject obj = new GcsStorageObject(mockStorage, "my-bucket", "data/file.parquet", path);

        expectThrows(ExternalUnavailableException.class, obj::newStream);
        verify(mockStorage, never()).reader(any(BlobId.class));
    }

    /**
     * Buckets that grant {@code storage.objects.list}/read but deny {@code storage.objects.get} answer the
     * pin GET with 403. Reads must still work — unpinned — which is the same permission shape
     * {@link GcsStorageObject}'s range-read metadata fallback exists for.
     */
    public void testMetadataDeniedOpensUnpinnedReader() throws IOException {
        when(mockStorage.get(any(BlobId.class))).thenThrow(new StorageException(403, "Forbidden"));
        ReadChannel mockReader = mock(ReadChannel.class);
        when(mockStorage.reader(any(BlobId.class))).thenReturn(mockReader);

        StoragePath path = StoragePath.of("gs://my-bucket/data/file.parquet");
        GcsStorageObject obj = new GcsStorageObject(mockStorage, "my-bucket", "data/file.parquet", path);

        try (InputStream stream = obj.newStream()) {
            assertNotNull(stream);
        }
        verify(mockStorage, times(1)).reader(any(BlobId.class));
        verify(mockStorage, never()).reader(any(BlobId.class), any());
        assertNull("no pin was acquired, so no generation is reported", obj.contentGeneration());
    }

    /**
     * {@code contentGeneration()} is the pin the readers carry, not the newest generation the store has
     * seen. A rewrite observed by a later {@code exists()} must not change it, or the resume layer would
     * read a still-valid {@code generationMatch(1)} re-open as a mid-read rewrite and fail it with 503.
     */
    public void testGenerationPinStaysOnLaterMetadataGet() throws IOException {
        Blob first = mock(Blob.class);
        when(first.getGeneration()).thenReturn(1L);
        when(first.getSize()).thenReturn(100L);
        Blob rewritten = mock(Blob.class);
        when(rewritten.getGeneration()).thenReturn(2L);
        when(rewritten.getSize()).thenReturn(50L);
        when(mockStorage.get(any(BlobId.class))).thenReturn(first).thenReturn(rewritten);
        ReadChannel mockReader = mock(ReadChannel.class);
        when(mockStorage.reader(any(BlobId.class), any())).thenReturn(mockReader);

        StoragePath path = StoragePath.of("gs://my-bucket/data/file.parquet");
        GcsStorageObject obj = new GcsStorageObject(mockStorage, "my-bucket", "data/file.parquet", path);

        try (InputStream stream = obj.newStream()) {
            assertNotNull(stream);
        }
        assertEquals("1", obj.contentGeneration());
        assertEquals(100L, obj.knownLength());

        assertTrue(obj.exists());
        assertEquals("the pin the readers carry does not follow a metadata GET", "1", obj.contentGeneration());
        assertEquals("knownLength stays the pinned generation's size", 100L, obj.knownLength());

        try (InputStream stream = obj.newStream()) {
            assertNotNull(stream);
        }
        verify(mockStorage, times(2)).reader(any(BlobId.class), eq(Storage.BlobSourceOption.generationMatch(1L)));
    }

    public void testConcurrentFirstReadsFromDifferentGenerationsFailClosed() throws Exception {
        Blob first = mock(Blob.class);
        when(first.getGeneration()).thenReturn(1L);
        when(first.getSize()).thenReturn(100L);
        Blob second = mock(Blob.class);
        when(second.getGeneration()).thenReturn(2L);
        when(second.getSize()).thenReturn(100L);

        AtomicInteger gets = new AtomicInteger();
        CountDownLatch bothGetsStarted = new CountDownLatch(2);
        CountDownLatch releaseGets = new CountDownLatch(1);
        when(mockStorage.get(any(BlobId.class))).thenAnswer(invocation -> {
            int n = gets.getAndIncrement();
            bothGetsStarted.countDown();
            assertTrue(releaseGets.await(5, TimeUnit.SECONDS));
            return n == 0 ? first : second;
        });
        when(mockStorage.reader(any(BlobId.class), any(Storage.BlobSourceOption.class))).thenReturn(mock(ReadChannel.class));

        GcsStorageObject obj = new GcsStorageObject(
            mockStorage,
            "my-bucket",
            "data/file.parquet",
            StoragePath.of("gs://my-bucket/data/file.parquet")
        );
        AtomicReference<Throwable> firstFailure = new AtomicReference<>();
        AtomicReference<Throwable> secondFailure = new AtomicReference<>();
        Thread firstRead = new Thread(() -> openAndClose(obj, firstFailure));
        Thread secondRead = new Thread(() -> openAndClose(obj, secondFailure));
        firstRead.start();
        secondRead.start();
        try {
            assertTrue(bothGetsStarted.await(5, TimeUnit.SECONDS));
        } finally {
            releaseGets.countDown();
        }
        firstRead.join();
        secondRead.join();

        assertTrue(
            "exactly one generation must win the atomic pin",
            (firstFailure.get() == null && secondFailure.get() instanceof ExternalObjectChangedException)
                || (secondFailure.get() == null && firstFailure.get() instanceof ExternalObjectChangedException)
        );
    }

    private static void openAndClose(GcsStorageObject obj, AtomicReference<Throwable> failure) {
        try (InputStream ignored = obj.newStream()) {
            // Opening is sufficient: the generation is selected before the reader is returned.
        } catch (Throwable t) {
            failure.set(t);
        }
    }

    /** A metadata-only call must not acquire the pin: only a read (or the GET issued for it) may. */
    public void testMetadataGetDoesNotAcquireThePin() throws IOException {
        Blob blob = mock(Blob.class);
        when(blob.getGeneration()).thenReturn(3L);
        when(blob.getSize()).thenReturn(42L);
        when(mockStorage.get(any(BlobId.class))).thenReturn(blob);

        StoragePath path = StoragePath.of("gs://my-bucket/data/file.parquet");
        GcsStorageObject obj = new GcsStorageObject(mockStorage, "my-bucket", "data/file.parquet", path);

        assertEquals(42L, obj.length());
        assertNull("exists()/length() must not pin the readers", obj.contentGeneration());
    }

    /**
     * The probe reports the generation it saw, so an entry built from it is versioned, but it does not pin the readers: a
     * pin from a probe would make reads conditional on a generation no read has returned.
     */
    public void testProbeReportsItsGenerationWithoutPinning() throws IOException {
        Blob blob = mock(Blob.class);
        when(blob.getGeneration()).thenReturn(3L);
        when(blob.getSize()).thenReturn(42L);
        when(mockStorage.get(any(BlobId.class))).thenReturn(blob);

        StoragePath path = StoragePath.of("gs://my-bucket/data/file.parquet");
        GcsStorageObject obj = new GcsStorageObject(mockStorage, "my-bucket", "data/file.parquet", path);

        assertTrue(obj.exists());
        assertEquals("3", obj.probedVersion());
        assertNull(obj.contentGeneration());
        assertNull(obj.version());
    }

    public void testNewStreamClassifies503AsThrottling() {
        when(mockStorage.reader(any(BlobId.class))).thenThrow(new StorageException(503, "Service Unavailable"));
        GcsStorageObject obj = new GcsStorageObject(mockStorage, "my-bucket", "k", StoragePath.of("gs://my-bucket/k"));
        ExternalUnavailableException e = expectThrows(ExternalUnavailableException.class, obj::newStream);
        assertTrue("503 is throttling", e.throttling());
    }

    public void testNewStreamMapsRetryableStorageExceptionToUnavailable() {
        // A retryable transport status (here 503) becomes ExternalUnavailableException (mapped to 503).
        when(mockStorage.reader(any(BlobId.class))).thenThrow(new StorageException(503, "Service Unavailable"));

        StoragePath path = StoragePath.of("gs://my-bucket/data/file.parquet");
        GcsStorageObject obj = new GcsStorageObject(mockStorage, "my-bucket", "data/file.parquet", path);

        ExternalUnavailableException e = expectThrows(ExternalUnavailableException.class, obj::newStream);
        assertTrue(e.getMessage().contains("External store throttled"));
    }

    public void testNewStreamClassifies429AsThrottling() {
        when(mockStorage.reader(any(BlobId.class))).thenThrow(new StorageException(429, "Too Many Requests"));
        GcsStorageObject obj = new GcsStorageObject(mockStorage, "my-bucket", "k", StoragePath.of("gs://my-bucket/k"));
        ExternalUnavailableException e = expectThrows(ExternalUnavailableException.class, obj::newStream);
        assertTrue("429 is throttling", e.throttling());
    }

    public void testNewStreamClassifies500AsTransientNotThrottling() {
        when(mockStorage.reader(any(BlobId.class))).thenThrow(new StorageException(500, "Internal Error"));
        GcsStorageObject obj = new GcsStorageObject(mockStorage, "my-bucket", "k", StoragePath.of("gs://my-bucket/k"));
        ExternalUnavailableException e = expectThrows(ExternalUnavailableException.class, obj::newStream);
        assertFalse("500 is transient but not throttling", e.throttling());
    }

    public void testNewStreamClassifies403AsNonTransient() {
        // 403 is not a retryable status, so it stays a plain IOException (the external source operator maps it to a
        // client-class 400) rather than the retryable ExternalUnavailableException. expectThrows(IOException.class)
        // already proves it is not ExternalUnavailableException — the unavailable type is not an IOException subtype.
        when(mockStorage.reader(any(BlobId.class))).thenThrow(new StorageException(403, "Forbidden"));
        GcsStorageObject obj = new GcsStorageObject(mockStorage, "my-bucket", "k", StoragePath.of("gs://my-bucket/k"));
        IOException e = expectThrows(IOException.class, obj::newStream);
        assertTrue("403 wraps as a plain read failure", e.getMessage().contains("Failed to read object from"));
    }

    // The GCS ReadChannel never lets a StorageException escape the stream: BaseStorageReadChannel.read catches it
    // and rethrows it wrapped in a plain IOException (its cause). These tests feed that real wrapped shape, not a
    // raw StorageException, so they actually exercise the path a live read produces. The wrapper re-types the
    // IOException as an (unchecked) ExternalUnavailableException, reading the throttle flag off the StorageException
    // cause when present.
    public void testMidReadStorageExceptionRetypedAsThrottling() throws IOException {
        InputStream faulting = new InputStream() {
            private int n = 0;

            @Override
            public int read() throws IOException {
                if (n++ < 1) {
                    return 'x';
                }
                throw new IOException(new StorageException(503, "mid-read drop"));
            }
        };
        GcsTransientTypingInputStream wrapped = new GcsTransientTypingInputStream(faulting, StoragePath.of("gs://b/k"));
        assertEquals('x', wrapped.read());
        ExternalUnavailableException e = expectThrows(ExternalUnavailableException.class, wrapped::read);
        assertTrue("a 503 surfaced mid-read is throttling", e.throttling());
    }

    public void testMidReadRetryAfterPropagatedFromStorageExceptionCauseChain() throws IOException {
        // The mid-read path (GcsTransientTypingInputStream) must propagate the Retry-After hint just
        // like the open-time path (GcsStorageObject.mapReadFailure). Chain: IOException → StorageException(429)
        // → HttpResponseException(Retry-After: 12).
        HttpHeaders headers = new HttpHeaders();
        headers.setRetryAfter("12");
        HttpResponseException hre = new HttpResponseException.Builder(429, "Too Many Requests", headers).build();
        StorageException se = new StorageException(429, "Too Many Requests", hre);
        InputStream faulting = new InputStream() {
            @Override
            public int read() throws IOException {
                throw new IOException(se);
            }
        };
        GcsTransientTypingInputStream wrapped = new GcsTransientTypingInputStream(faulting, StoragePath.of("gs://b/k"));
        ExternalUnavailableException e = expectThrows(ExternalUnavailableException.class, wrapped::read);
        assertTrue("429 mid-read is throttling", e.throttling());
        assertEquals("Retry-After header must be propagated from mid-read path", 12_000L, e.retryAfterMs());
    }

    public void testMidReadNon503StorageExceptionIsTransientNotThrottling() {
        InputStream faulting = new InputStream() {
            @Override
            public int read() throws IOException {
                throw new IOException(new StorageException(500, "mid-read error"));
            }
        };
        GcsTransientTypingInputStream wrapped = new GcsTransientTypingInputStream(faulting, StoragePath.of("gs://b/k"));
        ExternalUnavailableException e = expectThrows(ExternalUnavailableException.class, wrapped::read);
        assertFalse("500 mid-read is transient but not throttling", e.throttling());
    }

    public void testMidReadPlainTransportIOExceptionIsTransientNotThrottling() {
        // A transport drop with no StorageException cause (a bare IOException) is still re-typed transient so the
        // resume engages; it is just not throttling.
        InputStream faulting = new InputStream() {
            @Override
            public int read() throws IOException {
                throw new IOException("connection reset");
            }
        };
        GcsTransientTypingInputStream wrapped = new GcsTransientTypingInputStream(faulting, StoragePath.of("gs://b/k"));
        ExternalUnavailableException e = expectThrows(ExternalUnavailableException.class, wrapped::read);
        assertFalse("a plain transport IOException is transient but not throttling", e.throttling());
    }

    public void testLengthFetchesMetadataOnce() throws IOException {
        Blob mockBlob = mock(Blob.class);
        when(mockBlob.getSize()).thenReturn(2048L);
        when(mockBlob.getUpdateTimeOffsetDateTime()).thenReturn(null);
        when(mockStorage.get(any(BlobId.class))).thenReturn(mockBlob);

        StoragePath path = StoragePath.of("gs://my-bucket/data/file.parquet");
        GcsStorageObject obj = new GcsStorageObject(mockStorage, "my-bucket", "data/file.parquet", path);

        assertEquals(2048L, obj.length());
        assertEquals(2048L, obj.length());
        verify(mockStorage, times(1)).get(any(BlobId.class));
    }

    public void testExistsReturnsTrueForExistingBlob() throws IOException {
        Blob mockBlob = mock(Blob.class);
        when(mockBlob.getSize()).thenReturn(100L);
        when(mockBlob.getUpdateTimeOffsetDateTime()).thenReturn(null);
        when(mockStorage.get(any(BlobId.class))).thenReturn(mockBlob);

        StoragePath path = StoragePath.of("gs://my-bucket/data/file.parquet");
        GcsStorageObject obj = new GcsStorageObject(mockStorage, "my-bucket", "data/file.parquet", path);

        assertTrue(obj.exists());
    }

    public void testExistsReturnsFalseForNullBlob() throws IOException {
        when(mockStorage.get(any(BlobId.class))).thenReturn(null);

        StoragePath path = StoragePath.of("gs://my-bucket/data/missing.parquet");
        GcsStorageObject obj = new GcsStorageObject(mockStorage, "my-bucket", "data/missing.parquet", path);

        assertFalse(obj.exists());
    }

    public void testExistsReturnsFalseOn404() throws IOException {
        when(mockStorage.get(any(BlobId.class))).thenThrow(new StorageException(404, "Not Found"));

        StoragePath path = StoragePath.of("gs://my-bucket/data/missing.parquet");
        GcsStorageObject obj = new GcsStorageObject(mockStorage, "my-bucket", "data/missing.parquet", path);

        assertFalse(obj.exists());
    }

    public void testLengthThrowsForNonExistentObject() {
        when(mockStorage.get(any(BlobId.class))).thenReturn(null);

        StoragePath path = StoragePath.of("gs://my-bucket/data/missing.parquet");
        GcsStorageObject obj = new GcsStorageObject(mockStorage, "my-bucket", "data/missing.parquet", path);

        ExternalClientException e = expectThrows(ExternalClientException.class, obj::length);
        assertTrue(e.getMessage().contains("External data object not found"));
        assertTrue(e.getMessage().contains(path.objectName()));
    }

    public void testLastModifiedFetchesMetadata() throws IOException {
        Blob mockBlob = mock(Blob.class);
        OffsetDateTime odt = OffsetDateTime.of(2025, 6, 15, 10, 30, 0, 0, ZoneOffset.UTC);
        when(mockBlob.getSize()).thenReturn(100L);
        when(mockBlob.getUpdateTimeOffsetDateTime()).thenReturn(odt);
        when(mockStorage.get(any(BlobId.class))).thenReturn(mockBlob);

        StoragePath path = StoragePath.of("gs://my-bucket/data/file.parquet");
        GcsStorageObject obj = new GcsStorageObject(mockStorage, "my-bucket", "data/file.parquet", path);

        assertEquals(odt.toInstant(), obj.lastModified());
    }

    public void testLastModifiedReturnsNullWhenNotAvailable() throws IOException {
        Blob mockBlob = mock(Blob.class);
        when(mockBlob.getSize()).thenReturn(100L);
        when(mockBlob.getUpdateTimeOffsetDateTime()).thenReturn(null);
        when(mockStorage.get(any(BlobId.class))).thenReturn(mockBlob);

        StoragePath path = StoragePath.of("gs://my-bucket/data/file.parquet");
        GcsStorageObject obj = new GcsStorageObject(mockStorage, "my-bucket", "data/file.parquet", path);

        assertNull(obj.lastModified());
    }

    public void testFetchMetadataThrowsOnNon404Error() {
        when(mockStorage.get(any(BlobId.class))).thenThrow(new StorageException(500, "Internal Error"));

        StoragePath path = StoragePath.of("gs://my-bucket/data/file.parquet");
        GcsStorageObject obj = new GcsStorageObject(mockStorage, "my-bucket", "data/file.parquet", path);

        ExternalClientException e = expectThrows(ExternalClientException.class, obj::length);
        assertTrue(e.getMessage().contains("Failed to get metadata for"));
        assertTrue(e.getMessage().contains(path.objectName()));
        assertTrue(e.getMessage().contains("HTTP 500"));
    }

    public void testPreknownLengthSkipsMetadataFetch() throws IOException {
        StoragePath path = StoragePath.of("gs://my-bucket/data/file.parquet");
        GcsStorageObject obj = new GcsStorageObject(mockStorage, "my-bucket", "data/file.parquet", path, 4096L);

        assertEquals(4096L, obj.length());
        verify(mockStorage, times(0)).get(any(BlobId.class));
    }

    // === readBytes tests ===

    public void testReadBytesUsesReadChannel() throws IOException {
        ReadChannel mockReader = mock(ReadChannel.class);
        when(mockStorage.reader(any(BlobId.class))).thenReturn(mockReader);
        doAnswer(invocation -> {
            ByteBuffer buf = invocation.getArgument(0);
            byte[] data = "hello".getBytes(StandardCharsets.UTF_8);
            buf.put(data);
            return data.length;
        }).when(mockReader).read(any(ByteBuffer.class));

        StoragePath path = StoragePath.of("gs://my-bucket/data/file.parquet");
        GcsStorageObject obj = new GcsStorageObject(mockStorage, "my-bucket", "data/file.parquet", path);

        ByteBuffer target = ByteBuffer.allocate(5);
        int bytesRead = obj.readBytes(100, target);

        assertEquals(5, bytesRead);
        assertEquals(0, target.remaining());
        verify(mockReader).seek(100);
        verify(mockReader).limit(105);
        verify(mockReader).close();
    }

    public void testReadBytesEmptyBufferReturnsZero() throws IOException {
        StoragePath path = StoragePath.of("gs://my-bucket/data/file.parquet");
        GcsStorageObject obj = new GcsStorageObject(mockStorage, "my-bucket", "data/file.parquet", path);

        ByteBuffer target = ByteBuffer.allocate(0);
        int result = obj.readBytes(0, target);
        assertEquals(0, result);
    }

    public void testReadBytesReturnsMinusOneAtEof() throws IOException {
        ReadChannel mockReader = mock(ReadChannel.class);
        when(mockStorage.reader(any(BlobId.class))).thenReturn(mockReader);
        when(mockReader.read(any(ByteBuffer.class))).thenReturn(-1);

        StoragePath path = StoragePath.of("gs://my-bucket/data/file.parquet");
        GcsStorageObject obj = new GcsStorageObject(mockStorage, "my-bucket", "data/file.parquet", path);

        ByteBuffer target = ByteBuffer.allocate(10);
        int result = obj.readBytes(9999, target);
        assertEquals(-1, result);
        verify(mockReader).close();
    }

    public void testReadBytesWraps404AsObjectNotFound() {
        when(mockStorage.reader(any(BlobId.class))).thenThrow(new StorageException(404, "Not Found"));

        StoragePath path = StoragePath.of("gs://my-bucket/data/file.parquet");
        GcsStorageObject obj = new GcsStorageObject(mockStorage, "my-bucket", "data/file.parquet", path);

        ByteBuffer target = ByteBuffer.allocate(10);
        ExternalClientException e = expectThrows(ExternalClientException.class, () -> obj.readBytes(0, target));
        assertTrue(e.getMessage().contains("External data object not found"));
        assertTrue(e.getMessage().contains(path.objectName()));
    }

    public void testReadBytesWrapsOtherStorageExceptionAsIOException() {
        // A non-retryable, non-404/412 status (here 400) is a client-class failure: wrapped as IOException.
        when(mockStorage.reader(any(BlobId.class))).thenThrow(new StorageException(400, "Bad Request"));

        StoragePath path = StoragePath.of("gs://my-bucket/data/file.parquet");
        GcsStorageObject obj = new GcsStorageObject(mockStorage, "my-bucket", "data/file.parquet", path);

        ByteBuffer target = ByteBuffer.allocate(10);
        IOException e = expectThrows(IOException.class, () -> obj.readBytes(0, target));
        assertTrue(e.getMessage().contains("Failed to read bytes from"));
    }

    public void testReadBytesMapsRetryableStorageExceptionToUnavailable() {
        when(mockStorage.reader(any(BlobId.class))).thenThrow(new StorageException(503, "Service Unavailable"));

        StoragePath path = StoragePath.of("gs://my-bucket/data/file.parquet");
        GcsStorageObject obj = new GcsStorageObject(mockStorage, "my-bucket", "data/file.parquet", path);

        ByteBuffer target = ByteBuffer.allocate(10);
        ExternalUnavailableException e = expectThrows(ExternalUnavailableException.class, () -> obj.readBytes(0, target));
        assertTrue(e.getMessage().contains("External store throttled"));
    }

    // === readBytesAsync tests ===

    public void testReadBytesAsyncReturnsData() throws Exception {
        ReadChannel mockReader = mock(ReadChannel.class);
        when(mockStorage.reader(any(BlobId.class))).thenReturn(mockReader);
        doAnswer(invocation -> {
            ByteBuffer buf = invocation.getArgument(0);
            byte[] data = "async".getBytes(StandardCharsets.UTF_8);
            buf.put(data);
            return data.length;
        }).when(mockReader).read(any(ByteBuffer.class));

        StoragePath path = StoragePath.of("gs://my-bucket/data/file.parquet");
        GcsStorageObject obj = new GcsStorageObject(mockStorage, "my-bucket", "data/file.parquet", path);

        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<DirectReadBuffer> result = new AtomicReference<>();
        AtomicReference<Exception> error = new AtomicReference<>();

        obj.readBytesAsync(10, 5, FACTORY, Runnable::run, ActionListener.wrap(buf -> {
            result.set(buf);
            latch.countDown();
        }, e -> {
            error.set(e);
            latch.countDown();
        }));

        assertTrue(latch.await(5, TimeUnit.SECONDS));
        assertNull(error.get());
        assertNotNull(result.get());
        try (DirectReadBuffer drb = result.get()) {
            assertFalse("readBytesAsync must return a heap ByteBuffer", drb.buffer().isDirect());
            assertEquals(5, drb.buffer().remaining());
        }
        verify(mockReader).seek(10);
        verify(mockReader).limit(15);
    }

    public void testReadBytesAsyncConstrainsOverAllocatedDestination() throws Exception {
        byte[] payload = "async".getBytes(StandardCharsets.UTF_8);
        ReadChannel mockReader = mock(ReadChannel.class);
        when(mockStorage.reader(any(BlobId.class))).thenReturn(mockReader);
        doAnswer(invocation -> {
            ByteBuffer buffer = invocation.getArgument(0);
            buffer.put(payload);
            return payload.length;
        }).when(mockReader).read(any(ByteBuffer.class));

        AtomicInteger closeCalls = new AtomicInteger();
        DirectBufferFactory overAllocatingFactory = length -> {
            ByteBuffer buffer = ByteBuffer.allocate(length + 17);
            buffer.limit(1);
            return new DirectReadBuffer(buffer, closeCalls::incrementAndGet);
        };
        GcsStorageObject obj = new GcsStorageObject(
            mockStorage,
            "my-bucket",
            "data/file.parquet",
            StoragePath.of("gs://my-bucket/data/file.parquet")
        );
        AtomicReference<DirectReadBuffer> result = new AtomicReference<>();
        AtomicReference<Exception> error = new AtomicReference<>();

        obj.readBytesAsync(10, payload.length, overAllocatingFactory, Runnable::run, ActionListener.wrap(result::set, error::set));

        assertNull(error.get());
        assertNotNull(result.get());
        try (DirectReadBuffer drb = result.get()) {
            assertEquals(payload.length + 17, drb.buffer().capacity());
            assertEquals(payload.length, drb.buffer().remaining());
            byte[] actual = new byte[payload.length];
            drb.buffer().get(actual);
            assertArrayEquals(payload, actual);
        }
        assertEquals(1, closeCalls.get());
    }

    public void testReadBytesAsyncNegativePositionFails() throws Exception {
        StoragePath path = StoragePath.of("gs://my-bucket/data/file.parquet");
        GcsStorageObject obj = new GcsStorageObject(mockStorage, "my-bucket", "data/file.parquet", path);

        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<Exception> error = new AtomicReference<>();

        obj.readBytesAsync(-1, 10, FACTORY, Runnable::run, ActionListener.wrap(buf -> latch.countDown(), e -> {
            error.set(e);
            latch.countDown();
        }));

        assertTrue(latch.await(5, TimeUnit.SECONDS));
        assertNotNull(error.get());
        assertTrue(error.get() instanceof IllegalArgumentException);
        assertTrue(error.get().getMessage().contains("position must be non-negative"));
    }

    public void testReadBytesAsyncNegativeLengthFails() throws Exception {
        StoragePath path = StoragePath.of("gs://my-bucket/data/file.parquet");
        GcsStorageObject obj = new GcsStorageObject(mockStorage, "my-bucket", "data/file.parquet", path);

        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<Exception> error = new AtomicReference<>();

        obj.readBytesAsync(0, -1, FACTORY, Runnable::run, ActionListener.wrap(buf -> latch.countDown(), e -> {
            error.set(e);
            latch.countDown();
        }));

        assertTrue(latch.await(5, TimeUnit.SECONDS));
        assertNotNull(error.get());
        assertTrue(error.get() instanceof IllegalArgumentException);
        assertTrue(error.get().getMessage().contains("length must be non-negative"));
    }

    public void testReadBytesAsync404Fails() throws Exception {
        when(mockStorage.reader(any(BlobId.class))).thenThrow(new StorageException(404, "Not Found"));

        StoragePath path = StoragePath.of("gs://my-bucket/data/file.parquet");
        GcsStorageObject obj = new GcsStorageObject(mockStorage, "my-bucket", "data/file.parquet", path);

        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<Exception> error = new AtomicReference<>();

        obj.readBytesAsync(0, 10, FACTORY, Runnable::run, ActionListener.wrap(buf -> latch.countDown(), e -> {
            error.set(e);
            latch.countDown();
        }));

        assertTrue(latch.await(5, TimeUnit.SECONDS));
        assertNotNull(error.get());
        assertTrue(error.get() instanceof ExternalClientException);
        assertTrue(error.get().getMessage().contains("External data object not found"));
    }

    public void testCancelInFlightClosesReadChannel() throws Exception {
        ReadChannel mockReader = mock(ReadChannel.class);
        when(mockStorage.reader(any(BlobId.class))).thenReturn(mockReader);
        CountDownLatch inRead = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch unblockedByClose = new CountDownLatch(1);
        when(mockReader.read(any(ByteBuffer.class))).thenAnswer(invocation -> {
            inRead.countDown();
            if (release.await(5, TimeUnit.SECONDS) == false) {
                throw new IOException("read was not unblocked by close");
            }
            unblockedByClose.countDown();
            throw new ClosedChannelException();
        });
        doAnswer(invocation -> {
            release.countDown();
            return null;
        }).when(mockReader).close();

        GcsStorageObject obj = new GcsStorageObject(
            mockStorage,
            "my-bucket",
            "data/file.parquet",
            StoragePath.of("gs://my-bucket/data/file.parquet")
        );
        AtomicInteger closeCount = new AtomicInteger();
        DirectBufferFactory trackingFactory = len -> new DirectReadBuffer(ByteBuffer.allocateDirect(len), closeCount::incrementAndGet);
        ExecutorService executor = Executors.newSingleThreadExecutor();
        CountDownLatch listenerCalled = new CountDownLatch(1);
        AtomicReference<Exception> error = new AtomicReference<>();
        try {
            Releasable cancel = obj.startReadBytesAsync(0, 10, trackingFactory, executor, new ActionListener<>() {
                @Override
                public void onResponse(DirectReadBuffer buffer) {
                    fail("expected failure");
                }

                @Override
                public void onFailure(Exception e) {
                    error.set(e);
                    listenerCalled.countDown();
                }
            });
            assertTrue("read must park", inRead.await(5, TimeUnit.SECONDS));
            cancel.close();
            assertTrue("close must unblock read", unblockedByClose.await(5, TimeUnit.SECONDS));
            assertTrue("listener must be notified on cancel", listenerCalled.await(5, TimeUnit.SECONDS));
            assertThat(error.get(), instanceOf(TaskCancelledException.class));
            verify(mockReader, atLeastOnce()).close();
        } finally {
            executor.shutdown();
            try {
                assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
                assertEquals("buffer must be closed exactly once", 1, closeCount.get());
            } finally {
                terminate(executor);
            }
        }
    }

    public void testCancelQueuedReadReleasesBufferBeforeNotifying() {
        StoragePath path = StoragePath.of("gs://my-bucket/data/file.parquet");
        var object = new GcsStorageObject(mockStorage, "my-bucket", "data/file.parquet", path);
        var queued = new AtomicReference<Runnable>();
        var released = new AtomicInteger();
        var notified = new AtomicInteger();
        Releasable cancel = object.startReadBytesAsync(
            0,
            10,
            len -> new DirectReadBuffer(ByteBuffer.allocate(len), released::incrementAndGet),
            queued::set,
            ActionListener.wrap(buffer -> fail("cancelled read must not succeed"), e -> {
                assertThat(e, instanceOf(TaskCancelledException.class));
                assertEquals("failure listener can begin a replacement read", 1, released.get());
                notified.incrementAndGet();
            })
        );
        cancel.close();
        assertEquals(1, notified.get());
        queued.get().run();
        assertEquals(1, released.get());
        assertEquals(1, notified.get());
        verifyNoInteractions(mockStorage);
    }

    public void testCancelClosesChannelWhenListenerThrows() throws Exception {
        ReadChannel mockReader = mock(ReadChannel.class);
        when(mockStorage.reader(any(BlobId.class))).thenReturn(mockReader);
        CountDownLatch inRead = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch unblockedByClose = new CountDownLatch(1);
        when(mockReader.read(any(ByteBuffer.class))).thenAnswer(invocation -> {
            inRead.countDown();
            if (release.await(5, TimeUnit.SECONDS) == false) {
                throw new IOException("read was not unblocked by close");
            }
            unblockedByClose.countDown();
            throw new ClosedChannelException();
        });
        doAnswer(invocation -> {
            release.countDown();
            return null;
        }).when(mockReader).close();

        GcsStorageObject obj = new GcsStorageObject(
            mockStorage,
            "my-bucket",
            "data/file.parquet",
            StoragePath.of("gs://my-bucket/data/file.parquet")
        );
        AtomicInteger closeCount = new AtomicInteger();
        DirectBufferFactory trackingFactory = len -> new DirectReadBuffer(ByteBuffer.allocateDirect(len), closeCount::incrementAndGet);
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            Releasable cancel = obj.startReadBytesAsync(0, 10, trackingFactory, executor, new ActionListener<>() {
                @Override
                public void onResponse(DirectReadBuffer buffer) {
                    fail("expected failure");
                }

                @Override
                public void onFailure(Exception e) {
                    throw new IllegalStateException("listener boom");
                }
            });
            assertTrue("read must park", inRead.await(5, TimeUnit.SECONDS));
            IllegalStateException thrown = expectThrows(IllegalStateException.class, cancel::close);
            assertEquals("listener boom", thrown.getMessage());
            assertTrue("close must still unblock read", unblockedByClose.await(5, TimeUnit.SECONDS));
            verify(mockReader, atLeastOnce()).close();
        } finally {
            executor.shutdown();
            try {
                assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
                assertEquals("buffer must be closed exactly once", 1, closeCount.get());
            } finally {
                terminate(executor);
            }
        }
    }

    public void testSupportsNativeAsyncReturnsTrue() {
        StoragePath path = StoragePath.of("gs://my-bucket/data/file.parquet");
        GcsStorageObject obj = new GcsStorageObject(mockStorage, "my-bucket", "data/file.parquet", path);
        assertTrue(obj.supportsNativeAsync());
        assertFalse(obj.readBytesAsyncReleasesExecutor());
    }

    /**
     * newStream(pos, length) increments {@link StorageObjectMetrics} request counters. Bytes are
     * received-body, so a close with no read books 0.
     */
    public void testRangeNewStreamIncrementsMetrics() throws IOException {
        long rangeBytes = 1024L;
        ReadChannel mockReader = mock(ReadChannel.class);
        when(mockStorage.reader(any(BlobId.class))).thenReturn(mockReader);

        StoragePath path = StoragePath.of("gs://my-bucket/data/file.parquet");
        GcsStorageObject obj = new GcsStorageObject(mockStorage, "my-bucket", "data/file.parquet", path, 100_000L);

        assertEquals(0L, obj.metrics().requestCount());
        obj.newStream(0, rangeBytes).close();

        StorageObjectMetrics metrics = obj.metrics();
        assertEquals(1L, metrics.requestCount());
        assertEquals(0L, metrics.bytesRead());
        assertTrue("requestNanos should be > 0", metrics.requestNanos() > 0);
        assertEquals(0L, metrics.retryCount());
    }

    public void testRangeNewStreamDrainCountsReceivedBytes() throws IOException {
        byte[] payload = randomByteArrayOfLength(between(8, 64));
        ReadChannel mockReader = mock(ReadChannel.class);
        when(mockStorage.reader(any(BlobId.class))).thenReturn(mockReader);
        AtomicInteger offset = new AtomicInteger();
        doAnswer(invocation -> {
            ByteBuffer buf = invocation.getArgument(0);
            int pos = offset.get();
            if (pos >= payload.length) {
                return -1;
            }
            int n = Math.min(buf.remaining(), payload.length - pos);
            buf.put(payload, pos, n);
            offset.addAndGet(n);
            return n;
        }).when(mockReader).read(any(ByteBuffer.class));

        StoragePath path = StoragePath.of("gs://my-bucket/data/file.parquet");
        GcsStorageObject obj = new GcsStorageObject(mockStorage, "my-bucket", "data/file.parquet", path, 100_000L);
        int drained = between(1, payload.length);
        try (InputStream stream = obj.newStream(0, payload.length)) {
            assertEquals(drained, stream.read(new byte[drained]));
        }
        assertEquals(1L, obj.metrics().requestCount());
        assertEquals(drained, obj.metrics().bytesRead());
    }

    // --- Retry-After hint extraction tests ---

    public void testRetryAfterMsExtractedFromHttpResponseExceptionInChain() {
        HttpHeaders headers = new HttpHeaders();
        headers.setRetryAfter("5");
        HttpResponseException hre = new HttpResponseException.Builder(429, "Too Many Requests", headers).build();
        StorageException se = new StorageException(429, "Too Many Requests", hre);

        assertEquals(5_000L, GcsStorageObject.retryAfterMsFromChain(se));
    }

    public void testRetryAfterMsAbsentWhenNoHttpResponseExceptionInChain() {
        StorageException se = new StorageException(429, "Too Many Requests");

        assertEquals(0L, GcsStorageObject.retryAfterMsFromChain(se));
    }

    public void testRetryAfterMsAbsentWhenHeaderNotPresent() {
        HttpResponseException hre = new HttpResponseException.Builder(429, "Too Many Requests", new HttpHeaders()).build();
        StorageException se = new StorageException(429, "Too Many Requests", hre);

        assertEquals(0L, GcsStorageObject.retryAfterMsFromChain(se));
    }

    public void testRetryAfterMsFoundInDeeperExceptionWhenOuterHreHasNoHeader() {
        // C2: the walk must not stop on the first HRE that has no Retry-After header — it must keep going
        // and find the header on a deeper exception in the chain.
        // Chain: StorageException → HttpResponseException (no header) → HttpResponseException (with header)
        HttpHeaders innerHeaders = new HttpHeaders();
        innerHeaders.setRetryAfter("7");
        HttpResponseException inner = new HttpResponseException.Builder(429, "Too Many Requests", innerHeaders).build();
        HttpResponseException outer = new HttpResponseException.Builder(429, "Too Many Requests", new HttpHeaders()).build();
        outer.initCause(inner);
        StorageException se = new StorageException(429, "Too Many Requests", outer);

        assertEquals(7_000L, GcsStorageObject.retryAfterMsFromChain(se));
    }

    public void testNewStreamPassesRetryAfterToExceptionOnThrottling() {
        HttpHeaders headers = new HttpHeaders();
        headers.setRetryAfter("10");
        HttpResponseException hre = new HttpResponseException.Builder(429, "Too Many Requests", headers).build();
        StorageException se = new StorageException(429, "Too Many Requests", hre);

        when(mockStorage.reader(any(BlobId.class))).thenThrow(se);
        GcsStorageObject obj = new GcsStorageObject(mockStorage, "my-bucket", "k", StoragePath.of("gs://my-bucket/k"));

        ExternalUnavailableException e = expectThrows(ExternalUnavailableException.class, obj::newStream);
        assertTrue("429 is throttling", e.throttling());
        assertEquals("Retry-After header must be propagated", 10_000L, e.retryAfterMs());
    }

    /**
     * Metadata-probe paths (length(), exists(), lastModified()) are intentionally NOT counted
     * in metrics() — they're not data reads.
     */
    public void testMetadataProbesDoNotCountAsRequests() throws IOException {
        Blob mockBlob = mock(Blob.class);
        when(mockBlob.getSize()).thenReturn(100L);
        OffsetDateTime odt = OffsetDateTime.of(2025, 6, 15, 10, 30, 0, 0, ZoneOffset.UTC);
        when(mockBlob.getUpdateTimeOffsetDateTime()).thenReturn(odt);
        when(mockStorage.get(any(BlobId.class))).thenReturn(mockBlob);

        StoragePath path = StoragePath.of("gs://my-bucket/data/file.parquet");
        GcsStorageObject obj = new GcsStorageObject(mockStorage, "my-bucket", "data/file.parquet", path);

        obj.length();
        obj.exists();
        obj.lastModified();

        assertEquals(0L, obj.metrics().requestCount());
        assertEquals(0L, obj.metrics().bytesRead());
    }
}
