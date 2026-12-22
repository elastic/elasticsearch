/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.awscore.retry.AwsRetryStrategy;
import software.amazon.awssdk.core.async.AsyncResponseTransformer;
import software.amazon.awssdk.http.SdkHttpResponse;
import software.amazon.awssdk.retries.api.BackoffStrategy;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.S3Exception;

import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.datasource.s3.S3StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.DirectBufferFactory;
import org.elasticsearch.xpack.esql.datasources.spi.DirectReadBuffer;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalUnavailableException;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIdentity;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;

import java.io.IOException;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Exercises the speculative retry handoff through the S3 driver's own retry loop. */
public class S3SpeculativeReadTests extends ESTestCase {
    @SuppressWarnings("unchecked")
    public void testThrottledSpeculationDefersRetryWithoutHoldingPermitOrConsumingQuota() {
        var path = StoragePath.of("s3://bucket/file.parquet");
        var sdkRead = new CompletableFuture<DirectReadBuffer>();
        // Control only the SDK request's completion; use the real retry strategy and storage wrappers.
        var client = mock(S3AsyncClient.class);
        when(client.getObject(any(GetObjectRequest.class), any(AsyncResponseTransformer.class))).thenReturn(sdkRead);
        var strategy = AwsRetryStrategy.standardRetryStrategy()
            .toBuilder()
            .backoffStrategy(BackoffStrategy.retryImmediately())
            .throttlingBackoffStrategy(attempt -> Duration.ofSeconds(15))
            .build();
        var s3 = new S3StorageObject(mock(S3Client.class), client, strategy, StorageIdentity.unique(), "bucket", "file.parquet", path, 4);
        var limiter = new ConcurrencyLimiter("s3", new ExternalSourceSettings.BlobStoreConcurrency(1, false));
        var scheduled = new AtomicReference<Runnable>();
        var delayMillis = new AtomicLong();
        var clock = new AtomicLong();
        var object = new RetryableStorageObject(
            new ConcurrencyLimitedStorageObject(s3, limiter),
            new RetryPolicy(3, 5, 20_000L).withClock(clock::get),
            (command, delay, executor) -> {
                delayMillis.set(delay);
                scheduled.set(() -> executor.execute(command));
            }
        );
        var speculation = new StorageRetryCancellation.Speculation(() -> false);
        var guessed = new PlainActionFuture<DirectReadBuffer>();
        var factory = DirectBufferFactory.forBreaker(NoopCircuitBreaker.INSTANCE);
        speculation.run(() -> object.readBytesAsync(0, 4, factory, Runnable::run, guessed));
        assertEquals(0, limiter.availablePermits());
        assertFalse(guessed.isDone());

        sdkRead.completeExceptionally(
            S3Exception.builder()
                .statusCode(503)
                .awsErrorDetails(
                    AwsErrorDetails.builder()
                        .errorCode("SlowDown")
                        .sdkHttpResponse(SdkHttpResponse.builder().statusCode(503).putHeader("Retry-After", "12").build())
                        .build()
                )
                .build()
        );
        assertTrue("the first GET failure must complete the speculative read without waiting for a retry", guessed.isDone());
        assertEquals(12_000L, expectThrows(ExternalUnavailableException.class, guessed::actionGet).retryAfterMs());
        assertEquals(1, limiter.availablePermits());
        assertNull("no backoff is scheduled before adoption", scheduled.get());

        var fallbackStarted = new AtomicBoolean();
        clock.set(TimeUnit.SECONDS.toNanos(1));
        assertTrue(speculation.needsFallback());
        speculation.scheduleFallback(() -> fallbackStarted.set(true));
        assertFalse(fallbackStarted.get());
        assertEquals("keep S3's backoff, not just the Retry-After header", 14_000L, delayMillis.get());
        scheduled.get().run();
        assertTrue(fallbackStarted.get());
        verify(client).getObject(any(GetObjectRequest.class), any(AsyncResponseTransformer.class));

        // Enough abandoned guesses to exhaust the Standard retry quota if each reserved an unused retry.
        for (int i = 0; i < 200; i++) {
            var discarded = new StorageRetryCancellation.Speculation(() -> false);
            var result = new PlainActionFuture<DirectReadBuffer>();
            discarded.run(() -> object.readBytesAsync(0, 4, factory, Runnable::run, result));
            assertTrue(result.isDone());
            discarded.abandon();
        }
        when(client.getObject(any(GetObjectRequest.class), any(AsyncResponseTransformer.class))).thenReturn(
            CompletableFuture.failedFuture(new IOException("connection reset"))
        ).thenAnswer(invocation -> CompletableFuture.completedFuture(factory.allocateWritableWindow(4)));
        var ordinary = new PlainActionFuture<DirectReadBuffer>();
        s3.readBytesAsync(0, 4, factory, Runnable::run, ordinary);
        try (var buffer = ordinary.actionGet(5, TimeUnit.SECONDS)) {
            assertEquals(4, buffer.buffer().remaining());
        }
    }
}
