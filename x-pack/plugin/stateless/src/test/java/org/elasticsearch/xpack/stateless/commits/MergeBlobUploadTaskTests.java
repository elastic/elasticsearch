/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.commits;

import org.apache.logging.log4j.Level;
import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.index.MergePolicy;
import org.apache.lucene.util.StringHelper;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.common.blobstore.BlobContainer;
import org.elasticsearch.common.util.concurrent.DeterministicTaskQueue;
import org.elasticsearch.core.AbstractRefCounted;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.xpack.stateless.cache.SharedBlobCacheWarmingService;
import org.elasticsearch.xpack.stateless.objectstore.ObjectStoreService;
import org.elasticsearch.xpack.stateless.objectstore.ObjectStoreService.LocalIOException;
import org.elasticsearch.xpack.stateless.objectstore.ObjectStoreService.UploadTiming;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Predicate;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.sameInstance;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

/**
 * Tests the retry loop of the merge blob upload with a {@link DeterministicTaskQueue}. The object store service and the warming service
 * are mocks, as what is tested is how the task reacts to their outcomes, and the blob container is a mock that is only passed on to the
 * object store service. The source of the blob is a fake that counts its references.
 */
public class MergeBlobUploadTaskTests extends ESTestCase {

    private static final String LOGGER_NAME = MergeBlobUploadTask.class.getCanonicalName();

    private final DeterministicTaskQueue taskQueue = new DeterministicTaskQueue();
    private final ObjectStoreService objectStoreService = mock(ObjectStoreService.class);
    private final SharedBlobCacheWarmingService warmingService = mock(SharedBlobCacheWarmingService.class);
    private final UnreadableMergeBlobSource source = new UnreadableMergeBlobSource();
    private final BlobContainer blobContainer = mock(BlobContainer.class);
    private final AtomicInteger uploads = new AtomicInteger();
    private final AtomicInteger warmings = new AtomicInteger();

    @After
    public void assertSourceReleased() {
        assertFalse("the task released the source", source.hasReferences());
    }

    @Before
    public void setUpMocks() {
        doAnswer(invocation -> {
            warmings.incrementAndGet();
            ActionListener<Void> listener = invocation.getArgument(1);
            listener.onResponse(null);
            return null;
        }).when(warmingService).warmCacheBeforeUpload(same(source), any());
    }

    private void uploadAttempts(Consumer<ActionListener<UploadTiming>> attempt) {
        doAnswer(invocation -> {
            uploads.incrementAndGet();
            ActionListener<UploadTiming> listener = invocation.getArgument(2);
            attempt.accept(listener);
            return null;
        }).when(objectStoreService).uploadMergeBlob(same(blobContainer), same(source), any());
    }

    private MergeBlobUploadTask task(BooleanSupplier isMergeAborted, ActionListener<UploadTiming> listener) {
        return task(isMergeAborted, e -> true, listener);
    }

    private MergeBlobUploadTask task(
        BooleanSupplier isMergeAborted,
        Predicate<Exception> shouldRetry,
        ActionListener<UploadTiming> listener
    ) {
        return new MergeBlobUploadTask(
            taskQueue.getThreadPool(),
            warmingService,
            objectStoreService,
            blobContainer,
            source,
            isMergeAborted,
            shouldRetry,
            listener
        );
    }

    private void runUntilDone(MergeBlobUploadTask task) {
        task.run();
        taskQueue.runAllTasks();
    }

    private static MockLog.SeenEventExpectation failedAttemptLogged(int attempt) {
        return new MockLog.SeenEventExpectation(
            "attempt " + attempt,
            LOGGER_NAME,
            attempt >= MergeBlobUploadTask.FIRST_ATTEMPT_LOGGED_AS_WARNING ? Level.WARN : Level.INFO,
            "*failed attempt [" + attempt + "] to upload merge blob [*] to object store"
        );
    }

    public void testUploadsTheBlobAndWarmsTheCacheOnce() {
        final var timing = new UploadTiming(between(0, 100), between(0, 100));
        uploadAttempts(l -> l.onResponse(timing));
        final var future = new PlainActionFuture<UploadTiming>();

        runUntilDone(task(() -> false, future));

        assertThat(future.actionGet(), sameInstance(timing));
        assertThat(uploads.get(), equalTo(1));
        assertThat(warmings.get(), equalTo(1));
        assertFalse("the task released the source", source.hasReferences());
    }

    public void testAbortedMergeIsNotUploaded() {
        uploadAttempts(l -> l.onResponse(new UploadTiming(0, 0)));
        final var future = new SubscribableListener<UploadTiming>();

        runUntilDone(task(() -> true, future));

        final var reported = safeAwaitFailure(future);
        assertThat(reported, instanceOf(MergePolicy.MergeAbortedException.class));
        assertThat(reported.getSuppressed().length, equalTo(0));
        assertThat(uploads.get(), equalTo(0));
        assertThat(warmings.get(), equalTo(0));
    }

    public void testFailedAttemptsAreLoggedAndRetriedAndTheCacheIsWarmedOnce() {
        // the failures include several that are logged as warnings
        final int failures = between(
            MergeBlobUploadTask.FIRST_ATTEMPT_LOGGED_AS_WARNING + 1,
            MergeBlobUploadTask.FIRST_ATTEMPT_LOGGED_AS_WARNING + 3
        );
        final var timing = new UploadTiming(between(0, 100), between(0, 100));
        final var remainingFailures = new AtomicInteger(failures);
        uploadAttempts(l -> {
            if (remainingFailures.getAndDecrement() > 0) {
                l.onFailure(new IOException("simulated failure"));
            } else {
                l.onResponse(timing);
            }
        });
        final var future = new PlainActionFuture<UploadTiming>();
        final var task = task(() -> false, future);
        final var expectations = new ArrayList<MockLog.LoggingExpectation>();
        for (int attempt = 1; attempt <= failures; attempt++) {
            expectations.add(failedAttemptLogged(attempt));
        }

        MockLog.assertThatLogger(
            () -> runUntilDone(task),
            MergeBlobUploadTask.class,
            expectations.toArray(MockLog.LoggingExpectation[]::new)
        );

        assertThat(future.actionGet(), sameInstance(timing));
        assertThat(uploads.get(), equalTo(failures + 1));
        assertThat(warmings.get(), equalTo(1));
    }

    public void testFailureWarmingTheCacheDoesNotFailTheUpload() {
        doAnswer(invocation -> {
            ActionListener<Void> listener = invocation.getArgument(1);
            listener.onFailure(new IOException("simulated failure warming the cache"));
            return null;
        }).when(warmingService).warmCacheBeforeUpload(same(source), any());
        final var timing = new UploadTiming(between(0, 100), between(0, 100));
        uploadAttempts(l -> l.onResponse(timing));
        final var future = new PlainActionFuture<UploadTiming>();

        runUntilDone(task(() -> false, future));

        assertThat(future.actionGet(), sameInstance(timing));
        assertThat(uploads.get(), equalTo(1));
        verify(warmingService).warmCacheBeforeUpload(same(source), any());
    }

    public void testFailureIsPassedOnWhenThePredicateDoesNotRetry() {
        final var failure = new IOException("simulated failure");
        uploadAttempts(l -> l.onFailure(failure));
        final var future = new SubscribableListener<UploadTiming>();

        runUntilDone(task(() -> false, e -> false, future));

        assertThat(safeAwaitFailure(future), sameInstance(failure));
        assertThat(uploads.get(), equalTo(1));
        assertFalse("the task released the source", source.hasReferences());
    }

    public void testFailureCausedByACorruptFileIsNotRetriedNorAskedToThePredicate() {
        // the repositories wrap the failure of the stream they read in an exception of their own
        final var failure = new IOException(
            "simulated failure of the repository",
            new CorruptIndexException("simulated corruption", "file")
        );
        uploadAttempts(l -> l.onFailure(failure));
        final var future = new SubscribableListener<UploadTiming>();

        runUntilDone(task(() -> false, e -> { throw new AssertionError("the predicate is not asked about a corrupt file", e); }, future));

        assertThat(safeAwaitFailure(future), sameInstance(failure));
        assertThat(uploads.get(), equalTo(1));
    }

    public void testPredicateIsAskedOnceForEachFailureAndDecidesTheRetries() {
        final int attempts = between(2, 4);
        final var asked = new AtomicInteger();
        uploadAttempts(l -> l.onFailure(new IOException("simulated failure")));
        final var future = new SubscribableListener<UploadTiming>();

        runUntilDone(task(() -> false, e -> asked.incrementAndGet() < attempts, future));

        final var reported = safeAwaitFailure(future);
        assertThat(reported, instanceOf(IOException.class));
        assertThat(reported.getSuppressed().length, equalTo(attempts - 1));
        assertThat(asked.get(), equalTo(attempts));
        assertThat(uploads.get(), equalTo(attempts));
    }

    public void testRetriesStopOnceTheMergeIsAborted() {
        final var aborted = new AtomicBoolean();
        final var failure = new IOException("simulated failure");
        uploadAttempts(l -> {
            aborted.set(true);
            l.onFailure(failure);
        });
        final var future = new SubscribableListener<UploadTiming>();

        runUntilDone(task(aborted::get, future));

        final var reported = safeAwaitFailure(future);
        assertThat(reported, instanceOf(MergePolicy.MergeAbortedException.class));
        assertThat(reported.getSuppressed().length, equalTo(1));
        assertThat(reported.getSuppressed()[0], sameInstance(failure));
        assertThat(uploads.get(), equalTo(1));
    }

    public void testFailureCausedByTheAbortIsNotRetriedNorAskedToThePredicate() {
        final var aborted = new AtomicBoolean();
        final var abort = new MergePolicy.MergeAbortedException("simulated abort");
        uploadAttempts(l -> {
            aborted.set(true);
            l.onFailure(new LocalIOException(abort));
        });
        final var future = new SubscribableListener<UploadTiming>();

        runUntilDone(
            task(
                aborted::get,
                e -> { throw new AssertionError("the predicate is not asked about a failure caused by the abort", e); },
                future
            )
        );

        assertThat(ExceptionsHelper.unwrap(safeAwaitFailure(future), MergePolicy.MergeAbortedException.class), sameInstance(abort));
        assertThat(uploads.get(), equalTo(1));
        assertFalse("the task released the source", source.hasReferences());
    }

    public void testAbortIsNotLoggedAtInfoOrWarn() {
        final var aborted = new AtomicBoolean();
        doAnswer(invocation -> {
            aborted.set(true);
            ActionListener<Void> listener = invocation.getArgument(1);
            listener.onFailure(new MergePolicy.MergeAbortedException("simulated abort reading the blob to warm the cache"));
            return null;
        }).when(warmingService).warmCacheBeforeUpload(same(source), any());
        uploadAttempts(l -> l.onFailure(new LocalIOException(new MergePolicy.MergeAbortedException("simulated abort"))));
        final var future = new SubscribableListener<UploadTiming>();
        final var task = task(aborted::get, future);

        MockLog.assertThatLogger(
            () -> runUntilDone(task),
            MergeBlobUploadTask.class,
            new MockLog.UnseenEventExpectation("failed attempt at INFO", LOGGER_NAME, Level.INFO, "*failed attempt*"),
            new MockLog.UnseenEventExpectation("failed attempt at WARN", LOGGER_NAME, Level.WARN, "*failed attempt*"),
            new MockLog.UnseenEventExpectation("warming at WARN", LOGGER_NAME, Level.WARN, "*unexpected error warming cache*")
        );

        assertNotNull(ExceptionsHelper.unwrap(safeAwaitFailure(future), MergePolicy.MergeAbortedException.class));
    }

    /**
     * A source whose bytes are never read, as the object store service is a mock. It starts with the reference of its caller, which the
     * task takes over.
     */
    private static class UnreadableMergeBlobSource extends AbstractRefCounted implements BlobUploadSource {
        private final ShardId shardId = new ShardId(randomIdentifier(), randomUUID(), between(0, 5));
        private final MergeBlob blob = new MergeBlob(MergeBlob.blobName(StringHelper.randomId()), randomLongBetween(1, 10));

        private final long length = randomLongBetween(1, 1000);

        @Override
        protected void closeInternal() {}

        @Override
        public ShardId shardId() {
            return shardId;
        }

        @Override
        public Blob blob() {
            return blob;
        }

        @Override
        public long length() {
            return length;
        }

        @Override
        public InputStream openStream() {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean supportsRangedStreams() {
            return false;
        }

        @Override
        public InputStream openRangedStream(long offset, long length) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void getBytesByRange(long offset, long length, OutputStream output) {
            throw new UnsupportedOperationException();
        }
    }
}
