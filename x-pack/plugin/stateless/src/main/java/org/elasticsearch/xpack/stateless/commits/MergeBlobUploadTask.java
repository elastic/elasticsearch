/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.commits;

import org.apache.lucene.index.MergePolicy;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.RefCountingListener;
import org.elasticsearch.common.blobstore.BlobContainer;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.logging.Level;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.stateless.cache.SharedBlobCacheWarmingService;
import org.elasticsearch.xpack.stateless.objectstore.ObjectStoreService;
import org.elasticsearch.xpack.stateless.objectstore.ObjectStoreService.UploadTiming;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Predicate;

import static org.elasticsearch.core.Strings.format;

/**
 * Uploads a merge blob to the object store, retrying until it succeeds or {@link #shouldRetry} gives up.
 *
 * The cache is warmed on the first attempt, and a failure warming it does not fail the upload.
 *
 * Once the merge is aborted no attempt is made, and the upload fails with a {@link MergePolicy.MergeAbortedException}. A failure caused
 * by the abort is not retried. Otherwise the caller decides with a predicate whether a failed attempt is retried. An attempt in flight is
 * not interrupted.
 *
 * The task takes over the reference that the caller holds on the source, and releases it when it is finished.
 */
class MergeBlobUploadTask extends UploadRetryableAction<UploadTiming> {

    private static final Logger logger = LogManager.getLogger(MergeBlobUploadTask.class);

    // the failures from this attempt are logged as warnings, to draw the attention to an upload that keeps failing
    static final int FIRST_ATTEMPT_LOGGED_AS_WARNING = 5;

    private final SharedBlobCacheWarmingService cacheWarmingService;
    private final ObjectStoreService objectStoreService;
    private final BlobContainer blobContainer;
    private final BlobUploadSource source;
    private final BooleanSupplier isMergeAborted;
    private final Predicate<Exception> shouldRetryPredicate;
    private final ShardId shardId;
    private final AtomicInteger attempts = new AtomicInteger();

    /**
     * @param blobContainer        the container the blob is written to, as for {@link ObjectStoreService#uploadMergeBlob}
     * @param source               the source of the blob, whose reference the task takes over
     * @param isMergeAborted       whether the merge is aborted, in which case no attempt is made nor retried
     * @param shouldRetryPredicate whether a failed attempt is retried. It is only asked once per failure, and not for a failure caused
     *                             by the abort
     */
    MergeBlobUploadTask(
        ThreadPool threadPool,
        SharedBlobCacheWarmingService cacheWarmingService,
        ObjectStoreService objectStoreService,
        BlobContainer blobContainer,
        BlobUploadSource source,
        BooleanSupplier isMergeAborted,
        Predicate<Exception> shouldRetryPredicate,
        ActionListener<UploadTiming> listener
    ) {
        super(logger, threadPool, listener);
        this.cacheWarmingService = cacheWarmingService;
        this.objectStoreService = objectStoreService;
        this.blobContainer = blobContainer;
        this.source = source;
        this.isMergeAborted = isMergeAborted;
        this.shouldRetryPredicate = shouldRetryPredicate;
        this.shardId = source.shardId();
    }

    @Override
    public void tryAction(ActionListener<UploadTiming> listener) {
        if (isMergeAborted.getAsBoolean()) {
            listener.onFailure(
                new MergePolicy.MergeAbortedException(format("%s merge aborted before uploading [%s]", shardId, blobName()))
            );
            return;
        }
        final int attempt = attempts.incrementAndGet();
        final ActionListener<UploadTiming> attemptListener = listener.delegateResponse((l, e) -> {
            logUploadAttemptFailure(attempt, e);
            l.onFailure(e);
        });
        final var uploadTiming = new AtomicReference<UploadTiming>();
        try (RefCountingListener refCountingListener = new RefCountingListener(attemptListener.map(ignored -> {
            assert uploadTiming.get() != null : shardId + " merge blob [" + blobName() + "] uploaded without a timing";
            return uploadTiming.get();
        }))) {
            if (attempt == 1) {
                cacheWarmingService.warmCacheBeforeUpload(source, refCountingListener.acquire().delegateResponse((l, e) -> {
                    logger.log(
                        isMergeAborted.getAsBoolean() ? Level.TRACE : Level.WARN,
                        () -> format("%s unexpected error warming cache for merge blob [%s] upload", shardId, blobName()),
                        e
                    );
                    l.onResponse(null);
                }));
            }
            objectStoreService.uploadMergeBlob(blobContainer, source, refCountingListener.acquire(uploadTiming::set));
        }
    }

    @Override
    public boolean shouldRetry(Exception e) {
        if (ExceptionsHelper.unwrap(e, MergePolicy.MergeAbortedException.class) != null) {
            assert isMergeAborted.getAsBoolean() : "the upload failed because the merge is aborted but it is not";
            return false;
        }
        return shouldRetryPredicate.test(e);
    }

    @Override
    public void onFinished() {
        source.decRef();
    }

    private String blobName() {
        return source.blob().blobName();
    }

    private void logUploadAttemptFailure(int attempt, Exception e) {
        if (isMergeAborted.getAsBoolean()) {
            logger.trace(
                () -> format("%s failed attempt [%s] to upload merge blob [%s] of an aborted merge", shardId, attempt, blobName()),
                e
            );
        } else {
            logger.log(
                attempt >= FIRST_ATTEMPT_LOGGED_AS_WARNING ? Level.WARN : Level.INFO,
                () -> format("%s failed attempt [%s] to upload merge blob [%s] to object store", shardId, attempt, blobName()),
                e
            );
        }
    }
}
