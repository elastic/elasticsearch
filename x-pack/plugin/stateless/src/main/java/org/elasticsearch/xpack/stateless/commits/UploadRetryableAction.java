/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.commits;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.RetryableAction;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.stateless.StatelessThreadPools;

/// A [RetryableAction] that uploads a blob. How the uploads are retried is the same for every kind of blob: the delay between the
/// attempts grows from an initial delay up to a bound, the attempts run on the shard write thread pool, and a failed attempt is retried
/// until its task decides not to, since the time after which it is not retried is never reached in practice.
abstract class UploadRetryableAction<T> extends RetryableAction<T> {

    private static final TimeValue INITIAL_DELAY = TimeValue.timeValueMillis(50);
    private static final TimeValue MAX_DELAY_BOUND = TimeValue.timeValueSeconds(5);
    private static final TimeValue TIMEOUT = TimeValue.timeValueMillis(Long.MAX_VALUE);

    UploadRetryableAction(Logger logger, ThreadPool threadPool, ActionListener<T> listener) {
        super(
            logger,
            threadPool,
            INITIAL_DELAY,
            MAX_DELAY_BOUND,
            TIMEOUT,
            listener,
            threadPool.executor(StatelessThreadPools.SHARD_WRITE_THREAD_POOL)
        );
    }
}
