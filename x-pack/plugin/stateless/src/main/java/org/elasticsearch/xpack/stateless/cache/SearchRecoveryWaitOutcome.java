/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.cache;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.shard.IndexShardState;

/// Why [SharedBlobCacheWarmingService#warmCacheForSearchShardRecovery] stopped waiting and resumed recovery, recorded as an attribute
/// on [SearchRecoveryWarmingWaitService#SEARCH_RECOVERY_WAIT_DURATION_METRIC], under [#SEARCH_RECOVERY_WAIT_OUTCOME_ATTRIBUTE_KEY].
///
/// The outcomes are described in this list, not on the constants themselves, because the Eclipse formatter that spotless uses fails on
/// a `///` comment on an enum constant:
///
/// - [#NO_WAIT]: [SearchRecoveryTimeout#awaitWarming()] was `false`: recovery never waited, warming ran fire-and-forget.
/// - [#TIMEOUT_NOT_EXTENDED]: the initial timeout scheduled by [SharedBlobCacheWarmingService#searchRecoveryWarmingListener] elapsed
///   before warming finished and re-evaluation did not extend it. Warming continues alongside recovery.
/// - [#TIMEOUT]: the wait was extended at least once by re-evaluation, but the extended timeout also elapsed before warming finished.
///   Warming continues alongside recovery.
/// - [#SHARD_CLOSED]: the shard was closed while recovery waited for warming, so the wait ended without warming completing.
/// - [#RECOVERY_CANCELLED]: cancelling the shard's recovery was requested while recovery waited for warming, so the wait ended early.
/// - [#WARMING_COMPLETE]: warming completed before the deadline timeout elapsed, and then recovery started immediately.
public enum SearchRecoveryWaitOutcome {
    NO_WAIT,
    TIMEOUT_NOT_EXTENDED,
    TIMEOUT,
    SHARD_CLOSED,
    RECOVERY_CANCELLED,
    WARMING_COMPLETE;

    public static final String SEARCH_RECOVERY_WAIT_OUTCOME_ATTRIBUTE_KEY = "es_search_recovery_wait_outcome";

    /// @return whether the wait ended because a timeout elapsed, whether or not it had been extended
    public boolean isTimeout() {
        return this == TIMEOUT || this == TIMEOUT_NOT_EXTENDED;
    }

    public static SearchRecoveryWaitOutcome timeout(boolean extended) {
        return extended ? TIMEOUT : TIMEOUT_NOT_EXTENDED;
    }

    /// The outcome that the shard's state dictates for the wait of its search recovery on warming: [#SHARD_CLOSED] if it is
    /// closed, else [#RECOVERY_CANCELLED] if cancelling its recovery was requested, else `null`. Checked when the wait is
    /// registered and by its timeout task, because the hooks run only after the shard changed and can miss a wait.
    @Nullable
    static SearchRecoveryWaitOutcome forShardLifecycle(IndexShard indexShard) {
        if (indexShard.state() == IndexShardState.CLOSED) {
            return SHARD_CLOSED;
        }
        if (indexShard.isRecoveryCancellationRequested()) {
            return RECOVERY_CANCELLED;
        }
        return null;
    }
}
