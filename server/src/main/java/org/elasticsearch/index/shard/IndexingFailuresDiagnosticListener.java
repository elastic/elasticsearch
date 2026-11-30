/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.shard;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.util.Supplier;
import org.elasticsearch.index.engine.DocumentMissingException;
import org.elasticsearch.index.engine.Engine;
import org.elasticsearch.index.engine.IndexOperationBatch;
import org.elasticsearch.index.engine.InternalEngine;
import org.elasticsearch.index.engine.VersionConflictEngineException;

import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

import static org.elasticsearch.core.Strings.format;

public class IndexingFailuresDiagnosticListener implements IndexingOperationListener {

    private static final Logger LOGGER = LogManager.getLogger(IndexingFailuresDiagnosticListener.class);

    static final long WARN_WINDOW_MILLIS = TimeUnit.HOURS.toMillis(1);

    private final IndexShard indexShard;
    private final LongSupplier nowMillis;
    private final AtomicLong nextWarnMillis;

    public IndexingFailuresDiagnosticListener(IndexShard indexShard) {
        this(indexShard, System::currentTimeMillis);
    }

    IndexingFailuresDiagnosticListener(IndexShard indexShard, LongSupplier nowMillis) {
        this.indexShard = indexShard;
        this.nowMillis = nowMillis;
        this.nextWarnMillis = new AtomicLong(0);
    }

    @Override
    public void postIndex(ShardId shardId, Engine.Index index, Engine.IndexResult result) {
        if (LOGGER.isWarnEnabled()) {
            if (result.getResultType() == Engine.Result.Type.FAILURE) {
                postIndex(shardId, index, result.getFailure());
            }
        }
    }

    @Override
    public void postIndex(ShardId shardId, Engine.Index index, Exception ex) {
        if (LOGGER.isWarnEnabled()) {
            if (isUserError(ex)) {
                if (LOGGER.isTraceEnabled()) {
                    LOGGER.trace(getMessageSupplier(index), ex);
                }
            } else if (isRealFailureLoggable()) {
                logWarnOncePerWindow(getMessageSupplier(index), ex);
            }
        }
    }

    private Supplier<Object> getMessageSupplier(Engine.Index index) {
        return () -> format(
            "index-fail [%s] seq# [%s] allocation-id [%s] primaryTerm [%s] operationPrimaryTerm [%s] origin [%s] "
                + "index [%s] index-mode [%s]",
            index.id(),
            index.seqNo(),
            indexShard.routingEntry().allocationId(),
            index.primaryTerm(),
            indexShard.getOperationPrimaryTerm(),
            index.origin(),
            indexShard.indexSettings().getIndex().getName(),
            indexShard.indexSettings().getMode()
        );
    }

    @Override
    public IndexOperationBatch preIndexBatch(ShardId shardId, IndexOperationBatch batch) {
        // no pre-work; overridden to avoid the delegating to default
        return batch;
    }

    /**
     * Batch equivalent of {@link #postIndex(ShardId, Engine.Index, Engine.IndexResult)}: failed
     * documents are logged from the batch's raw fields.
     */
    @Override
    public void postIndexBatch(ShardId shardId, IndexOperationBatch batch, List<Engine.IndexResult> results) {
        if (LOGGER.isWarnEnabled()) {
            for (int i = 0; i < results.size(); i++) {
                Engine.IndexResult result = results.get(i);
                if (result.getResultType() == Engine.Result.Type.FAILURE) {
                    logBatchOpFailure(batch, i, result.getFailure());
                }
            }
        }
    }

    @Override
    public void postIndexBatch(ShardId shardId, IndexOperationBatch batch, Exception ex) {
        if (LOGGER.isWarnEnabled() && isRealFailureLoggable()) {
            logEntireBatchFailure(batch, ex);
        }
    }

    private void logBatchOpFailure(IndexOperationBatch batch, int i, Exception ex) {
        if (isUserError(ex)) {
            if (LOGGER.isTraceEnabled()) {
                LOGGER.trace(getMessageSupplier("index-fail", batch, i), ex);
            }
        } else if (isRealFailureLoggable()) {
            logWarnOncePerWindow(getMessageSupplier("real-index-fail", batch, i), ex);
        }
    }

    /**
     * Cheap check that lets callers skip building a message supplier for a real failure that would not be logged.
     */
    private boolean isRealFailureLoggable() {
        return LOGGER.isDebugEnabled() || nowMillis.getAsLong() >= nextWarnMillis.get();
    }

    /**
     * Logs the first failure of each window at warn so that it is visible by default, and all others at debug.
     * The window is shared by all failure types on this shard.
     */
    private void logWarnOncePerWindow(Supplier<Object> message, Exception ex) {
        long windowStart = nextWarnMillis.get();
        long now = nowMillis.getAsLong();
        if (now >= windowStart && nextWarnMillis.compareAndSet(windowStart, now + WARN_WINDOW_MILLIS)) {
            LOGGER.warn(message, ex);
        } else {
            LOGGER.debug(message, ex);
        }
    }

    private Supplier<Object> getMessageSupplier(String messagePrefix, IndexOperationBatch batch, int i) {
        return () -> format(
            "%s [%s] seq# [%s] allocation-id [%s] primaryTerm [%s] operationPrimaryTerm [%s] origin [%s] index [%s] index-mode [%s]",
            messagePrefix,
            batch.id(i),
            batch.seqNo(i),
            indexShard.routingEntry().allocationId(),
            batch.primaryTerm(),
            indexShard.getOperationPrimaryTerm(),
            batch.origin(),
            indexShard.indexSettings().getIndex().getName(),
            indexShard.indexSettings().getMode()
        );
    }

    /**
     * Returns true if the exception is a user error, false otherwise.
     * User errors are never logged at warn level, while other errors such as codec issues or lucene errors log at warn once per window.
     * @return true if the exception is a user error, false otherwise
     */
    private boolean isUserError(Exception ex) {
        return switch (ex) {
            case DocumentMissingException dme -> true;
            case VersionConflictEngineException vcee -> true;
            case IllegalArgumentException iae -> InternalEngine.isTooManyDocsFailure(iae);
            default -> false;
        };
    }

    private void logEntireBatchFailure(IndexOperationBatch batch, Exception ex) {
        logWarnOncePerWindow(
            () -> format(
                "index-fail batch docCount [%s] startingSeqNo [%s] allocation-id [%s] primaryTerm [%s] "
                    + "operationPrimaryTerm [%s] origin [%s] index [%s] index-mode [%s]",
                batch.docCount(),
                batch.seqNo(0),
                indexShard.routingEntry().allocationId(),
                batch.primaryTerm(),
                indexShard.getOperationPrimaryTerm(),
                batch.origin(),
                indexShard.indexSettings().getIndex().getName(),
                indexShard.indexSettings().getMode()
            ),
            ex
        );
    }
}
