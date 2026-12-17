/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.recovery;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.engine.Engine;
import org.elasticsearch.xpack.stateless.lucene.LocalFileCloseTracker;

import java.util.Map;

/// Collects, for one primary relocation, what the duration metrics alone cannot tell: the outcome of the pre-flush, how many
/// local index inputs each flush closed and how long those closes (shared-arena close handshakes) took, how much was buffered in
/// the IndexWriter when the permits were taken, how long the flush under permits took by itself, without its upload wait, and
/// how many closes the upload wait saw (the upload thread reads and closes the local files of the commit).
/// The pre-flush window is measured on the thread that starts the relocation and read later on the handoff thread; the fields
/// are volatile for that handover.
final class RelocationDiagnostics {

    private final LocalFileCloseTracker.ShardStats closeStats;

    private volatile LocalFileCloseTracker.Snapshot preFlushStart = LocalFileCloseTracker.Snapshot.EMPTY;
    private volatile LocalFileCloseTracker.Snapshot preFlushCloses = LocalFileCloseTracker.Snapshot.EMPTY;
    @Nullable
    private volatile Engine.FlushResult preFlushResult;

    private volatile LocalFileCloseTracker.Snapshot finalFlushStart = LocalFileCloseTracker.Snapshot.EMPTY;
    private volatile LocalFileCloseTracker.Snapshot finalFlushCloses = LocalFileCloseTracker.Snapshot.EMPTY;
    private volatile long indexBufferBytesAtPermits = -1L;
    private volatile TimeValue finalFlushOnlyDuration = TimeValue.MINUS_ONE;

    private volatile LocalFileCloseTracker.Snapshot uploadWaitStart = LocalFileCloseTracker.Snapshot.EMPTY;
    private volatile LocalFileCloseTracker.Snapshot uploadWaitCloses = LocalFileCloseTracker.Snapshot.EMPTY;
    private volatile TimeValue uploadWaitDuration = TimeValue.MINUS_ONE;

    RelocationDiagnostics(LocalFileCloseTracker.ShardStats closeStats) {
        this.closeStats = closeStats;
    }

    /// The pre-flush runs on another thread than the one starting the window, so its closes are only attributed to the shard.
    void startPreFlushWindow() {
        preFlushStart = closeStats.startWindow(null);
    }

    void endPreFlushWindow(Engine.FlushResult result) {
        preFlushCloses = closeStats.snapshot().since(preFlushStart);
        closeStats.endWindow();
        preFlushResult = result;
    }

    /// Must be called on the thread that runs the flush under permits: its closes are the ones blocking the relocation, and
    /// are counted apart from merges and uploads closing inputs of the same shard meanwhile.
    void startFinalFlushWindow(long indexBufferBytes) {
        indexBufferBytesAtPermits = indexBufferBytes;
        finalFlushStart = closeStats.startWindow(Thread.currentThread());
    }

    /// Ends the final flush window and starts the upload wait window: from here until the commit is uploaded, the closes are the
    /// upload thread's (and a merge's, if one runs), so no thread is singled out.
    void endFinalFlushWindow(TimeValue duration) {
        finalFlushCloses = closeStats.snapshot().since(finalFlushStart);
        finalFlushOnlyDuration = duration;
        uploadWaitStart = closeStats.startWindow(null);
    }

    void endUploadWaitWindow(TimeValue duration) {
        uploadWaitCloses = closeStats.snapshot().since(uploadWaitStart);
        closeStats.endWindow();
        uploadWaitDuration = duration;
    }

    @Nullable
    Engine.FlushResult preFlushResult() {
        return preFlushResult;
    }

    LocalFileCloseTracker.Snapshot preFlushCloses() {
        return preFlushCloses;
    }

    long indexBufferBytesAtPermits() {
        return indexBufferBytesAtPermits;
    }

    TimeValue finalFlushOnlyDuration() {
        return finalFlushOnlyDuration;
    }

    LocalFileCloseTracker.Snapshot finalFlushCloses() {
        return finalFlushCloses;
    }

    TimeValue uploadWaitDuration() {
        return uploadWaitDuration;
    }

    LocalFileCloseTracker.Snapshot uploadWaitCloses() {
        return uploadWaitCloses;
    }

    /// Adds the structured fields for the slow-relocation log line.
    void putLogFields(Map<String, Object> fields) {
        final var result = preFlushResult;
        if (result != null) {
            fields.put("elasticsearch.primary.relocation.pre_flush_skipped", result.skippedDueToCollision());
            fields.put("elasticsearch.primary.relocation.pre_flush_generation", result.generation());
        }
        putCloses(fields, "pre_flush", preFlushCloses);
        fields.put("elasticsearch.primary.relocation.index_buffer_bytes_at_permits", indexBufferBytesAtPermits);
        fields.put("elasticsearch.primary.relocation.final_flush_only_duration", finalFlushOnlyDuration.millis());
        putCloses(fields, "final_flush", finalFlushCloses);
        fields.put("elasticsearch.primary.relocation.final_flush_local_file_closes_on_thread", finalFlushCloses.onThreadCount());
        fields.put("elasticsearch.primary.relocation.final_flush_local_file_close_time_on_thread", finalFlushCloses.onThreadMillis());
        fields.put("elasticsearch.primary.relocation.upload_wait_duration", uploadWaitDuration.millis());
        putCloses(fields, "upload_wait", uploadWaitCloses);
    }

    private static void putCloses(Map<String, Object> fields, String phase, LocalFileCloseTracker.Snapshot closes) {
        fields.put("elasticsearch.primary.relocation." + phase + "_local_file_closes", closes.count());
        fields.put("elasticsearch.primary.relocation." + phase + "_local_file_close_time", closes.totalMillis());
        fields.put("elasticsearch.primary.relocation." + phase + "_local_file_close_max", closes.maxMillis());
    }

    @Override
    public String toString() {
        return "pre-flush "
            + describe(preFlushCloses)
            + ", final flush "
            + finalFlushOnlyDuration
            + " for "
            + indexBufferBytesAtPermits
            + " buffered bytes with "
            + describe(finalFlushCloses)
            + " of which ["
            + finalFlushCloses.onThreadCount()
            + "] taking ["
            + finalFlushCloses.onThreadMillis()
            + "ms] on the flushing thread, upload wait "
            + uploadWaitDuration
            + " with "
            + describe(uploadWaitCloses);
    }

    private static String describe(LocalFileCloseTracker.Snapshot closes) {
        return "[" + closes.count() + "] local file closes taking [" + closes.totalMillis() + "ms] (max [" + closes.maxMillis() + "ms])";
    }
}
