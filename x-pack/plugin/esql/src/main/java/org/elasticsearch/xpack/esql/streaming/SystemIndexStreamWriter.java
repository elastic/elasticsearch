/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.streaming;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.DocWriteRequest.OpType;
import org.elasticsearch.action.DocWriteResponse;
import org.elasticsearch.action.bulk.BulkItemResponse;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.action.bulk.EscfBulkService;
import org.elasticsearch.action.bulk.EscfBulkWriter;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.action.update.UpdateRequest;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.escf.EscfBatchBuilder;
import org.elasticsearch.escf.EscfRowBuffer;
import org.elasticsearch.index.engine.DocumentMissingException;
import org.elasticsearch.index.engine.VersionConflictEngineException;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xpack.core.esql.action.ColumnInfo;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.function.Supplier;

import static org.elasticsearch.xcontent.XContentFactory.jsonBuilder;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.INDEX;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.METADATA_SEQ;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.PAGE_FIELD;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.PAGE_OFFSET_FIELD;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.PAGE_SEQ_FIELD;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.PAGE_SIZE_FIELD;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.PAGE_TRANSPORT_VERSION_FIELD;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.STREAM_COLUMNS;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.STREAM_EXPIRATION_TIME_FIELD;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.STREAM_HEADERS;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.STREAM_ID_FIELD;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.STREAM_STATUS;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.STREAM_TASK;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.STREAM_WARNINGS;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.STREAM_ZONE_ID;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.pageId;

/**
 * Stores the pages and the status of one stream so that they can be read later.
 * <p>
 * Call {@link #createStarted} once, then {@link #appendPage} for each page to store, then exactly one of
 * {@link #markComplete}, {@link #markFailed} or {@link #markCanceled}. Once a final status is set, later calls do not change it.
 * <p>
 * The stream is kept in the system index defined by {@link EsqlStreamResultsIndexDescriptor}:
 * one metadata document and one document per page. The metadata of the started stream and the pages go through one
 * {@link EscfBulkWriter} with one bulk in flight, so the rows are indexed in the order they are added. A failed bulk or item fails the
 * writer: it drops the rows it has not sent and passes the failure to the {@code onFailure} callback once. Use {@link #onCapacity} to
 * wait until more pages may be appended.
 * <p>
 * The final status is not a row of a bulk. It is stored once every bulk is acknowledged, as a partial update of the metadata document.
 * So it keeps what another request stored there while the stream ran, such as a new expiration time, and it does not bring back the
 * metadata of a stream that was deleted in the meantime.
 */
public class SystemIndexStreamWriter {

    /**
     * Retries of the final status update after a conflict. A read with {@code keep_alive} updates the same document, and a stream whose
     * final status is not stored stays {@code RUNNING}, so this is twice the 5 retries async has in {@code updateExpirationTime}.
     * A retry is a read and a write on the primary, and each conflict needs another update to land between the two. A final status
     * that runs out of retries is reported to {@code onFailure}, which logs it.
     */
    static final int FINAL_STATUS_RETRIES_ON_CONFLICT = 10;

    private final Client client;

    private final TransportVersion version;
    private final EscfBulkWriter writer;
    private final EscfBulkWriter.Producer producer;
    private final Consumer<Exception> onFailure;
    private final AtomicBoolean failureReported = new AtomicBoolean();
    private final List<Runnable> waiting = new ArrayList<>();
    private final SubscribableListener<Void> finished = new SubscribableListener<>();

    private volatile StreamMetadata started;
    private boolean terminated;
    private int storedPages;
    private long finishedRows;

    /**
     * @param client the client that sends the bulks. It must be scoped to the project that owns the stream and set the ESQL origin.
     */
    @SuppressWarnings("this-escape")
    public SystemIndexStreamWriter(
        Client client,
        EscfBulkService escfBulkService,
        CircuitBreaker breaker,
        TransportVersion version,
        Consumer<Exception> onFailure
    ) {
        this.client = client;
        this.version = version;
        this.onFailure = onFailure;
        this.writer = escfBulkService.newWriter(
            client,
            breaker,
            INDEX,
            true,
            createPolicy(escfBulkService.defaultPolicy()),
            this::failure,
            this::wake
        );
        this.producer = writer.newProducer();
    }

    private static EscfBulkWriter.Policy createPolicy(EscfBulkWriter.Policy defaultPolicy) {
        return new EscfBulkWriter.Policy(1, defaultPolicy.targetBulkBytes(), defaultPolicy.maxNodeBytes());
    }

    /**
     * Registers the new stream under its id, which is the id the task of the query holds.
     *
     * @return the encoded id, which is the key of the stream
     */
    public String createStarted(
        StreamId streamId,
        @Nullable Instant expiration,
        ZoneId zoneId,
        List<ColumnInfo> columns,
        Map<String, String> headers,
        List<String> warnings
    ) {
        var encodedStreamId = Objects.requireNonNull(streamId, "a stored stream needs an id").encoded();
        synchronized (this) {
            started = StreamMetadata.started(encodedStreamId, streamId.taskId(), expiration, zoneId, columns, headers, warnings);
            producer.add(new MetadataRow(started), true);
        }
        return encodedStreamId;
    }

    /**
     * Stores a page of the stream. This does not take over the ownership of the page: the page is serialized into the writer's
     * internal representation right away, or copied if needed. The caller still owns the page and may release it as soon as this
     * method returns.
     * <p>
     * A page appended after the stream was marked complete, failed or canceled is dropped. The stored page and row counts
     * only cover the pages appended before that. An empty page is ignored.
     *
     * @param offset the number of rows in the stream before this page
     */
    public void appendPage(long offset, Page page) {
        synchronized (this) {
            if (started == null || terminated || page.getPositionCount() == 0) {
                return;
            }
            producer.add(new PageRow(started.streamId(), storedPages++, offset, page, version), false);
            finishedRows = offset + page.getPositionCount();
        }
    }

    /**
     * Counts the rows of a page that the client received and that is not stored. The stored row total must include them,
     * or in order to return correct status. Ignored after the final status.
     *
     * @param offset the number of rows in the stream before this page
     */
    public void skipPage(long offset, int positions) {
        synchronized (this) {
            if (started == null || terminated || positions == 0) {
                return;
            }
            finishedRows = offset + positions;
        }
    }

    /** Ends the stream after all its pages were produced. */
    public void markComplete(boolean partial, long tookMillis) {
        terminate(() -> started.complete(partial, tookMillis, storedPages, finishedRows));
    }

    /** Ends the stream because the query failed. */
    public void markFailed(long tookMillis, Exception e) {
        terminate(() -> started.failed(tookMillis, storedPages, finishedRows, e));
    }

    /** Ends the stream because the query was canceled. */
    public void markCanceled(long tookMillis) {
        terminate(() -> started.canceled(tookMillis, storedPages, finishedRows));
    }

    /**
     * Completes the listener once this writer writes nothing more: when the update with the final status is acknowledged, so every
     * copy, primary and replica, has it, or with the failure when the writer fails, once the bulks it sent before have settled. A
     * stream that was deleted while it ran completes it without a failure. A writer that is never terminated and does not fail never
     * completes it.
     */
    public void onFinished(ActionListener<Void> listener) {
        finished.addListener(listener);
    }

    public void onCapacity(Runnable runnable) {
        synchronized (this) {
            if (producer.hasCapacity() == false) {
                waiting.add(runnable);
                return;
            }
        }
        runnable.run();
    }

    private void wake() {
        reportFailure();
        runWaiting(false);
    }

    private void reportFailure() {
        Exception failure = writer.failure();
        if (failure != null && failureReported.compareAndSet(false, true)) {
            finishAfterFailure();
            onFailure.accept(failure);
        }
    }

    /** Reports a final status that could not be stored, which is not a failure of the bulk writer. */
    private void reportFinalStatusFailure(Exception failure) {
        if (failureReported.compareAndSet(false, true)) {
            onFailure.accept(failure);
        }
    }

    private void finishAfterFailure() {
        // A failed writer writes nothing more, but a bulk it sent before may still be in flight: finished completes once the bulk
        // writer is done. A terminated writer has asked for that already.
        synchronized (this) {
            if (terminated) {
                return;
            }
            terminated = true;
            producer.close();
        }
        writer.finish(finished);
    }

    private void runWaiting(boolean force) {
        List<Runnable> ready;
        synchronized (this) {
            if (waiting.isEmpty() || (force == false && producer.hasCapacity() == false)) {
                return;
            }
            ready = List.copyOf(waiting);
            waiting.clear();
        }
        for (Runnable runnable : ready) {
            runnable.run();
        }
    }

    private void terminate(Supplier<StreamMetadata> finalStatus) {
        StreamMetadata finalMetadata;
        synchronized (this) {
            if (started == null || terminated) {
                return;
            }
            terminated = true;
            finalMetadata = finalStatus.get();
            producer.close();
        }
        // after every bulk is acknowledged, so the pages are stored first; a writer that failed stores no final status
        writer.finish(ActionListener.wrap(ignored -> storeFinalStatus(finalMetadata), e -> {
            reportFailure();
            finish(e);
        }));
    }

    /** Stores the final status with an update that has no upsert, and refreshes the shard so the pages can be searched. */
    private void storeFinalStatus(StreamMetadata finalMetadata) {
        ActionListener<DocWriteResponse> afterUpdate = ActionListener.wrap(response -> finish(null), e -> {
            if (ExceptionsHelper.unwrapCause(e) instanceof DocumentMissingException) {
                // the stream was deleted: nothing to mark, and not a failure of the writer
                finish(null);
            } else {
                reportFinalStatusFailure(e);
                finish(e);
            }
        });
        ActionListener.run(
            afterUpdate,
            l -> client.update(
                new UpdateRequest(INDEX, finalMetadata.streamId()).routing(finalMetadata.streamId())
                    .retryOnConflict(FINAL_STATUS_RETRIES_ON_CONFLICT)
                    // an update that is sent again must wait for the replica and refresh too, and a no-op does neither
                    .detectNoop(false)
                    .doc(StreamMetadataDocument.finalStatusUpdate(finalMetadata))
                    .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE),
                l.map(response -> response)
            )
        );
    }

    /**
     * Changes when a stored stream expires, and nothing else of its metadata, for a read with a {@code keep_alive}. The update has no
     * upsert and is conditional on the version the caller read, so it neither creates the metadata of a deleted stream nor replaces
     * an expiration time that another write stored since that read, such as the tombstone of a delete. It does not look at the clock:
     * a stream whose expiration time passed since that read without a write is kept.
     *
     * @param client   scoped to the project that owns the stream and the ESQL origin
     * @param listener gets {@code true} once the expiration time is stored and {@code false} if the stream has no metadata. It fails
     *                 with a {@link VersionConflictEngineException} if the metadata changed since it was read
     */
    public static void updateExpiration(
        Client client,
        String streamId,
        Instant expiration,
        long ifSeqNo,
        long ifPrimaryTerm,
        ActionListener<Boolean> listener
    ) {
        ActionListener<DocWriteResponse> afterUpdate = ActionListener.wrap(response -> listener.onResponse(true), e -> {
            if (ExceptionsHelper.unwrapCause(e) instanceof DocumentMissingException) {
                listener.onResponse(false);
            } else {
                listener.onFailure(e);
            }
        });
        ActionListener.run(
            afterUpdate,
            l -> client.update(
                new UpdateRequest(INDEX, streamId).routing(streamId)
                    .setIfSeqNo(ifSeqNo)
                    .setIfPrimaryTerm(ifPrimaryTerm)
                    // an update that is sent again must wait for the replica too, and a no-op does not
                    .detectNoop(false)
                    .doc(StreamMetadataDocument.expirationUpdate(expiration)),
                l.map(response -> response)
            )
        );
    }

    /** Completes {@link #onFinished} and wakes whatever waits for capacity. */
    private void finish(@Nullable Exception failure) {
        try {
            if (failure == null) {
                finished.onResponse(null);
            } else {
                finished.onFailure(failure);
            }
        } finally {
            runWaiting(true);
        }
    }

    private Exception failure(BulkResponse response) {
        if (response.hasFailures() && hasUnexpectedFailures(response, started.streamId())) {
            return new ElasticsearchException("failed to store stream results: [{}]", response.buildFailureMessage());
        }
        return null;
    }

    private static boolean hasUnexpectedFailures(BulkResponse response, String streamId) {
        List<BulkItemResponse> failed = Arrays.stream(response.getItems()).filter(BulkItemResponse::isFailed).toList();
        return switch (failed.size()) {
            case 0 -> false;
            case 1 -> failed.getFirst().getId().equals(streamId) == false
                || failed.getFirst().getFailure().getStatus() != RestStatus.CONFLICT;
            default -> true;
        };
    }

    private record MetadataRow(StreamMetadata metadata) implements EscfBulkWriter.Rows {

        @Override
        public int count() {
            return 1;
        }

        @Override
        public void append(EscfBulkWriter.Batch batch) {
            EscfBatchBuilder builder = batch.byRow();
            String streamId = metadata.streamId();
            EscfRowBuffer row = builder.beginRow();
            stringField(row, STREAM_ID_FIELD, streamId);
            row.longField(PAGE_SEQ_FIELD, METADATA_SEQ);
            stringField(row, STREAM_TASK, metadata.taskId().toString());
            row.longField(STREAM_EXPIRATION_TIME_FIELD, metadata.expiration().toEpochMilli());
            stringField(row, STREAM_ZONE_ID, metadata.zoneId().getId());
            stringField(row, STREAM_STATUS, metadata.status().name());
            jsonField(row, STREAM_COLUMNS, json -> {
                json.startArray();
                for (ColumnInfo column : metadata.columns()) {
                    column.toXContent(json, ToXContent.EMPTY_PARAMS);
                }
                return json.endArray();
            });
            jsonField(row, STREAM_HEADERS, json -> json.map(metadata.headers()));
            jsonField(row, STREAM_WARNINGS, json -> json.value(metadata.warnings()));
            row.finishRow();
            builder.commit(0);
        }

        @Override
        public IndexRequest request(int row) {
            return new IndexRequest(INDEX).id(metadata.streamId()).routing(metadata.streamId()).opType(OpType.CREATE);
        }

        @FunctionalInterface
        private interface JsonContent {
            XContentBuilder apply(XContentBuilder builder) throws IOException;
        }

        private static void jsonField(EscfRowBuffer row, String name, JsonContent content) {
            try {
                BytesRef bytes = BytesReference.bytes(content.apply(jsonBuilder(new BytesStreamOutput()))).toBytesRef();
                row.stringField(name, bytes.bytes, bytes.offset, bytes.length);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }

        private static void stringField(EscfRowBuffer row, String name, String value) {
            byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
            row.stringField(name, bytes, 0, bytes.length);
        }
    }

    private record PageRow(String streamId, int seq, long offset, Page page, TransportVersion version) implements EscfBulkWriter.Rows {

        @Override
        public int count() {
            return 1;
        }

        @Override
        public void append(EscfBulkWriter.Batch batch) {
            EscfBatchBuilder builder = batch.byRow();
            byte[] streamIdBytes = streamId.getBytes(StandardCharsets.UTF_8);
            EscfRowBuffer row = builder.beginRow();
            row.stringField(STREAM_ID_FIELD, streamIdBytes, 0, streamIdBytes.length);
            row.longField(PAGE_SEQ_FIELD, seq);
            row.longField(PAGE_OFFSET_FIELD, offset);
            row.longField(PAGE_SIZE_FIELD, page.getPositionCount());
            row.longField(PAGE_TRANSPORT_VERSION_FIELD, version.id());
            row.binaryField(PAGE_FIELD, out -> {
                out.setTransportVersion(version);
                page.writeTo(out);
            });
            row.finishRow();
            builder.commit(0);
        }

        @Override
        public IndexRequest request(int row) {
            return new IndexRequest(INDEX).id(pageId(streamId, seq)).routing(streamId).opType(OpType.CREATE);
        }
    }
}
