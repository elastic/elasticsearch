/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.bulk;

import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.collect.Iterators;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.core.AbstractRefCounted;
import org.elasticsearch.core.RefCounted;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.index.IndexingPressure;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;

/**
 * A {@link BulkResponse} that is the combination of the responses to the sub-requests of one incremental bulk request, and that holds
 * its failed items in their transport serialized form rather than as objects.
 * <p>
 * An item failure is several times larger on the heap than on the wire, and a response is retained from the moment its sub-request
 * completes until the last byte of the REST response has been written, which is up to the client. So the failed items are kept as
 * bytes, the bytes are accounted for in {@link IndexingPressure}, and the items are read back one at a time while the response is
 * rendered. The accounting is released when the last reference to the response is, see {@link #decRef()}; the content of the response
 * stays readable after that.
 * <p>
 * Many items often fail for one reason, such as an unavailable shard or a rejected sub-request, and then share one exception. This is
 * preserved: an exception that more than one item of a sub-request refers to is serialized once.
 * <p>
 * The exceptions are serialized without their stack traces, which would be most of their size. A REST response never renders the
 * stack trace of an item failure, not even with {@code error_trace}, which only applies to a request that fails as a whole. The
 * failures that this response gives out therefore have causes without a stack trace.
 */
final class SerializedFailuresBulkResponse extends BulkResponse {

    private static final Logger logger = LogManager.getLogger(SerializedFailuresBulkResponse.class);

    private static final BulkItemResponse[] NO_ITEMS = new BulkItemResponse[0];

    /**
     * The response to one sub-request. The failed items of all the sub-requests are serialized one after the other into one buffer,
     * and this refers to the section of that buffer that holds its own: the exceptions that more than one of its failed items refers
     * to, followed by its failed items in request order, as written by {@link #writeFailure}.
     *
     * @param items         the items in request order, where the failed ones are {@code null} if there is a section for them
     * @param failuresStart where the section starts in the buffer, or {@link #NOT_SERIALIZED} if the failed items, if there is any,
     *                      are in {@code items}
     * @param failuresEnd   where the section ends in the buffer
     */
    private record SubBulkResponse(BulkItemResponse[] items, int failuresStart, int failuresEnd) {

        static final int NOT_SERIALIZED = -1;

        Iterator<BulkItemResponse> iterator(BytesReference serializedFailures) {
            if (failuresStart == NOT_SERIALIZED) {
                return Iterators.forArray(items);
            }
            return new Iterator<>() {
                private int index = 0;
                private StreamInput in;
                private Exception[] shared;

                @Override
                public boolean hasNext() {
                    return index < items.length;
                }

                @Override
                public BulkItemResponse next() {
                    if (hasNext() == false) {
                        throw new NoSuchElementException();
                    }
                    final BulkItemResponse item = items[index++];
                    if (item != null) {
                        return item;
                    }
                    try {
                        if (in == null) {
                            in = serializedFailures.slice(failuresStart, failuresEnd - failuresStart).streamInput();
                            shared = in.readArray(StreamInput::readException, Exception[]::new);
                        }
                        return readFailure(in, shared);
                    } catch (IOException e) {
                        assert false : e;
                        throw new UncheckedIOException("failed to read a serialized bulk item failure", e);
                    }
                }
            };
        }
    }

    /**
     * Writes a failed item. This is not {@link BulkItemResponse#writeTo} because the cause may be a reference to a shared one.
     *
     * @param sharedCause the position of the cause among the shared ones, or negative if the cause is not shared
     */
    private static void writeFailure(BulkItemResponse item, int sharedCause, StreamOutput out) throws IOException {
        final BulkItemResponse.Failure failure = item.getFailure();
        out.writeVInt(item.getItemId());
        out.writeByte(item.getOpType().getId());
        out.writeString(failure.getIndex());
        out.writeOptionalString(failure.getId());
        out.writeZLong(failure.getSeqNo());
        out.writeVLong(failure.getTerm());
        out.writeBoolean(failure.isAborted());
        failure.getFailureStoreStatus().writeTo(out);
        if (sharedCause < 0) {
            out.writeVInt(0);
            ElasticsearchException.writeExceptionWithoutStackTrace(failure.getCause(), out);
        } else {
            out.writeVInt(sharedCause + 1);
        }
        // as StreamOutput#writeOptionalException
        out.writeBoolean(failure.getFailureStoreCause() != null);
        if (failure.getFailureStoreCause() != null) {
            ElasticsearchException.writeExceptionWithoutStackTrace(failure.getFailureStoreCause(), out);
        }
    }

    private static BulkItemResponse readFailure(StreamInput in, Exception[] sharedCauses) throws IOException {
        final int itemId = in.readVInt();
        final DocWriteRequest.OpType opType = DocWriteRequest.OpType.fromId(in.readByte());
        final String index = in.readString();
        final String id = in.readOptionalString();
        final long seqNo = in.readZLong();
        final long term = in.readVLong();
        final boolean aborted = in.readBoolean();
        final IndexDocFailureStoreStatus failureStoreStatus = IndexDocFailureStoreStatus.read(in);
        final int sharedCause = in.readVInt();
        final Exception cause = sharedCause == 0 ? in.readException() : sharedCauses[sharedCause - 1];
        final BulkItemResponse.Failure failure = new BulkItemResponse.Failure(index, id, cause, seqNo, term, aborted, failureStoreStatus);
        failure.setFailureStoreCause(in.readOptionalException());
        return BulkItemResponse.failure(itemId, opType, failure);
    }

    private final List<SubBulkResponse> bulkResponses;
    // the failed items of all the sub-requests, see SubBulkResponse
    private final BytesReference serializedFailures;
    private final int itemCount;
    private final boolean hasFailures;
    private final RefCounted refCounted;

    private SerializedFailuresBulkResponse(
        List<SubBulkResponse> bulkResponses,
        BytesReference serializedFailures,
        int itemCount,
        boolean hasFailures,
        long tookInMillis,
        long ingestTookInMillis,
        Releasable onLastReferenceReleased
    ) {
        super(NO_ITEMS, tookInMillis, ingestTookInMillis);
        this.bulkResponses = bulkResponses;
        this.serializedFailures = serializedFailures;
        this.itemCount = itemCount;
        this.hasFailures = hasFailures;
        this.refCounted = AbstractRefCounted.of(onLastReferenceReleased::close);
    }

    /**
     * Reads the failed items one at a time, so that at most one of them is on the heap as an object at any time as long as the caller
     * does not keep them.
     */
    @Override
    public Iterator<BulkItemResponse> iterator() {
        return Iterators.flatMap(bulkResponses.iterator(), bulkResponse -> bulkResponse.iterator(serializedFailures));
    }

    /**
     * Materializes all the items, which defeats the purpose of this class. Prefer {@link #iterator()}.
     */
    @Override
    public BulkItemResponse[] getItems() {
        final BulkItemResponse[] items = new BulkItemResponse[itemCount];
        int i = 0;
        for (BulkItemResponse item : this) {
            items[i++] = item;
        }
        assert i == itemCount : i + " != " + itemCount;
        return items;
    }

    @Override
    int itemCount() {
        return itemCount;
    }

    @Override
    public boolean hasFailures() {
        return hasFailures;
    }

    @Override
    public void incRef() {
        refCounted.incRef();
    }

    @Override
    public boolean tryIncRef() {
        return refCounted.tryIncRef();
    }

    /**
     * Releasing the last reference releases the indexing pressure that accounts for the serialized failures.
     */
    @Override
    public boolean decRef() {
        return refCounted.decRef();
    }

    @Override
    public boolean hasReferences() {
        return refCounted.hasReferences();
    }

    /**
     * Collects the responses to the sub-requests of one incremental bulk request. Each response is reduced to its compact form, and
     * accounted for, as soon as it is added.
     * <p>
     * The accounting is released together with the last reference to this builder. The creator holds the initial reference, anything
     * that is going to complete the request with the response that {@link #build()} returns, or without one, holds another, and the
     * response that has been built holds on to that one until it is itself released. So whoever goes last releases the accounting,
     * without having to know whether a response is going to be built.
     */
    static final class Builder extends AbstractRefCounted {

        private final List<SubBulkResponse> bulkResponses = new ArrayList<>(2);
        // The failed items of all the responses added so far. It allocates nothing as long as no item has failed.
        private final BytesStreamOutput serializedFailures = new BytesStreamOutput();
        // Accounts for the memory that the serialized failures take, which is kept up to date as they grow.
        private final IndexingPressure.RetainedCoordinatingResponse reservation;
        private long reservedBytes = 0;
        private int itemCount = 0;
        private boolean hasFailures = false;
        private long tookInMillis = 0;
        private long ingestTookInMillis = NO_INGEST_TOOK;

        Builder(IndexingPressure indexingPressure) {
            this.reservation = indexingPressure.trackCoordinatingResponseRetained();
        }

        /**
         * Adds the response to the next sub-request. The given response must not be used by the caller afterwards, nor retained, since
         * retaining it keeps the failures on the heap as objects. A response that is added after the last reference to this builder
         * has been released is dropped.
         */
        synchronized void add(BulkResponse response) {
            if (tryIncRef() == false) {
                return;
            }
            try {
                doAdd(response);
            } finally {
                decRef();
            }
        }

        private void doAdd(BulkResponse response) {
            tookInMillis += response.getTookInMillis();
            if (response.getIngestTookInMillis() != NO_INGEST_TOOK) {
                if (ingestTookInMillis == NO_INGEST_TOOK) {
                    ingestTookInMillis = 0;
                }
                ingestTookInMillis += response.getIngestTookInMillis();
            }
            final BulkItemResponse[] items = response.getItems();
            itemCount += items.length;
            if (response.hasFailures() == false) {
                bulkResponses.add(new SubBulkResponse(items, SubBulkResponse.NOT_SERIALIZED, SubBulkResponse.NOT_SERIALIZED));
                return;
            }
            hasFailures = true;
            final int failuresStart = Math.toIntExact(serializedFailures.position());
            final BulkItemResponse[] successes;
            try {
                successes = serializeFailures(items, serializedFailures);
            } catch (Exception e) {
                // Not expected, an exception that cannot be serialized is written as a wrapper. The response is still valid as it is, so
                // prefer keeping it unaccounted for over failing a sub-request that has already been executed.
                assert false : e;
                logger.warn("failed to serialize bulk item failures, retaining them as they are", e);
                // drop what has been written for this response
                serializedFailures.seek(failuresStart);
                bulkResponses.add(new SubBulkResponse(items, SubBulkResponse.NOT_SERIALIZED, SubBulkResponse.NOT_SERIALIZED));
                return;
            }
            bulkResponses.add(new SubBulkResponse(successes, failuresStart, Math.toIntExact(serializedFailures.position())));
            // account for what the buffer has allocated, which is more than what has been written to it
            final long allocatedBytes = serializedFailures.bytes().ramBytesUsed();
            if (allocatedBytes > reservedBytes) {
                reservation.add(allocatedBytes - reservedBytes);
                reservedBytes = allocatedBytes;
            }
        }

        /**
         * Writes the exceptions that more than one of the failed items refers to, followed by the failed items.
         *
         * @return the items, with {@code null} in place of the failed ones
         */
        private static BulkItemResponse[] serializeFailures(BulkItemResponse[] items, StreamOutput out) throws IOException {
            // The position among the shared causes of each cause that more than one item refers to, and -1 for the other causes.
            final Map<Exception, Integer> causes = new IdentityHashMap<>();
            final List<Exception> sharedCauses = new ArrayList<>();
            for (BulkItemResponse item : items) {
                if (item.isFailed()) {
                    final Integer seen = causes.putIfAbsent(item.getFailure().getCause(), -1);
                    if (seen != null && seen < 0) {
                        causes.put(item.getFailure().getCause(), sharedCauses.size());
                        sharedCauses.add(item.getFailure().getCause());
                    }
                }
            }
            out.writeCollection(sharedCauses, (o, e) -> ElasticsearchException.writeExceptionWithoutStackTrace(e, o));
            final BulkItemResponse[] successes = new BulkItemResponse[items.length];
            for (int i = 0; i < items.length; i++) {
                if (items[i].isFailed()) {
                    writeFailure(items[i], causes.get(items[i].getFailure().getCause()), out);
                } else {
                    successes[i] = items[i];
                }
            }
            return successes;
        }

        /**
         * Builds the combined response, which takes over the caller's reference to this builder and releases it together with its
         * own last reference: the caller must release the returned response with {@link #decRef()} once it has been passed on.
         */
        synchronized SerializedFailuresBulkResponse build() {
            assert hasReferences() : "already released";
            return new SerializedFailuresBulkResponse(
                List.copyOf(bulkResponses),
                serializedFailures.bytes(),
                itemCount,
                hasFailures,
                tookInMillis,
                ingestTookInMillis,
                this::decRef
            );
        }

        /**
         * Releases the accounting for the responses that have been added.
         */
        @Override
        protected synchronized void closeInternal() {
            bulkResponses.clear();
            // The buffer is left as it is, since a response that has been built still reads from it.
            reservation.close();
        }
    }
}
