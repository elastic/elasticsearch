/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.search.fetch;

import org.elasticsearch.common.breaker.ChildMemoryCircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.core.RefCounted;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.core.SimpleRefCounted;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.SearchHitRamUsageEstimator;
import org.elasticsearch.search.SearchHits;
import org.elasticsearch.search.SearchPhaseResult;
import org.elasticsearch.search.SearchShardTarget;
import org.elasticsearch.search.internal.ShardSearchContextId;
import org.elasticsearch.search.profile.ProfileResult;
import org.elasticsearch.transport.LeakTracker;

import java.io.IOException;
import java.util.Objects;

import static org.elasticsearch.search.fetch.chunk.TransportFetchPhaseCoordinationAction.CHUNKED_FETCH_PHASE;

public final class FetchSearchResult extends SearchPhaseResult {

    private SearchHits hits;

    private long searchHitsSizeBytes = 0L;

    // Null exactly when there is no charge outstanding.
    private CircuitBreaker searchHitsSizeBytesBreaker;

    // Set when the coordinator owns the outstanding charge, because it made the charge or took it over from a local shard.
    private boolean chargedOnCoordinator;

    // client side counter
    private transient int counter;

    private ProfileResult profileResult;

    /**
     * Sequence number of the first hit in the last chunk (embedded in this result).
     * Used by the coordinator to maintain correct ordering when processing the last chunk.
     * Value of -1 indicates no last chunk or sequence tracking not applicable.
     */
    private long lastChunkSequenceStart = -1;

    /**
     *  Raw serialized bytes of the last chunk's hits.
     */
    private BytesReference lastChunkBytes;

    /**
     * Number of hits in the last chunk bytes.
     * Used by the coordinator to know how many hits to deserialize from lastChunkBytes.
     */
    private int lastChunkHitCount;

    private final RefCounted refCounted = LeakTracker.wrap(new SimpleRefCounted());

    public FetchSearchResult() {}

    public FetchSearchResult(ShardSearchContextId id, SearchShardTarget shardTarget) {
        this.contextId = id;
        setSearchShardTarget(shardTarget);
    }

    public FetchSearchResult(StreamInput in) throws IOException {
        contextId = new ShardSearchContextId(in);
        hits = SearchHits.readFrom(in);
        profileResult = in.readOptionalWriteable(ProfileResult::new);
        if (in.getTransportVersion().supports(CHUNKED_FETCH_PHASE)) {
            lastChunkSequenceStart = in.readLong();
            lastChunkHitCount = in.readInt();
            if (lastChunkHitCount > 0) {
                lastChunkBytes = in.readReleasableBytesReference();
            }
        }
        readDirectoryMetrics(in);
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        assert hasReferences();
        contextId.writeTo(out);
        hits.writeTo(out);
        out.writeOptionalWriteable(profileResult);
        if (out.getTransportVersion().supports(CHUNKED_FETCH_PHASE)) {
            out.writeLong(lastChunkSequenceStart);
            out.writeInt(lastChunkHitCount);
            if (lastChunkHitCount > 0 && lastChunkBytes != null) {
                out.writeBytesReference(lastChunkBytes);
            }
        }
        writeDirectoryMetrics(out);
    }

    @Override
    public FetchSearchResult fetchResult() {
        return this;
    }

    public void shardResult(SearchHits hits, ProfileResult profileResult) {
        assert assertNoSearchTarget(hits);
        assert hasReferences();
        var existing = this.hits;
        if (existing != null) {
            existing.decRef();
        }
        this.hits = hits;
        assert this.profileResult == null;
        this.profileResult = profileResult;
    }

    private static boolean assertNoSearchTarget(SearchHits hits) {
        for (SearchHit hit : hits.getHits()) {
            assert hit.getShard() == null : "expected null but got: " + hit.getShard();
        }
        return true;
    }

    public SearchHits hits() {
        assert hasReferences();
        return hits;
    }

    public void setSearchHitsSizeBytes(long bytes, CircuitBreaker circuitBreaker) {
        if (bytes <= 0L) {
            return;
        }
        Objects.requireNonNull(circuitBreaker, "no breaker to return the charged bytes to");
        assert searchHitsSizeBytes == 0L : "overwriting an outstanding charge of [" + searchHitsSizeBytes + "] bytes";
        // Without assertions, give back what is outstanding rather than losing track of it.
        giveBackCircuitBreakerBytes();
        this.searchHitsSizeBytes = bytes;
        this.searchHitsSizeBytesBreaker = circuitBreaker;
    }

    public long getSearchHitsSizeBytes() {
        return searchHitsSizeBytes;
    }

    /**
     * Takes over a charge already made on the coordinator for hits assembled there, so the bytes stay charged
     * across the handoff rather than being given back and estimated again.
     */
    public void setCoordinatorSearchHitsSizeBytes(long bytes, CircuitBreaker circuitBreaker) {
        setSearchHitsSizeBytes(bytes, circuitBreaker);
        chargedOnCoordinator = bytes > 0L;
    }

    /**
     * Whether the coordinator owns the outstanding charge, because it made the charge or took it over from a local shard. It must
     * then not charge for these hits again.
     */
    public boolean isChargedOnCoordinator() {
        return chargedOnCoordinator;
    }

    /**
     * Takes over on the coordinating node the charge that the shard's fetch made for these hits, when the shard is on the same
     * node and the local transport handed over this very result. The charge moves to {@code circuitBreaker} and then belongs
     * to the coordinator, as if made by {@link #setCoordinatorSearchHitsSizeBytes}, so the shard's
     * {@link #releaseCircuitBreakerBytes()} leaves it alone.
     * <p>
     * The fetch doesn't charge every part of a hit, so the rest is
     * {@link SearchHitRamUsageEstimator#estimateNotChargedByFetch estimated} and added to {@code circuitBreaker}. That is
     * cheaper than estimating the hits again. It must run before the shard releases its charge, which it does once the
     * response handler returns.
     *
     * @return whether the coordinator owns a charge for these hits, taken over now or made before. A result read off the wire,
     *         or one whose charge is already released, has none. That includes a result whose fetch charged nothing.
     * @throws CircuitBreakingException if the rest trips {@code circuitBreaker}. The shard keeps its charge then.
     */
    public synchronized boolean takeOverShardCharge(CircuitBreaker circuitBreaker, String label) {
        assert hasReferences() : "taking over a charge must hold a reference";
        if (chargedOnCoordinator) {
            return true;
        }
        if (searchHitsSizeBytes == 0L) {
            return false;
        }
        long notCharged = 0L;
        for (SearchHit hit : hits.getHits()) {
            notCharged += SearchHitRamUsageEstimator.estimateNotChargedByFetch(hit);
        }
        circuitBreaker.addEstimateBytesAndMaybeBreak(notCharged, label);
        if (searchHitsSizeBytesBreaker != circuitBreaker) {
            // The shard charges its query's breaker, which counts every byte on the node's request breaker too, so the move
            // leaves the node's usage as it is. The shard's breaker is decremented first, so another request charging in between
            // sees too little, never the bytes twice.
            searchHitsSizeBytesBreaker.addWithoutBreaking(-searchHitsSizeBytes, ChildMemoryCircuitBreaker.CATEGORY_FETCH);
            circuitBreaker.addWithoutBreaking(searchHitsSizeBytes, label);
            searchHitsSizeBytesBreaker = circuitBreaker;
        }
        searchHitsSizeBytes += notCharged;
        chargedOnCoordinator = true;
        return true;
    }

    /**
     * Hands a coordinator charge to a caller that takes over releasing it. The bytes stay charged across the
     * handoff, and {@link #deallocate()} no longer gives them back. The caller has to release to the breaker the
     * charge was made against, which both sides reach through the node's one breaker service.
     *
     * @return the bytes handed over, or {@code 0} if there is no coordinator charge
     */
    public synchronized long transferCoordinatorCharge() {
        assert hasReferences() : "handing over a charge must hold a reference";
        if (chargedOnCoordinator == false) {
            return 0L;
        }
        long bytes = searchHitsSizeBytes;
        searchHitsSizeBytes = 0L;
        searchHitsSizeBytesBreaker = null;
        chargedOnCoordinator = false;
        return bytes;
    }

    /**
     * Callers release once the response is written. {@link #deallocate()} cannot guarantee that ordering, so it only
     * catches results dropped before the release. A charge the coordinating node {@link #takeOverShardCharge took over}
     * is left to it.
     */
    public synchronized void releaseCircuitBreakerBytes() {
        assert hasReferences() : "explicit release must hold a reference";
        if (chargedOnCoordinator == false) {
            giveBackCircuitBreakerBytes();
        }
    }

    private synchronized void giveBackCircuitBreakerBytes() {
        if (searchHitsSizeBytes > 0L) {
            searchHitsSizeBytesBreaker.addWithoutBreaking(-searchHitsSizeBytes, ChildMemoryCircuitBreaker.CATEGORY_FETCH);
            searchHitsSizeBytes = 0L;
            searchHitsSizeBytesBreaker = null;
            chargedOnCoordinator = false;
        }
    }

    public FetchSearchResult initCounter() {
        counter = 0;
        return this;
    }

    public int counterGetAndIncrement() {
        return counter++;
    }

    public ProfileResult profileResult() {
        return profileResult;
    }

    @Override
    public void incRef() {
        refCounted.incRef();
    }

    @Override
    public boolean tryIncRef() {
        return refCounted.tryIncRef();
    }

    @Override
    public boolean decRef() {
        if (refCounted.decRef()) {
            deallocate();
            return true;
        }
        return false;
    }

    private void deallocate() {
        if (hits != null) {
            hits.decRef();
            hits = null;
        }
        releaseLastChunkBytes();
        giveBackCircuitBreakerBytes();
    }

    @Override
    public boolean hasReferences() {
        return refCounted.hasReferences();
    }

    /**
     * Sets the sequence start for the last chunk embedded in this result.
     * Called on the data node after iterating fetch phase results.
     *
     * @param sequenceStart the sequence number of the first hit in the last chunk
     */
    public void setLastChunkSequenceStart(long sequenceStart) {
        this.lastChunkSequenceStart = sequenceStart;
    }

    /**
     * Gets the sequence start for the last chunk embedded in this result.
     * Used by the coordinator to properly order last chunk hits with other chunks.
     *
     * @return the sequence number of the first hit in the last chunk, or -1 if not set
     */
    public long getLastChunkSequenceStart() {
        return lastChunkSequenceStart;
    }

    /**
     * Sets the raw bytes of the last chunk.
     * Called on the data node in chunked fetch mode to avoid deserializing
     * large hit data that would cause OOM.
     *
     * <p>Takes ownership of the bytes reference - caller must not release it.
     *
     * @param bytes the serialized hit bytes
     * @param hitCount the number of hits in the bytes
     */
    public void setLastChunkBytes(BytesReference bytes, int hitCount) {
        releaseLastChunkBytes(); // Release any existing bytes
        this.lastChunkBytes = bytes;
        this.lastChunkHitCount = hitCount;
    }

    /**
     * Drops the last chunk when its hits are not needed, releasing the bytes now rather than when this result is released.
     */
    public void clearLastChunkBytes() {
        releaseLastChunkBytes();
        lastChunkSequenceStart = -1;
    }

    /**
     * Gets the raw bytes of the last chunk.
     * Used by the coordinator to deserialize and merge with other accumulated chunks.
     *
     * @return the serialized hit bytes, or null if not set
     */
    public BytesReference getLastChunkBytes() {
        return lastChunkBytes;
    }

    /**
     * Gets the number of hits in the last chunk bytes.
     *
     * @return the hit count, or 0 if no last chunk
     */
    public int getLastChunkHitCount() {
        return lastChunkHitCount;
    }

    /**
     * Releases the last chunk bytes if they are releasable.
     */
    private void releaseLastChunkBytes() {
        if (lastChunkBytes instanceof Releasable releasable) {
            Releasables.closeWhileHandlingException(releasable);
        }
        lastChunkBytes = null;
        lastChunkHitCount = 0;
    }
}
