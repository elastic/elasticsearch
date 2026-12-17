/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.columnar.predicatecache;

/**
 * What the block predicate caches of this process have done, as counts since it started and as what they hold now. Every
 * segment has a cache of its own, and these are summed over all of them, since a node is asked how the caches do and
 * not a segment.
 *
 * <p>A block is counted each time an iterator or a bulk read works through it, so a block that two bulk reads
 * share, because one stopped inside it, is counted twice, and one an iterator was still in when it was abandoned may not
 * be counted at all. The counts say how much work the cache saved or did and are not a census of blocks.
 *
 * @param segmentCaches        caches of open segments
 * @param entries              entries held now, each the states of one query on one segment
 * @param ramBytes             what those entries are charged for
 * @param entryHits            lookups that found their entry
 * @param entryMisses          lookups that made one
 * @param entriesRefused       lookups that could not have one: too large, no room under the node ceiling, or the cache closed
 * @param evictions            entries dropped to make room
 * @param queriesWrapped       times a query was read through an entry
 * @param queriesBypassed      times a query was left alone, its entry having been found not worth reading
 * @param blocksDecidedNone    blocks found to match nothing, which a scan skips
 * @param blocksDecidedAll     blocks found to match everything, which a scan emits
 * @param blocksDecidedMixed   blocks found to hold both, which a scan reads
 * @param blocksSkipped        times a scan skipped a block known to match nothing
 * @param blocksEmitted        times a scan emitted a block known to match everything
 * @param blocksReadMixed      times a scan read a block known to hold both
 * @param blocksReadUnknown    times a scan read a block not yet decided, which it records as it goes
 */
public record BlockPredicateCacheStats(
    long segmentCaches,
    long entries,
    long ramBytes,
    long entryHits,
    long entryMisses,
    long entriesRefused,
    long evictions,
    long queriesWrapped,
    long queriesBypassed,
    long blocksDecidedNone,
    long blocksDecidedAll,
    long blocksDecidedMixed,
    long blocksSkipped,
    long blocksEmitted,
    long blocksReadMixed,
    long blocksReadUnknown
) {

    /** What changed since {@code earlier}: the counts since it, and what is held now. */
    public BlockPredicateCacheStats minus(BlockPredicateCacheStats earlier) {
        return new BlockPredicateCacheStats(
            segmentCaches - earlier.segmentCaches,
            entries - earlier.entries,
            ramBytes - earlier.ramBytes,
            entryHits - earlier.entryHits,
            entryMisses - earlier.entryMisses,
            entriesRefused - earlier.entriesRefused,
            evictions - earlier.evictions,
            queriesWrapped - earlier.queriesWrapped,
            queriesBypassed - earlier.queriesBypassed,
            blocksDecidedNone - earlier.blocksDecidedNone,
            blocksDecidedAll - earlier.blocksDecidedAll,
            blocksDecidedMixed - earlier.blocksDecidedMixed,
            blocksSkipped - earlier.blocksSkipped,
            blocksEmitted - earlier.blocksEmitted,
            blocksReadMixed - earlier.blocksReadMixed,
            blocksReadUnknown - earlier.blocksReadUnknown
        );
    }

    /** Blocks a scan did not have to read, as a share of the blocks it went through, or 0 when it went through none. */
    public double blocksAvoidedShare() {
        final long avoided = blocksSkipped + blocksEmitted;
        final long total = avoided + blocksReadMixed + blocksReadUnknown;
        return total == 0 ? 0.0 : (double) avoided / total;
    }
}
