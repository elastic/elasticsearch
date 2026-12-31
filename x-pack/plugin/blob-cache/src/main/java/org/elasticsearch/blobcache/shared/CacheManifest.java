/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.blobcache.shared;

import org.elasticsearch.blobcache.common.ByteRange;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.Index;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.SortedMap;
import java.util.TreeMap;

/**
 * A record of which byte ranges of which cache regions held data at one moment. It holds metadata only, so it stays small even for a
 * large cache.
 * <p>
 * The size is proportional to the number of cached regions plus the number of separate populated ranges in them: roughly 100 bytes per
 * region and per range, so about 10MB for a cache of 100,000 regions that are each populated by a few ranges.
 * <p>
 * A manifest lets a caller put the cache back into a known state: {@link SharedBlobCacheService#evictNotCoveredBy} removes whatever the
 * manifest does not describe, and the caller (for example {@code BlobCacheManifestService}) then fetches the ranges that are missing.
 * <p>
 * A manifest can be restricted to a subset of indices: it will only record regions from those
 * indices, and a corresponding reinstate will only evict regions of those indices. Refilling the
 * cache can still evict the regions of other indices if the cache is full, as nothing keeps room
 * for them.
 *
 * @param <KeyType> the cache key type
 */
public final class CacheManifest<KeyType extends SharedBlobCacheService.KeyBase> {

    /**
     * What a manifest records for one region.
     *
     * @param timestampMillis the data timestamp of the region. Never {@link SharedBlobCacheService#BACKFILL_IN_PROGRESS_TIMESTAMP},
     *                        because a manifest is only useful for a stable cache.
     * @param populatedByteRanges the populated ranges, relative to the start of the region. The constructor sorts them and joins any that
     *                           overlap or touch, so the stored ranges are sorted, disjoint and never adjacent.
     */
    public record RegionPopulationMetadata(long timestampMillis, List<ByteRange> populatedByteRanges) {

        public RegionPopulationMetadata {
            assert timestampMillis != SharedBlobCacheService.BACKFILL_IN_PROGRESS_TIMESTAMP
                : "a manifest cannot record a region waiting for its timestamp";
            populatedByteRanges = List.copyOf(normalize(populatedByteRanges));
        }

        /**
         * @return {@code true} if every one of the given ranges lies inside one of the ranges of this region
         */
        public boolean covers(Collection<ByteRange> candidates) {
            // both lists are sorted and disjoint, so one forward pass over the ranges of this region is enough
            int next = 0;
            for (ByteRange candidate : normalize(candidates)) {
                while (next < populatedByteRanges.size() && populatedByteRanges.get(next).end() < candidate.end()) {
                    next++;
                }
                if (next == populatedByteRanges.size() || candidate.isSubRangeOf(populatedByteRanges.get(next)) == false) {
                    return false;
                }
            }
            return true;
        }

        public long totalBytes() {
            return populatedByteRanges.stream().mapToLong(ByteRange::length).sum();
        }
    }

    private final Map<KeyType, SortedMap<Integer, RegionPopulationMetadata>> regionsByKey;
    @Nullable
    private final Set<Index> indices;

    private CacheManifest(Map<KeyType, SortedMap<Integer, RegionPopulationMetadata>> regionsByKey, @Nullable Set<Index> indices) {
        this.regionsByKey = regionsByKey;
        this.indices = indices;
    }

    public static <KeyType extends SharedBlobCacheService.KeyBase> Builder<KeyType> builder() {
        return new Builder<>();
    }

    /**
     * @return what the manifest records for the given region, or {@code null} if the region is not in the manifest
     */
    public RegionPopulationMetadata get(KeyType key, int region) {
        final var regions = regionsByKey.get(key);
        return regions == null ? null : regions.get(region);
    }

    /**
     * @return the regions of every key, in region order. The map is unmodifiable.
     */
    public Map<KeyType, SortedMap<Integer, RegionPopulationMetadata>> regions() {
        return regionsByKey;
    }

    /**
     * @return the indices that the manifest is about, or {@code null} if it is about every index
     */
    @Nullable
    public Set<Index> indices() {
        return indices;
    }

    /**
     * @return whether the manifest is about the index of the given key, whether or not it records
     *         any region of the key
     */
    public boolean includes(KeyType key) {
        return indices == null || indices.contains(key.shardId().getIndex());
    }

    public int regionCount() {
        return regionsByKey.values().stream().mapToInt(Map::size).sum();
    }

    public long totalBytes() {
        return regionsByKey.values()
            .stream()
            .flatMap(regions -> regions.values().stream())
            .mapToLong(RegionPopulationMetadata::totalBytes)
            .sum();
    }

    @Override
    public boolean equals(Object o) {
        return this == o
            || (o instanceof CacheManifest<?> that && regionsByKey.equals(that.regionsByKey) && Objects.equals(indices, that.indices));
    }

    @Override
    public int hashCode() {
        return Objects.hash(regionsByKey, indices);
    }

    @Override
    public String toString() {
        return "CacheManifest{regions=" + regionCount() + ", bytes=" + totalBytes() + '}';
    }

    /**
     * Sorts the ranges and joins any that overlap or touch, so that equal data always gives equal ranges.
     */
    static List<ByteRange> normalize(Collection<ByteRange> ranges) {
        final List<ByteRange> sorted = new ArrayList<>(ranges);
        sorted.removeIf(ByteRange::isEmpty);
        Collections.sort(sorted);
        final List<ByteRange> merged = new ArrayList<>(sorted.size());
        for (ByteRange next : sorted) {
            final int last = merged.size() - 1;
            if (last >= 0 && next.start() <= merged.get(last).end()) {
                final ByteRange previous = merged.get(last);
                merged.set(last, ByteRange.of(previous.start(), Math.max(previous.end(), next.end())));
            } else {
                merged.add(next);
            }
        }
        return merged;
    }

    public static final class Builder<KeyType extends SharedBlobCacheService.KeyBase> {

        private final Map<KeyType, SortedMap<Integer, RegionPopulationMetadata>> regionsByKey = new HashMap<>();
        @Nullable
        private Set<Index> indices;

        private Builder() {}

        /**
         * Sets the indices that the manifest is about.
         *
         * @param indices the indices, or {@code null} for every index
         */
        public Builder<KeyType> indices(@Nullable Set<Index> indices) {
            this.indices = indices == null ? null : Set.copyOf(indices);
            return this;
        }

        /**
         * Adds a region. Regions with no ranges are ignored.
         *
         * @throws IllegalStateException if the region is still waiting for its data timestamp, as the cache is not stable
         */
        public Builder<KeyType> add(KeyType key, int region, long timestampMillis, Collection<ByteRange> populatedRanges) {
            if (timestampMillis == SharedBlobCacheService.BACKFILL_IN_PROGRESS_TIMESTAMP) {
                throw new IllegalStateException("region [" + region + "] of [" + key + "] is still waiting for its data timestamp");
            }
            final List<ByteRange> ranges = normalize(populatedRanges);
            if (ranges.isEmpty() == false) {
                regionsByKey.computeIfAbsent(key, k -> new TreeMap<>()).put(region, new RegionPopulationMetadata(timestampMillis, ranges));
            }
            return this;
        }

        public CacheManifest<KeyType> build() {
            final Map<KeyType, SortedMap<Integer, RegionPopulationMetadata>> copy = new HashMap<>();
            regionsByKey.forEach((key, regions) -> copy.put(key, Collections.unmodifiableSortedMap(new TreeMap<>(regions))));
            return new CacheManifest<>(Collections.unmodifiableMap(copy), indices);
        }
    }
}
