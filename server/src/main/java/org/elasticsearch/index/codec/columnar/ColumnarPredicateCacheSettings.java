/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.columnar;

import org.elasticsearch.columnar.predicatecache.BlockPredicateCache;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Setting.Property;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.FeatureFlag;

import java.util.List;

/**
 * The settings of the block predicate cache of the ColumNAR doc values, which remembers per segment which blocks of
 * documents a query matches none of, all of, or some of.
 *
 * <p>They are node settings and not index settings because a segment is opened by name, from its files alone, and its
 * doc values are handed nothing of the index. They reach the cache through process-wide values it keeps, so a JVM that
 * runs several nodes, as a test cluster does, has the settings of whichever node set them last.
 */
public final class ColumnarPredicateCacheSettings {

    /**
     * Gates the cache while it is under development. Without it the settings are not registered and no segment has a cache.
     * Snapshot builds turn it on; a release build turns it on with {@code -Des.columnar_predicate_cache_feature_flag_enabled=true}.
     */
    public static final FeatureFlag FEATURE_FLAG = new FeatureFlag("columnar_predicate_cache");

    private static final int MIN_BLOCK_SIZE = 128;
    private static final int MAX_BLOCK_SIZE = 1 << 20;

    /** Whether the cache is used. A segment opened while it is off has no cache and keeps none. */
    public static final Setting<Boolean> ENABLED = Setting.boolSetting(
        "indices.columnar.predicate_cache.enabled",
        true,
        Property.NodeScope,
        Property.Dynamic
    );

    /**
     * How many documents a block is, a power of two. Smaller blocks find more to skip and cost more memory. It applies to the
     * segments opened after it is changed.
     */
    public static final Setting<Integer> BLOCK_SIZE = new Setting<>(
        "indices.columnar.predicate_cache.block_size",
        Integer.toString(1 << BlockPredicateCache.DEFAULT_BLOCK_SHIFT),
        ColumnarPredicateCacheSettings::parseBlockSize,
        Property.NodeScope,
        Property.Dynamic
    );

    /** The most memory the caches of all segments of the node may hold together. */
    public static final Setting<ByteSizeValue> SIZE = Setting.byteSizeSetting(
        "indices.columnar.predicate_cache.size",
        ByteSizeValue.ofBytes(BlockPredicateCache.DEFAULT_MAX_TOTAL_BYTES),
        ByteSizeValue.ZERO,
        ByteSizeValue.ofGb(1),
        Property.NodeScope,
        Property.Dynamic
    );

    /**
     * The most memory one segment's cache may hold. An entry costs two bits a block of the segment, so this bounds how many
     * queries a large segment remembers. It applies to the segments opened after it is changed.
     */
    public static final Setting<ByteSizeValue> SEGMENT_SIZE = Setting.byteSizeSetting(
        "indices.columnar.predicate_cache.segment.size",
        ByteSizeValue.ofBytes(BlockPredicateCache.DEFAULT_MAX_BYTES),
        ByteSizeValue.ZERO,
        ByteSizeValue.ofGb(1),
        Property.NodeScope,
        Property.Dynamic
    );

    /**
     * The most queries one segment's cache remembers, each an entry. It applies to the segments opened after it is changed.
     */
    public static final Setting<Integer> SEGMENT_QUERY_COUNT = Setting.intSetting(
        "indices.columnar.predicate_cache.segment.query.count",
        BlockPredicateCache.DEFAULT_MAX_ENTRIES,
        1,
        1 << 16,
        Property.NodeScope,
        Property.Dynamic
    );

    private ColumnarPredicateCacheSettings() {}

    public static List<Setting<?>> settings() {
        return List.of(ENABLED, BLOCK_SIZE, SIZE, SEGMENT_SIZE, SEGMENT_QUERY_COUNT);
    }

    private static int parseBlockSize(String value) {
        final int size;
        try {
            size = Integer.parseInt(value);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("failed to parse [" + BLOCK_SIZE.getKey() + "] value [" + value + "] as an integer", e);
        }
        if (size < MIN_BLOCK_SIZE || size > MAX_BLOCK_SIZE || Integer.bitCount(size) != 1) {
            throw new IllegalArgumentException(
                "["
                    + BLOCK_SIZE.getKey()
                    + "] must be a power of two between "
                    + MIN_BLOCK_SIZE
                    + " and "
                    + MAX_BLOCK_SIZE
                    + " but was ["
                    + size
                    + "]"
            );
        }
        return size;
    }

    /** Applies the settings now and as they change, or keeps the cache off when the feature flag is. */
    public static void install(ClusterSettings clusterSettings) {
        if (FEATURE_FLAG.isEnabled() == false) {
            // The settings are not registered, so there is nothing to read or watch.
            BlockPredicateCache.setDefaultBlockShift(0);
            return;
        }
        applyBlock(clusterSettings.get(ENABLED), clusterSettings.get(BLOCK_SIZE));
        clusterSettings.addSettingsUpdateConsumer(ENABLED, BLOCK_SIZE, ColumnarPredicateCacheSettings::applyBlock);
        BlockPredicateCache.setMaxTotalBytes(clusterSettings.get(SIZE).getBytes());
        clusterSettings.addSettingsUpdateConsumer(SIZE, size -> BlockPredicateCache.setMaxTotalBytes(size.getBytes()));
        BlockPredicateCache.setDefaultMaxBytes(clusterSettings.get(SEGMENT_SIZE).getBytes());
        clusterSettings.addSettingsUpdateConsumer(SEGMENT_SIZE, size -> BlockPredicateCache.setDefaultMaxBytes(size.getBytes()));
        BlockPredicateCache.setDefaultMaxEntries(clusterSettings.get(SEGMENT_QUERY_COUNT));
        clusterSettings.addSettingsUpdateConsumer(SEGMENT_QUERY_COUNT, BlockPredicateCache::setDefaultMaxEntries);
    }

    private static void applyBlock(boolean enabled, int blockSize) {
        // The cache is told a shift, and a shift of 0 is no cache.
        BlockPredicateCache.setDefaultBlockShift(enabled ? Integer.numberOfTrailingZeros(blockSize) : 0);
    }
}
