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
import org.elasticsearch.columnar.predicatecache.BlockStates;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.test.ESTestCase;
import org.junit.After;

import java.util.HashSet;
import java.util.Set;

import static org.hamcrest.Matchers.containsString;

public class ColumnarPredicateCacheSettingsTests extends ESTestCase {

    private static final int MAX_DOC = 10_000;

    @After
    public void restoreDefaults() {
        // What the settings install is process-wide, so what a test sets must not reach the next.
        // The library's own default is off: only a node turns the cache on.
        BlockPredicateCache.setDefaultBlockShift(0);
        BlockPredicateCache.setMaxTotalBytes(BlockPredicateCache.DEFAULT_MAX_TOTAL_BYTES);
        BlockPredicateCache.setDefaultMaxEntries(BlockPredicateCache.DEFAULT_MAX_ENTRIES);
        BlockPredicateCache.setDefaultMaxBytes(BlockPredicateCache.DEFAULT_MAX_BYTES);
    }

    private static ClusterSettings clusterSettings(Settings settings) {
        return new ClusterSettings(settings, new HashSet<>(ColumnarPredicateCacheSettings.settings()));
    }

    /** The block size a segment opened now would get, in documents, or 0 when it would get no cache. */
    private static int blockSizeOfNewSegment() {
        try (BlockPredicateCache cache = BlockPredicateCache.createDefault(MAX_DOC)) {
            if (cache == null) {
                return 0;
            }
            final BlockStates states = cache.states("key");
            assertNotNull(states);
            return 1 << states.shift();
        }
    }

    public void testDefaults() {
        assertTrue(ColumnarPredicateCacheSettings.ENABLED.get(Settings.EMPTY));
        assertEquals(1024, (int) ColumnarPredicateCacheSettings.BLOCK_SIZE.get(Settings.EMPTY));
        assertEquals(ByteSizeValue.ofMb(32), ColumnarPredicateCacheSettings.SIZE.get(Settings.EMPTY));
        assertEquals(ByteSizeValue.ofMb(1), ColumnarPredicateCacheSettings.SEGMENT_SIZE.get(Settings.EMPTY));
        assertEquals(128, (int) ColumnarPredicateCacheSettings.SEGMENT_QUERY_COUNT.get(Settings.EMPTY));
        assertEquals("the defaults are the library's", 1 << BlockPredicateCache.DEFAULT_BLOCK_SHIFT, 1024);
    }

    public void testTheSettingsAreRegistered() {
        final Set<?> builtIn = ClusterSettings.BUILT_IN_CLUSTER_SETTINGS;
        for (var setting : ColumnarPredicateCacheSettings.settings()) {
            assertEquals(
                setting.getKey() + " is registered exactly when the feature flag is on",
                ColumnarPredicateCacheSettings.FEATURE_FLAG.isEnabled(),
                builtIn.contains(setting)
            );
            assertTrue(setting.getKey() + " is dynamic", setting.isDynamic());
        }
    }

    public void testBlockSizeMustBeAPowerOfTwoInRange() {
        for (int valid : new int[] { 128, 256, 512, 4096, 1 << 20 }) {
            assertEquals(valid, (int) ColumnarPredicateCacheSettings.BLOCK_SIZE.get(blockSize(Integer.toString(valid))));
        }
        for (String invalid : new String[] { "0", "-256", "64", "100", "129", "384", Integer.toString(1 << 21), "abc", "" }) {
            final IllegalArgumentException e = expectThrows(
                IllegalArgumentException.class,
                () -> ColumnarPredicateCacheSettings.BLOCK_SIZE.get(blockSize(invalid))
            );
            assertThat(e.getMessage(), containsString("indices.columnar.predicate_cache.block_size"));
        }
    }

    private static Settings blockSize(String value) {
        return Settings.builder().put(ColumnarPredicateCacheSettings.BLOCK_SIZE.getKey(), value).build();
    }

    public void testInstallAppliesTheSettingsOfTheNode() {
        // Not the default, so that seeing it proves the node's value was applied.
        ColumnarPredicateCacheSettings.install(clusterSettings(blockSize("512")));
        assertEquals(512, blockSizeOfNewSegment());

        ColumnarPredicateCacheSettings.install(
            clusterSettings(Settings.builder().put(ColumnarPredicateCacheSettings.ENABLED.getKey(), false).build())
        );
        assertEquals("off, so a segment opened now has no cache", 0, blockSizeOfNewSegment());
    }

    public void testTheSettingsCanBeChangedWhileRunning() {
        final ClusterSettings clusterSettings = clusterSettings(Settings.EMPTY);
        ColumnarPredicateCacheSettings.install(clusterSettings);
        assertEquals(1024, blockSizeOfNewSegment());

        clusterSettings.applySettings(blockSize("512"));
        assertEquals(512, blockSizeOfNewSegment());

        clusterSettings.applySettings(
            Settings.builder()
                .put(ColumnarPredicateCacheSettings.BLOCK_SIZE.getKey(), 512)
                .put(ColumnarPredicateCacheSettings.ENABLED.getKey(), false)
                .build()
        );
        assertEquals(0, blockSizeOfNewSegment());

        // Turned back on, it has the block size that was set meanwhile and not the default.
        clusterSettings.applySettings(blockSize("512"));
        assertEquals(512, blockSizeOfNewSegment());
        clusterSettings.applySettings(Settings.EMPTY);
        assertEquals(1024, blockSizeOfNewSegment());
    }

    public void testTheNodeCeilingIsApplied() {
        final ClusterSettings clusterSettings = clusterSettings(
            Settings.builder().put(ColumnarPredicateCacheSettings.SIZE.getKey(), "0b").build()
        );
        ColumnarPredicateCacheSettings.install(clusterSettings);
        try (BlockPredicateCache cache = BlockPredicateCache.createDefault(MAX_DOC)) {
            assertNull("a ceiling of nothing leaves no room for an entry", cache.states("key"));
        }

        clusterSettings.applySettings(Settings.builder().put(ColumnarPredicateCacheSettings.SIZE.getKey(), "1mb").build());
        try (BlockPredicateCache cache = BlockPredicateCache.createDefault(MAX_DOC)) {
            assertNotNull("raised while running, so there is room", cache.states("key"));
        }
    }

    public void testTheCeilingCannotBeNegativeOrAbsurd() {
        expectThrows(
            IllegalArgumentException.class,
            () -> ColumnarPredicateCacheSettings.SIZE.get(
                Settings.builder().put(ColumnarPredicateCacheSettings.SIZE.getKey(), "-1b").build()
            )
        );
        expectThrows(
            IllegalArgumentException.class,
            () -> ColumnarPredicateCacheSettings.SIZE.get(
                Settings.builder().put(ColumnarPredicateCacheSettings.SIZE.getKey(), "2gb").build()
            )
        );
    }

    public void testSegmentLimitsMustBeInRange() {
        for (String invalid : new String[] { "0", "-1", Integer.toString((1 << 16) + 1), "abc" }) {
            expectThrows(
                IllegalArgumentException.class,
                () -> ColumnarPredicateCacheSettings.SEGMENT_QUERY_COUNT.get(
                    Settings.builder().put(ColumnarPredicateCacheSettings.SEGMENT_QUERY_COUNT.getKey(), invalid).build()
                )
            );
        }
        for (String invalid : new String[] { "-1b", "2gb" }) {
            expectThrows(
                IllegalArgumentException.class,
                () -> ColumnarPredicateCacheSettings.SEGMENT_SIZE.get(
                    Settings.builder().put(ColumnarPredicateCacheSettings.SEGMENT_SIZE.getKey(), invalid).build()
                )
            );
        }
    }

    /** A segment opened after the limits are set holds no more queries, and no more bytes, than they allow. */
    public void testSegmentLimitsApplyToSegmentsOpenedAfterwards() {
        // Set while running, so that clearing it goes back to the default and not to a value the node started with.
        final ClusterSettings clusterSettings = clusterSettings(Settings.EMPTY);
        ColumnarPredicateCacheSettings.install(clusterSettings);
        clusterSettings.applySettings(Settings.builder().put(ColumnarPredicateCacheSettings.SEGMENT_QUERY_COUNT.getKey(), 2).build());
        try (BlockPredicateCache cache = BlockPredicateCache.createDefault(MAX_DOC)) {
            for (String key : new String[] { "a", "b", "c" }) {
                assertNotNull(cache.states(key));
            }
            assertEquals("the oldest made room for the third", 2, cache.size());
        }

        // A segment too small to hold one entry remembers nothing.
        clusterSettings.applySettings(Settings.builder().put(ColumnarPredicateCacheSettings.SEGMENT_SIZE.getKey(), "0b").build());
        try (BlockPredicateCache cache = BlockPredicateCache.createDefault(MAX_DOC)) {
            assertNull(cache.states("a"));
        }

        // Back to the defaults, which hold more than two.
        clusterSettings.applySettings(Settings.EMPTY);
        try (BlockPredicateCache cache = BlockPredicateCache.createDefault(MAX_DOC)) {
            for (String key : new String[] { "a", "b", "c" }) {
                assertNotNull(cache.states(key));
            }
            assertEquals(3, cache.size());
        }
    }
}
