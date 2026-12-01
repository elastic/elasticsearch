/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index;

import org.elasticsearch.Build;
import org.elasticsearch.common.settings.IndexScopedSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.test.ESTestCase;

import static org.hamcrest.Matchers.containsString;

public class ColumnarStringCompressionSettingsTests extends ESTestCase {

    private static final String CHUNK_SIZE = "index.columnar.string.compression.chunk_size";
    private static final String LEVEL = "index.columnar.string.compression.level";

    public void testTheSettingsAreRegisteredOnlyInSnapshotBuildsWithTheFeatureFlagEnabled() {
        final boolean enabled = Build.current().isSnapshot() && IndexSettings.COLUMNAR_STRING_COMPRESSION_FEATURE_FLAG.isEnabled();
        assertEquals(enabled, IndexSettings.columnarStringCompressionAvailable());
        assertEquals(enabled, IndexScopedSettings.DEFAULT_SCOPED_SETTINGS.get(CHUNK_SIZE) != null);
        assertEquals(enabled, IndexScopedSettings.DEFAULT_SCOPED_SETTINGS.get(LEVEL) != null);
    }

    public void testTheSettingsAreStatic() {
        assumeAvailable(true);
        for (String key : new String[] { CHUNK_SIZE, LEVEL }) {
            assertFalse(key, IndexScopedSettings.DEFAULT_SCOPED_SETTINGS.isDynamicSetting(key));
            assertFalse(key, IndexScopedSettings.DEFAULT_SCOPED_SETTINGS.isFinalSetting(key));
        }
    }

    public void testBounds() {
        assumeAvailable(true);
        final String columnar = IndexSettings.MODE.getKey();
        validate(Settings.builder().put(columnar, "columnar").put(CHUNK_SIZE, "4kb").put(LEVEL, 1).build());
        validate(Settings.builder().put(columnar, "columnar").put(CHUNK_SIZE, "64mb").put(LEVEL, 9).build());
        validate(Settings.builder().put(columnar, "standard").put(LEVEL, 3).build());
        assertRejected(Settings.builder().put(CHUNK_SIZE, "4095b").build(), "must be >= [4kb]");
        assertRejected(Settings.builder().put(CHUNK_SIZE, "65mb").build(), "must be <= [64mb]");
        assertRejected(Settings.builder().put(CHUNK_SIZE, "large").build(), "failed to parse");
        assertRejected(Settings.builder().put(LEVEL, 0).build(), "must be >= 1");
        assertRejected(Settings.builder().put(LEVEL, 10).build(), "must be <= 9");
        assertRejected(Settings.builder().put(LEVEL, "max").build(), "Failed to parse");
    }

    public void testNothingIsRegisteredWhileTheFeatureFlagIsDisabled() {
        assumeAvailable(false);
        assertRejected(Settings.builder().put(CHUNK_SIZE, "1mb").build(), "unknown setting [" + CHUNK_SIZE + "]");
        assertRejected(Settings.builder().put(LEVEL, 3).build(), "unknown setting [" + LEVEL + "]");
    }

    private static void assumeAvailable(boolean available) {
        assumeTrue(
            "requires the columnar string compression settings to be " + (available ? "available" : "unavailable"),
            available == IndexSettings.columnarStringCompressionAvailable()
        );
    }

    private static void validate(Settings settings) {
        IndexScopedSettings.DEFAULT_SCOPED_SETTINGS.validate(settings, true);
    }

    private static void assertRejected(Settings settings, String message) {
        final IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> validate(settings));
        assertThat(e.getMessage(), containsString(message));
    }
}
