/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import org.elasticsearch.common.ValidationException;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.datasources.DatasetByteCache;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSourceSetting;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import static org.hamcrest.Matchers.containsString;

/**
 * The {@code cache} setting of a data source: the validator owns it for every remote type, so the per-type configuration never
 * sees it, and it is stored as a boolean whatever form it was given in.
 */
public class FileDataSourceValidatorCacheSettingTests extends ESTestCase {

    private final List<Map<String, Object>> seenByConfiguration = new ArrayList<>();

    /** The validator reads the feature flag, so the tests that go through it need it on, as it is on snapshot builds. */
    private static void assumeFeatureFlag() {
        assumeTrue("the cache setting exists only with its feature flag on", DatasetByteCache.FEATURE_FLAG.isEnabled());
    }

    private FileDataSourceValidator validator(Set<String> schemes) {
        return new FileDataSourceValidator("remote", (raw, secretKeys) -> {
            seenByConfiguration.add(raw);
            return null;
        }, schemes);
    }

    public void testAcceptedAsABooleanOrItsString() {
        assumeFeatureFlag();
        for (Object value : new Object[] { true, "true", " TRUE ", false, "false" }) {
            Map<String, DataSourceSetting> stored = validator(Set.of("s3")).validateDatasource(
                Map.of(FileDataSourceValidator.CACHE_SETTING, value, "endpoint", "http://localhost")
            );
            Object expected = value instanceof Boolean ? value : Boolean.valueOf(value.toString().trim().toLowerCase(Locale.ROOT));
            assertEquals(expected, stored.get(FileDataSourceValidator.CACHE_SETTING).nonSecretValue());
        }
    }

    public void testNeverReachesTheTypesConfiguration() {
        assumeFeatureFlag();
        validator(Set.of("s3")).validateDatasource(Map.of(FileDataSourceValidator.CACHE_SETTING, true, "endpoint", "http://localhost"));
        assertEquals(1, seenByConfiguration.size());
        assertFalse(seenByConfiguration.get(0).containsKey(FileDataSourceValidator.CACHE_SETTING));
        assertEquals("http://localhost", seenByConfiguration.get(0).get("endpoint"));
    }

    public void testAloneIsStored() {
        assumeFeatureFlag();
        Map<String, DataSourceSetting> stored = validator(Set.of("https")).validateDatasource(
            Map.of(FileDataSourceValidator.CACHE_SETTING, true)
        );
        assertEquals(Boolean.TRUE, stored.get(FileDataSourceValidator.CACHE_SETTING).nonSecretValue());
        assertFalse(stored.get(FileDataSourceValidator.CACHE_SETTING).secret());
    }

    public void testNotABooleanIsRejected() {
        assumeFeatureFlag();
        ValidationException e = expectThrows(
            ValidationException.class,
            () -> validator(Set.of("s3")).validateDatasource(Map.of(FileDataSourceValidator.CACHE_SETTING, "yes"))
        );
        assertThat(e.getMessage(), containsString("setting [cache] must be [true] or [false], but was [yes]"));
    }

    public void testRejectedForLocalFiles() {
        assumeFeatureFlag();
        ValidationException e = expectThrows(
            ValidationException.class,
            () -> validator(Set.of("file")).validateDatasource(Map.of(FileDataSourceValidator.CACHE_SETTING, true))
        );
        assertThat(e.getMessage(), containsString("setting [cache] is not supported by data sources of type [remote]"));
    }

    public void testUnknownWithTheFeatureFlagOff() {
        ValidationException e = expectThrows(
            ValidationException.class,
            () -> FileDataSourceValidator.parseCacheSetting(true, false, Set.of("s3"), "remote")
        );
        assertThat(e.getMessage(), containsString("unknown setting [cache]"));
        assertEquals(Boolean.TRUE, FileDataSourceValidator.parseCacheSetting(true, true, Set.of("s3"), "remote"));
    }

    public void testRequested() {
        assertTrue(FileDataSourceValidator.cacheRequested(Map.of(FileDataSourceValidator.CACHE_SETTING, true)));
        assertTrue(FileDataSourceValidator.cacheRequested(Map.of(FileDataSourceValidator.CACHE_SETTING, "true")));
        assertFalse(FileDataSourceValidator.cacheRequested(Map.of(FileDataSourceValidator.CACHE_SETTING, false)));
        assertFalse(FileDataSourceValidator.cacheRequested(Map.of()));
        assertFalse(FileDataSourceValidator.cacheRequested(null));
    }
}
