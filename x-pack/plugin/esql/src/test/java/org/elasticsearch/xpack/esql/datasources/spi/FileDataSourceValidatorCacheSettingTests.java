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

import java.util.Locale;
import java.util.Map;
import java.util.Set;

import static org.hamcrest.Matchers.containsString;

/**
 * The {@code cache} setting of a dataset: the validator owns it for every remote type and every format, and it is stored as a
 * boolean whatever form it was given in. It is not a setting of the data source, which is the connection rather than the data.
 */
public class FileDataSourceValidatorCacheSettingTests extends ESTestCase {

    /** The validator reads the feature flag, so the tests that go through it need it on, as it is on snapshot builds. */
    private static void assumeFeatureFlag() {
        assumeTrue("the cache setting exists only with its feature flag on", DatasetByteCache.FEATURE_FLAG.isEnabled());
    }

    private static FileDataSourceValidator validator(Set<String> schemes) {
        return new FileDataSourceValidator("remote", (raw, secretKeys) -> null, schemes);
    }

    private static Map<String, Object> validateDataset(Set<String> schemes, String resource, Object cache) {
        return validator(schemes).validateDataset(Map.of(), resource, Map.of(FileDataSourceValidator.CACHE_SETTING, cache));
    }

    public void testAcceptedAsABooleanOrItsString() {
        assumeFeatureFlag();
        for (Object value : new Object[] { true, "true", " TRUE ", false, "false" }) {
            Map<String, Object> stored = validateDataset(Set.of("s3"), "s3://bucket/data/*.csv", value);
            Object expected = value instanceof Boolean ? value : "true".equals(value.toString().trim().toLowerCase(Locale.ROOT));
            assertEquals(expected, stored.get(FileDataSourceValidator.CACHE_SETTING));
        }
    }

    public void testAbsentIsNotStored() {
        Map<String, Object> stored = validator(Set.of("s3")).validateDataset(Map.of(), "s3://bucket/data/*.csv", Map.of());
        assertFalse(stored.containsKey(FileDataSourceValidator.CACHE_SETTING));
    }

    public void testNotABooleanIsRejected() {
        assumeFeatureFlag();
        ValidationException e = expectThrows(
            ValidationException.class,
            () -> validateDataset(Set.of("s3"), "s3://bucket/data/*.csv", "yes")
        );
        assertThat(e.getMessage(), containsString("setting [cache] must be [true] or [false], but was [yes]"));
    }

    public void testRejectedForLocalFiles() {
        assumeFeatureFlag();
        ValidationException e = expectThrows(ValidationException.class, () -> validateDataset(Set.of("file"), "file:///data/*.csv", true));
        assertThat(e.getMessage(), containsString("setting [cache] is not supported by datasets of data sources of type [remote]"));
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
        assertTrue(FileDataSourceValidator.cacheRequested(Map.of(FileDataSourceValidator.CACHE_CONFIG_KEY, true)));
        assertTrue(FileDataSourceValidator.cacheRequested(Map.of(FileDataSourceValidator.CACHE_CONFIG_KEY, "true")));
        assertFalse(FileDataSourceValidator.cacheRequested(Map.of(FileDataSourceValidator.CACHE_CONFIG_KEY, false)));
        assertFalse(
            "the setting's own name, which a query could supply, is not read",
            FileDataSourceValidator.cacheRequested(Map.of(FileDataSourceValidator.CACHE_SETTING, true))
        );
        assertFalse(FileDataSourceValidator.cacheRequested(Map.of()));
        assertFalse(FileDataSourceValidator.cacheRequested(null));
    }
}
