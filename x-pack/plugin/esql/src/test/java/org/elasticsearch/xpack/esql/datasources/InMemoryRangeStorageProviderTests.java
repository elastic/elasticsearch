/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.datasources.spi.KeyRangeUnsupportedException;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider.ListingPage;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

/** Unit tests for {@link InMemoryRangeStorageProvider}. */
public class InMemoryRangeStorageProviderTests extends ESTestCase {

    private static final StoragePath DIR = StoragePath.of("s3://bucket/data");

    public void testRangePaginationUsesUtf8OrderAndTwoSidedBounds() throws IOException {
        InMemoryRangeStorageProvider provider = new InMemoryRangeStorageProvider("s3", "bucket", 2);
        provider.putAll(
            List.of("data/a-\uD83D\uDE00", "data/a-\uE000", "data/a-\uFFFF", "data/a-\uD800\uDC00", "data/b-1", "other/x"),
            10L
        );

        assertTrue(provider.supportsKeyRangeListing());
        assertTrue(provider.listsInKeyOrder());

        List<String> keys = new ArrayList<>();
        String token = null;
        do {
            ListingPage page = provider.listObjectsRangePage(DIR, "a-", true, "data/a-\uE000", "data/a-\uD83D\uDE00", 2, token);
            for (StorageEntry entry : page.entries()) {
                keys.add(entry.path().toString());
            }
            token = page.nextToken();
        } while (token != null);

        // UTF-8 order: U+E000 < U+FFFF < U+10000 < U+1F600. startAfter excludes U+E000; endInclusive includes U+1F600.
        assertEquals(List.of("s3://bucket/data/a-\uFFFF", "s3://bucket/data/a-\uD800\uDC00", "s3://bucket/data/a-\uD83D\uDE00"), keys);
        assertEquals(2, provider.rangeCalls());
    }

    public void testTokenBoundToExactRequestTuple() throws IOException {
        InMemoryRangeStorageProvider provider = new InMemoryRangeStorageProvider("s3", "bucket", 1);
        provider.putAll(List.of("data/k1", "data/k2", "data/k3"), 10L);
        ListingPage first = provider.listObjectsRangePage(DIR, "k", true, "data/k0", "data/k9", 1, null);
        assertNotNull(first.nextToken());
        expectThrows(
            IllegalArgumentException.class,
            () -> provider.listObjectsRangePage(DIR, "k", true, "data/k0", "data/k8", 1, first.nextToken())
        );
        expectThrows(
            IllegalArgumentException.class,
            () -> provider.listObjectsRangePage(DIR, "k", false, "data/k0", "data/k9", 1, first.nextToken())
        );
    }

    public void testNonRecursiveRangeListingOmitsNestedEntries() throws IOException {
        InMemoryRangeStorageProvider provider = new InMemoryRangeStorageProvider("s3", "bucket", 10);
        provider.putAll(List.of("data/a.parquet", "data/sub/b.parquet", "data/c.parquet"), 10L);
        ListingPage flat = provider.listObjectsRangePage(DIR, "", false, "data/a.parquet", null, 10, null);
        assertEquals(List.of("s3://bucket/data/c.parquet"), flat.entries().stream().map(e -> e.path().toString()).toList());
        ListingPage nested = provider.listObjectsRangePage(DIR, "", true, "data/a.parquet", null, 10, null);
        assertEquals(
            List.of("s3://bucket/data/c.parquet", "s3://bucket/data/sub/b.parquet"),
            nested.entries().stream().map(e -> e.path().toString()).toList()
        );
    }

    public void testIgnoreStartAfterThrowsKeyRangeUnsupportedException() {
        InMemoryRangeStorageProvider provider = new InMemoryRangeStorageProvider("s3", "bucket", 2);
        provider.putAll(List.of("data/k1", "data/k2", "data/k3"), 10L);
        provider.setIgnoreStartAfter(true);
        expectThrows(KeyRangeUnsupportedException.class, () -> provider.listObjectsRangePage(DIR, "k", true, "data/k2", null, 2, null));
    }
}
