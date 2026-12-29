/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.datasources.spi.KeyRangeUnsupportedException;
import org.elasticsearch.xpack.esql.datasources.spi.StorageChildren;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Objects;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * In-memory {@link StorageProvider} backed by a {@link TreeMap} ordered by raw UTF-8 unsigned byte
 * comparison (independent of {@code Utf8KeyOrder} so tests exercise the real byte oracle).
 * Honours {@code namePrefix}, {@code recursive}, {@code maxKeys}, continuation tokens bound to
 * the originating request tuple, {@code startAfter}, and {@code endInclusive}, and provides an
 * {@link #setIgnoreStartAfter(boolean)} mode to deterministically exercise
 * {@link KeyRangeUnsupportedException} detection.
 */
public final class InMemoryRangeStorageProvider implements StorageProvider {

    private static final Comparator<String> UTF8_BYTE_COMPARATOR = (a, b) -> Arrays.compareUnsigned(
        a.getBytes(StandardCharsets.UTF_8),
        b.getBytes(StandardCharsets.UTF_8)
    );

    private final String scheme;
    private final String bucket;
    private final int defaultPageSize;
    private final NavigableMap<String, StorageEntry> entries = new TreeMap<>(UTF8_BYTE_COMPARATOR);
    private final AtomicInteger pageCalls = new AtomicInteger();
    private final AtomicInteger rangeCalls = new AtomicInteger();
    private volatile boolean ignoreStartAfter;

    public InMemoryRangeStorageProvider(String scheme, String bucket) {
        this(scheme, bucket, 1000);
    }

    public InMemoryRangeStorageProvider(String scheme, String bucket, int defaultPageSize) {
        this.scheme = scheme;
        this.bucket = bucket;
        this.defaultPageSize = defaultPageSize;
    }

    public void put(String key, long length) {
        entries.put(key, new StorageEntry(StoragePath.of(pathPrefix() + key), length, Instant.EPOCH));
    }

    public void putAll(Collection<String> keys, long length) {
        for (String key : keys) {
            put(key, length);
        }
    }

    public void setIgnoreStartAfter(boolean ignoreStartAfter) {
        this.ignoreStartAfter = ignoreStartAfter;
    }

    public int pageCalls() {
        return pageCalls.get();
    }

    public int rangeCalls() {
        return rangeCalls.get();
    }

    public void resetCounts() {
        pageCalls.set(0);
        rangeCalls.set(0);
    }

    private String pathPrefix() {
        return scheme + StoragePath.SCHEME_SEPARATOR + bucket + StoragePath.PATH_SEPARATOR;
    }

    private static String extractKey(StoragePath path) {
        String raw = path.path();
        return raw.startsWith(StoragePath.PATH_SEPARATOR) ? raw.substring(1) : raw;
    }

    private static String listingKeyPrefix(StoragePath dir, String namePrefix) {
        String prefix = extractKey(dir);
        if (prefix.isEmpty() == false && prefix.endsWith(StoragePath.PATH_SEPARATOR) == false) {
            prefix += StoragePath.PATH_SEPARATOR;
        }
        return prefix + namePrefix;
    }

    @Override
    public StorageObject newObject(StoragePath path) {
        throw new UnsupportedOperationException("InMemoryRangeStorageProvider is listing-only");
    }

    @Override
    public StorageObject newObject(StoragePath path, long length) {
        throw new UnsupportedOperationException("InMemoryRangeStorageProvider is listing-only");
    }

    @Override
    public StorageObject newObject(StoragePath path, long length, Instant lastModified) {
        throw new UnsupportedOperationException("InMemoryRangeStorageProvider is listing-only");
    }

    @Override
    public StorageIterator listObjects(StoragePath prefix, boolean recursive) {
        return listObjects(prefix, "", recursive);
    }

    @Override
    public StorageIterator listObjects(StoragePath directory, String namePrefix, boolean recursive) {
        String keyPrefix = listingKeyPrefix(directory, namePrefix);
        String dirPrefix = listingKeyPrefix(directory, "");
        List<StorageEntry> matched = new ArrayList<>();
        for (Map.Entry<String, StorageEntry> entry : entries.entrySet()) {
            String key = entry.getKey();
            if (key.startsWith(keyPrefix) == false) {
                continue;
            }
            if (recursive == false && key.indexOf('/', dirPrefix.length()) >= 0) {
                continue;
            }
            matched.add(entry.getValue());
        }
        Iterator<StorageEntry> it = matched.iterator();
        return new StorageIterator() {
            @Override
            public boolean hasNext() {
                return it.hasNext();
            }

            @Override
            public StorageEntry next() {
                return it.next();
            }

            @Override
            public void close() {}
        };
    }

    @Override
    public ListingPage listObjectsPage(StoragePath dir, String namePrefix, boolean recursive, @Nullable String token) {
        pageCalls.incrementAndGet();
        String keyPrefix = listingKeyPrefix(dir, namePrefix);
        String dirPrefix = listingKeyPrefix(dir, "");
        String expectedScope = "page|" + dir + "|" + namePrefix + "|" + recursive + "|";
        String resumeAfter = parseToken(expectedScope, token);
        NavigableMap<String, StorageEntry> tail = resumeAfter == null ? entries : entries.tailMap(resumeAfter, false);
        List<StorageEntry> page = new ArrayList<>(Math.min(defaultPageSize, tail.size()));
        String lastKey = null;
        boolean hasMore = false;
        for (Map.Entry<String, StorageEntry> entry : tail.entrySet()) {
            String key = entry.getKey();
            if (key.startsWith(keyPrefix) == false) {
                continue;
            }
            if (recursive == false && key.indexOf('/', dirPrefix.length()) >= 0) {
                continue;
            }
            if (page.size() >= defaultPageSize) {
                hasMore = true;
                break;
            }
            page.add(entry.getValue());
            lastKey = key;
        }
        return new ListingPage(page, hasMore ? expectedScope + lastKey : null);
    }

    @Override
    public boolean supportsKeyRangeListing() {
        return true;
    }

    @Override
    public ListingPage listObjectsRangePage(
        StoragePath dir,
        String namePrefix,
        boolean recursive,
        String startAfter,
        @Nullable String endInclusive,
        int maxKeys,
        @Nullable String token
    ) throws IOException {
        rangeCalls.incrementAndGet();
        String keyPrefix = listingKeyPrefix(dir, namePrefix);
        String dirPrefix = listingKeyPrefix(dir, "");
        String expectedScope = "range|"
            + dir
            + "|"
            + namePrefix
            + "|"
            + recursive
            + "|"
            + startAfter
            + "|"
            + Objects.toString(endInclusive, "")
            + "|";
        String resumeAfter = parseToken(expectedScope, token);
        int limit = maxKeys > 0 ? maxKeys : defaultPageSize;

        if (token == null && ignoreStartAfter) {
            for (String rawKey : entries.keySet()) {
                if (rawKey.startsWith(keyPrefix) == false) {
                    continue;
                }
                if (recursive == false && rawKey.indexOf('/', dirPrefix.length()) >= 0) {
                    continue;
                }
                if (UTF8_BYTE_COMPARATOR.compare(rawKey, startAfter) <= 0) {
                    throw new KeyRangeUnsupportedException(
                        "Object store ignored startAfter [" + startAfter + "] and returned key [" + rawKey + "]"
                    );
                }
                break;
            }
        }

        String lowerBound = resumeAfter != null ? resumeAfter : startAfter;
        NavigableMap<String, StorageEntry> tail = entries.tailMap(lowerBound, false);
        List<StorageEntry> page = new ArrayList<>(Math.min(limit, tail.size()));
        String lastKey = null;
        boolean hasMore = false;
        for (Map.Entry<String, StorageEntry> entry : tail.entrySet()) {
            String key = entry.getKey();
            if (endInclusive != null && UTF8_BYTE_COMPARATOR.compare(key, endInclusive) > 0) {
                break;
            }
            if (key.startsWith(keyPrefix) == false) {
                continue;
            }
            if (recursive == false && key.indexOf('/', dirPrefix.length()) >= 0) {
                continue;
            }
            if (page.size() >= limit) {
                hasMore = true;
                break;
            }
            page.add(entry.getValue());
            lastKey = key;
        }
        return new ListingPage(page, hasMore ? expectedScope + lastKey : null);
    }

    @Nullable
    private static String parseToken(String expectedScope, @Nullable String token) {
        if (token == null) {
            return null;
        }
        if (token.startsWith(expectedScope) == false) {
            throw new IllegalArgumentException("Token [" + token + "] does not match request scope [" + expectedScope + "]");
        }
        return token.substring(expectedScope.length());
    }

    @Override
    public StorageChildren listChildren(StoragePath prefix, int limit) {
        return null;
    }

    @Override
    public boolean exists(StoragePath path) {
        return entries.containsKey(extractKey(path));
    }

    @Override
    public List<String> supportedSchemes() {
        return List.of(scheme);
    }

    @Override
    public boolean listsInKeyOrder() {
        return true;
    }

    @Override
    public void close() {}
}
