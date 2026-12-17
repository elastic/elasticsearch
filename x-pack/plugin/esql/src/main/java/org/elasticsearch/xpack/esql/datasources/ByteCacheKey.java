/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.blobcache.shared.SharedBlobCacheService;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIdentity;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;

import java.util.Objects;

/**
 * Identifies one version of an object in the {@link DatasetByteCache}: the store and credentials it was read with, its path, its
 * length and the version the listing reported. A rewritten object has a new version and so a new key, which is what keeps the cache
 * from serving the bytes of an older version under a newer one.
 */
record ByteCacheKey(StorageIdentity storageIdentity, String path, long fileLength, String version)
    implements
        SharedBlobCacheService.KeyBase {

    /** The blob cache evicts and accounts per shard; dataset objects belong to none. */
    private static final ShardId NO_SHARD = new ShardId("_esql_dataset_cache", "_na_", 0);

    ByteCacheKey {
        Objects.requireNonNull(storageIdentity, "storageIdentity must not be null");
        Objects.requireNonNull(path, "path must not be null");
        Objects.requireNonNull(version, "version must not be null");
    }

    /**
     * The key for {@code object}, whose path is {@code path}, or {@code null} when the object cannot be cached: it reports no version,
     * or its length is not known without a request. The caller passes the path as a string so it can keep it across reads.
     */
    @Nullable
    static ByteCacheKey keyFor(StorageObject object, String path) {
        String version = object.version();
        long length = object.knownLength();
        if (version == null || length <= 0) {
            return null;
        }
        return new ByteCacheKey(object.storageIdentity(), path, length, version);
    }

    @Override
    public ShardId shardId() {
        return NO_SHARD;
    }
}
