/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.datasources.StorageEntry;
import org.elasticsearch.xpack.esql.datasources.StorageIterator;

import java.io.Closeable;
import java.io.IOException;
import java.time.Instant;
import java.util.List;

/**
 * Abstraction for accessing objects in external storage systems.
 * Implementations handle specific protocols (HTTP, S3, GCS, local, etc.).
 * This is a read-only interface focused on ESQL's needs for querying external data.
 */
public interface StorageProvider extends Closeable {

    /** Creates a StorageObject for reading. The path must be a valid object path. */
    StorageObject newObject(StoragePath path);

    /** Creates a StorageObject with pre-known length (avoids HEAD request for remote objects). */
    StorageObject newObject(StoragePath path, long length);

    /** Creates a StorageObject with pre-known length and modification time. */
    StorageObject newObject(StoragePath path, long length, Instant lastModified);

    /**
     * Creates a StorageObject whose version is already known from a listing or a probe, so that its first read is
     * conditional on that version and its footer is cached under it. A provider that cannot condition on a version
     * ignores it, and the object is then not footer-cached. Decorators must forward this overload, or the version
     * is lost before it reaches the footer key.
     */
    default StorageObject newObject(StoragePath path, long length, @Nullable Instant lastModified, @Nullable String version) {
        return newObject(path, length, lastModified);
    }

    /**
     * Lists objects under a prefix. For blob storage, lists all objects with the given prefix.
     * Returns an iterator to support lazy loading of large directories.
     *
     * @param prefix the prefix path to list under
     * @param recursive if true, recurse into subdirectories; if false, list only immediate children
     */
    StorageIterator listObjects(StoragePath prefix, boolean recursive) throws IOException;

    /**
     * As {@link #listObjects(StoragePath, boolean)}, but may return only objects whose name under {@code directory}
     * begins with {@code namePrefix}.
     * <p>
     * A separate method rather than a wider contract on the two-argument form, because that form is also handed real
     * directories by the partition walk and the prefix fan-out, and every shipped provider treats its argument as
     * one: the blob stores append a separator when it lacks one, and the local provider refuses a path that is not a
     * directory. So a caller cannot narrow a listing by lengthening the path it passes — hence this.
     * <p>
     * The default is correct and merely wide: it lists the directory and leaves the caller's own matcher to drop what
     * the name prefix would have. A provider over a flat namespace should override it, because there the narrowing is
     * free — the prefix is what the store indexes on — and the caller filters either way, so an override changes how
     * many keys cross the wire and never which files a query sees.
     */
    default StorageIterator listObjects(StoragePath directory, String namePrefix, boolean recursive) throws IOException {
        return listObjects(directory, recursive);
    }

    /**
     * One LIST call: the entries that call returned, plus a token for the next page.
     * {@code nextToken} is {@code null} when this is the last page. The token is valid only with the
     * same {@code dir}, {@code namePrefix}, {@code recursive}, and provider config that produced it.
     * Callers must not stitch a token from one listing onto another.
     */
    record ListingPage(List<StorageEntry> entries, @Nullable String nextToken) {
        public ListingPage {
            entries = List.copyOf(entries);
        }
    }

    /**
     * Lists one page of objects under {@code dir}. Implementations that support paging return a
     * {@link ListingPage} from a single LIST; the default returns {@code null}, which means the
     * caller must fall back to {@link #listObjects}.
     * <p>
     * The call is idempotent for a given token: repeating it with the same {@code dir},
     * {@code namePrefix}, {@code recursive}, token, and provider config yields the same page. A
     * token is not portable across those parameters. {@code token} is {@code null} for the first
     * page.
     */
    default ListingPage listObjectsPage(StoragePath dir, String namePrefix, boolean recursive, @Nullable String token) throws IOException {
        return null;
    }

    /**
     * Whether this provider implements {@link #listObjectsRangePage}. Returns {@code false} by
     * default; providers supporting key-range listing override this to {@code true}.
     */
    default boolean supportsKeyRangeListing() {
        return false;
    }

    /**
     * Lists one page of objects under {@code dir} matching {@code namePrefix} strictly after
     * {@code startAfter} (exclusive, UTF-8 byte order via {@link Utf8KeyOrder}) and at most
     * {@code endInclusive} (inclusive, nullable = unbounded), up to {@code maxKeys} entries
     * ({@code <= 0} uses provider default). When {@code recursive} is {@code false}, providers that
     * distinguish subdirectories omit nested entries, matching {@link #listObjectsPage}. Returns
     * {@code null} if unsupported.
     *
     * <p>{@code startAfter} and {@code endInclusive} are full bucket-relative object keys (including
     * {@code dir} and {@code namePrefix}). When {@code endInclusive} is non-null and less than or
     * equal to {@code startAfter} in UTF-8 byte order, implementations return an empty page with a
     * {@code null} continuation token without issuing a remote list request.
     *
     * <p>A returned continuation token is valid ONLY for the identical
     * {@code (dir, namePrefix, recursive, startAfter, endInclusive)} tuple and must NEVER enter
     * {@code PrefixListingEntry} chains.
     *
     * @throws KeyRangeUnsupportedException if the remote store ignores {@code startAfter} or rejects it
     */
    @Nullable
    default ListingPage listObjectsRangePage(
        StoragePath dir,
        String namePrefix,
        boolean recursive,
        String startAfter,
        @Nullable String endInclusive,
        int maxKeys,
        @Nullable String token
    ) throws IOException {
        return null;
    }

    /**
     * Lists the immediate children of a directory-like prefix, distinguishing subdirectories from
     * objects — for blob storage, a delimiter listing whose common prefixes are the subdirectories.
     * This lets a partition-aware caller skip whole subtrees; see {@link StorageChildren}.
     *
     * <p>Returning {@code null} means "fall back to {@link #listObjects}", legitimate when the
     * provider cannot enumerate directories (e.g. plain HTTP) or the directory holds more than
     * {@code limit} children — the result is fully materialized, so implementations must stop rather
     * than buffer without bound. Deliberately not a default method: forgetting to implement (or
     * delegate) it would silently disable partition-pruned listing, so each implementation states
     * its choice.
     */
    StorageChildren listChildren(StoragePath prefix, int limit) throws IOException;

    /** Checks if an object exists at the given path. */
    boolean exists(StoragePath path) throws IOException;

    /**
     * The object's length and modification time, for a caller that wants those two values and will not read the
     * object. The default asks for a handle and reads both values from it.
     * <p>
     * A provider whose store answers metadata without transferring the object overrides it; S3 does.
     * <p>
     * A decorator forwards this to its delegate. The default resolves through {@code this.newObject}, so a
     * decorator that inherits it takes the delegate's handle path rather than the delegate's override.
     */
    default StorageEntry objectMetadata(StoragePath path) throws IOException {
        StorageObject object = newObject(path);
        return new StorageEntry(path, object.length(), object.lastModified(), object.probedVersion());
    }

    /** Returns the URI schemes this provider handles (e.g., ["http", "https"]). */
    List<String> supportedSchemes();

    /**
     * Whether this provider's objects have reliable last-modified timestamps suitable
     * for mtime-based cache invalidation. Returns {@code true} by default.
     * Providers serving dynamic content (e.g. HTTP URLs) should return {@code false}
     * so the schema cache is bypassed and metadata is resolved fresh on every query.
     */
    default boolean supportsStableMetadata() {
        return true;
    }

    /**
     * Whether this provider's {@link #listObjects} and {@link #listChildren} results arrive in
     * lexicographic key order. When {@code true}, concatenating the per-child listings produced by
     * a prefix fan-out — each prefix's entries in their own lexicographic span — reproduces the
     * order of a single flat listing, so the fan-out result is deterministic and matches the serial
     * path entry for entry. Returns {@code false} by default; providers whose listing order is
     * unspecified or filesystem-dependent must not override this.
     */
    default boolean listsInKeyOrder() {
        return false;
    }

    /**
     * Whether continuation tokens returned by {@link #listObjectsPage} remain valid across separate
     * provider leases up to the listing cache TTL so a cached prefix can resume live in a later
     * query. Returns {@code false} by default; providers whose opaque tokens can be reused across
     * requests and leases override this to {@code true}.
     */
    default boolean supportsDurableContinuation() {
        return false;
    }
}
