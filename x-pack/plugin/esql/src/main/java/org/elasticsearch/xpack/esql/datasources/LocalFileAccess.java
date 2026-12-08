/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.PathUtils;
import org.elasticsearch.core.SuppressForbidden;
import org.elasticsearch.xpack.esql.datasources.glob.GlobExpander;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;

import java.nio.file.Path;
import java.util.List;

/**
 * Enforces the {@code esql.external.local_allowed_paths} allowlist gate for {@code file://} external sources.
 *
 * <p>An empty allowlist (the default) disables local-disk access entirely — the list <em>is</em> the enable,
 * mirroring {@code path.repo} / {@code FsRepository}. When non-empty, a {@code file://} path is accepted only if
 * it normalizes to a location under one of the configured roots; {@code ..}-escape traversals and paths outside
 * every root are rejected.
 *
 * <p>Use {@link #create(Settings)} at node startup. The special singleton {@link #UNRESTRICTED} bypasses all
 * checks and is intended solely for test-only constructors.
 */
public class LocalFileAccess {

    /**
     * Error shown when a {@code file://} read is attempted but local-disk access is disabled (empty allowlist).
     * Shared between the coordinator-side check ({@link FileSourceFactory}) and the data-node-side check
     * ({@link StorageProviderRegistry}) so both paths report the same message.
     */
    public static final String LOCAL_DISK_DISABLED_MESSAGE = "local filesystem access via the [file] scheme is disabled; "
        + "set the [esql.external.local_allowed_paths] node setting to one or more allowed root paths to enable it";

    /**
     * Error shown when a {@code file://} path does not fall under any allowed root (including {@code ..}-escape
     * attempts). Follows the pattern of the analogous {@code FsRepository} message.
     */
    static final String PATH_OUTSIDE_ALLOWLIST_PREFIX =
        "location doesn't match any of the local paths specified by [esql.external.local_allowed_paths]: ";

    /**
     * Allow-all sentinel for test-only constructors in {@link StorageProviderRegistry}, {@link FileSourceFactory},
     * and {@link DataSourceModule}. Does not apply path confinement. Never use in production.
     */
    public static final LocalFileAccess UNRESTRICTED = new LocalFileAccess(true, new Path[0]) {
        @Override
        public void check(StoragePath path) { /* unrestricted */ }

        @Override
        public void check(String location) { /* unrestricted */ }

        @Override
        public StoragePath ensureAccessible(StoragePath path) {
            return path;
        }
    };

    private final boolean enabled;
    private final Path[] allowedRoots;

    private LocalFileAccess(boolean enabled, Path[] allowedRoots) {
        this.enabled = enabled;
        this.allowedRoots = allowedRoots;
    }

    /**
     * Builds a {@code LocalFileAccess} from the node's startup settings.
     * An empty {@link ExternalSourceSettings#LOCAL_ALLOWED_PATHS} list (the default) disables local-disk reads.
     */
    @SuppressForbidden(reason = "LocalFileAccess converts configured path strings to normalized absolute Path roots")
    public static LocalFileAccess create(Settings settings) {
        List<String> rawPaths = ExternalSourceSettings.LOCAL_ALLOWED_PATHS.get(settings);
        if (rawPaths.isEmpty()) {
            return new LocalFileAccess(false, new Path[0]);
        }
        Path[] roots = new Path[rawPaths.size()];
        for (int i = 0; i < rawPaths.size(); i++) {
            roots[i] = PathUtils.get(rawPaths.get(i)).toAbsolutePath().normalize();
        }
        return new LocalFileAccess(true, roots);
    }

    /** Returns {@code true} when local-disk reads are permitted (non-empty allowlist). */
    public boolean enabled() {
        return enabled;
    }

    /**
     * Validates that the given {@link StoragePath} is permitted.
     *
     * <p>No-op for non-{@code file} schemes. For {@code file://}:
     * <ul>
     *   <li>If disabled (empty allowlist): throws {@link IllegalArgumentException} with
     *       {@link #LOCAL_DISK_DISABLED_MESSAGE}.</li>
     *   <li>If enabled: resolves the path the way {@link #ensureAccessible} does, as the local provider opens it,
     *       and throws with the object name appended to {@link #PATH_OUTSIDE_ALLOWLIST_PREFIX} if that is outside every
     *       allowed root (including {@code ..}-escapes). Only the object name: query users may not know the location.</li>
     * </ul>
     *
     * @throws IllegalArgumentException if the path is rejected
     */
    @SuppressForbidden(reason = "resolves a file:// path to the Path the local storage provider opens")
    public void check(StoragePath path) {
        // A comma-separated multi-file listing (e.g. file:///a.csv,file:///b.csv) is not one filesystem path: parsing
        // the whole string as a single Path fails on filesystems that reject when a separator carries an embedded segment,
        // e.g. ':' on Windows.
        var segments = GlobExpander.commaSegments(path.toString());
        if (segments.size() > 1) {
            segments.stream().map(StoragePath::of).forEach(this::check);
            return;
        }
        if ("file".equalsIgnoreCase(path.scheme()) == false) {
            return;
        }
        if (enabled == false) {
            throw new IllegalArgumentException(LOCAL_DISK_DISABLED_MESSAGE);
        }
        // For a glob location (e.g. file:///dir/*.parquet) the raw path is not a valid filesystem path —
        // resolving it would throw InvalidPathException on filesystems that reject glob metacharacters
        // (notably the Windows mock FS used in tests). Mirror LocalStorageProvider.toFilePath and validate the
        // longest non-glob prefix directory instead. A ".." after the first glob character is not seen here; each path
        // the glob expands to is checked when it is opened (ensureAccessible).
        String localPath = path.isPattern() ? path.patternPrefix().localPath() : path.localPath();
        resolveUnderARoot(PathUtils.get(localPath), path);
    }

    /**
     * Returns the path a {@code file} storage provider should open, list or stat in place of {@code path}, or throws if
     * that is outside every allowed root. The provider must use the returned path: it is what was checked.
     *
     * <p>{@link #check(StoragePath)} validates a query location, which may be a comma list or a glob. This takes one
     * literal path, the one about to be opened. The check is lexical, like {@code path.repo}: {@code .} and {@code ..}
     * are resolved without consulting the filesystem, so a symbolic link inside a root is followed when the file is
     * opened. Non-{@code file} schemes are returned unchanged.
     *
     * <p>An absolute path without {@code ..} opens where it was checked, so it is returned as is. Any other path is
     * replaced by the checked one, and refused if that does not convert back to the same file: a scheme spelled other
     * than lowercase {@code file} (say {@code FILE://}) keeps a {@code \\} in the path, which on POSIX is part of a file
     * name, but {@link StoragePath#ofLocalPath} turns it into a separator.
     *
     * @throws IllegalArgumentException if local-disk access is disabled or the path is outside every allowed root
     */
    @SuppressForbidden(reason = "resolves a file:// path to the Path the local storage provider opens")
    public StoragePath ensureAccessible(StoragePath path) {
        if ("file".equalsIgnoreCase(path.scheme()) == false) {
            return path;
        }
        if (enabled == false) {
            throw new IllegalArgumentException(LOCAL_DISK_DISABLED_MESSAGE);
        }
        Path opened = PathUtils.get(path.localPath());
        Path resolved = resolveUnderARoot(opened, path);
        if (opened.isAbsolute() && hasParentSegment(opened) == false) {
            return path;
        }
        StoragePath checked = StoragePath.ofLocalPath(resolved);
        if (PathUtils.get(checked.localPath()).equals(resolved) == false) {
            throw new IllegalArgumentException(PATH_OUTSIDE_ALLOWLIST_PREFIX + path.objectName());
        }
        return checked;
    }

    /**
     * Resolves {@code opened} the way the local provider opens it, against the process directory and then normalized,
     * and returns it if that is under an allowed root. An empty path is refused, as the provider refuses it.
     */
    private Path resolveUnderARoot(Path opened, StoragePath path) {
        if (opened.toString().isEmpty()) {
            throw new IllegalArgumentException("Path cannot be empty for the [file] scheme");
        }
        Path resolved = opened.toAbsolutePath().normalize();
        for (Path root : allowedRoots) {
            if (resolved.startsWith(root)) {
                return resolved;
            }
        }
        throw new IllegalArgumentException(PATH_OUTSIDE_ALLOWLIST_PREFIX + path.objectName());
    }

    private static boolean hasParentSegment(Path path) {
        for (Path name : path) {
            if (name.toString().equals("..")) {
                return true;
            }
        }
        return false;
    }

    /**
     * Convenience overload that parses a raw location string and delegates to {@link #check(StoragePath)}.
     * {@code StoragePath} extracts the scheme, so any non-{@code file} scheme (and any {@code file} URI form,
     * including authority-less {@code file:/path}) is handled uniformly without relying on a literal prefix match.
     *
     * @throws IllegalArgumentException if the location is a {@code file://} path that is rejected
     */
    public void check(String location) {
        if (location != null) {
            check(StoragePath.of(location));
        }
    }
}
