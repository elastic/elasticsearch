/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.lance;

import org.elasticsearch.core.PathUtils;
import org.elasticsearch.core.SuppressForbidden;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;

import java.io.IOException;
import java.util.Map;

/** Selects the newest committed mainline manifest once on the coordinator. */
final class LanceSnapshots {
    static final String VERSION = "lance_version";

    private LanceSnapshots() {}

    static long requestedVersion(Map<String, Object> config) {
        Object value = config == null ? null : config.get(VERSION);
        if (value == null) {
            return 0;
        }
        try {
            String text = value.toString();
            long number = Long.parseLong(text);
            if (number > 0 && Long.toString(number).equals(text)) {
                return number;
            }
        } catch (NumberFormatException ignored) {}
        throw new IllegalArgumentException("[lance_version] must be a positive integer");
    }

    static StoragePath resolve(StoragePath resource, StorageProvider storage, Map<String, Object> config, Runnable checkCancelled)
        throws IOException {
        if (resource.isPattern() || resource.path().endsWith("/") == false) {
            throw new IOException("Register one Lance table directory ending in [/]");
        }
        long requested = requestedVersion(config);
        StoragePath versions = resource.appendPath("_versions");
        long latest = 0;
        StoragePath selected = null;
        try (var listing = storage.listObjects(versions, false)) {
            while (listing.hasNext()) {
                checkCancelled.run();
                StoragePath entry = listing.next().path();
                // Blob providers may return recursive prefix listings even when recursive=false.
                if (directChild(versions, entry) == false) {
                    continue;
                }
                // Build the result from the requested dataset, keeping the snapshot on the same storage origin.
                String name = entry.objectName();
                if (name.endsWith(".manifest") == false) {
                    continue;
                }
                long candidate = versionNumber(name);
                if (requested > 0 && candidate != requested) {
                    continue;
                }
                if (candidate > latest) {
                    selected = versions.appendPath(name);
                    latest = candidate;
                } else if (candidate > 0 && candidate == latest && selected.objectName().equals(name) == false) {
                    throw new IOException("Ambiguous Lance manifest version [" + latest + "]");
                }
            }
        }
        if (selected == null) {
            throw new IOException(
                requested == 0 ? "No committed Lance mainline manifest in _versions" : "Lance version [" + requested + "] not found"
            );
        }
        return selected;
    }

    /** Local listings canonicalize URI aliases, while object-store key components must remain literal. */
    @SuppressForbidden(reason = "Compare already authorized local listing paths without performing filesystem access")
    private static boolean directChild(StoragePath directory, StoragePath entry) {
        if (directory.scheme().equalsIgnoreCase("file")) {
            return entry.scheme().equalsIgnoreCase("file")
                && PathUtils.get(directory.localPath())
                    .toAbsolutePath()
                    .normalize()
                    .equals(PathUtils.get(entry.localPath()).toAbsolutePath().normalize().getParent());
        }
        return directory.equals(entry.parentDirectory());
    }

    static long version(StoragePath manifest) throws IOException {
        StoragePath directory = manifest.parentDirectory();
        long version = versionNumber(manifest.objectName());
        if (directory == null || "_versions".equals(directory.objectName()) == false || version <= 0) {
            throw new IOException("Lance requires an immutable _versions/<version>.manifest path");
        }
        return version;
    }

    private static long versionNumber(String name) {
        if (name.endsWith(".manifest") == false) {
            return 0;
        }
        String digits = name.substring(0, name.length() - ".manifest".length());
        if (digits.isEmpty() || digits.length() > 20 || digits.chars().anyMatch(c -> c < '0' || c > '9')) {
            return 0;
        }
        try {
            long value = Long.parseUnsignedLong(digits);
            // V2 names order versions newest first via zero-padded, inverted unsigned 64-bit values.
            return digits.length() == 20 ? ~value : value;
        } catch (NumberFormatException e) {
            return 0;
        }
    }
}
