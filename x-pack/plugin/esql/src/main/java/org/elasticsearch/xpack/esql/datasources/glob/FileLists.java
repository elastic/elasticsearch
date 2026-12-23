/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.glob;

import org.elasticsearch.xpack.esql.datasources.StorageEntry;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Factory helpers for constructing {@link FileList} views outside {@code datasources.glob}.
 */
public final class FileLists {

    private FileLists() {}

    /**
     * Returns a resolved, non-truncated {@link FileList} containing only the entries at {@code indices}
     * from {@code source}. Returns {@link FileList#EMPTY} when {@code indices} is empty.
     */
    public static FileList subset(FileList source, int[] indices) {
        Objects.requireNonNull(source, "source must not be null");
        if (indices == null || indices.length == 0) {
            return FileList.EMPTY;
        }
        List<StorageEntry> selected = new ArrayList<>(indices.length);
        for (int index : indices) {
            selected.add(
                new StorageEntry(
                    source.path(index),
                    source.size(index),
                    Instant.ofEpochMilli(source.lastModifiedMillis(index)),
                    source.version(index)
                )
            );
        }
        String pattern = source.originalPattern();
        if (pattern == null) {
            pattern = selected.get(0).path().toString();
        }
        return new GenericFileList(selected, pattern, null, List.of(), false, false);
    }
}
