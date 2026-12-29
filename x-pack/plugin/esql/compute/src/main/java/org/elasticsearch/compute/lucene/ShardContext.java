/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene;

import org.apache.lucene.search.IndexSearcher;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.core.RefCounted;
import org.elasticsearch.index.mapper.BlockLoader;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.SourceLoader;
import org.elasticsearch.index.mapper.blockloader.BlockLoaderFunctionConfig;
import org.elasticsearch.index.search.stats.ShardSearchStats;
import org.elasticsearch.search.sort.SortAndFormats;
import org.elasticsearch.search.sort.SortBuilder;

import java.io.IOException;
import java.util.List;
import java.util.Optional;
import java.util.Set;

/**
 * Context of each shard we're operating against.
 */
public interface ShardContext extends RefCounted {
    /**
     * The index of this shard in the list of shards being processed.
     */
    int index();

    /**
     * Get {@link IndexSearcher} holding the actual data.
     */
    IndexSearcher searcher();

    /**
     * Build a "sort" configuration from an Elasticsearch style builder.
     */
    Optional<SortAndFormats> buildSort(List<SortBuilder<?>> sorts) throws IOException;

    /**
     * Like {@link #buildSort(List)}, but when {@code matchesAllDocs} is true the sort may use optimizations that are only
     * correct for a query that matches every document.
     */
    default Optional<SortAndFormats> buildSort(List<SortBuilder<?>> sorts, boolean matchesAllDocs) throws IOException {
        return buildSort(sorts);
    }

    /**
     * A "name" for the shard that you can look up against other APIs like
     * {@code _cat/shards}.
     */
    String shardIdentifier();

    /**
     * Build something to load source {@code _source}.
     */
    SourceLoader newSourceLoader(Set<String> sourcePaths);

    /**
     * Returns something to load values from this field into a {@link Block}.
     */
    BlockLoader blockLoader(
        String name,
        boolean asUnsupportedSource,
        MappedFieldType.FieldExtractPreference fieldExtractPreference,
        BlockLoaderFunctionConfig blockLoaderFunctionConfig,
        org.elasticsearch.index.mapper.blockloader.Warnings warnings,
        ByteSizeValue blockLoaderSizeOrdinals,
        ByteSizeValue blockLoaderSizeScript
    );

    /**
     * Returns the {@link MappedFieldType} for the given field name.
     * By default, this delegate to {@link org.elasticsearch.index.query.SearchExecutionContext#getFieldType(String)}
     */
    MappedFieldType fieldType(String name);

    ShardSearchStats stats();

    /**
     * Adds {@code delta} to the number of slices of this shard that are not read yet.
     */
    default void addUnfinishedSlices(int delta) {}

    /**
     * Like {@link #addUnfinishedSlices(int)}, for slices that read {@code windows}, bit {@code w} for window {@code w}, or 0 when
     * the segments of the shard need no split, see {@link ShardSearchStats#splitWindowOf}.
     */
    default void addUnfinishedSlices(int delta, long windows) {
        addUnfinishedSlices(delta);
    }

    /**
     * Counts {@code rows} the sources emitted from this shard, to charge the work shared by several shards in proportion to
     * their rows. The drivers that read this shard share its context, so this is called from several threads at once.
     */
    default void addRowsEmitted(long rows) {}

    /**
     * Whether this shard has the {@code _tsid} prefix partitions
     */
    default boolean canPartitionByTsidPrefix() {
        return false;
    }
}
