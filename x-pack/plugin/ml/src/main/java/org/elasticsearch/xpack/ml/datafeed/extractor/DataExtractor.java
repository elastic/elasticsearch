/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.ml.datafeed.extractor;

import org.elasticsearch.xpack.core.ml.datafeed.SearchInterval;
import org.elasticsearch.xpack.ml.datafeed.LinkedClusterState;

import java.io.IOException;
import java.io.InputStream;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

public interface DataExtractor {

    /** One batch of extracted data. ES|QL extractors return the subtype {@code EsqlResult}, which also carries the row count. */
    interface Result {
        SearchInterval searchInterval();

        Optional<InputStream> data();

        List<LinkedClusterState> linkedClusterStates();
    }

    /** The result of every extractor that does not need to report anything beyond the data itself. */
    record DataResult(SearchInterval searchInterval, Optional<InputStream> data, List<LinkedClusterState> linkedClusterStates)
        implements
            Result {
        public DataResult {
            linkedClusterStates = List.copyOf(Objects.requireNonNull(linkedClusterStates));
        }
    }

    record DataSummary(Long earliestTime, Long latestTime, long totalHits) {
        public boolean hasData() {
            return earliestTime != null;
        }
    }

    DataSummary getSummary();

    /**
     * @return {@code true} if the search has not finished yet, or {@code false} otherwise
     */
    boolean hasNext();

    /**
     * Returns the next available extracted data. Note that it is possible for the
     * extracted data to be empty the last time this method can be called.
     * @return a result with the search interval and an optional input stream with the next available extracted data
     * @throws IOException if an error occurs while extracting the data
     */
    Result next() throws IOException;

    /**
     * @return {@code true} if the extractor has been cancelled, or {@code false} otherwise
     */
    boolean isCancelled();

    /**
     * Cancel the current search.
     */
    void cancel();

    /**
     * Cancels and immediately destroys the data extractor, releasing all its resources.
     */
    void destroy();

    /**
     * @return the end time to which this extractor will search
     */
    long getEndTime();

    /**
     * Returns the per-cluster states from the most recent search attempt, including from
     * failed attempts where the extractor threw rather than returning a {@link Result}.
     * Used by {@link org.elasticsearch.xpack.ml.datafeed.DatafeedJob} to update
     * {@link org.elasticsearch.xpack.ml.datafeed.CrossClusterSearchStats} even when
     * extraction fails due to skipped remote clusters.
     *
     * @return immutable list of cluster states; empty for local-only datafeeds or if no
     *         search has been attempted yet
     */
    default List<LinkedClusterState> getLinkedClusterStates() {
        return List.of();
    }

    /**
     * An interval in which a query was truncated, or empty if none was. The chunked extractor reports the smallest interval covering
     * every truncated chunk. The ES|QL windowed extractor reports only the first truncated window.
     */
    default Optional<SearchInterval> getIncompleteSearchInterval() {
        return Optional.empty();
    }
}
