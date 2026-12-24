/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.ml.datafeed.extractor.esql;

import org.elasticsearch.xpack.core.ml.datafeed.SearchInterval;
import org.elasticsearch.xpack.ml.datafeed.LinkedClusterState;
import org.elasticsearch.xpack.ml.datafeed.extractor.DataExtractor;

import java.io.InputStream;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * The result of one ES|QL extraction. {@code rowCount} is the number of rows written to {@code data}, which the windowed extractor
 * compares with the injected row limit to detect a truncated window.
 */
public record EsqlResult(
    SearchInterval searchInterval,
    Optional<InputStream> data,
    List<LinkedClusterState> linkedClusterStates,
    long rowCount,
    Map<Long, DataExtractor.DocCounts> docCounts
) implements DataExtractor.Result {
    public EsqlResult {
        linkedClusterStates = List.copyOf(Objects.requireNonNull(linkedClusterStates));
    }

    public EsqlResult(
        SearchInterval searchInterval,
        Optional<InputStream> data,
        List<LinkedClusterState> linkedClusterStates,
        long rowCount
    ) {
        this(searchInterval, data, linkedClusterStates, rowCount, Map.of());
    }
}
