/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.querysampling.capture;

import org.elasticsearch.core.Nullable;

import java.util.List;

/**
 * A kNN search copied out of the request so it can be processed off the search thread.
 *
 * @param indices        the concrete indices the search ran on, sorted: the capture resolves the index expressions of the request
 *                       (wildcards, aliases, date math, data streams) with the options of the request, so neither the expressions
 *                       nor the options need to be kept to search the same documents again
 * @param k              the {@code k} of the kNN search, which decides its quality, e.g. how many candidates are rescored
 * @param size           hits returned, which recall is measured on: the {@code k}, or fewer if the search asks for fewer hits
 * @param filters        the filters of the kNN search, as JSON: written on the search thread because the query builders belong to
 *                       the caller, who may change them after the search, while the capture is read later on another thread
 * @param opaqueId       the request's {@code X-Opaque-Id}; a diagnostic label that must never influence sampling
 */
public record CapturedQuery(
    String[] indices,
    String field,
    float[] queryVector,
    int k,
    int size,
    int numCandidates,
    @Nullable Float visitPercentage,
    @Nullable Float oversample,
    List<String> filters,
    @Nullable String opaqueId
) {}
