/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.test;

import org.elasticsearch.compute.data.Page;
import org.elasticsearch.test.MapMatcher;
import org.hamcrest.Matcher;

import java.util.List;
import java.util.Map;

import static org.elasticsearch.test.MapMatcher.assertMap;
import static org.elasticsearch.test.MapMatcher.matchesMap;
import static org.hamcrest.Matchers.either;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;

public abstract class AsyncOperatorTestCase extends OperatorTestCase {
    @Override
    protected final void assertStatus(Map<String, Object> map, List<Page> input, List<Page> output) {
        var mapMatcher = matchesMap().entry("pages_received", input.size())
            .entry("pages_completed", input.size())
            .entry("process_nanos", nonNegativeIntOrLong());

        mapMatcher = extendStatusMatcher(mapMatcher, input, output);

        assertMap(map, mapMatcher);
    }

    /**
     * Matches a non-negative status value that went through xcontent. Parsing yields an
     * {@link Integer} when the value fits in an int and a {@link Long} otherwise, so timings
     * over ~2.1s of nanos arrive as {@link Long} on slow CI hosts.
     */
    @SuppressWarnings("unchecked")
    protected static Matcher<?> nonNegativeIntOrLong() {
        return either(greaterThanOrEqualTo(0)).or((Matcher<Integer>) (Matcher<?>) greaterThanOrEqualTo(0L));
    }

    protected MapMatcher extendStatusMatcher(MapMatcher mapMatcher, List<Page> input, List<Page> output) {
        return mapMatcher;
    }
}
