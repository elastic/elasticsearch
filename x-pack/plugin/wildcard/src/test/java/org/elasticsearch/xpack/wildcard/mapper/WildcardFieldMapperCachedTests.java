/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.wildcard.mapper;

import org.junit.Before;

import java.util.function.Supplier;

/**
 * Runs every test of {@link WildcardFieldMapperTests}, including the randomized wildcard-field versus keyword-field
 * equivalence tests, with a {@link WildcardAutomatonCache} on the field types they build. The budget is either large
 * enough for everything or small enough to fill up and to skip entries as too large while the tests run.
 */
public class WildcardFieldMapperCachedTests extends WildcardFieldMapperTests {

    private WildcardAutomatonCache cache;

    @Before
    public void createAutomatonCache() {
        long maxBytes = randomBoolean() ? 64 << 20 : between(16 << 10, 256 << 10);
        cache = new WildcardAutomatonCache(maxBytes, 2 << 20);
    }

    @Override
    protected Supplier<WildcardAutomatonCache> automatonCache() {
        return () -> cache;
    }
}
