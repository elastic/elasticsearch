/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.wildcard.mapper;

import org.junit.After;
import org.junit.Before;

/**
 * Runs every test of {@link WildcardFieldMapperTests}, including the randomized wildcard-field versus keyword-field
 * equivalence tests, with the node-wide {@link WildcardAutomatonCache} enabled. The budget is either large enough for
 * everything or small enough to fill up and to skip entries as too large while the tests run.
 */
public class WildcardFieldMapperCachedTests extends WildcardFieldMapperTests {

    @Before
    public void enableNodeAutomatonCache() {
        long maxBytes = randomBoolean() ? 64 << 20 : between(16 << 10, 256 << 10);
        WildcardAutomatonCache.setNodeCache(new WildcardAutomatonCache(maxBytes, 2 << 20));
    }

    @After
    public void disableNodeAutomatonCache() {
        WildcardAutomatonCache.setNodeCache(null);
    }
}
