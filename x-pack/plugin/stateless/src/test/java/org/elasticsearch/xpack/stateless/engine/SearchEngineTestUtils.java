/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.engine;

public final class SearchEngineTestUtils {

    private SearchEngineTestUtils() {}

    public static PrimaryTermAndGeneration getCurrentPrimaryTermAndGeneration(SearchEngine searchEngine) {
        return searchEngine.getCurrentPrimaryTermAndGeneration();
    }

    public static boolean isReshardWarmingEnabled(SearchEngine searchEngine) {
        return searchEngine.isReshardWarmingEnabled();
    }
}
