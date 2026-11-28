/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.countedkeyword;

import org.elasticsearch.index.mapper.AbstractColumnarOrderContractTestCase;
import org.elasticsearch.index.mapper.IndexingStrategy;
import org.elasticsearch.plugins.Plugin;

import java.io.IOException;
import java.util.Collection;
import java.util.List;

public class CountedKeywordColumnarOrderContractTests extends AbstractColumnarOrderContractTestCase {

    // NOTE: counted_keyword keeps the count of each value and not their order, so its values come back sorted with the duplicates kept.
    // These tests assert that behavior, and the order contract of the other types does not apply to it.

    @Override
    protected Collection<? extends Plugin> getPlugins() {
        return List.of(new CountedKeywordMapperPlugin());
    }

    public void testCountedKeywordDuplicatesKeptDocument() throws IOException {
        assertDuplicatesKept(CountedKeywordColumnarNullContractTests.countedKeyword(), IndexingStrategy.DOCUMENT);
    }

    public void testCountedKeywordDuplicatesKeptBatch() throws IOException {
        assertDuplicatesKept(CountedKeywordColumnarNullContractTests.countedKeyword(), IndexingStrategy.BATCH);
    }

    public void testCountedKeywordValuesSortedDocument() throws IOException {
        assertSortedWithDuplicatesKept(CountedKeywordColumnarNullContractTests.countedKeyword(), IndexingStrategy.DOCUMENT, ALL);
    }

    public void testCountedKeywordValuesSortedBatch() throws IOException {
        assertSortedWithDuplicatesKept(CountedKeywordColumnarNullContractTests.countedKeyword(), IndexingStrategy.BATCH, ALL);
    }

    public void testCountedKeywordValuesSortedAroundNullsDocument() throws IOException {
        assertSortedWithDuplicatesKeptAroundNulls(CountedKeywordColumnarNullContractTests.countedKeyword(), IndexingStrategy.DOCUMENT);
    }

    public void testCountedKeywordValuesSortedAroundNullsBatch() throws IOException {
        assertSortedWithDuplicatesKeptAroundNulls(CountedKeywordColumnarNullContractTests.countedKeyword(), IndexingStrategy.BATCH);
    }
}
