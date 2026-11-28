/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.wildcard.mapper;

import org.elasticsearch.index.mapper.AbstractColumnarOrderContractTestCase;
import org.elasticsearch.index.mapper.IndexingStrategy;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.xpack.wildcard.Wildcard;

import java.io.IOException;
import java.util.Collection;
import java.util.List;

public class WildcardColumnarOrderContractTests extends AbstractColumnarOrderContractTestCase {

    @Override
    protected Collection<? extends Plugin> getPlugins() {
        return List.of(new Wildcard());
    }

    public void testWildcardOrderKeptDocument() throws IOException {
        assertOrderKept(WildcardColumnarNullContractTests.wildcard(), IndexingStrategy.DOCUMENT);
    }

    public void testWildcardOrderKeptBatch() throws IOException {
        assertOrderKept(WildcardColumnarNullContractTests.wildcard(), IndexingStrategy.BATCH);
    }

    public void testWildcardDuplicatesKeptDocument() throws IOException {
        assertDuplicatesKept(WildcardColumnarNullContractTests.wildcard(), IndexingStrategy.DOCUMENT);
    }

    public void testWildcardDuplicatesKeptBatch() throws IOException {
        assertDuplicatesKept(WildcardColumnarNullContractTests.wildcard(), IndexingStrategy.BATCH);
    }

    public void testWildcardSequenceKeptDocument() throws IOException {
        assertSequenceKept(WildcardColumnarNullContractTests.wildcard(), IndexingStrategy.DOCUMENT);
    }

    public void testWildcardSequenceKeptAroundNullsDocument() throws IOException {
        assertSequenceKeptAroundNulls(WildcardColumnarNullContractTests.wildcard(), IndexingStrategy.DOCUMENT);
    }

    public void testWildcardSequenceKeptBatch() throws IOException {
        assertSequenceKept(WildcardColumnarNullContractTests.wildcard(), IndexingStrategy.BATCH);
    }

    public void testWildcardSequenceKeptAroundNullsBatch() throws IOException {
        assertSequenceKeptAroundNulls(WildcardColumnarNullContractTests.wildcard(), IndexingStrategy.BATCH);
    }
}
