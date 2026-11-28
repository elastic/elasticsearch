/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.versionfield;

import org.apache.lucene.tests.util.LuceneTestCase;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.mapper.AbstractColumnarOrderContractTestCase;
import org.elasticsearch.index.mapper.IndexingStrategy;
import org.elasticsearch.plugins.Plugin;

import java.io.IOException;
import java.util.Collection;
import java.util.List;

public class VersionStringColumnarOrderContractTests extends AbstractColumnarOrderContractTestCase {

    // The reconstructed _source returns the values of a version field sorted and without a repeated value.
    private static final String NOT_PRESERVED = "https://github.com/elastic/elasticsearch/issues/166868";

    @Override
    protected Collection<? extends Plugin> getPlugins() {
        return List.of(new VersionFieldPlugin(Settings.EMPTY));
    }

    @LuceneTestCase.AwaitsFix(bugUrl = NOT_PRESERVED)
    public void testVersionOrderKeptDocument() throws IOException {
        assertOrderKept(VersionStringColumnarNullContractTests.version(), IndexingStrategy.DOCUMENT);
    }

    @LuceneTestCase.AwaitsFix(bugUrl = NOT_PRESERVED)
    public void testVersionOrderKeptBatch() throws IOException {
        assertOrderKept(VersionStringColumnarNullContractTests.version(), IndexingStrategy.BATCH);
    }

    @LuceneTestCase.AwaitsFix(bugUrl = NOT_PRESERVED)
    public void testVersionDuplicatesKeptDocument() throws IOException {
        assertDuplicatesKept(VersionStringColumnarNullContractTests.version(), IndexingStrategy.DOCUMENT);
    }

    @LuceneTestCase.AwaitsFix(bugUrl = NOT_PRESERVED)
    public void testVersionDuplicatesKeptBatch() throws IOException {
        assertDuplicatesKept(VersionStringColumnarNullContractTests.version(), IndexingStrategy.BATCH);
    }

    @LuceneTestCase.AwaitsFix(bugUrl = NOT_PRESERVED)
    public void testVersionSequenceKeptDocument() throws IOException {
        assertSequenceKept(VersionStringColumnarNullContractTests.version(), IndexingStrategy.DOCUMENT);
    }

    @LuceneTestCase.AwaitsFix(bugUrl = NOT_PRESERVED)
    public void testVersionSequenceKeptAroundNullsDocument() throws IOException {
        assertSequenceKeptAroundNulls(VersionStringColumnarNullContractTests.version(), IndexingStrategy.DOCUMENT);
    }

    @LuceneTestCase.AwaitsFix(bugUrl = NOT_PRESERVED)
    public void testVersionSequenceKeptBatch() throws IOException {
        assertSequenceKept(VersionStringColumnarNullContractTests.version(), IndexingStrategy.BATCH);
    }

    @LuceneTestCase.AwaitsFix(bugUrl = NOT_PRESERVED)
    public void testVersionSequenceKeptAroundNullsBatch() throws IOException {
        assertSequenceKeptAroundNulls(VersionStringColumnarNullContractTests.version(), IndexingStrategy.BATCH);
    }
}
