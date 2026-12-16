/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.versionfield;

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.mapper.AbstractColumnarContractTestCase;
import org.elasticsearch.index.mapper.IndexingStrategy;
import org.elasticsearch.plugins.Plugin;

import java.io.IOException;
import java.util.Collection;
import java.util.List;

public class VersionStringColumnarOrderContractTests extends AbstractColumnarContractTestCase {

    @Override
    protected Collection<? extends Plugin> getPlugins() {
        return List.of(new VersionFieldPlugin(Settings.EMPTY));
    }

    public void testVersionOrderKeptDocument() throws IOException {
        assertOrderKept(VersionStringColumnarNullContractTests.version(), IndexingStrategy.DOCUMENT);
    }

    public void testVersionOrderKeptBatch() throws IOException {
        assertOrderKept(VersionStringColumnarNullContractTests.version(), IndexingStrategy.BATCH);
    }

    public void testVersionDuplicatesKeptDocument() throws IOException {
        assertDuplicatesKept(VersionStringColumnarNullContractTests.version(), IndexingStrategy.DOCUMENT);
    }

    public void testVersionDuplicatesKeptBatch() throws IOException {
        assertDuplicatesKept(VersionStringColumnarNullContractTests.version(), IndexingStrategy.BATCH);
    }

    public void testVersionSequenceKeptDocument() throws IOException {
        assertSequenceKept(VersionStringColumnarNullContractTests.version(), IndexingStrategy.DOCUMENT);
    }

    public void testVersionSequenceKeptAroundNullsDocument() throws IOException {
        assertSequenceKeptAroundNulls(VersionStringColumnarNullContractTests.version(), IndexingStrategy.DOCUMENT);
    }

    public void testVersionSequenceKeptBatch() throws IOException {
        assertSequenceKept(VersionStringColumnarNullContractTests.version(), IndexingStrategy.BATCH);
    }

    public void testVersionSequenceKeptAroundNullsBatch() throws IOException {
        assertSequenceKeptAroundNulls(VersionStringColumnarNullContractTests.version(), IndexingStrategy.BATCH);
    }
}
