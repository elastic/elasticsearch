/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper.annotatedtext;

import org.elasticsearch.index.mapper.AbstractColumnarOrderContractTestCase;
import org.elasticsearch.index.mapper.IndexingStrategy;
import org.elasticsearch.plugins.Plugin;

import java.io.IOException;
import java.util.Collection;
import java.util.List;

public class AnnotatedTextColumnarOrderContractTests extends AbstractColumnarOrderContractTestCase {

    @Override
    protected Collection<? extends Plugin> getPlugins() {
        return List.of(new AnnotatedTextPlugin());
    }

    public void testAnnotatedTextOrderKeptDocument() throws IOException {
        assertOrderKept(AnnotatedTextColumnarNullContractTests.annotatedText(), IndexingStrategy.DOCUMENT);
    }

    public void testAnnotatedTextOrderKeptBatch() throws IOException {
        assertOrderKept(AnnotatedTextColumnarNullContractTests.annotatedText(), IndexingStrategy.BATCH);
    }

    public void testAnnotatedTextDuplicatesKeptDocument() throws IOException {
        assertDuplicatesKept(AnnotatedTextColumnarNullContractTests.annotatedText(), IndexingStrategy.DOCUMENT);
    }

    public void testAnnotatedTextDuplicatesKeptBatch() throws IOException {
        assertDuplicatesKept(AnnotatedTextColumnarNullContractTests.annotatedText(), IndexingStrategy.BATCH);
    }

    public void testAnnotatedTextSequenceKeptDocument() throws IOException {
        assertSequenceKept(AnnotatedTextColumnarNullContractTests.annotatedText(), IndexingStrategy.DOCUMENT);
    }

    public void testAnnotatedTextSequenceKeptAroundNullsDocument() throws IOException {
        assertSequenceKeptAroundNulls(AnnotatedTextColumnarNullContractTests.annotatedText(), IndexingStrategy.DOCUMENT);
    }

    public void testAnnotatedTextSequenceKeptBatch() throws IOException {
        assertSequenceKept(AnnotatedTextColumnarNullContractTests.annotatedText(), IndexingStrategy.BATCH);
    }

    public void testAnnotatedTextSequenceKeptAroundNullsBatch() throws IOException {
        assertSequenceKeptAroundNulls(AnnotatedTextColumnarNullContractTests.annotatedText(), IndexingStrategy.BATCH);
    }
}
