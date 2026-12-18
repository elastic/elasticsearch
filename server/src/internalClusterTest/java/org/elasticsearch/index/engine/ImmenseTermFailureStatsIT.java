/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.engine;

import org.apache.lucene.index.IndexWriter;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.index.shard.IndexingStats;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.test.ESSingleNodeTestCase;
import org.elasticsearch.xcontent.XContentType;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.hamcrest.Matchers.equalTo;

/**
 * A term over Lucene's length limit fails inside the {@code IndexWriter}. It is a document failure, so it is counted apart from the
 * other index failures, as the client caused it.
 */
public class ImmenseTermFailureStatsIT extends ESSingleNodeTestCase {

    public void testImmenseTermFailureIsCountedSeparately() {
        assertAcked(indicesAdmin().prepareCreate("test").setMapping("""
            { "properties": { "f": { "type": "text", "analyzer": "keyword" } } }"""));

        final String immense = randomAlphanumericOfLength(IndexWriter.MAX_TERM_LENGTH + between(1, 100));
        final BulkResponse response = client().prepareBulk()
            .add(new IndexRequest("test").id("ok").source("{\"f\":\"fine\"}", XContentType.JSON))
            .add(new IndexRequest("test").id("immense").source("{\"f\":\"" + immense + "\"}", XContentType.JSON))
            .get();

        assertFalse(response.getItems()[0].isFailed());
        assertTrue(response.getItems()[1].isFailed());
        assertThat(response.getItems()[1].getFailure().getStatus(), equalTo(RestStatus.BAD_REQUEST));

        final IndexingStats.Stats stats = indicesAdmin().prepareStats("test")
            .setIndexing(true)
            .get()
            .getPrimaries()
            .getIndexing()
            .getTotal();
        assertThat(stats.getIndexCount(), equalTo(1L));
        assertThat(stats.getIndexFailedCount(), equalTo(1L));
        assertThat(stats.getIndexFailedDueToImmenseTermCount(), equalTo(1L));
        assertThat(stats.getIndexFailedDueToTooManyDocsCount(), equalTo(0L));
        assertThat(stats.getIndexFailedDueToVersionConflictCount(), equalTo(0L));
    }
}
