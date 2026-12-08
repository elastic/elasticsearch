/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.reindex;

import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.action.support.ActiveShardCount;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.search.slice.SliceBuilder;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.test.AbstractXContentTestCase;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.ToXContent;

import static org.hamcrest.Matchers.anyOf;
import static org.hamcrest.Matchers.equalTo;

/**
 * Shared superclass for testing reindex and friends. In particular it makes sure to test the slice features.
 */
public abstract class AbstractBulkByPaginatedSearchRequestTestCase<R extends AbstractBulkByPaginatedSearchRequest<R> & ToXContent> extends
    AbstractXContentTestCase<R> {

    public void testForSlice() {
        R original = newRequest();
        extraRandomizationForSlice(original);
        original.setAbortOnVersionConflict(randomBoolean());
        original.setRefresh(randomBoolean());
        original.setTimeout(randomPositiveTimeValue());
        original.setWaitForActiveShards(
            randomFrom(ActiveShardCount.ALL, ActiveShardCount.NONE, ActiveShardCount.ONE, ActiveShardCount.DEFAULT)
        );
        original.setRetryBackoffInitialTime(randomPositiveTimeValue());
        original.setMaxRetries(between(0, 1000));
        original.setRequestsPerSecond(
            randomBoolean() ? Float.POSITIVE_INFINITY : randomValueOtherThanMany(r -> r < 0, ESTestCase::randomFloat)
        );
        if (randomBoolean()) {
            original.setMaxDocs(between(0, Integer.MAX_VALUE));
        }
        if (randomBoolean()) {
            original.setSourceIndicesForDescription(new String[] { "idx1", "idx2" });
        }
        original.setBulkMaxSize(BulkByPaginatedSearchWireSerializingTestUtils.randomBulkMaxSizeOrNull());

        // it's not important how many slices there are, we just need a number for forSlice
        int actualSlices = between(2, 1000);
        int activeSlices = between(1, actualSlices);
        int sliceId = between(0, actualSlices - 1);
        original.setSlices(randomBoolean() ? actualSlices : AbstractBulkByPaginatedSearchRequest.AUTO_SLICES);

        TaskId slicingTask = new TaskId(randomAlphaOfLength(5), randomLong());
        SearchRequest sliceRequest = new SearchRequest(original.getSearchRequest());
        SliceBuilder sliceBuilder = new SliceBuilder(sliceId, actualSlices);
        sliceRequest.source(sliceRequest.source().shallowCopy().slice(sliceBuilder));
        R forSliced = original.forSlice(slicingTask, sliceRequest, actualSlices, activeSlices);
        assertEquals(original.isAbortOnVersionConflict(), forSliced.isAbortOnVersionConflict());
        assertEquals(original.isRefresh(), forSliced.isRefresh());
        assertEquals(original.getTimeout(), forSliced.getTimeout());
        assertEquals(original.getWaitForActiveShards(), forSliced.getWaitForActiveShards());
        assertEquals(original.getRetryBackoffInitialTime(), forSliced.getRetryBackoffInitialTime());
        assertEquals(original.getMaxRetries(), forSliced.getMaxRetries());
        assertEquals(original.getBulkMaxSize(), forSliced.getBulkMaxSize());
        assertEquals("only the parent task should store results", false, forSliced.getShouldStoreResult());
        assertEquals("slice requests always have a single worker", 1, forSliced.getSlices());
        assertEquals(
            "requests_per_second is split between active slices",
            original.getRequestsPerSecond() / activeSlices,
            forSliced.getRequestsPerSecond(),
            Float.MIN_NORMAL
        );
        if (original.getMaxDocs() == AbstractBulkByPaginatedSearchRequest.MAX_DOCS_ALL_MATCHES) {
            assertEquals(
                "max_docs of MAX_DOCS_ALL_MATCHES is propagated to all children",
                AbstractBulkByPaginatedSearchRequest.MAX_DOCS_ALL_MATCHES,
                forSliced.getMaxDocs()
            );
        } else {
            assertThat(
                "max_docs is split evenly between all slices",
                forSliced.getMaxDocs(),
                anyOf(equalTo(original.getMaxDocs() / actualSlices), equalTo(original.getMaxDocs() / actualSlices + 1))
            );
        }
        assertEquals(slicingTask, forSliced.getParentTask());
        assertArrayEquals(
            "sourceIndicesForDescription should be copied to slice",
            original.getSourceIndicesForDescription(),
            forSliced.getSourceIndicesForDescription()
        );

        extraForSliceAssertions(original, forSliced);
    }

    public void testForSlice_maxDocsSumsCorrectly() {
        R original = newRequest();
        int originalMaxDocs = between(0, Integer.MAX_VALUE);
        original.setMaxDocs(originalMaxDocs);
        TaskId slicingTask = new TaskId(randomAlphaOfLength(5), randomLong());

        int actualSlices = between(2, 1000);
        int activeSlices = between(1, actualSlices);

        int maxDocsForSlices = 0;
        for (int sliceId = 0; sliceId < actualSlices; sliceId++) {
            SearchRequest sliceRequest = new SearchRequest(original.getSearchRequest());
            SliceBuilder sliceBuilder = new SliceBuilder(sliceId, actualSlices);
            sliceRequest.source(sliceRequest.source().shallowCopy().slice(sliceBuilder));
            R forSliced = original.forSlice(slicingTask, sliceRequest, actualSlices, activeSlices);
            maxDocsForSlices += forSliced.getMaxDocs();
        }
        assertThat("Sum of max docs over all slices equals original max docs", maxDocsForSlices, equalTo(originalMaxDocs));
    }

    /**
     * Assert every slice of a five way split gets the parent's full bulk_max_size rather than a share of it.
     */
    public void testForSliceCopiesBulkMaxSizeUndivided() {
        ByteSizeValue bulkMaxSize = BulkByPaginatedSearchWireSerializingTestUtils.randomBulkMaxSize();
        assertEverySliceHasBulkMaxSize(bulkMaxSize);
    }

    /**
     * Assert slices leave bulk_max_size unset when the parent has none.
     */
    public void testForSliceKeepsAbsentBulkMaxSizeAbsent() {
        assertEverySliceHasBulkMaxSize(null);
    }

    private void assertEverySliceHasBulkMaxSize(ByteSizeValue bulkMaxSize) {
        R original = newRequest();
        original.setBulkMaxSize(bulkMaxSize);
        TaskId slicingTask = new TaskId(randomAlphaOfLength(5), randomLong());
        int slices = 5;
        for (int sliceId = 0; sliceId < slices; sliceId++) {
            SearchRequest sliceRequest = new SearchRequest(original.getSearchRequest());
            sliceRequest.source(sliceRequest.source().shallowCopy().slice(new SliceBuilder(sliceId, slices)));
            R forSliced = original.forSlice(slicingTask, sliceRequest, slices, slices);
            assertEquals(bulkMaxSize, forSliced.getBulkMaxSize());
        }
    }

    protected abstract R newRequest();

    protected abstract void extraRandomizationForSlice(R original);

    protected abstract void extraForSliceAssertions(R original, R forSliced);
}
