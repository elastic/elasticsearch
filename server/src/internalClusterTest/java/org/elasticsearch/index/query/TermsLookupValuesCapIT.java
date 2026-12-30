/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.query;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.admin.indices.validate.query.ValidateQueryResponse;
import org.elasticsearch.action.search.MultiSearchResponse;
import org.elasticsearch.action.search.SearchType;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.indices.TermsLookup;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.test.ESIntegTestCase;
import org.junit.Before;

import java.util.ArrayList;
import java.util.List;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertHitCount;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.notNullValue;

/**
 * The {@code terms} lookups of a request resolve at most {@code index.max_terms_count} values together, every clause counting its own
 * values, on every API that resolves lookups on the coordinating node.
 */
public class TermsLookupValuesCapIT extends ESIntegTestCase {

    private static final String INDEX = "target";
    private static final String LOOKUP_INDEX = "lookups";
    private static final int MAX_TERMS_COUNT = 100;

    @Before
    public void setUpIndices() {
        assertAcked(
            prepareCreate(INDEX).setSettings(
                indexSettings(between(1, 3), 0).put(IndexSettings.MAX_TERMS_COUNT_SETTING.getKey(), MAX_TERMS_COUNT)
            ).setMapping("f", "type=keyword")
        );
        assertAcked(prepareCreate(LOOKUP_INDEX).setSettings(indexSettings(1, 0)));
        indexLookup("a", 60);
        indexLookup("b", 60);
        indexLookup("c", 40);
        indexLookup("over", MAX_TERMS_COUNT + 50);
        prepareIndex(INDEX).setId("1").setSource("f", "a-0").get();
        prepareIndex(INDEX).setId("2").setSource("f", "b-0").get();
        refresh(INDEX, LOOKUP_INDEX);
    }

    public void testLookupsWithinTheLimitAreResolved() {
        assertHitCount(prepareSearch(INDEX).setQuery(lookups("a")), 1L);
        // exactly at the limit together
        assertHitCount(prepareSearch(INDEX).setQuery(lookups("a", "c")), 1L);
    }

    public void testLookupsOverTheLimitTogetherFailTheSearch() {
        for (SearchType searchType : List.of(SearchType.QUERY_THEN_FETCH, SearchType.DFS_QUERY_THEN_FETCH)) {
            Exception e = expectThrows(
                Exception.class,
                () -> prepareSearch(INDEX).setSearchType(searchType).setQuery(lookups("a", "b")).get().decRef()
            );
            assertOverTheLimitTogether(e, 120);
        }
    }

    public void testIdenticalLookupsCountTheValuesOfEveryClause() {
        Exception e = expectThrows(Exception.class, () -> prepareSearch(INDEX).setQuery(lookups("a", "a")).get().decRef());
        assertOverTheLimitTogether(e, 120);
    }

    public void testSingleLookupOverTheLimitFailsTheSearch() {
        Exception e = expectThrows(Exception.class, () -> prepareSearch(INDEX).setQuery(lookups("over")).get().decRef());
        IllegalArgumentException iae = (IllegalArgumentException) ExceptionsHelper.unwrap(e, IllegalArgumentException.class);
        assertThat(iae, notNullValue());
        assertThat(iae.getMessage(), containsString("The number of terms [" + (MAX_TERMS_COUNT + 50) + "] used in the Terms Query"));
        assertEquals(RestStatus.BAD_REQUEST, ExceptionsHelper.status(e));
    }

    public void testEachSearchOfAMultiSearchCountsItsOwnLookups() {
        MultiSearchResponse response = client().prepareMultiSearch()
            .add(prepareSearch(INDEX).setQuery(lookups("a")))
            .add(prepareSearch(INDEX).setQuery(lookups("a", "b")))
            .add(prepareSearch(INDEX).setQuery(lookups("b")))
            .get();
        try {
            MultiSearchResponse.Item[] items = response.getResponses();
            assertFalse(items[0].isFailure());
            assertHitCount(items[0].getResponse(), 1L);
            assertTrue(items[1].isFailure());
            assertOverTheLimitTogether(items[1].getFailure(), 120);
            assertFalse(items[2].isFailure());
            assertHitCount(items[2].getResponse(), 1L);
        } finally {
            response.decRef();
        }
    }

    public void testExplainAndValidateCountTheLookupsTogether() {
        Exception e = expectThrows(Exception.class, () -> client().prepareExplain(INDEX, "1").setQuery(lookups("a", "b")).get());
        assertOverTheLimitTogether(e, 120);

        ValidateQueryResponse validate = indicesAdmin().prepareValidateQuery(INDEX).setQuery(lookups("a", "b")).get();
        assertFalse(validate.isValid());
        assertThat(validate.getQueryExplanation().get(0).getError(), containsString("fetched by the terms lookups of the request"));
    }

    /**
     * The limit is the largest {@code index.max_terms_count} across the target indices.
     */
    public void testTheLargestLimitOfTheTargetIndicesApplies() {
        String other = "other-target";
        assertAcked(
            prepareCreate(other).setSettings(indexSettings(1, 0).put(IndexSettings.MAX_TERMS_COUNT_SETTING.getKey(), 2 * MAX_TERMS_COUNT))
                .setMapping("f", "type=keyword")
        );
        assertHitCount(prepareSearch(INDEX, other).setQuery(lookups("a", "b")), 2L);
    }

    private static void assertOverTheLimitTogether(Exception e, long terms) {
        IllegalArgumentException iae = (IllegalArgumentException) ExceptionsHelper.unwrap(e, IllegalArgumentException.class);
        assertThat(e.toString(), iae, notNullValue());
        assertThat(
            iae.getMessage(),
            containsString(
                "The number of terms ["
                    + terms
                    + "] fetched by the terms lookups of the request has exceeded the allowed maximum of ["
                    + MAX_TERMS_COUNT
                    + "]"
            )
        );
        assertEquals(RestStatus.BAD_REQUEST, ExceptionsHelper.status(e));
    }

    private static BoolQueryBuilder lookups(String... ids) {
        BoolQueryBuilder query = QueryBuilders.boolQuery();
        for (String id : ids) {
            query.should(QueryBuilders.termsLookupQuery("f", new TermsLookup(LOOKUP_INDEX, id, "values")));
        }
        return query;
    }

    private static void indexLookup(String id, int values) {
        List<String> terms = new ArrayList<>(values);
        for (int i = 0; i < values; i++) {
            terms.add(id + "-" + i);
        }
        prepareIndex(LOOKUP_INDEX).setId(id).setSource("values", terms).get();
    }
}
