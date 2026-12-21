/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.search.profile;

import org.elasticsearch.common.io.stream.Writeable.Reader;
import org.elasticsearch.search.profile.aggregation.AggregationProfileShardResult;
import org.elasticsearch.search.profile.aggregation.AggregationProfileShardResultTests;
import org.elasticsearch.search.profile.query.QueryProfileShardResult;
import org.elasticsearch.search.profile.query.QueryProfileShardResultTests;
import org.elasticsearch.test.AbstractWireSerializingTestCase;

import java.util.ArrayList;
import java.util.List;

public class SearchProfileQueryPhaseResultTests extends AbstractWireSerializingTestCase<SearchProfileQueryPhaseResult> {
    static SearchProfileQueryPhaseResult createTestItem() {
        List<QueryProfileShardResult> queryProfileResults = new ArrayList<>();
        int queryItems = rarely() ? 0 : randomIntBetween(1, 2);
        for (int q = 0; q < queryItems; q++) {
            queryProfileResults.add(QueryProfileShardResultTests.createTestItem());
        }
        AggregationProfileShardResult aggProfileShardResult = AggregationProfileShardResultTests.createTestItem(1);
        List<ProfileResult> rescoreProfileResults = new ArrayList<>();
        int rescoreItems = randomIntBetween(0, 2);
        for (int r = 0; r < rescoreItems; r++) {
            rescoreProfileResults.add(ProfileResultTests.createTestItem(2));
        }
        SearchProfileQueryPhaseResult searchProfileQueryPhaseResult = new SearchProfileQueryPhaseResult(
            queryProfileResults,
            aggProfileShardResult,
            rescoreProfileResults
        );
        if (randomBoolean()) {
            searchProfileQueryPhaseResult.setSearchProfileDfsPhaseResult(SearchProfileDfsPhaseResultTests.createTestItem());
        }
        return searchProfileQueryPhaseResult;
    }

    @Override
    protected SearchProfileQueryPhaseResult createTestInstance() {
        return createTestItem();
    }

    @Override
    protected SearchProfileQueryPhaseResult mutateInstance(SearchProfileQueryPhaseResult instance) {
        List<QueryProfileShardResult> queryProfileResults = new ArrayList<>(instance.getQueryProfileResults());
        AggregationProfileShardResult aggProfileShardResult = instance.getAggregationProfileResults();
        List<ProfileResult> rescoreProfileResults = new ArrayList<>(instance.getRescoreProfileResults());
        SearchProfileDfsPhaseResult dfsPhaseResult = instance.getSearchProfileDfsPhaseResult();
        switch (between(0, 3)) {
            case 0 -> {
                if (queryProfileResults.isEmpty() || randomBoolean()) {
                    queryProfileResults.add(QueryProfileShardResultTests.createTestItem());
                } else {
                    queryProfileResults.remove(randomIntBetween(0, queryProfileResults.size() - 1));
                }
            }
            case 1 -> aggProfileShardResult = randomValueOtherThan(
                aggProfileShardResult,
                () -> AggregationProfileShardResultTests.createTestItem(1)
            );
            case 2 -> {
                if (rescoreProfileResults.isEmpty() || randomBoolean()) {
                    rescoreProfileResults.add(ProfileResultTests.createTestItem(2));
                } else {
                    rescoreProfileResults.remove(randomIntBetween(0, rescoreProfileResults.size() - 1));
                }
            }
            case 3 -> dfsPhaseResult = dfsPhaseResult == null
                ? SearchProfileDfsPhaseResultTests.createTestItem()
                : randomValueOtherThan(dfsPhaseResult, () -> randomBoolean() ? null : SearchProfileDfsPhaseResultTests.createTestItem());
            default -> throw new AssertionError("Illegal randomisation branch");
        }
        SearchProfileQueryPhaseResult mutated = new SearchProfileQueryPhaseResult(
            queryProfileResults,
            aggProfileShardResult,
            rescoreProfileResults
        );
        mutated.setSearchProfileDfsPhaseResult(dfsPhaseResult);
        return mutated;
    }

    @Override
    protected Reader<SearchProfileQueryPhaseResult> instanceReader() {
        return SearchProfileQueryPhaseResult::new;
    }
}
