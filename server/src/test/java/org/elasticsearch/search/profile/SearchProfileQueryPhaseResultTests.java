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
        SearchProfileDfsPhaseResult dfsProfile = instance.getSearchProfileDfsPhaseResult();
        List<QueryProfileShardResult> queryProfiles = instance.getQueryProfileResults();
        AggregationProfileShardResult aggregationProfile = instance.getAggregationProfileResults();
        List<ProfileResult> rescoreProfiles = instance.getRescoreProfileResults();
        switch (between(0, 3)) {
            case 0 -> dfsProfile = dfsProfile == null ? new SearchProfileDfsPhaseResult(null, null) : null;
            case 1 -> queryProfiles = queryProfiles.isEmpty() ? List.of(QueryProfileShardResultTests.createTestItem()) : List.of();
            case 2 -> aggregationProfile = randomValueOtherThan(
                aggregationProfile,
                () -> AggregationProfileShardResultTests.createTestItem(1)
            );
            case 3 -> rescoreProfiles = rescoreProfiles.isEmpty() ? List.of(ProfileResultTests.createTestItem(2)) : List.of();
            default -> throw new AssertionError("unreachable");
        }
        SearchProfileQueryPhaseResult mutated = new SearchProfileQueryPhaseResult(queryProfiles, aggregationProfile, rescoreProfiles);
        mutated.setSearchProfileDfsPhaseResult(dfsProfile);
        return mutated;
    }

    @Override
    protected Reader<SearchProfileQueryPhaseResult> instanceReader() {
        return SearchProfileQueryPhaseResult::new;
    }
}
