/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.search.query;

import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.search.TotalHits;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.OriginalIndicesTests;
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.common.UUIDs;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.lucene.search.TopDocsAndMaxScore;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.search.DocValueFormat;
import org.elasticsearch.search.SearchModule;
import org.elasticsearch.search.SearchShardTarget;
import org.elasticsearch.search.aggregations.InternalAggregations;
import org.elasticsearch.search.aggregations.InternalAggregationsTests;
import org.elasticsearch.search.internal.AliasFilter;
import org.elasticsearch.search.internal.ShardSearchContextId;
import org.elasticsearch.search.internal.ShardSearchRequest;
import org.elasticsearch.search.rank.RankDoc;
import org.elasticsearch.search.rank.RankShardResult;
import org.elasticsearch.search.rank.TestRankBuilder;
import org.elasticsearch.search.rank.TestRankShardResult;
import org.elasticsearch.search.suggest.SuggestTests;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.TransportVersionUtils;

import java.util.ArrayList;
import java.util.List;

import static java.util.Collections.emptyList;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.nullValue;

public class QuerySearchResultTests extends ESTestCase {

    private final NamedWriteableRegistry namedWriteableRegistry;

    public QuerySearchResultTests() {
        SearchModule searchModule = new SearchModule(Settings.EMPTY, emptyList());
        List<NamedWriteableRegistry.Entry> namedWriteables = new ArrayList<>(searchModule.getNamedWriteables());
        namedWriteables.add(new NamedWriteableRegistry.Entry(RankShardResult.class, TestRankBuilder.NAME, TestRankShardResult::new));
        this.namedWriteableRegistry = new NamedWriteableRegistry(namedWriteables);
    }

    private static QuerySearchResult createTestInstance() throws Exception {
        ShardId shardId = new ShardId("index", "uuid", randomInt());
        SearchRequest searchRequest = new SearchRequest().allowPartialSearchResults(randomBoolean());
        ShardSearchRequest shardSearchRequest = new ShardSearchRequest(
            OriginalIndicesTests.randomOriginalIndices(),
            searchRequest,
            shardId,
            0,
            1,
            AliasFilter.EMPTY,
            1.0f,
            randomNonNegativeLong(),
            null
        );
        QuerySearchResult result = new QuerySearchResult(
            new ShardSearchContextId(UUIDs.base64UUID(), randomLong()),
            new SearchShardTarget("node", shardId, null),
            shardSearchRequest
        );
        if (randomBoolean()) {
            result.terminatedEarly(randomBoolean());
        }
        TopDocs topDocs = new TopDocs(new TotalHits(randomLongBetween(0, Long.MAX_VALUE), TotalHits.Relation.EQUAL_TO), new ScoreDoc[0]);
        result.topDocs(new TopDocsAndMaxScore(topDocs, randomBoolean() ? Float.NaN : randomFloat()), new DocValueFormat[0]);
        result.size(randomInt());
        result.from(randomInt());
        if (randomBoolean()) {
            int queryCount = randomIntBetween(2, 4);
            RankDoc[] docs = new RankDoc[randomIntBetween(5, 20)];
            for (int di = 0; di < docs.length; ++di) {
                docs[di] = new RankDoc(di, -1, queryCount);
            }
            result.setRankShardResult(new TestRankShardResult(docs));
        }
        if (randomBoolean()) {
            result.suggest(SuggestTests.createTestItem());
        }
        if (randomBoolean()) {
            result.aggregations(InternalAggregationsTests.createTestInstance());
        }
        return result;
    }

    public void testSerialization() throws Exception {
        QuerySearchResult querySearchResult = createTestInstance();
        try {
            boolean delayed = randomBoolean();
            QuerySearchResult deserialized = copyWriteable(
                querySearchResult,
                namedWriteableRegistry,
                delayed ? in -> new QuerySearchResult(in, true) : QuerySearchResult::new,
                TransportVersion.current()
            );
            try {
                assertEquals(querySearchResult.getContextId().getId(), deserialized.getContextId().getId());
                assertNull(deserialized.getSearchShardTarget());
                assertEquals(querySearchResult.topDocs().maxScore, deserialized.topDocs().maxScore, 0f);
                assertEquals(querySearchResult.topDocs().topDocs.totalHits, deserialized.topDocs().topDocs.totalHits);
                assertEquals(querySearchResult.from(), deserialized.from());
                assertEquals(querySearchResult.size(), deserialized.size());
                assertEquals(querySearchResult.hasAggs(), deserialized.hasAggs());
                if (deserialized.hasAggs()) {
                    assertThat(deserialized.aggregations().isSerialized(), is(delayed));
                    InternalAggregations aggs = querySearchResult.getAggs().expand();
                    querySearchResult.releaseAggs();
                    InternalAggregations deserializedAggs = deserialized.getAggs().expand();
                    deserialized.releaseAggs();
                    assertEquals(aggs.asList(), deserializedAggs.asList());
                    assertThat(deserialized.aggregations(), is(nullValue()));
                }
                assertEquals(querySearchResult.terminatedEarly(), deserialized.terminatedEarly());
            } finally {
                deserialized.decRef();
            }
        } finally {
            querySearchResult.decRef();
        }
    }

    public void testNullResponse() throws Exception {
        QuerySearchResult querySearchResult = QuerySearchResult.nullInstance();
        QuerySearchResult deserialized = copyWriteable(
            querySearchResult,
            namedWriteableRegistry,
            QuerySearchResult::new,
            TransportVersion.current()
        );
        assertEquals(querySearchResult.isNull(), deserialized.isNull());
    }

    public void testShardSearchRequestOmittedFromResultWhenSkipFlagEnabled() throws Exception {
        ShardId shardId = new ShardId("index", "uuid", 0);
        SearchRequest searchRequest = new SearchRequest().allowPartialSearchResults(true);
        TopDocs topDocs = new TopDocs(new TotalHits(0, TotalHits.Relation.EQUAL_TO), new ScoreDoc[0]);

        // enableShardResultsSkipRequest=true: the request must NOT be stored in the result and therefore not serialized
        ShardSearchRequest skipRequest = new ShardSearchRequest(
            OriginalIndicesTests.randomOriginalIndices(),
            searchRequest,
            shardId,
            0,
            1,
            AliasFilter.EMPTY,
            1.0f,
            randomNonNegativeLong(),
            null,
            null,
            null,
            true
        );
        QuerySearchResult resultWithSkip = minimalResult(shardId, skipRequest, topDocs);

        // enableShardResultsSkipRequest=false (old data node or old coordinator): SSR must be stored and serialized
        ShardSearchRequest noSkipRequest = new ShardSearchRequest(
            OriginalIndicesTests.randomOriginalIndices(),
            searchRequest,
            shardId,
            0,
            1,
            AliasFilter.EMPTY,
            1.0f,
            randomNonNegativeLong(),
            null,
            null,
            null,
            false
        );
        QuerySearchResult resultWithoutSkip = minimalResult(shardId, noSkipRequest, topDocs);

        try {
            BytesStreamOutput outWithSkip = new BytesStreamOutput();
            resultWithSkip.writeTo(outWithSkip);

            BytesStreamOutput outWithoutSkip = new BytesStreamOutput();
            resultWithoutSkip.writeTo(outWithoutSkip);

            // Without the SSR the result is smaller at the current transport version.
            assertThat(outWithSkip.size(), lessThan(outWithoutSkip.size()));

            // The SSR is also absent at a pre-feature transport version: the flag gates whether the SSR
            // is stored in the result at all, not how the result itself is serialized.
            BytesStreamOutput outWithSkipOldVersion = new BytesStreamOutput();
            outWithSkipOldVersion.setTransportVersion(
                TransportVersionUtils.randomVersionNotSupporting(random(), ShardSearchRequest.SHARD_RESULTS_SKIP_SHARD_SEARCH_REQUEST)
            );
            resultWithSkip.writeTo(outWithSkipOldVersion);
            assertThat(outWithSkipOldVersion.size(), lessThan(outWithoutSkip.size()));
        } finally {
            resultWithSkip.decRef();
            resultWithoutSkip.decRef();
        }
    }

    private static QuerySearchResult minimalResult(ShardId shardId, ShardSearchRequest shardSearchRequest, TopDocs topDocs) {
        QuerySearchResult result = new QuerySearchResult(
            new ShardSearchContextId(UUIDs.base64UUID(), randomLong()),
            new SearchShardTarget("node", shardId, null),
            shardSearchRequest
        );
        result.topDocs(new TopDocsAndMaxScore(topDocs, Float.NaN), new DocValueFormat[0]);
        result.size(0);
        result.from(0);
        return result;
    }
}
