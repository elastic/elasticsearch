/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.eql.plugin;

import org.apache.lucene.search.TotalHits;
import org.elasticsearch.action.search.SearchContextId;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.cluster.metadata.AliasMetadata;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.IndexNameExpressionResolver;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.LimitedBreaker;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.indices.TestIndexNameExpressionResolver;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.SearchHits;
import org.elasticsearch.search.SearchModule;
import org.elasticsearch.search.SearchResponseUtils;
import org.elasticsearch.search.SearchShardTarget;
import org.elasticsearch.search.internal.AliasFilter;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.core.async.AsyncExecutionId;
import org.elasticsearch.xpack.eql.action.EqlSearchResponse;
import org.elasticsearch.xpack.eql.execution.payload.EventPayload;
import org.elasticsearch.xpack.eql.session.Results;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.index.query.QueryBuilders.termQuery;
import static org.elasticsearch.xpack.eql.EqlTestUtils.pitId;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;

public class TransportEqlSearchActionTests extends ESTestCase {

    private static final NamedWriteableRegistry REGISTRY = new NamedWriteableRegistry(
        new SearchModule(Settings.EMPTY, List.of()).getNamedWriteables()
    );

    private final IndexNameExpressionResolver resolver = TestIndexNameExpressionResolver.newInstance();
    private final ProjectMetadata project = ProjectMetadata.builder(randomProjectIdOrDefault())
        .put(
            IndexMetadata.builder("filtered")
                .settings(indexSettings(IndexVersion.current(), randomUUID(), 1, 0))
                .putAlias(AliasMetadata.builder("filtered_k0").filter("{\"term\":{\"key\":\"k0\"}}"))
        )
        .put(
            IndexMetadata.builder("plain")
                .settings(indexSettings(IndexVersion.current(), randomUUID(), 2, 0))
                .putAlias(AliasMetadata.builder("plain_routed").searchRouting("1"))
        )
        .build();
    private final Index filtered = project.index("filtered").getIndex();
    private final Index plain = project.index("plain").getIndex();

    public void testAPointInTimeOpenedWithoutTheAliasCannotServeAPatternFilteredByIt() {
        SearchContextId pit = pointInTime(Map.of());
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> check(pit, "filtered_k0"));
        assertThat(
            e.getMessage(),
            equalTo("the external point in time filters index [filtered] by aliases [] but the pattern filters it by aliases [filtered_k0]")
        );
        check(pit, "filtered");
        check(pit, "filtered", "filtered_k0");
    }

    public void testAPointInTimeOpenedWithTheAliasCannotServeAPatternThatIsNotFilteredByIt() {
        SearchContextId pit = pointInTime(Map.of(filtered.getUUID(), AliasFilter.of(termQuery("key", "k0"), "filtered_k0")));
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> check(pit, "filtered"));
        assertThat(
            e.getMessage(),
            equalTo("the external point in time filters index [filtered] by aliases [filtered_k0] but the pattern filters it by aliases []")
        );
        check(pit, "filtered_k0");
    }

    public void testOnlyTheIndicesThePatternSearchesAreChecked() {
        SearchContextId pit = pointInTime(Map.of(filtered.getUUID(), AliasFilter.of(termQuery("key", "k0"), "filtered_k0")));
        TransportEqlSearchAction.checkAliasFilters(pit, Set.of("plain"), new String[] { "plain" }, project, resolver);
    }

    public void testTheResponseHoldsTheChargeOfItsEventsUntilItIsReleased() {
        CircuitBreaker breaker = new LimitedBreaker(CircuitBreaker.REQUEST, ByteSizeValue.ofMb(100));
        SearchHit hit = new SearchHit(1, "1");
        hit.shard(new SearchShardTarget("n1", new ShardId("test", "_na_", 0), null));
        SearchHits searchHits = new SearchHits(new SearchHit[] { hit }, new TotalHits(1, TotalHits.Relation.EQUAL_TO), 1.0f);
        SearchResponse search;
        try {
            search = SearchResponseUtils.successfulResponse(searchHits);
        } finally {
            searchHits.decRef();
        }
        search.chargeReadResponse(breaker, 0, "fetch");
        long charged = breaker.getUsed();
        assertThat(charged, greaterThan(0L));
        EventPayload payload;
        try {
            payload = new EventPayload(search, List.of());
            payload.adoptFetchCharge(search.transferCoordinatorFetchCharge());
        } finally {
            search.decRef();
        }
        assertThat(breaker.getUsed(), equalTo(charged));

        AsyncExecutionId id = randomBoolean() ? null : new AsyncExecutionId(randomAlphaOfLength(8), new TaskId("node", 1));
        EqlSearchResponse response = TransportEqlSearchAction.createResponse(Results.fromPayload(payload), id);
        response.incRef();
        response.decRef();
        assertThat(breaker.getUsed(), equalTo(charged));
        response.decRef();
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    public void testAPatternThatRoutesItsSearchIsRejected() {
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> TransportEqlSearchAction.checkSearchRouting(new String[] { "plain_routed" }, project, resolver)
        );
        assertThat(
            e.getMessage(),
            equalTo("the pattern routes its search on [plain], which a search on an external point in time cannot honour")
        );
        TransportEqlSearchAction.checkSearchRouting(new String[] { "plain", "filtered_k0" }, project, resolver);
    }

    private SearchContextId pointInTime(Map<String, AliasFilter> aliasFilters) {
        Map<ShardId, String> nodeByShard = Map.of(new ShardId(filtered, 0), "node_0", new ShardId(plain, 0), "node_0");
        return SearchContextId.decode(REGISTRY, pitId(nodeByShard, aliasFilters));
    }

    private void check(SearchContextId pit, String... expressions) {
        TransportEqlSearchAction.checkAliasFilters(pit, Set.of("filtered"), expressions, project, resolver);
    }
}
