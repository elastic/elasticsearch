/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.eql.action;

import org.apache.lucene.index.Term;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.TopDocs;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.search.ClosePointInTimeRequest;
import org.elasticsearch.action.search.ClosePointInTimeResponse;
import org.elasticsearch.action.search.OpenPointInTimeRequest;
import org.elasticsearch.action.search.OpenPointInTimeResponse;
import org.elasticsearch.action.search.SearchContextId;
import org.elasticsearch.action.search.SearchContextIdForNode;
import org.elasticsearch.action.search.TransportClosePointInTimeAction;
import org.elasticsearch.action.search.TransportOpenPointInTimeAction;
import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.engine.Engine;
import org.elasticsearch.index.mapper.IdFieldMapper;
import org.elasticsearch.index.mapper.Uid;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.search.SearchService;
import org.elasticsearch.search.internal.AliasFilter;
import org.elasticsearch.search.internal.ReaderContext;
import org.elasticsearch.search.internal.ShardSearchRequest;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.index.query.QueryBuilders.termQuery;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;

public class ExternalPointInTimeIT extends AbstractEqlIntegTestCase {

    private static final String[] INDICES = new String[] { "test1", "test2" };
    // indexed after the point in time opens, as the newest event, which a tail search (the default) returns first
    private static final String LATE_DOC = "late";
    // maxspan, which missing events need, matches nothing on timestamps a second after the epoch
    private static final long BASE_TIMESTAMP = 1_700_000_000_000L;
    private static final String MISSING_EVENT_SEQUENCE = """
        sequence with maxspan=1h [any where value == 0] ![any where key == "none"] [any where value == 1]""";

    public void testEventsResolveToTheirDocumentsInThePointInTime() throws IOException {
        createIndices(INDICES);
        indexDocs(INDICES);

        OpenPointInTimeResponse pit = openPointInTime(INDICES);
        Map<ShardId, Engine.Searcher> searchers = new HashMap<>();
        try {
            acquireSearchers(pit, searchers);
            prepareIndex(INDICES[0]).setId(LATE_DOC)
                .setSource("@timestamp", BASE_TIMESTAMP + 1_000_000_000L, "event.category", "process", "key", "k0", "value", 0)
                .get();
            refresh(INDICES);
            ExternalPointInTime external = new ExternalPointInTime(pit.getPointInTimeId(), id -> {});

            for (String query : queries()) {
                for (EqlSearchResponse.Event event : eventsOf(query, search(query, external, INDICES))) {
                    assertThat(query, event.id(), not(equalTo(LATE_DOC)));
                    assertResolvesToItsDocument(event, searchers);
                }
            }
            List<EqlSearchResponse.Event> events = eventsOf(MISSING_EVENT_SEQUENCE, search(MISSING_EVENT_SEQUENCE, external, INDICES));
            for (int i = 0; i < events.size(); i++) {
                assertThat(events.get(i).id(), events.get(i).missing(), equalTo(i % 3 == 1));
            }
        } finally {
            IOUtils.close(searchers.values());
            closePointInTime(pit);
        }
    }

    public void testAPointInTimeOnMoreIndicesIsSearchedOnlyOnThoseOfThePattern() throws IOException {
        String[] indices = new String[] { "test1", "test2", "test3" };
        createIndices(indices);
        indexDocs(indices);

        OpenPointInTimeResponse pit = openPointInTime(indices);
        Map<ShardId, Engine.Searcher> searchers = new HashMap<>();
        try {
            acquireSearchers(pit, searchers);
            ExternalPointInTime external = new ExternalPointInTime(pit.getPointInTimeId(), id -> {});
            Set<String> searched = new HashSet<>();
            for (String query : queries()) {
                for (EqlSearchResponse.Event event : eventsOf(query, search(query, external, "test*", "-test2"))) {
                    if (event.missing() == false) {
                        searched.add(event.index());
                    }
                    assertResolvesToItsDocument(event, searchers);
                }
            }
            assertThat(searched, equalTo(Set.of("test1", "test3")));
        } finally {
            IOUtils.close(searchers.values());
            closePointInTime(pit);
        }
    }

    public void testAPointInTimeMustFilterThePatternsIndicesByTheSameAliases() throws IOException {
        createIndices(INDICES);
        indexDocs(INDICES);
        assertAcked(
            indicesAdmin().prepareAliases(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT).addAlias("test2", "test2_k0", termQuery("key", "k0"))
        );

        OpenPointInTimeResponse unfiltered = openPointInTime(INDICES);
        try {
            ExternalPointInTime external = new ExternalPointInTime(unfiltered.getPointInTimeId(), id -> {});
            Exception e = expectThrows(Exception.class, () -> search("any where true", external, "test2_k0"));
            assertThat(
                ExceptionsHelper.unwrapCause(e).getMessage(),
                equalTo("the external point in time filters index [test2] by aliases [] but the pattern filters it by aliases [test2_k0]")
            );
            eventsOf("any where true", search("any where true", external, "test1"));
        } finally {
            closePointInTime(unfiltered);
        }

        OpenPointInTimeResponse filtered = openPointInTime("test1", "test2_k0");
        try {
            ExternalPointInTime external = new ExternalPointInTime(filtered.getPointInTimeId(), id -> {});
            eventsOf("any where true", search("any where true", external, "test1"));
            for (EqlSearchResponse.Event event : eventsOf("any where true", search("any where true", external, "test2_k0"))) {
                assertThat(event.index(), equalTo("test2"));
                int doc = Integer.parseInt(event.id().substring("doc-".length()));
                assertThat(event.id(), doc % 2, equalTo(0));
            }
            Exception e = expectThrows(Exception.class, () -> search("any where true", external, "test2"));
            assertThat(
                ExceptionsHelper.unwrapCause(e).getMessage(),
                equalTo("the external point in time filters index [test2] by aliases [test2_k0] but the pattern filters it by aliases []")
            );
        } finally {
            closePointInTime(filtered);
        }
    }

    public void testSequencesAndSamplesReferenceTheCopyOfAnIdTheyMatched() throws IOException {
        String index = "routed";
        assertAcked(
            indicesAdmin().prepareCreate(index)
                .setSettings(Settings.builder().put("index.number_of_shards", randomIntBetween(2, 5)).put("index.number_of_replicas", 0))
                .setMapping("@timestamp", "type=date", "event.category", "type=keyword", "key", "type=keyword", "value", "type=long")
        );
        ShardId first = prepareIndex(index).setId("dup")
            .setRouting("r0")
            .setSource("@timestamp", 1_000L, "event.category", "process", "key", "k", "value", 0)
            .get()
            .getShardId();
        ShardId second = null;
        for (int routing = 1; second == null; routing++) {
            ShardId shard = prepareIndex(index).setId("dup")
                .setRouting("r" + routing)
                .setSource("@timestamp", 2_000L, "event.category", "process", "key", "k", "value", 1)
                .get()
                .getShardId();
            if (shard.equals(first) == false) {
                second = shard;
            } else {
                prepareIndex(index).setId("dup")
                    .setRouting("r" + routing)
                    .setSource("@timestamp", 1_000L, "event.category", "process", "key", "k", "value", 0)
                    .get();
            }
        }
        refresh(index);

        OpenPointInTimeResponse pit = openPointInTime(index);
        Map<ShardId, Engine.Searcher> searchers = new HashMap<>();
        try {
            acquireSearchers(pit, searchers);
            ExternalPointInTime external = new ExternalPointInTime(pit.getPointInTimeId(), id -> {});
            for (String query : List.of(
                "sequence [any where value == 0] [any where value == 1]",
                "sample by key [any where value == 0] [any where value == 1]"
            )) {
                List<EqlSearchResponse.Event> events = eventsOf(query, search(query, external, index));
                assertThat(query, events, hasSize(2));
                assertThat(query, events.get(0).docReference().shardId(), equalTo(first));
                assertThat(query, events.get(1).docReference().shardId(), equalTo(second));
                for (EqlSearchResponse.Event event : events) {
                    assertResolvesToItsDocument(event, searchers);
                }
            }
        } finally {
            IOUtils.close(searchers.values());
            closePointInTime(pit);
        }
    }

    private static List<String> queries() {
        return List.of(
            "any where true",
            "sequence [any where value == 0] [any where value == 1]",
            MISSING_EVENT_SEQUENCE,
            "sample by key [any where value == 0] [any where value == 1]"
        );
    }

    private void createIndices(String... indices) {
        for (String index : indices) {
            assertAcked(
                indicesAdmin().prepareCreate(index)
                    .setSettings(
                        Settings.builder().put("index.number_of_shards", randomIntBetween(1, 3)).put("index.number_of_replicas", 0)
                    )
                    .setMapping("@timestamp", "type=date", "event.category", "type=keyword", "key", "type=keyword", "value", "type=long")
            );
        }
    }

    private void indexDocs(String... indices) {
        int docs = randomIntBetween(6, 20);
        for (int i = 0; i < docs; i++) {
            for (String index : indices) {
                prepareIndex(index).setId("doc-" + i)
                    .setSource("@timestamp", BASE_TIMESTAMP + i * 1000L, "event.category", "process", "key", "k" + (i % 2), "value", i % 3)
                    .get();
            }
            if (randomBoolean()) {
                refresh(indices);
            }
        }
        refresh(indices);
    }

    private OpenPointInTimeResponse openPointInTime(String... indices) {
        return client().execute(
            TransportOpenPointInTimeAction.TYPE,
            new OpenPointInTimeRequest(indices).keepAlive(TimeValue.timeValueMinutes(1))
        ).actionGet();
    }

    private void closePointInTime(OpenPointInTimeResponse pit) {
        ClosePointInTimeResponse closed = client().execute(
            TransportClosePointInTimeAction.TYPE,
            new ClosePointInTimeRequest(pit.getPointInTimeId())
        ).actionGet();
        assertThat(closed.getNumFreed(), equalTo(pit.getTotalShards()));
    }

    private EqlSearchResponse search(String query, ExternalPointInTime external, String... indices) {
        EqlSearchRequest request = new EqlSearchRequest().indices(indices).query(query).externalPointInTime(external);
        return client().execute(EqlSearchAction.INSTANCE, request).actionGet();
    }

    private static List<EqlSearchResponse.Event> eventsOf(String query, EqlSearchResponse response) {
        try {
            List<EqlSearchResponse.Event> events = new ArrayList<>();
            if (response.hits().events() != null) {
                events.addAll(response.hits().events());
            }
            if (response.hits().sequences() != null) {
                for (EqlSearchResponse.Sequence sequence : response.hits().sequences()) {
                    events.addAll(sequence.events());
                }
            }
            assertThat(query, events, not(empty()));
            return events;
        } finally {
            response.decRef();
        }
    }

    private static void assertResolvesToItsDocument(EqlSearchResponse.Event event, Map<ShardId, Engine.Searcher> searchers)
        throws IOException {
        EventDocReference reference = event.docReference();
        if (event.missing()) {
            assertThat(reference, nullValue());
            return;
        }
        assertThat(reference.shardId().getIndexName(), equalTo(event.index()));
        TopDocs topDocs = searchers.get(reference.shardId())
            .search(new TermQuery(new Term(IdFieldMapper.NAME, Uid.encodeId(event.id()))), 1);
        assertThat(event.id(), topDocs.scoreDocs.length, equalTo(1));
        assertThat(event.id(), reference.doc(), equalTo(topDocs.scoreDocs[0].doc));
    }

    // the point in time's own readers: a merge after it opened renumbers the doc ids that a live searcher sees
    private void acquireSearchers(OpenPointInTimeResponse pit, Map<ShardId, Engine.Searcher> searchers) {
        SearchContextId id = SearchContextId.decode(writableRegistry(), pit.getPointInTimeId());
        DiscoveryNodes nodes = internalCluster().clusterService().state().nodes();
        for (Map.Entry<ShardId, SearchContextIdForNode> shard : id.shards().entrySet()) {
            String node = nodes.get(shard.getValue().getNode()).getName();
            SearchService searchService = internalCluster().getInstance(SearchService.class, node);
            ShardSearchRequest request = new ShardSearchRequest(shard.getKey(), System.currentTimeMillis(), AliasFilter.EMPTY);
            ReaderContext reader = searchService.findReaderContext(shard.getValue().getSearchContextId(), request, shard.getKey());
            searchers.put(shard.getKey(), reader.acquireSearcher("test"));
        }
    }
}
