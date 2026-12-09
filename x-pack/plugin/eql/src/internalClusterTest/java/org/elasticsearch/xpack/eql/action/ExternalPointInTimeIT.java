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
import org.elasticsearch.action.search.ClosePointInTimeRequest;
import org.elasticsearch.action.search.ClosePointInTimeResponse;
import org.elasticsearch.action.search.OpenPointInTimeRequest;
import org.elasticsearch.action.search.OpenPointInTimeResponse;
import org.elasticsearch.action.search.TransportClosePointInTimeAction;
import org.elasticsearch.action.search.TransportOpenPointInTimeAction;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.IndexService;
import org.elasticsearch.index.engine.Engine;
import org.elasticsearch.index.mapper.IdFieldMapper;
import org.elasticsearch.index.mapper.Uid;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.indices.IndicesService;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;

public class ExternalPointInTimeIT extends AbstractEqlIntegTestCase {

    private static final String[] INDICES = new String[] { "test1", "test2" };
    private static final String LATE_DOC = "late";

    public void testEventsResolveToTheirDocumentsInThePointInTime() throws IOException {
        for (String index : INDICES) {
            assertAcked(
                indicesAdmin().prepareCreate(index)
                    .setSettings(
                        Settings.builder()
                            .put("index.number_of_shards", randomIntBetween(1, 3))
                            .put("index.number_of_replicas", 0)
                            .put("index.merge.policy.segments_per_tier", 100)
                    )
                    .setMapping("@timestamp", "type=date", "event.category", "type=keyword", "key", "type=keyword", "value", "type=long")
            );
        }
        int docs = randomIntBetween(6, 20);
        for (int i = 0; i < docs; i++) {
            for (String index : INDICES) {
                prepareIndex(index).setId("doc-" + i)
                    .setSource("@timestamp", 1_000L + i, "event.category", "process", "key", "k" + (i % 2), "value", i % 3)
                    .get();
            }
            if (randomBoolean()) {
                refresh(INDICES);
            }
        }
        refresh(INDICES);

        OpenPointInTimeResponse pit = client().execute(
            TransportOpenPointInTimeAction.TYPE,
            new OpenPointInTimeRequest(INDICES).keepAlive(TimeValue.timeValueMinutes(1))
        ).actionGet();
        Map<ShardId, Engine.Searcher> searchers = acquireSearchers();
        try {
            prepareIndex(INDICES[0]).setId(LATE_DOC)
                .setSource("@timestamp", 0L, "event.category", "process", "key", "k0", "value", 0)
                .get();
            refresh(INDICES);
            List<BytesReference> ids = new CopyOnWriteArrayList<>();
            ExternalPointInTime external = new ExternalPointInTime(
                pit.getPointInTimeId(),
                pit.getTotalShards(),
                pit.getSkippedShards(),
                ids::add
            );

            assertEventsResolveToTheirDocuments("any where true", external, searchers);
            assertEventsResolveToTheirDocuments("sequence [any where value == 0] [any where value == 1]", external, searchers);
            assertEventsResolveToTheirDocuments("sample by key [any where value == 0] [any where value == 1]", external, searchers);
            assertThat(ids, not(empty()));
        } finally {
            IOUtils.close(searchers.values());
            ClosePointInTimeResponse closed = client().execute(
                TransportClosePointInTimeAction.TYPE,
                new ClosePointInTimeRequest(pit.getPointInTimeId())
            ).actionGet();
            assertThat(closed.getNumFreed(), equalTo(pit.getTotalShards()));
        }
    }

    private void assertEventsResolveToTheirDocuments(String query, ExternalPointInTime external, Map<ShardId, Engine.Searcher> searchers)
        throws IOException {
        EqlSearchRequest request = new EqlSearchRequest().indices(INDICES).query(query).externalPointInTime(external);
        EqlSearchResponse response = client().execute(EqlSearchAction.INSTANCE, request).actionGet();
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
            for (EqlSearchResponse.Event event : events) {
                assertThat(event.id(), not(equalTo(LATE_DOC)));
                EventDocReference reference = event.docReference();
                assertThat(reference.shardId().getIndexName(), equalTo(event.index()));
                TopDocs topDocs = searchers.get(reference.shardId())
                    .search(new TermQuery(new Term(IdFieldMapper.NAME, Uid.encodeId(event.id()))), 1);
                assertThat(event.id(), topDocs.scoreDocs.length, equalTo(1));
                assertThat(event.id(), reference.doc(), equalTo(topDocs.scoreDocs[0].doc));
            }
        } finally {
            response.decRef();
        }
    }

    private Map<ShardId, Engine.Searcher> acquireSearchers() {
        Map<ShardId, Engine.Searcher> searchers = new HashMap<>();
        for (IndicesService indices : internalCluster().getDataNodeInstances(IndicesService.class)) {
            for (IndexService indexService : indices) {
                for (IndexShard shard : indexService) {
                    searchers.put(shard.shardId(), shard.acquireSearcher("test"));
                }
            }
        }
        return searchers;
    }
}
