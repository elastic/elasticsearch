/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.rank.rrf;

import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.search.ClosePointInTimeRequest;
import org.elasticsearch.action.search.OpenPointInTimeRequest;
import org.elasticsearch.action.search.SearchRequestBuilder;
import org.elasticsearch.action.search.TransportClosePointInTimeAction;
import org.elasticsearch.action.search.TransportOpenPointInTimeAction;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.SliceIndexing;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.search.builder.PointInTimeBuilder;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.search.retriever.CompoundRetrieverBuilder;
import org.elasticsearch.search.retriever.StandardRetrieverBuilder;
import org.elasticsearch.test.ESIntegTestCase;

import java.util.Arrays;
import java.util.Collection;
import java.util.List;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertHitCount;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertResponse;
import static org.hamcrest.Matchers.equalTo;

public class RRFRetrieverSliceIT extends ESIntegTestCase {

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return List.of(RRFRankPlugin.class);
    }

    /**
     * The inner searches of a compound retriever read the slice of the request when the caller opened the point in time and
     * gave the slice on the request, not in the point in time.
     */
    public void testSliceOfTheRequestOverACallerOpenedPointInTime() {
        assumeTrue("slice indexing feature flag must be enabled", SliceIndexing.SLICE_FEATURE_FLAG.isEnabled());
        String index = "rrf-slice-pit";
        assertAcked(
            prepareCreate(index).setSettings(
                Settings.builder().put("index.slice.enabled", true).put("number_of_shards", 1).put("number_of_replicas", 0)
            )
        );
        client().index(new IndexRequest(index).id("1").routing("tenant-a").setRoutingFromSlice(true).source("value", "a")).actionGet();
        client().index(new IndexRequest(index).id("2").routing("tenant-b").setRoutingFromSlice(true).source("value", "b")).actionGet();
        indicesAdmin().prepareRefresh(index).get();

        BytesReference pitId = client().execute(
            TransportOpenPointInTimeAction.TYPE,
            new OpenPointInTimeRequest(index).searchSlice("tenant-a,tenant-b").keepAlive(TimeValue.timeValueMinutes(5))
        ).actionGet().getPointInTimeId();
        try {
            SearchSourceBuilder source = new SearchSourceBuilder().pointInTimeBuilder(new PointInTimeBuilder(pitId))
                .retriever(
                    new RRFRetrieverBuilder(
                        Arrays.asList(
                            new CompoundRetrieverBuilder.RetrieverSource(new StandardRetrieverBuilder(QueryBuilders.matchAllQuery()), null),
                            new CompoundRetrieverBuilder.RetrieverSource(
                                new StandardRetrieverBuilder(QueryBuilders.existsQuery("value")),
                                null
                            )
                        ),
                        10,
                        60
                    )
                );
            // The test client sets a random preference and only clears it in setPointInTime, which a point in time in the source skips.
            SearchRequestBuilder search = prepareSearch().setPreference(null).setSource(source);
            search.request().searchSlice("tenant-a");
            assertResponse(search, response -> {
                assertHitCount(response, 1);
                assertThat(response.getHits().getAt(0).getId(), equalTo("1"));
            });
        } finally {
            client().execute(TransportClosePointInTimeAction.TYPE, new ClosePointInTimeRequest(pitId)).actionGet();
        }
    }
}
