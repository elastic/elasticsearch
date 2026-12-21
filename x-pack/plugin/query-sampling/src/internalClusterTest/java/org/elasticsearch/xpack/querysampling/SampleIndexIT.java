/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.querysampling;

import org.elasticsearch.action.index.IndexRequestBuilder;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.client.internal.OriginSettingClient;
import org.elasticsearch.cluster.metadata.IndexAbstraction;
import org.elasticsearch.cluster.metadata.IndexNameExpressionResolver;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.mapper.DocumentParsingException;
import org.elasticsearch.indices.SystemIndices;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xpack.core.ClientHelper;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collection;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertResponse;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;

/**
 * The index of a cycle, as the plugin will use it: with the origin of the plugin it creates the system index of a cycle with the
 * mapping and the settings, writes a sampled query to it, points the alias at it, and deletes it. The node registers the sample
 * indices as system indices.
 */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST, numDataNodes = 1, numClientNodes = 0, supportsDedicatedMasters = false)
public class SampleIndexIT extends ESIntegTestCase {

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return List.of(KnnQuerySamplingPlugin.class);
    }

    public void testTheNodeKnowsTheSampleIndicesAsSystemIndices() {
        SystemIndices systemIndices = internalCluster().getCurrentMasterNodeInstance(SystemIndices.class);
        assertThat(systemIndices.isSystemIndex(SampleIndex.indexName(System.currentTimeMillis())), is(true));
        assertThat(systemIndices.isSystemIndex(SampleIndex.ALIAS), is(true));
        assertThat(systemIndices.isSystemIndex("vectors"), is(false));
        assertThat(systemIndices.getFeature(SampleIndex.FEATURE_NAME).getIndexDescriptors().size(), equalTo(1));
    }

    /**
     * One cycle replaces another: the index of the later cycle is written while the alias still points at the earlier one, the alias
     * is flipped in one request, and then the earlier index is deleted. Readers of the alias see the whole of one cycle at a time.
     */
    public void testALaterCycleReplacesTheEarlierOneByFlippingTheAliasAndDeletingTheEarlierIndex() throws IOException {
        Client client = new OriginSettingClient(client(), ClientHelper.QUERY_SAMPLING_ORIGIN);
        long firstCycle = System.currentTimeMillis();
        String first = SampleIndex.indexName(firstCycle);
        String second = SampleIndex.indexName(firstCycle + 1);

        // the first cycle is complete and promoted
        createIndexOfACycle(client, firstCycle);
        assertThat(sampledQuery(client, first, "first-cycle").get().status().getStatus(), equalTo(201));
        client.admin().indices().prepareRefresh(first).get();
        assertAcked(client.admin().indices().prepareAliases(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT).addAlias(first, SampleIndex.ALIAS));
        assertThat(indicesBehindTheAlias(), equalTo(Set.of(first)));
        assertThat(opaqueIdsBehindTheAlias(client), equalTo(List.of("first-cycle")));

        assertOnlyTheOriginOfThePluginReachesTheIndex(client, first);

        // the next cycle is written while readers still see the first one
        createIndexOfACycle(client, firstCycle + 1);
        assertThat(sampledQuery(client, second, "second-cycle").get().status().getStatus(), equalTo(201));
        client.admin().indices().prepareRefresh(second).get();
        assertThat(indicesBehindTheAlias(), equalTo(Set.of(first)));
        assertThat(opaqueIdsBehindTheAlias(client), equalTo(List.of("first-cycle")));

        // when it is complete the alias is flipped in one request, so that there is no moment with both or neither
        assertAcked(
            client.admin()
                .indices()
                .prepareAliases(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT)
                .removeAlias(first, SampleIndex.ALIAS)
                .addAlias(second, SampleIndex.ALIAS)
        );
        assertThat(indicesBehindTheAlias(), equalTo(Set.of(second)));
        assertThat(opaqueIdsBehindTheAlias(client), equalTo(List.of("second-cycle")));

        // the earlier cycle is replaced once its index is deleted, which gives back its space
        assertAcked(client.admin().indices().prepareDelete(first));
        assertThat(clusterService().state().metadata().getProject().hasIndex(first), is(false));
        assertThat(clusterService().state().metadata().getProject().hasIndex(second), is(true));
        assertThat(indicesBehindTheAlias(), equalTo(Set.of(second)));
        assertThat(opaqueIdsBehindTheAlias(client), equalTo(List.of("second-cycle")));
    }

    private void createIndexOfACycle(Client client, long cycleId) {
        assertAcked(client.admin().indices().create(SampleIndex.createIndexRequest(cycleId)).actionGet());
        assertThat(
            "the index that the plugin made is a system index and hidden",
            clusterService().state().metadata().getProject().index(SampleIndex.indexName(cycleId)).isSystem(),
            is(true)
        );
    }

    private Set<String> indicesBehindTheAlias() {
        IndexAbstraction alias = clusterService().state().metadata().getProject().getIndicesLookup().get(SampleIndex.ALIAS);
        assertThat("the alias exists", alias != null, is(true));
        return alias.getIndices().stream().map(Index::getName).collect(Collectors.toSet());
    }

    private static List<String> opaqueIdsBehindTheAlias(Client client) {
        List<String> opaqueIds = new ArrayList<>();
        assertResponse(client.prepareSearch(SampleIndex.ALIAS), response -> {
            for (SearchHit hit : response.getHits().getHits()) {
                opaqueIds.add((String) hit.getSourceAsMap().get("opaque_id"));
            }
        });
        return opaqueIds;
    }

    private void assertOnlyTheOriginOfThePluginReachesTheIndex(Client client, String index) {
        // net-new, so enforced for managed descriptors: a REST request has no access to system indices, which its header says
        assertThat(internalCluster().getInstance(SystemIndices.class).isNetNewSystemIndex(index), is(true));
        IndexNameExpressionResolver resolver = internalCluster().getInstance(IndexNameExpressionResolver.class);
        ThreadContext threadContext = internalCluster().getInstance(ThreadPool.class).getThreadContext();
        try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
            threadContext.putHeader(SystemIndices.SYSTEM_INDEX_ACCESS_CONTROL_HEADER_KEY, Boolean.FALSE.toString());
            IllegalArgumentException denied = expectThrows(
                IllegalArgumentException.class,
                () -> resolver.concreteIndexNames(
                    clusterService().state().metadata().getProject(),
                    IndicesOptions.strictExpandOpen(),
                    index
                )
            );
            assertThat(denied.getMessage(), containsString("use and access is reserved for system operations"));
        }

        // strict: a field that is not in the mapping is rejected, not added
        expectThrows(DocumentParsingException.class, () -> client.prepareIndex(index).setSource("not_in_the_mapping", "x").get());
    }

    private static IndexRequestBuilder sampledQuery(Client client, String index, String opaqueId) throws IOException {
        float[] vector = new float[] { 1f, 2f, 3f };
        byte[] bytes = new byte[vector.length * Float.BYTES];
        ByteBuffer.wrap(bytes).asFloatBuffer().put(vector);
        return client.prepareIndex(index)
            .setId("fingerprint")
            .setSource(
                XContentFactory.jsonBuilder()
                    .startObject()
                    .array("indices", "products")
                    .field("field", "embedding")
                    .field("dims", vector.length)
                    .field("vector", Base64.getEncoder().encodeToString(bytes))
                    .field("k", 10)
                    .field("size", 10)
                    .field("num_candidates", 100)
                    .array("filters", "{\"term\":{\"tag\":\"a\"}}")
                    .field("opaque_id", opaqueId)
                    .field("weighted_multiplicity", 400.0)
                    .field("inclusion_probability", 0.25)
                    .endObject()
            );
    }
}
