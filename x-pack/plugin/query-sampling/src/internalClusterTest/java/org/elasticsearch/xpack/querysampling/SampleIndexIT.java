/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.querysampling;

import org.elasticsearch.action.index.IndexRequestBuilder;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.client.internal.OriginSettingClient;
import org.elasticsearch.index.mapper.DocumentParsingException;
import org.elasticsearch.indices.SystemIndices;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xpack.core.ClientHelper;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Base64;
import java.util.Collection;
import java.util.List;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertHitCount;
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

    public void testAnIndexOfACycleIsCreatedWrittenPromotedAndDeletedWithTheOriginOfThePlugin() throws IOException {
        Client client = new OriginSettingClient(client(), ClientHelper.QUERY_SAMPLING_ORIGIN);
        String index = SampleIndex.indexName(System.currentTimeMillis());

        assertAcked(client.admin().indices().prepareCreate(index).setSettings(SampleIndex.settings()).setMapping(SampleIndex.mappings()));
        assertThat(
            "the index that the plugin made is a system index and hidden",
            clusterService().state().metadata().getProject().index(index).isSystem(),
            is(true)
        );

        assertThat(sampledQuery(client, index).get().status().getStatus(), equalTo(201));
        client.admin().indices().prepareRefresh(index).get();

        // a cycle that is complete is promoted by moving the alias: readers use the alias
        assertAcked(client.admin().indices().prepareAliases(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT).addAlias(index, SampleIndex.ALIAS));
        assertHitCount(client.prepareSearch(SampleIndex.ALIAS), 1);

        // strict: a field that is not in the mapping is rejected, not added
        expectThrows(DocumentParsingException.class, () -> client.prepareIndex(index).setSource("not_in_the_mapping", "x").get());

        // the previous cycle is replaced by deleting its index, which gives back its space
        assertAcked(client.admin().indices().prepareDelete(index));
        assertThat(clusterService().state().metadata().getProject().hasIndex(index), is(false));
    }

    private static IndexRequestBuilder sampledQuery(Client client, String index) throws IOException {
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
                    .field("opaque_id", "dashboard-7")
                    .field("weighted_multiplicity", 400.0)
                    .field("inclusion_probability", 0.25)
                    .endObject()
            );
    }
}
