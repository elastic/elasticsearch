/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.metering.usagestore.storage;

import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.client.internal.OriginSettingClient;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.codec.CodecService;
import org.elasticsearch.index.engine.EngineConfig;
import org.elasticsearch.index.mapper.SourceFieldMapper;
import org.elasticsearch.indices.SystemIndexDescriptor;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.search.sort.SortOrder;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.xpack.metering.usagestore.MeteringUsageStorePlugin;
import org.elasticsearch.xpack.metering.usagestore.StoreUsageAction;

import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertResponse;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;

/**
 * The first write of {@link IndexUsageRecordStore} creates {@link StoreUsageAction#USAGE_INDEX} as a system index matching the
 * descriptor (synthetic source, {@code best_compression}).
 */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST, numDataNodes = 1, numClientNodes = 0, supportsDedicatedMasters = false)
public class UsageStoreIndexIT extends ESIntegTestCase {

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return List.of(MeteringUsageStorePlugin.class);
    }

    public void testTheFirstWriteCreatesTheSystemIndex() throws Exception {
        IndexUsageRecordStore store = readyStore();
        Instant timestamp = Instant.parse("2026-12-21T10:15:30.123Z");
        List<StoreUsageAction.UsageRecord> records = List.of(
            new StoreUsageAction.UsageRecord("wf-1", timestamp, "workflows", "managed", 3),
            new StoreUsageAction.UsageRecord("ab-1", timestamp, "agent_builder", null, 7)
        );
        write(store, records);

        IndexMetadata index = indexMetadata();
        assertThat(index.isSystem(), is(true));
        Settings settings = index.getSettings();
        assertThat(settings.get(IndexMetadata.SETTING_NUMBER_OF_SHARDS), equalTo("1"));
        assertThat(settings.get(IndexMetadata.SETTING_AUTO_EXPAND_REPLICAS), equalTo("0-1"));
        assertThat(settings.get(EngineConfig.INDEX_CODEC_SETTING.getKey()), equalTo(CodecService.BEST_COMPRESSION_CODEC));
        assertThat(IndexSettings.INDEX_MAPPER_SOURCE_MODE_SETTING.get(settings), equalTo(SourceFieldMapper.Mode.SYNTHETIC));

        Map<String, Object> mapping = index.mapping().sourceAsMap();
        assertThat(mapping.get("dynamic"), equalTo("strict"));
        assertThat(mapping.get("_meta"), equalTo(Map.of(SystemIndexDescriptor.VERSION_META_KEY, 1)));
        assertThat(
            asMap(mapping.get("properties")).keySet(),
            containsInAnyOrder(
                UsageStoreIndex.USAGE_TYPE_FIELD,
                UsageStoreIndex.SUB_TYPE_FIELD,
                UsageStoreIndex.USAGE_TIMESTAMP_FIELD,
                UsageStoreIndex.QUANTITY_FIELD,
                UsageStoreIndex.INSTANCE_GROUP_ID_FIELD
            )
        );

        assertStoredRecords();
        // a resend of the same batch is deduplicated by id: success, nothing is stored twice
        write(store, records);
        assertStoredRecords();
    }

    /** The records in the index, stamped with the cluster's own UUID; the synthetic source serves the timestamp as a date string. */
    private void assertStoredRecords() {
        Client origin = new OriginSettingClient(client(), StoreUsageAction.METERING_ORIGIN);
        origin.admin().indices().prepareRefresh(StoreUsageAction.USAGE_INDEX).get();
        String clusterUUID = clusterService().state().metadata().clusterUUID();
        assertResponse(
            origin.prepareSearch(StoreUsageAction.USAGE_INDEX).addSort(UsageStoreIndex.USAGE_TYPE_FIELD, SortOrder.ASC),
            response -> {
                assertThat(response.getHits().getTotalHits().value(), equalTo(2L));
                Map<String, Object> agentBuilder = response.getHits().getHits()[0].getSourceAsMap();
                assertThat(agentBuilder.get(UsageStoreIndex.USAGE_TYPE_FIELD), equalTo("agent_builder"));
                // a record without a sub-type has no sub_type field: not "", not null
                assertThat(agentBuilder.containsKey(UsageStoreIndex.SUB_TYPE_FIELD), is(false));
                assertThat(agentBuilder.get(UsageStoreIndex.USAGE_TIMESTAMP_FIELD), equalTo("2026-12-21T10:15:30.123Z"));
                assertThat(agentBuilder.get(UsageStoreIndex.QUANTITY_FIELD), equalTo(7));
                assertThat(agentBuilder.get(UsageStoreIndex.INSTANCE_GROUP_ID_FIELD), equalTo(clusterUUID));
                Map<String, Object> workflows = response.getHits().getHits()[1].getSourceAsMap();
                assertThat(workflows.get(UsageStoreIndex.USAGE_TYPE_FIELD), equalTo("workflows"));
                assertThat(workflows.get(UsageStoreIndex.SUB_TYPE_FIELD), equalTo("managed"));
                assertThat(workflows.get(UsageStoreIndex.QUANTITY_FIELD), equalTo(3));
                assertThat(workflows.get(UsageStoreIndex.INSTANCE_GROUP_ID_FIELD), equalTo(clusterUUID));
            }
        );
    }

    /** Creates a store and opens its readiness gate: the listener only sees states published after it registers. */
    private IndexUsageRecordStore readyStore() throws Exception {
        IndexUsageRecordStore store = new IndexUsageRecordStore(
            internalCluster().getInstance(Client.class),
            internalCluster().getInstance(ClusterService.class)
        );
        createIndex("gate-trigger"); // publishes a cluster state, whose committed cluster UUID opens the gate
        assertBusy(() -> assertThat(store.ready(), is(true)));
        return store;
    }

    private static void write(IndexUsageRecordStore store, List<StoreUsageAction.UsageRecord> records) {
        PlainActionFuture<Void> future = new PlainActionFuture<>();
        store.write(records, future);
        future.actionGet(SAFE_AWAIT_TIMEOUT);
    }

    private IndexMetadata indexMetadata() {
        IndexMetadata index = clusterService().state().metadata().getProject(ProjectId.DEFAULT).index(StoreUsageAction.USAGE_INDEX);
        assertThat(index, notNullValue());
        return index;
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> asMap(Object value) {
        return (Map<String, Object>) value;
    }
}
