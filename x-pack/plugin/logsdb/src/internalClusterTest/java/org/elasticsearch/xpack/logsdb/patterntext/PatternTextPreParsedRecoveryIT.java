/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.logsdb.patterntext;

import org.apache.lucene.index.BinaryDocValues;
import org.apache.lucene.index.DocValues;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.SortedSetDocValues;
import org.apache.lucene.util.Bits;
import org.elasticsearch.action.admin.indices.recovery.RecoveryRequest;
import org.elasticsearch.action.admin.indices.recovery.RecoveryResponse;
import org.elasticsearch.action.admin.indices.recovery.ShardRecoveryInfo;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.engine.Engine;
import org.elasticsearch.index.mapper.SourceFieldMapper;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.indices.recovery.RecoveryState;
import org.elasticsearch.license.LicenseSettings;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.test.InternalSettingsPlugin;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.logsdb.LogsDBLocalStateXPackPlugin;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.action.support.WriteRequest.RefreshPolicy.IMMEDIATE;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertResponse;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasSize;

/**
 * Operation-based peer recovery replays history from synthetic {@code _source}. A recovered copy must hold the template ids,
 * templates and args that pre-parsed values gave the primary, not those of Elasticsearch's own split of the message.
 */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST, numDataNodes = 0)
public class PatternTextPreParsedRecoveryIT extends ESIntegTestCase {

    private static final String INDEX = "test";
    private static final String FIELD = "body.text";

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return List.of(InternalSettingsPlugin.class, LogsDBLocalStateXPackPlugin.class);
    }

    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        // without a trial license templating is forced off, and the recovered fields would trivially match
        return Settings.builder()
            .put(super.nodeSettings(nodeOrdinal, otherSettings))
            .put(LicenseSettings.SELF_GENERATED_LICENSE_TYPE.getKey(), "trial")
            .build();
    }

    public void testOpsBasedRecoveryKeepsEdgeTemplateIds() throws Exception {
        internalCluster().startNodes(3);
        indicesAdmin().prepareCreate(INDEX)
            .setSettings(
                indexSettings(1, 2).put(IndexSettings.FILE_BASED_RECOVERY_THRESHOLD_SETTING.getKey(), 1.0)
                    .put(IndexSettings.INDEX_MAPPER_SOURCE_MODE_SETTING.getKey(), SourceFieldMapper.Mode.SYNTHETIC.name())
            )
            .setMapping("""
                { "properties": { "body": { "properties": { "text": { "type": "pattern_text" } } } } }""")
            .get();
        ensureGreen(INDEX);

        Map<String, String> sentIds = new HashMap<>();
        // replicated operations, so the stopped replica isn't simply empty
        int replicatedDocCount = scaledRandomIntBetween(25, 100);
        for (int i = 0; i < replicatedDocCount; i++) {
            indexEdgeDoc("r" + i, sentIds);
        }
        refresh(INDEX);
        if (randomBoolean()) {
            flush(INDEX);
        }

        String firstNodeToStop = randomFrom(internalCluster().getNodeNames());
        Settings firstNodeToStopDataPathSettings = internalCluster().dataPathSettings(firstNodeToStop);
        internalCluster().stopNode(firstNodeToStop);
        String secondNodeToStop = randomFrom(internalCluster().getNodeNames());
        Settings secondNodeToStopDataPathSettings = internalCluster().dataPathSettings(secondNodeToStop);
        internalCluster().stopNode(secondNodeToStop);

        long desyncNanoTime = System.nanoTime();
        // noinspection StatementWithEmptyBody
        while (System.nanoTime() <= desyncNanoTime) {
            // time passes
        }

        int newDocCount = scaledRandomIntBetween(25, 100);
        for (int i = 0; i < newDocCount; i++) {
            indexEdgeDoc("n" + i, sentIds);
        }
        // flush twice to update the safe commit's local checkpoint
        assertEquals(0, indicesAdmin().prepareFlush(INDEX).setForce(true).get().getFailedShards());
        assertEquals(0, indicesAdmin().prepareFlush(INDEX).setForce(true).get().getFailedShards());

        setReplicaCount(1, INDEX);
        internalCluster().startNode(randomFrom(firstNodeToStopDataPathSettings, secondNodeToStopDataPathSettings));
        ensureGreen(INDEX);

        RecoveryResponse recoveryResponse = indicesAdmin().recoveries(new RecoveryRequest(INDEX)).get();
        List<RecoveryState> recoveryStates = recoveryResponse.shardRecoveryInfos()
            .get(INDEX)
            .stream()
            .map(ShardRecoveryInfo::recoveryState)
            .filter(r -> r.getTimer().getStartNanoTime() > desyncNanoTime)
            .toList();
        assertThat(recoveryStates, hasSize(1));
        RecoveryState recoveryState = recoveryStates.getFirst();
        assertEquals(Strings.toString(recoveryState), 0, recoveryState.getIndex().totalFileCount());
        assertThat(recoveryState.getTranslog().recoveredOperations(), greaterThan(0));

        List<ShardRouting> copies = clusterService().state().routingTable().index(INDEX).shard(0).activeShards();
        assertThat(copies, hasSize(2));
        Map<String, String> primaryColumns = null;
        for (ShardRouting copy : copies) {
            assertEquals("copy on [" + copy.currentNodeId() + "]", sentIds, templateIds(copy));
            Map<String, String> columns = templatedColumns(copy);
            assertEquals(sentIds.size(), columns.size());
            if (primaryColumns == null) {
                primaryColumns = columns;
            } else {
                assertEquals("copy on [" + copy.currentNodeId() + "]", primaryColumns, columns);
            }
        }
    }

    /** Indexes a random message with random spans and a random template id, as an edge parser might send it. */
    private void indexEdgeDoc(String id, Map<String, String> sentIds) {
        List<String> words = new ArrayList<>();
        for (int w = randomIntBetween(1, 8); w > 0; w--) {
            words.add(randomFrom(randomAlphaOfLengthBetween(1, 8), Integer.toString(randomIntBetween(0, 100_000)), "naïve", "€uro"));
        }
        Map<String, Object> value = PreParsedTestUtils.randomValid(String.join(" ", words));
        prepareIndex(INDEX).setId(id).setSource(Map.of("body", Map.of("text", value)), XContentType.JSON).setRefreshPolicy(IMMEDIATE).get();
        sentIds.put(id, (String) value.get("id"));
    }

    /** The {@code .template_id} of every document on {@code copy}, read through search, by {@code _id}. */
    private Map<String, String> templateIds(ShardRouting copy) {
        Map<String, String> ids = new HashMap<>();
        assertResponse(
            prepareSearch(INDEX).setPreference("_only_nodes:" + copy.currentNodeId())
                .setSize(10_000)
                .addDocValueField(FIELD + ".template_id"),
            response -> {
                for (SearchHit hit : response.getHits()) {
                    ids.put(hit.getId(), hit.field(FIELD + ".template_id").getValue());
                }
            }
        );
        return ids;
    }

    /**
     * The {@code .template}, {@code .args_info} and {@code .args} doc values of every document on {@code copy}, by its
     * {@code .template_id}, which is random and so unique per document here.
     */
    private Map<String, String> templatedColumns(ShardRouting copy) throws IOException {
        String node = clusterService().state().nodes().get(copy.currentNodeId()).getName();
        IndexShard shard = internalCluster().getInstance(IndicesService.class, node).indexServiceSafe(copy.index()).getShard(0);
        Map<String, String> columns = new HashMap<>();
        try (Engine.Searcher searcher = shard.acquireSearcher("test")) {
            for (LeafReaderContext leaf : searcher.getIndexReader().leaves()) {
                SortedSetDocValues templateIds = DocValues.getSortedSet(leaf.reader(), FIELD + ".template_id");
                SortedSetDocValues templates = DocValues.getSortedSet(leaf.reader(), FIELD + ".template");
                SortedSetDocValues argsInfos = DocValues.getSortedSet(leaf.reader(), FIELD + ".args_info");
                BinaryDocValues args = DocValues.getBinary(leaf.reader(), FIELD + ".args");
                Bits liveDocs = leaf.reader().getLiveDocs();
                for (int doc = 0; doc < leaf.reader().maxDoc(); doc++) {
                    if (liveDocs != null && liveDocs.get(doc) == false) {
                        continue;
                    }
                    assertTrue(templateIds.advanceExact(doc));
                    String templateId = templateIds.lookupOrd(templateIds.nextOrd()).utf8ToString();
                    StringBuilder value = new StringBuilder();
                    if (templates.advanceExact(doc)) {
                        value.append(templates.lookupOrd(templates.nextOrd()).utf8ToString());
                    }
                    value.append('|');
                    if (argsInfos.advanceExact(doc)) {
                        value.append(argsInfos.lookupOrd(argsInfos.nextOrd()).utf8ToString());
                    }
                    value.append('|');
                    if (args.advanceExact(doc)) {
                        value.append(args.binaryValue().utf8ToString());
                    }
                    columns.put(templateId, value.toString());
                }
            }
        }
        return columns;
    }
}
