/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.replication;

import org.apache.lucene.search.FieldExistsQuery;
import org.apache.lucene.search.IndexSearcher;
import org.elasticsearch.action.bulk.BulkShardRequest;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.engine.Engine;
import org.elasticsearch.index.mapper.IgnoredFieldMapper;
import org.elasticsearch.index.mapper.SourceFieldMapper;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.shard.PrimaryReplicaSyncer;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;

public class ColumnarIgnoredFieldsResyncTests extends ESIndexLevelReplicationTestCase {

    public void testResyncKeepsIgnoredFields() throws Exception {
        Settings settings = Settings.builder()
            .put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
            .put(IndexSettings.INDEX_MAPPER_SOURCE_MODE_SETTING.getKey(), SourceFieldMapper.Mode.COLUMNAR_STORED.name())
            // "value" uses up the whole budget, so every other dynamic field is beyond the limit
            .put("index.mapping.total_fields.limit", 1)
            .put("index.mapping.total_fields.ignore_dynamic_beyond_limit", true)
            .build();
        String mappings = """
            { "_doc": { "dynamic": true, "properties": { "value": { "type": "keyword" } } } }""";
        try (ReplicationGroup shards = new ReplicationGroup(buildIndexMetadata(2, settings, mappings))) {
            shards.startAll();
            final IndexShard oldPrimary = shards.getPrimary();
            final IndexShard newPrimary = shards.getReplicas().get(0);
            final IndexShard justReplica = shards.getReplicas().get(1);

            // in-flight operations that only reached the replica that becomes the primary
            for (int i = 0; i < 2; i++) {
                final String source = i == 0 ? "{\"value\":\"a\",\"beyond_limit\":42}" : "{\"value\":\"b\"}";
                final IndexRequest indexRequest = new IndexRequest(index.getName()).id("doc_" + i).source(source, XContentType.JSON);
                final BulkShardRequest bulkShardRequest = indexOnPrimary(indexRequest, oldPrimary);
                indexOnReplica(bulkShardRequest, shards, newPrimary);
            }
            assertThat(countIgnored(newPrimary), equalTo(1));
            assertThat(countIgnored(justReplica), equalTo(0));

            PrimaryReplicaSyncer.ResyncTask task = shards.promoteReplicaToPrimary(newPrimary).get();
            assertThat(task.getResyncedOperations(), greaterThanOrEqualTo(2));

            assertThat(countIgnored(justReplica), equalTo(1));
        }
    }

    private static int countIgnored(IndexShard shard) throws IOException {
        shard.refresh("test");
        try (Engine.Searcher searcher = shard.acquireSearcher("test")) {
            return new IndexSearcher(searcher.getDirectoryReader()).count(new FieldExistsQuery(IgnoredFieldMapper.NAME));
        }
    }
}
