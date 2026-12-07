/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.shard;

import org.apache.lucene.search.FieldExistsQuery;
import org.apache.lucene.search.IndexSearcher;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.engine.Engine;
import org.elasticsearch.index.mapper.IgnoredFieldMapper;
import org.elasticsearch.index.mapper.SourceFieldMapper;
import org.elasticsearch.index.translog.Translog;

import java.io.IOException;

import static org.elasticsearch.index.seqno.SequenceNumbers.UNASSIGNED_SEQ_NO;
import static org.hamcrest.Matchers.equalTo;

public class IndexShardIgnoredFieldsReplayTests extends IndexShardTestCase {

    public void testIgnoredFieldSurvivesTranslogReplay() throws IOException {
        Settings settings = indexSettings(IndexVersion.current(), 1, 0).put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
            .put(IndexSettings.INDEX_MAPPER_SOURCE_MODE_SETTING.getKey(), SourceFieldMapper.Mode.COLUMNAR_STORED.name())
            .put("index.mapping.total_fields.limit", 1)
            .put("index.mapping.total_fields.ignore_dynamic_beyond_limit", true)
            .build();
        IndexMetadata metadata = IndexMetadata.builder("test").putMapping("""
            { "dynamic": true, "properties": { "value": { "type": "keyword" } } }""").settings(settings).primaryTerm(0, 1).build();
        IndexShard shard = newShard(new ShardId(metadata.getIndex(), 0), true, "n1", metadata, null);
        recoverShardFromStore(shard);

        // A recovered source of a strict columnar index carries the names that the re-parse cannot derive.
        Translog.Index op = new Translog.Index(
            "1",
            UNASSIGNED_SEQ_NO,
            shard.getOperationPrimaryTerm(),
            1,
            new BytesArray("{\"value\":\"a\",\"_ignored\":[\"beyond_limit\"]}"),
            null,
            -1
        );
        Engine.Result result = shard.applyTranslogOperation(op, Engine.Operation.Origin.PRIMARY);
        assertThat(result.getFailure(), equalTo(null));
        shard.refresh("test");
        assertThat(countIgnored(shard), equalTo(1));

        // The shard is closed without a flush, so the next start replays its own translog.
        shard = reinitShard(shard);
        recoverShardFromStore(shard);
        assertThat(countIgnored(shard), equalTo(1));
        closeShards(shard);
    }

    private static int countIgnored(IndexShard shard) throws IOException {
        try (Engine.Searcher searcher = shard.acquireSearcher("test")) {
            return new IndexSearcher(searcher.getDirectoryReader()).count(new FieldExistsQuery(IgnoredFieldMapper.NAME));
        }
    }
}
