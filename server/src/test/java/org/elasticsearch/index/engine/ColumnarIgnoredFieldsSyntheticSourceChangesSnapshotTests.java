/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.engine;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.cluster.routing.SplitShardCountSummary;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.mapper.DocumentParsingException;
import org.elasticsearch.index.mapper.IgnoredFieldMapper;
import org.elasticsearch.index.mapper.ParsedDocument;
import org.elasticsearch.index.mapper.SourceToParse;
import org.elasticsearch.index.mapper.Uid;
import org.elasticsearch.index.translog.Translog;
import org.elasticsearch.xcontent.XContentType;

import java.util.List;
import java.util.Map;
import java.util.Objects;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;

public class ColumnarIgnoredFieldsSyntheticSourceChangesSnapshotTests extends ColumnarLuceneSyntheticSourceChangesSnapshotTests {

    @Override
    protected Settings indexSettings() {
        return Settings.builder()
            .put(super.indexSettings())
            // "value" uses up the whole budget, so every other dynamic field is beyond the limit
            .put("index.mapping.total_fields.limit", 1)
            .put("index.mapping.total_fields.ignore_dynamic_beyond_limit", true)
            .build();
    }

    public void testIgnoredFieldsBeyondTheLimitAreAddedToTheRecoveredSource() throws Exception {
        var mapperService = engine.engineConfig.getMapperService();
        ParsedDocument withIgnored = mapperService.documentMapper()
            .parse(new SourceToParse("1", new BytesArray("{\"value\":\"a\",\"beyond_limit\":42}"), XContentType.JSON));
        ParsedDocument withoutIgnored = mapperService.documentMapper()
            .parse(new SourceToParse("2", new BytesArray("{\"value\":\"b\"}"), XContentType.JSON));
        ParsedDocument withTwoIgnored = mapperService.documentMapper()
            .parse(new SourceToParse("3", new BytesArray("{\"value\":\"c\",\"beyond_a\":1,\"beyond_b\":2}"), XContentType.JSON));
        engine.index(indexForDoc(withIgnored));
        engine.index(indexForDoc(withTwoIgnored));
        engine.index(indexForDoc(withoutIgnored));
        engine.refresh("test");

        // the snapshot closes the searcher
        Engine.Searcher searcher = engine.acquireSearcher("test", Engine.SearcherScope.INTERNAL, SplitShardCountSummary.IRRELEVANT);
        try (
            Translog.Snapshot snapshot = newRandomSnapshot(
                mapperService,
                searcher,
                between(1, 10),
                0,
                engine.getLocalCheckpointTracker().getMaxSeqNo(),
                true,
                randomBoolean(),
                randomBoolean(),
                IndexVersion.current()
            )
        ) {
            int seen = 0;
            Translog.Operation op;
            while ((op = snapshot.next()) != null) {
                var index = (Translog.Index) op;
                Map<String, Object> source = XContentHelper.convertToMap(index.source(), false, XContentType.JSON).v2();
                if (Uid.decodeId(index.uid().bytes, index.uid().offset, index.uid().length).equals("1")) {
                    assertThat(source.get(IgnoredFieldMapper.NAME), equalTo("beyond_limit"));
                    // the replayed source restores _ignored, and only a replayed source may carry it
                    var replayed = new SourceToParse("1", index.source(), XContentType.JSON).asReplayed();
                    ParsedDocument parsed = mapperService.documentMapper().parse(replayed);
                    assertThat(
                        parsed.rootDoc()
                            .getFields(IgnoredFieldMapper.NAME)
                            .stream()
                            .map(f -> f.binaryValue())
                            .filter(Objects::nonNull)
                            .toList(),
                        hasItem(new BytesRef("beyond_limit"))
                    );
                    expectThrows(
                        DocumentParsingException.class,
                        () -> mapperService.documentMapper().parse(new SourceToParse("1", index.source(), XContentType.JSON))
                    );
                } else if (Uid.decodeId(index.uid().bytes, index.uid().offset, index.uid().length).equals("3")) {
                    assertThat(source.get(IgnoredFieldMapper.NAME), equalTo(List.of("beyond_a", "beyond_b")));
                } else {
                    assertThat(source.containsKey(IgnoredFieldMapper.NAME), equalTo(false));
                }
                seen++;
            }
            assertEquals(3, seen);
        }
    }
}
