/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper.extras;

import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.SegmentInfo;
import org.apache.lucene.store.Directory;
import org.elasticsearch.action.bulk.BulkRequestBuilder;
import org.elasticsearch.cluster.routing.SplitShardCountSummary;
import org.elasticsearch.common.lucene.Lucene;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.engine.Engine;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.test.ESSingleNodeTestCase;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;
import java.util.Collection;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.hamcrest.Matchers.greaterThan;

public class MatchOnlyTextFieldStringCompressionTests extends ESSingleNodeTestCase {

    private static final int DOCS = 200;

    @Override
    protected Collection<Class<? extends Plugin>> getPlugins() {
        return List.of(MapperExtrasPlugin.class);
    }

    public void testTheSettingsReachTheWriterOfAMatchOnlyTextFieldAndLeaveItsValuesAlone() throws IOException {
        assumeTrue("requires the columnar string compression settings to be available", IndexSettings.columnarStringCompressionAvailable());
        final String block = randomAlphaOfLength(6 * 1024);

        final long defaults = columnBytes("defaults", Settings.EMPTY, block);
        final long configured = columnBytes(
            "configured",
            Settings.builder()
                .put("index.columnar.string.compression.chunk_size", "4kb")
                .put("index.columnar.string.compression.level", 9)
                .build(),
            block
        );

        assertNotEquals("the settings reach the writer", defaults, configured);
    }

    private long columnBytes(String index, Settings configured, String block) throws IOException {
        final String mapping = "{\"properties\":{\"message\":{\"type\":\"match_only_text\"}}}";
        assertAcked(
            indicesAdmin().prepareCreate(index)
                .setSettings(
                    Settings.builder()
                        .put(configured)
                        .put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
                        .put("index.number_of_shards", 1)
                        .put("index.number_of_replicas", 0)
                        .put("index.compound_format", false)
                )
                .setMapping(mapping)
        );
        ensureGreen(index);

        final BulkRequestBuilder bulk = client().prepareBulk();
        for (int doc = 0; doc < DOCS; doc++) {
            bulk.add(prepareIndex(index).setId(Integer.toString(doc)).setSource("{\"message\":\"" + block + "\"}", XContentType.JSON));
        }
        assertFalse(bulk.get().hasFailures());
        indicesAdmin().prepareForceMerge(index).setMaxNumSegments(1).get();
        indicesAdmin().prepareFlush(index).setForce(true).get();
        indicesAdmin().prepareRefresh(index).get();

        for (int doc : new int[] { 0, DOCS / 2, DOCS - 1 }) {
            final Map<String, Object> source = client().prepareGet(index, Integer.toString(doc)).get().getSourceAsMap();
            assertEquals(block, source.get("message"));
        }

        final IndexShard shard = getInstanceFromNode(IndicesService.class).indexServiceSafe(resolveIndex(index)).getShard(0);
        long bytes = 0;
        try (Engine.Searcher searcher = shard.acquireExternalSearcher("test", SplitShardCountSummary.IRRELEVANT)) {
            for (LeafReaderContext leaf : searcher.getDirectoryReader().leaves()) {
                final SegmentInfo info = Lucene.segmentReader(leaf.reader()).getSegmentInfo().info;
                if (info.getUseCompoundFile()) {
                    try (Directory compound = info.getCodec().compoundFormat().getCompoundReader(shard.store().directory(), info)) {
                        bytes += dataBytes(compound, compound.listAll());
                    }
                } else {
                    bytes += dataBytes(shard.store().directory(), info.files().toArray(String[]::new));
                }
            }
        }
        assertThat("no column data files in " + index, bytes, greaterThan(0L));
        return bytes;
    }

    private static long dataBytes(Directory directory, String[] files) throws IOException {
        long length = 0;
        for (String file : files) {
            if (file.endsWith(".cnd")) {
                length += directory.fileLength(file);
            }
        }
        return length;
    }
}
