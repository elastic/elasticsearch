/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.columnar;

import org.elasticsearch.action.admin.indices.settings.get.GetSettingsResponse;
import org.elasticsearch.action.admin.indices.template.put.PutComponentTemplateAction;
import org.elasticsearch.action.admin.indices.template.put.TransportPutComposableIndexTemplateAction;
import org.elasticsearch.action.bulk.BulkRequestBuilder;
import org.elasticsearch.cluster.metadata.ComponentTemplate;
import org.elasticsearch.cluster.metadata.ComposableIndexTemplate;
import org.elasticsearch.cluster.metadata.Template;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.test.ESSingleNodeTestCase;
import org.elasticsearch.xcontent.XContentType;
import org.junit.Before;

import java.io.IOException;
import java.util.List;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.hamcrest.Matchers.containsString;

public class ColumnarStringCompressionIndexTests extends ESSingleNodeTestCase {

    private static final String CHUNK_SIZE = "index.columnar.string.compression.chunk_size";
    private static final String LEVEL = "index.columnar.string.compression.level";
    private static final int DOCS = 1500;

    private static final String TEXT_MAPPING = """
        { "properties": { "@timestamp": { "type": "date" }, "message": { "type": "text", "index": false } } }
        """;
    private static final String KEYWORD_MAPPING = """
        { "properties": { "@timestamp": { "type": "date" }, "low": { "type": "keyword" }, "high": { "type": "keyword" } } }
        """;

    private String[] vocabulary;
    private int twins;

    @Before
    public void requireFeatureFlag() {
        assumeTrue("requires the columnar string compression settings to be available", IndexSettings.columnarStringCompressionAvailable());
        vocabulary = new String[2000];
        for (int i = 0; i < vocabulary.length; i++) {
            vocabulary[i] = "w" + Integer.toHexString(randomInt(0xffffff));
        }
    }

    public void testTheSettingsReachTheWritersOnFlushAndMerge() throws IOException {
        final IndexMode mode = randomFrom(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR);
        final String mapping = randomFrom(TEXT_MAPPING, KEYWORD_MAPPING);
        final long[] control = writtenBytes(mode, mapping, Settings.EMPTY);
        final long[] chunkOnly = writtenBytes(mode, mapping, Settings.builder().put(CHUNK_SIZE, "64kb").build());
        final long[] levelOnly = writtenBytes(mode, mapping, Settings.builder().put(LEVEL, 9).build());
        assertNotEquals("flush, chunk size alone", control[0], chunkOnly[0]);
        assertNotEquals("merge, chunk size alone", control[1], chunkOnly[1]);
        assertNotEquals("flush, level alone", control[0], levelOnly[0]);
        assertNotEquals("merge, level alone", control[1], levelOnly[1]);
    }

    public void testModesThatAreNotStrictColumnarAcceptTheSettingsAndWriteNoColumns() throws IOException {
        final IndexMode mode = randomFrom(IndexMode.STANDARD, IndexMode.LOGSDB);
        final String index = createIndex(mode, TEXT_MAPPING, Settings.builder().put(CHUNK_SIZE, "64kb").put(LEVEL, 9).build());
        indexDocs(index, 0, DOCS, true);
        flush(index);
        assertEquals(0L, ColumnDataFiles.total(shardOf(index)));
    }

    public void testIndexAndTemplateApisAcceptTheSettingsAndRejectInvalidValues() throws IOException {
        final IndexMode mode = randomFrom(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR);
        final String direct = createIndex(mode, TEXT_MAPPING, Settings.builder().put(CHUNK_SIZE, "64kb").put(LEVEL, 3).build());
        assertSettings(direct, "64kb", "3");

        putComponent("early", Settings.builder().put(CHUNK_SIZE, "64kb").put(LEVEL, 3).build());
        putComponent("late", Settings.builder().put(CHUNK_SIZE, "1mb").build());
        putComponent(
            "mode",
            Settings.builder().put(IndexSettings.MODE.getKey(), mode.getName()).put("index.number_of_replicas", 0).build()
        );
        putTemplate("composed", List.of("early", "mode", "late"));
        assertAcked(indicesAdmin().prepareCreate("composed-1").setMapping(TEXT_MAPPING));
        ensureGreen("composed-1");
        assertSettings("composed-1", "1mb", "3");

        final Exception rejected = expectThrows(Exception.class, () -> putComponent("invalid", Settings.builder().put(LEVEL, 10).build()));
        assertThat(rootMessage(rejected), containsString("must be <= 9"));
    }

    private long[] writtenBytes(IndexMode mode, String mapping, Settings extra) throws IOException {
        final String index = createIndex(mode, mapping, extra);
        final boolean text = mapping.contains("\"message\"");
        indexDocs(index, 0, DOCS / 2, text);
        flush(index);
        indexDocs(index, DOCS / 2, DOCS, text);
        flush(index);
        final long afterFlush = ColumnDataFiles.total(shardOf(index));
        indicesAdmin().prepareForceMerge(index).setMaxNumSegments(1).get();
        flush(index);
        return new long[] { afterFlush, ColumnDataFiles.total(shardOf(index)) };
    }

    private String createIndex(IndexMode mode, String mapping, Settings extra) {
        final String index = "twin-" + twins++;
        assertAcked(
            indicesAdmin().prepareCreate(index)
                .setSettings(
                    Settings.builder()
                        .put(extra)
                        .put(IndexSettings.MODE.getKey(), mode.getName())
                        .put("index.number_of_shards", 1)
                        .put("index.number_of_replicas", 0)
                        .put("index.refresh_interval", "-1")
                        .put("index.merge.policy.segments_per_tier", 100)
                )
                .setMapping(mapping)
        );
        ensureGreen(index);
        return index;
    }

    private void indexDocs(String index, int from, int to, boolean text) {
        final BulkRequestBuilder bulk = client().prepareBulk();
        for (int doc = from; doc < to; doc++) {
            final StringBuilder source = new StringBuilder("{\"@timestamp\":").append(1_700_000_000_000L + doc);
            if (text) {
                final StringBuilder message = new StringBuilder();
                for (int word = 0; word < 300; word++) {
                    message.append(vocabulary[(doc * 31 + word * 17) % vocabulary.length]).append(' ');
                }
                source.append(",\"message\":\"").append(message).append('"');
            } else {
                source.append(",\"low\":\"host-")
                    .append(doc % 25)
                    .append("\",\"high\":\"unique-")
                    .append(doc)
                    .append("-")
                    .append("x".repeat(40))
                    .append('"');
            }
            bulk.add(prepareIndex(index).setId(Integer.toString(doc)).setSource(source.append('}').toString(), XContentType.JSON));
        }
        assertFalse(bulk.get().hasFailures());
    }

    private void flush(String index) {
        indicesAdmin().prepareFlush(index).setForce(true).get();
        indicesAdmin().prepareRefresh(index).get();
    }

    private IndexShard shardOf(String index) {
        return getInstanceFromNode(IndicesService.class).indexServiceSafe(resolveIndex(index)).getShard(0);
    }

    private void assertSettings(String index, String chunkSize, String level) {
        final GetSettingsResponse response = indicesAdmin().prepareGetSettings(TEST_REQUEST_TIMEOUT, index).get();
        assertEquals(chunkSize, response.getSetting(index, CHUNK_SIZE));
        assertEquals(level, response.getSetting(index, LEVEL));
    }

    private void putComponent(String name, Settings settings) {
        assertAcked(
            client().execute(
                PutComponentTemplateAction.INSTANCE,
                new PutComponentTemplateAction.Request(name).componentTemplate(
                    new ComponentTemplate(new Template(settings, null, null), null, null)
                )
            ).actionGet()
        );
    }

    private void putTemplate(String name, List<String> components) {
        final ComposableIndexTemplate template = ComposableIndexTemplate.builder()
            .indexPatterns(List.of(name + "-*"))
            .componentTemplates(components)
            .template(new Template(null, null, null))
            .priority(randomLongBetween(100, 200))
            .build();
        assertAcked(
            client().execute(
                TransportPutComposableIndexTemplateAction.TYPE,
                new TransportPutComposableIndexTemplateAction.Request(name).indexTemplate(template)
            ).actionGet()
        );
    }

    private static String rootMessage(Exception e) {
        Throwable root = e;
        while (root.getCause() != null) {
            root = root.getCause();
        }
        return root.getMessage();
    }
}
