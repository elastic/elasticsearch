/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.columnar;

import org.apache.lucene.index.DocValuesType;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.LeafReaderContext;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.routing.SplitShardCountSummary;
import org.elasticsearch.columnar.ColumnarFormat;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.index.engine.Engine;
import org.elasticsearch.index.mapper.ColumnarNullPolicy;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.test.ESSingleNodeTestCase;
import org.elasticsearch.test.index.IndexVersionUtils;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertHitCount;

/**
 * A text field written and read through the ColumNAR codec, end to end. The counterpart of
 * {@link ColumnarKeywordCodecTests}: the two fields are written in the same payload and differ in what they
 * are written with, so what is checked here is that a text column survives the format.
 */
public class ColumnarTextCodecTests extends ESSingleNodeTestCase {

    private static final String INDEX = "columnar-text-index";

    @Override
    protected boolean forbidPrivateIndexSettings() {
        // Need to set IndexVersion version of baseline ES819 index.
        return false;
    }

    private static final String FIELD = "body";

    public void testTextIsStoredByTheCodec() throws IOException {
        final IndexMode mode = randomFrom(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR);
        createIndex(INDEX, columnarSettings(mode, true), "@timestamp", "type=date", FIELD, "type=text");
        index(0, "\"a line of a log\"");
        indicesAdmin().prepareRefresh(INDEX).get();

        assertEquals("doc-values format of [" + FIELD + "]", ColumnarFormat.NAME, docValuesFormat());
    }

    /** With the codec off the same field keeps the format it had, so the gate is what moves it. */
    public void testTextIsNotStoredByTheCodecWhenItIsOff() throws IOException {
        final IndexMode mode = randomFrom(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR);
        createIndex(INDEX, columnarSettings(mode, false), "@timestamp", "type=date", FIELD, "type=text");
        index(0, "\"a line of a log\"");
        indicesAdmin().prepareRefresh(INDEX).get();

        assertNotEquals(ColumnarFormat.NAME, docValuesFormat());
    }

    public void testTextIsSearchableAndReadableThroughTheCodec() throws IOException {
        createIndex(
            INDEX,
            columnarSettings(randomFrom(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR), true),
            "@timestamp",
            "type=date",
            FIELD,
            "type=text"
        );
        index(0, "\"the quick brown fox\"");
        index(1, "[\"first sentence\", \"second sentence\"]");
        indicesAdmin().prepareRefresh(INDEX).get();

        assertEquals(ColumnarFormat.NAME, docValuesFormat());
        // The terms are still indexed, and the values still come back whole from the column.
        assertHitCount(client().prepareSearch(INDEX).setQuery(QueryBuilders.matchQuery(FIELD, "quick")), 1);
        assertHitCount(client().prepareSearch(INDEX).setQuery(QueryBuilders.matchQuery(FIELD, "sentence")), 1);
        assertEquals("the quick brown fox", client().prepareGet(INDEX, "0").get().getSourceAsMap().get(FIELD));
        assertEquals(List.of("first sentence", "second sentence"), client().prepareGet(INDEX, "1").get().getSourceAsMap().get(FIELD));
    }

    /**
     * The codec stores a document's values separately and puts them back together on the way out, so an array has to come back
     * through {@code _source} as it went in, with its values in place. An inline null is dropped, unless the index was created before
     * {@link IndexVersions#COLUMNAR_DROPS_NULL_ELEMENTS_FEATURE_FLAG}, which keeps its position.
     */
    public void testArraysAndNullsRoundTripThroughSource() throws IOException {
        final IndexMode mode = randomFrom(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR);
        final IndexVersion version = randomFrom(
            IndexVersion.current(),
            IndexVersionUtils.getPreviousVersion(IndexVersions.COLUMNAR_DROPS_NULL_ELEMENTS_FEATURE_FLAG)
        );
        createIndex(
            INDEX,
            Settings.builder().put(IndexSettings.MODE.getKey(), mode).put(IndexMetadata.SETTING_VERSION_CREATED, version).build(),
            "@timestamp",
            "type=date",
            FIELD,
            "type=text"
        );
        final boolean dropsNulls = ColumnarNullPolicy.dropsNulls(mode, version);
        // Each array as it goes in, beside what _source has to render it as; a lone value is not wrapped in a list.
        final List<Map.Entry<String, Object>> cases = List.of(
            Map.entry("[\"first\", null, \"third\"]", dropsNulls ? List.of("first", "third") : Arrays.asList("first", null, "third")),
            Map.entry("[null, \"only value\"]", dropsNulls ? "only value" : Arrays.asList(null, "only value")),
            Map.entry("[\"solo\"]", "solo"),
            Map.entry("[\"\", null, \"\"]", dropsNulls ? List.of("", "") : Arrays.asList("", null, "")),
            Map.entry("[\"same\", \"same\"]", List.of("same", "same"))
        );
        for (int i = 0; i < cases.size(); i++) {
            index(i, cases.get(i).getKey());
        }
        indicesAdmin().prepareRefresh(INDEX).get();

        assertEquals(ColumnarFormat.NAME, docValuesFormat());
        for (int i = 0; i < cases.size(); i++) {
            final Map<String, Object> source = client().prepareGet(INDEX, Integer.toString(i)).get().getSourceAsMap();
            assertEquals(version + " " + cases.get(i).getKey(), cases.get(i).getValue(), source.get(FIELD));
        }
    }

    private void index(int id, String json) {
        prepareIndex(INDEX).setId(Integer.toString(id))
            .setSource("{\"@timestamp\":\"2024-01-01T00:00:0" + id + "Z\",\"" + FIELD + "\":" + json + "}", XContentType.JSON)
            .get();
    }

    /**
     * A strictly columnar index, created just before {@link IndexVersions#COLUMNAR_CODEC_NO_FEATURE_FLAG} when it should not use
     * the codec, since every columnar index created from that version does.
     */
    private static Settings columnarSettings(IndexMode mode, boolean codecEnabled) {
        final Settings.Builder settings = Settings.builder().put(IndexSettings.MODE.getKey(), mode);
        if (codecEnabled == false) {
            settings.put(
                IndexMetadata.SETTING_VERSION_CREATED,
                IndexVersionUtils.getPreviousVersion(IndexVersions.COLUMNAR_CODEC_NO_FEATURE_FLAG)
            );
        }
        return settings.build();
    }

    /** The doc-values format the field's values were actually written with. */
    private String docValuesFormat() throws IOException {
        final IndexShard shard = getInstanceFromNode(IndicesService.class).indexServiceSafe(resolveIndex(INDEX)).getShard(0);
        try (Engine.Searcher searcher = shard.acquireExternalSearcher("test", SplitShardCountSummary.IRRELEVANT)) {
            String format = null;
            boolean found = false;
            for (LeafReaderContext leaf : searcher.getLeafContexts()) {
                final FieldInfo fieldInfo = leaf.reader().getFieldInfos().fieldInfo(FIELD);
                if (fieldInfo != null && fieldInfo.getDocValuesType() != DocValuesType.NONE) {
                    if (found) {
                        assertEquals(
                            "leaves disagree on the doc-values format",
                            format,
                            fieldInfo.getAttribute("PerFieldDocValuesFormat.format")
                        );
                    }
                    format = fieldInfo.getAttribute("PerFieldDocValuesFormat.format");
                    found = true;
                }
            }
            assertTrue("expected a text doc-values field to assert on", found);
            return format;
        }
    }
}
