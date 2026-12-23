/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.columnar;

import org.apache.lucene.codecs.CodecUtil;
import org.apache.lucene.index.DocValuesType;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.elasticsearch.action.bulk.BulkRequestBuilder;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.routing.SplitShardCountSummary;
import org.elasticsearch.columnar.ColumnarFormat;
import org.elasticsearch.columnar.FormatVersion;
import org.elasticsearch.common.lucene.Lucene;
import org.elasticsearch.common.network.NetworkAddress;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.Strings;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.index.codec.PerFieldFormatSupplier;
import org.elasticsearch.index.engine.Engine;
import org.elasticsearch.index.mapper.ColumnarNullPolicy;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.search.collapse.CollapseBuilder;
import org.elasticsearch.search.sort.SortOrder;
import org.elasticsearch.test.ESSingleNodeTestCase;
import org.elasticsearch.test.index.IndexVersionUtils;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertHitCount;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertResponse;
import static org.hamcrest.Matchers.greaterThan;

public class ColumnarKeywordCodecTests extends ESSingleNodeTestCase {

    private static final String INDEX = "columnar-index";

    @Override
    protected boolean forbidPrivateIndexSettings() {
        // Need to set IndexVersion version of baseline ES819 index.
        return false;
    }

    public void testKeywordRoundTripsThroughColumnarCodec() throws IOException {
        final IndexMode mode = randomFrom(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR);
        final String mapping = Strings.format("""
            {"properties":{"@timestamp":{"type":"date"},"kw":{"type":"keyword","multi_value":%s}}}""", randomBoolean());
        indicesAdmin().prepareCreate(INDEX).setSettings(columnarSettings(mode)).setMapping(mapping).get();
        prepareIndex(INDEX).setSource("@timestamp", "2024-01-01T00:00:00Z", "kw", "hello").get();
        prepareIndex(INDEX).setSource("@timestamp", "2024-01-01T00:00:01Z", "kw", "world").get();
        indicesAdmin().prepareRefresh(INDEX).get();

        assertKeywordFieldUsesColumnarFormat(INDEX);

        assertHitCount(client().prepareSearch(INDEX).setSize(0), 2);
        assertHitCount(client().prepareSearch(INDEX).setQuery(QueryBuilders.termQuery("kw", "hello")), 1);
        assertHitCount(client().prepareSearch(INDEX).setQuery(QueryBuilders.termQuery("kw", "world")), 1);
    }

    /**
     * A keyword in a columnar index is not indexed by default, so it may hold a value longer than Lucene's term limit. The codec's
     * term table cannot hold such a value, so the codec has to write it as an escape rather than fail the flush, and keep doing so
     * when segments are merged.
     */
    public void testKeywordLongerThanTermLimitRoundTripsThroughColumnarCodec() throws IOException {
        final IndexMode mode = randomFrom(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR);
        final String mapping = Strings.format("""
            {"properties":{"@timestamp":{"type":"date"},"kw":{"type":"keyword","multi_value":%s}}}""", randomBoolean());
        indicesAdmin().prepareCreate(INDEX).setSettings(columnarSettings(mode)).setMapping(mapping).get();

        final Map<String, String> firstBatch = keywordsWithRepeatedShortValues("first");
        firstBatch.put("at-limit", "a".repeat(IndexWriter.MAX_TERM_LENGTH));
        firstBatch.put("just-over", "b".repeat(IndexWriter.MAX_TERM_LENGTH + 1));
        firstBatch.put("well-over", "c".repeat(40_000));
        bulkIndexKeywords(firstBatch);
        assertEquals(
            "the refresh flushes the long values through the codec",
            0,
            indicesAdmin().prepareRefresh(INDEX).get().getFailedShards()
        );
        assertKeywordFieldUsesColumnarFormat(INDEX);
        assertKeywordsReadBack(firstBatch);

        final Map<String, String> secondBatch = keywordsWithRepeatedShortValues("second");
        secondBatch.put("well-over-again", "d".repeat(50_000));
        bulkIndexKeywords(secondBatch);
        assertEquals(0, indicesAdmin().prepareRefresh(INDEX).get().getFailedShards());

        // Deleting a document makes the merge read the values back and survey them again, rather than reuse what each segment recorded.
        client().prepareDelete(INDEX, "first-0").get();
        indicesAdmin().prepareForceMerge(INDEX).setMaxNumSegments(1).get();
        assertEquals(0, indicesAdmin().prepareRefresh(INDEX).get().getFailedShards());

        firstBatch.remove("first-0");
        assertKeywordsReadBack(firstBatch);
        assertKeywordsReadBack(secondBatch);
    }

    private static Map<String, String> keywordsWithRepeatedShortValues(String idPrefix) {
        final Map<String, String> keywordById = new LinkedHashMap<>();
        for (int i = 0; i < 200; i++) {
            keywordById.put(idPrefix + "-" + i, i % 2 == 0 ? "on" : "off");
        }
        return keywordById;
    }

    private void bulkIndexKeywords(Map<String, String> keywordById) {
        final BulkRequestBuilder bulk = client().prepareBulk();
        keywordById.forEach(
            (id, keyword) -> bulk.add(prepareIndex(INDEX).setId(id).setSource("@timestamp", "2024-01-01T00:00:00Z", "kw", keyword))
        );
        final var response = bulk.get();
        assertFalse(response.buildFailureMessage(), response.hasFailures());
    }

    private void assertKeywordsReadBack(Map<String, String> keywordById) {
        for (Map.Entry<String, String> entry : keywordById.entrySet()) {
            final Map<String, Object> source = client().prepareGet(INDEX, entry.getKey()).get().getSourceAsMap();
            assertEquals(entry.getKey(), entry.getValue(), source.get("kw"));
        }
    }

    public void testMultiValuedKeywordRoundTripsThroughColumnarCodec() throws IOException {
        final IndexMode mode = randomFrom(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR);
        createIndex(INDEX, columnarSettings(mode), "@timestamp", "type=date", "kw", "type=keyword");
        prepareIndex(INDEX).setSource("@timestamp", "2024-01-01T00:00:00Z", "kw", List.of("red", "green", "blue")).get();
        indicesAdmin().prepareRefresh(INDEX).get();

        assertKeywordFieldUsesColumnarFormat(INDEX);

        assertHitCount(client().prepareSearch(INDEX).setQuery(QueryBuilders.termQuery("kw", "red")), 1);
        assertHitCount(client().prepareSearch(INDEX).setQuery(QueryBuilders.termQuery("kw", "green")), 1);
        assertHitCount(client().prepareSearch(INDEX).setQuery(QueryBuilders.termQuery("kw", "blue")), 1);
        assertHitCount(client().prepareSearch(INDEX).setQuery(QueryBuilders.termQuery("kw", "yellow")), 0);
    }

    /**
     * The codec stores a document's values separately and puts them back together on the way out, so an array has to come back
     * through {@code _source} as it went in, with its values in place. An inline null is dropped, unless the index was created before
     * {@link IndexVersions#COLUMNAR_DROPS_NULL_ELEMENTS}, which keeps its position.
     */
    public void testMultiValuedKeywordWithNullsRoundTripsThroughSource() throws IOException {
        final IndexMode mode = randomFrom(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR);
        for (IndexVersion version : List.of(IndexVersion.current(), legacyNullsVersion())) {
            final String index = INDEX + "-" + version.id();
            createIndex(index, codecSettings(mode, version), "@timestamp", "type=date", "kw", "type=keyword");
            final boolean dropsNulls = ColumnarNullPolicy.dropsNulls(mode, version);
            // Each array as it goes in, beside what _source has to render it as; a lone value is not wrapped in a list.
            final List<Map.Entry<String, Object>> cases = List.of(
                Map.entry("[\"red\", null, \"blue\"]", dropsNulls ? List.of("red", "blue") : Arrays.asList("red", null, "blue")),
                Map.entry("[null, \"green\"]", dropsNulls ? "green" : Arrays.asList(null, "green")),
                Map.entry("[\"solo\"]", "solo"),
                Map.entry("[\"\", null, \"\"]", dropsNulls ? List.of("", "") : Arrays.asList("", null, "")),
                Map.entry("[\"dup\", \"dup\"]", List.of("dup", "dup"))
            );
            for (int i = 0; i < cases.size(); i++) {
                prepareIndex(index).setId(Integer.toString(i))
                    .setSource("{\"@timestamp\":\"2024-01-01T00:00:0" + i + "Z\",\"kw\":" + cases.get(i).getKey() + "}", XContentType.JSON)
                    .get();
            }
            indicesAdmin().prepareRefresh(index).get();

            assertKeywordFieldUsesColumnarFormat(index);

            for (int i = 0; i < cases.size(); i++) {
                final Map<String, Object> source = client().prepareGet(index, Integer.toString(i)).get().getSourceAsMap();
                assertEquals(version + " " + cases.get(i).getKey(), cases.get(i).getValue(), source.get("kw"));
            }
        }
    }

    /**
     * The codec's payload has to reconstruct {@code _source} exactly as the encoding it replaces does, including for the shapes that
     * carry no value at all — an empty array, and an array holding nothing but nulls. Rather than hardcode what those render as, this
     * indexes the same documents with the codec on and off and requires the two to agree. Both keep null elements, see
     * {@link #legacyNullsVersion()}.
     */
    public void testValuelessArraysRenderAsTheyDoWithoutTheCodec() throws IOException {
        final IndexMode mode = randomFrom(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR);
        final List<String> arrays = List.of("[null]", "[]", "[null, null]", "[\"a\"]", "[\"a\", null]");

        final String withCodec = INDEX + "-codec";
        final String withoutCodec = INDEX + "-no-codec";
        createIndex(withCodec, codecSettings(mode, legacyNullsVersion()), "@timestamp", "type=date", "kw", "type=keyword");
        createIndex(withoutCodec, columnarSettings(mode, false), "@timestamp", "type=date", "kw", "type=keyword");

        for (String index : List.of(withCodec, withoutCodec)) {
            for (int i = 0; i < arrays.size(); i++) {
                prepareIndex(index).setId(Integer.toString(i))
                    .setSource("{\"@timestamp\":\"2024-01-01T00:00:0" + i + "Z\",\"kw\":" + arrays.get(i) + "}", XContentType.JSON)
                    .get();
            }
            indicesAdmin().prepareRefresh(index).get();
        }

        // Without these the two indices agreeing would prove nothing if neither of them reached the codec.
        assertKeywordFieldUsesColumnarFormat(withCodec);
        assertKeywordFieldAvoidsColumnarFormat(withoutCodec);

        for (int i = 0; i < arrays.size(); i++) {
            final Map<String, Object> codec = client().prepareGet(withCodec, Integer.toString(i)).get().getSourceAsMap();
            final Map<String, Object> plain = client().prepareGet(withoutCodec, Integer.toString(i)).get().getSourceAsMap();
            assertEquals(arrays.get(i), plain.get("kw"), codec.get("kw"));
            assertEquals(arrays.get(i) + " field presence", plain.containsKey("kw"), codec.containsKey("kw"));
        }
    }

    /**
     * Collapse groups on the keyword's values whichever framing each index wrote them in, so a search over an index created before
     * the codec and one created with it collapses across both, as a data stream does across a rollover after an upgrade.
     */
    public void testCollapseAcrossIndicesWithAndWithoutTheCodec() throws IOException {
        final IndexMode mode = randomFrom(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR);
        final String withoutCodec = INDEX + "-no-codec";
        final String withCodec = INDEX + "-codec";
        createIndex(withoutCodec, columnarSettings(mode, false), "@timestamp", "type=date", "kw", "type=keyword");
        createIndex(withCodec, columnarSettings(mode, true), "@timestamp", "type=date", "kw", "type=keyword");

        indexKeyword(withoutCodec, "2024-06-01T10:00:00Z", "\"host-a\"");
        indexKeyword(withoutCodec, "2024-06-01T10:01:00Z", "[null, \"host-a\"]");
        indexKeyword(withoutCodec, "2024-06-01T10:02:00Z", "\"host-b\"");
        indexKeyword(withCodec, "2024-06-01T10:03:00Z", "[\"host-a\", null]");
        indexKeyword(withCodec, "2024-06-01T10:04:00Z", "\"host-c\"");
        indicesAdmin().prepareRefresh(withoutCodec, withCodec).get();

        assertKeywordFieldUsesColumnarFormat(withCodec);
        assertKeywordFieldAvoidsColumnarFormat(withoutCodec);

        assertResponse(
            client().prepareSearch(withoutCodec, withCodec)
                .setCollapse(new CollapseBuilder("kw"))
                .addSort("@timestamp", SortOrder.ASC)
                .setSize(10),
            response -> {
                assertHitCount(response, 5);
                final List<Object> groups = Arrays.stream(response.getHits().getHits()).map(hit -> hit.field("kw").getValue()).toList();
                assertEquals(List.of("host-a", "host-b", "host-c"), groups);
            }
        );
    }

    private void indexKeyword(String index, String timestamp, String kw) {
        prepareIndex(index).setSource("{\"@timestamp\":\"" + timestamp + "\",\"kw\":" + kw + "}", XContentType.JSON).get();
    }

    /**
     * A {@code multi_value: false} field is stored by the codec like any other, but it records no {@code .offsets} sidecar and so is not
     * array-ordered. It writes each document's value as its own bytes rather than a payload, so every reader of it has to take the blob
     * as the value — this pins that against the same field with the codec off.
     */
    public void testSingleValuedFieldRendersAsItDoesWithoutTheCodec() throws IOException {
        final IndexMode mode = randomFrom(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR);
        final String mapping = """
            {"properties":{"@timestamp":{"type":"date"},"kw":{"type":"keyword","multi_value":false}}}""";
        final List<String> values = List.of("\"solo\"", "\"\"", "null");

        final String withCodec = INDEX + "-sv-codec";
        final String withoutCodec = INDEX + "-sv-no-codec";
        for (boolean codecEnabled : new boolean[] { true, false }) {
            final String index = codecEnabled ? withCodec : withoutCodec;
            indicesAdmin().prepareCreate(index).setSettings(columnarSettings(mode, codecEnabled)).setMapping(mapping).get();
            final BulkRequestBuilder bulk = client().prepareBulk();
            for (int i = 0; i < values.size(); i++) {
                bulk.add(
                    prepareIndex(index).setId(Integer.toString(i))
                        .setSource("{\"@timestamp\":\"2024-01-01T00:00:0" + i + "Z\",\"kw\":" + values.get(i) + "}", XContentType.JSON)
                );
            }
            final var response = bulk.get();
            assertFalse(response.buildFailureMessage(), response.hasFailures());
            indicesAdmin().prepareRefresh(index).get();
        }

        // Without these the two indices agreeing would prove nothing if neither of them reached the codec.
        assertKeywordFieldUsesColumnarFormat(withCodec);
        assertKeywordFieldAvoidsColumnarFormat(withoutCodec);

        for (int i = 0; i < values.size(); i++) {
            final Map<String, Object> codec = client().prepareGet(withCodec, Integer.toString(i)).get().getSourceAsMap();
            final Map<String, Object> plain = client().prepareGet(withoutCodec, Integer.toString(i)).get().getSourceAsMap();
            assertEquals(values.get(i), plain.get("kw"), codec.get("kw"));
        }
    }

    /**
     * An index sorted by a field holding at most one value per document, in either framing. The flushed
     * segment is sorted by what the indexing buffer holds and the merged one by what the column holds, so both are checked: one batch,
     * and several batches force-merged. Documents without the field sort to whichever end {@code missing} names.
     */
    public void testIndexSortedByKeywordWithOneValuePerDocument() throws IOException {
        final boolean descending = randomBoolean();
        final boolean missingFirst = randomBoolean();
        final String mapping = Strings.format("""
            {"properties":{"@timestamp":{"type":"date"},"kw":{"type":"keyword","multi_value":%s}}}""", randomBoolean());
        final List<String> values = new ArrayList<>();
        final int numDocs = between(50, 200);
        for (int i = 0; i < numDocs; i++) {
            values.add(switch (i % 6) {
                case 0 -> null;
                case 1 -> "";
                case 2 -> "term-" + (i % 5);
                default -> "value-" + randomAlphaOfLength(between(1, 8));
            });
        }
        final List<String> shuffled = new ArrayList<>(values);
        Collections.shuffle(shuffled, random());

        final List<String> expected = new ArrayList<>();
        values.stream()
            .filter(v -> v != null)
            .sorted(descending ? Comparator.reverseOrder() : Comparator.naturalOrder())
            .forEach(expected::add);
        final long nulls = values.stream().filter(v -> v == null).count();
        for (long n = 0; n < nulls; n++) {
            if (missingFirst) {
                expected.addFirst(null);
            } else {
                expected.add(null);
            }
        }

        for (boolean codecEnabled : new boolean[] { true, false }) {
            for (int batches : new int[] { 1, 3 }) {
                final String index = INDEX + "-sorted-" + codecEnabled + "-" + batches;
                final Settings settings = Settings.builder()
                    .put(columnarSettings(IndexMode.COLUMNAR, codecEnabled))
                    .put("index.sort.field", "kw")
                    .put("index.sort.order", descending ? "desc" : "asc")
                    .put("index.sort.missing", missingFirst ? "_first" : "_last")
                    // A scheduled refresh mid-bulk would leave the single batch in two segments, each sorted on its own.
                    .put("index.refresh_interval", -1)
                    .build();
                indicesAdmin().prepareCreate(index).setSettings(settings).setMapping(mapping).get();
                final int perBatch = (shuffled.size() + batches - 1) / batches;
                for (int from = 0; from < shuffled.size(); from += perBatch) {
                    final BulkRequestBuilder bulk = client().prepareBulk();
                    for (int i = from; i < Math.min(from + perBatch, shuffled.size()); i++) {
                        final Map<String, Object> source = new LinkedHashMap<>();
                        source.put("@timestamp", "2024-01-01T00:00:00Z");
                        if (shuffled.get(i) != null) {
                            source.put("kw", shuffled.get(i));
                        }
                        bulk.add(prepareIndex(index).setSource(source));
                    }
                    final var response = bulk.get();
                    assertFalse(response.buildFailureMessage(), response.hasFailures());
                    indicesAdmin().prepareRefresh(index).get();
                }
                if (batches > 1) {
                    indicesAdmin().prepareForceMerge(index).setMaxNumSegments(1).get();
                    indicesAdmin().prepareRefresh(index).get();
                }
                if (codecEnabled) {
                    assertKeywordFieldUsesColumnarFormat(index);
                } else {
                    assertKeywordFieldAvoidsColumnarFormat(index);
                }
                assertEquals(
                    "index order of [" + index + "] desc=" + descending + " missingFirst=" + missingFirst,
                    expected,
                    valuesInIndexOrder(index)
                );
            }
        }
    }

    // TODO: LUCENE11 (https://github.com/elastic/elasticsearch/issues/163164):
    // unmute when index.compound_format is wired to CompoundFormat; until then
    // force-merge packs .cfs and skipIndexBytes sees no top-level .cns.
    public void testThePlainSkipperIsPersistedOnlyForAPrimarySort() throws IOException {
        final int numDocs = 3000;
        final Map<String, Long> bytes = new LinkedHashMap<>();
        for (String variant : new String[] { "ascending", "descending", "descending-secondary", "ascending-with-missing" }) {
            final boolean secondary = variant.endsWith("secondary");
            final boolean descending = variant.startsWith("descending");
            final boolean missing = variant.endsWith("missing");
            final String index = INDEX + "-skipper-" + variant;
            final Settings.Builder settings = Settings.builder()
                .put(columnarSettings(IndexMode.COLUMNAR, true))
                .put("index.compound_format", false);
            if (secondary) {
                settings.putList("index.sort.field", "@timestamp", "kw").putList("index.sort.order", "asc", "desc");
            } else {
                settings.put("index.sort.field", "kw").put("index.sort.order", descending ? "desc" : "asc");
            }
            // An indexed field gets neither filters nor the bounds of its chunks, which is what this test leaves out.
            indicesAdmin().prepareCreate(index).setSettings(settings).setMapping(Strings.format("""
                {
                  "properties": {
                    "@timestamp": { "type": "date" },
                    "kw": { "type": "keyword", "index": %s, "doc_values": { "multi_value": false } }
                  }
                }""", secondary)).get();

            final List<Integer> order = new ArrayList<>();
            for (int i = 0; i < numDocs; i++) {
                order.add(i);
            }
            Collections.shuffle(order, random());
            final Map<String, String> values = new LinkedHashMap<>();
            for (int batch = 0; batch < 3; batch++) {
                final BulkRequestBuilder bulk = client().prepareBulk();
                for (int i = batch * numDocs / 3; i < (batch + 1) * numDocs / 3; i++) {
                    final int doc = order.get(i);
                    final Map<String, Object> source = new LinkedHashMap<>();
                    source.put("@timestamp", "2024-01-01T00:00:00Z");
                    if (missing == false || doc % 10 != 0) {
                        source.put("kw", Strings.format("v-%06d", doc));
                        values.put(Integer.toString(doc), Strings.format("v-%06d", doc));
                    }
                    bulk.add(prepareIndex(index).setId(Integer.toString(doc)).setSource(source));
                }
                final var response = bulk.get();
                assertFalse(response.buildFailureMessage(), response.hasFailures());
                indicesAdmin().prepareRefresh(index).get();
            }
            for (int doc = 0; doc < numDocs; doc += 7) {
                client().prepareDelete(index, Integer.toString(doc)).get();
                values.remove(Integer.toString(doc));
            }
            indicesAdmin().prepareRefresh(index).get();
            assertQueriesMatch(index, values);
            indicesAdmin().prepareForceMerge(index).setMaxNumSegments(1).get();
            indicesAdmin().prepareRefresh(index).get();
            assertKeywordFieldUsesColumnarFormat(index);
            assertQueriesMatch(index, values);
            bytes.put(variant, skipIndexBytes(index));
        }
        final long oneEntry = Long.BYTES + Integer.BYTES + Long.BYTES + Byte.BYTES;
        assertEquals(
            "ascending and descending primary sorts write the same bounds: " + bytes,
            bytes.get("ascending"),
            bytes.get("descending")
        );
        assertEquals(
            "documents without the field do not change them: " + bytes,
            bytes.get("ascending"),
            bytes.get("ascending-with-missing")
        );
        assertTrue("a secondary sort key writes none: " + bytes, bytes.get("descending-secondary") + oneEntry <= bytes.get("descending"));
    }

    // TODO: LUCENE11 (https://github.com/elastic/elasticsearch/issues/163164):
    // unmute when index.compound_format is wired to CompoundFormat; until then
    // force-merge packs .cfs and columnarFormatVersion sees no top-level .cnm.
    public void testAnIndexCreatedBeforeThePlainSkipperKeepsTheBaselineLayout() throws IOException {
        final Map<String, String> values = new LinkedHashMap<>();
        for (int doc = 0; doc < 3000; doc++) {
            values.put(Integer.toString(doc), Strings.format("v-%06d", doc));
        }
        final Map<IndexVersion, Long> bytes = new LinkedHashMap<>();
        final Map<IndexVersion, Integer> formatVersions = new LinkedHashMap<>();
        for (IndexVersion created : List.of(
            IndexVersions.COLUMNAR_CODEC_NO_FEATURE_FLAG,
            IndexVersions.COLUMNAR_PLAIN_SKIP_INDEX,
            IndexVersions.COLUMNAR_VALUES_LENGTH,
            IndexVersions.COLUMNAR_PLAIN_CHUNK_RANGE_SKIP,
            IndexVersions.COLUMNAR_PLAIN_SKIP_LIST
        )) {
            final String index = INDEX + "-created-" + created.id();
            final Settings.Builder settings = Settings.builder()
                .put(columnarSettings(IndexMode.COLUMNAR, true))
                .put(IndexMetadata.SETTING_VERSION_CREATED, created)
                .put("index.compound_format", false)
                .put("index.sort.field", "kw");
            indicesAdmin().prepareCreate(index).setSettings(settings).setMapping("""
                {
                  "properties": {
                    "kw": { "type": "keyword", "index": false, "doc_values": { "multi_value": false } }
                  }
                }""").get();
            for (int batch = 0; batch < 2; batch++) {
                final BulkRequestBuilder bulk = client().prepareBulk();
                final int firstDoc = batch * values.size() / 2;
                for (int doc = firstDoc; doc < firstDoc + values.size() / 2; doc++) {
                    bulk.add(prepareIndex(index).setId(Integer.toString(doc)).setSource("kw", values.get(Integer.toString(doc))));
                }
                final var response = bulk.get();
                assertFalse(response.buildFailureMessage(), response.hasFailures());
                indicesAdmin().prepareRefresh(index).get();
            }
            indicesAdmin().prepareForceMerge(index).setMaxNumSegments(1).get();
            indicesAdmin().prepareRefresh(index).get();
            assertKeywordFieldUsesColumnarFormat(index);
            assertQueriesMatch(index, values);
            bytes.put(created, skipIndexBytes(index));
            formatVersions.put(created, columnarFormatVersion(index));
        }
        final String both = INDEX + "-created-*";
        assertHitCount(client().prepareSearch(both).setSize(0).setTrackTotalHits(true), (long) formatVersions.size() * values.size());
        assertHitCount(
            client().prepareSearch(both).setQuery(QueryBuilders.termQuery("kw", values.get(Integer.toString(between(0, 2999))))),
            formatVersions.size()
        );
        assertEquals(FormatVersion.BASELINE.version(), (int) formatVersions.get(IndexVersions.COLUMNAR_CODEC_NO_FEATURE_FLAG));
        assertEquals(FormatVersion.VERSION_SKIP_INDEX_PLAIN.version(), (int) formatVersions.get(IndexVersions.COLUMNAR_PLAIN_SKIP_INDEX));
        assertEquals(FormatVersion.VERSION_VALUES_LENGTH.version(), (int) formatVersions.get(IndexVersions.COLUMNAR_VALUES_LENGTH));
        assertEquals(
            FormatVersion.VERSION_PLAIN_CHUNK_RANGES.version(),
            (int) formatVersions.get(IndexVersions.COLUMNAR_PLAIN_CHUNK_RANGE_SKIP)
        );
        assertEquals(FormatVersion.VERSION_PLAIN_SKIP_LIST.version(), (int) formatVersions.get(IndexVersions.COLUMNAR_PLAIN_SKIP_LIST));
        assertThat(
            "only the newer index writes the bounds of its primary sort: " + bytes,
            bytes.get(IndexVersions.COLUMNAR_PLAIN_SKIP_INDEX),
            greaterThan(bytes.get(IndexVersions.COLUMNAR_CODEC_NO_FEATURE_FLAG))
        );
    }

    /** An index from before the filters is the same index without them. */
    private static IndexVersion versionWithFilters(boolean filtered) {
        return filtered
            ? IndexVersionUtils.randomVersionBetween(IndexVersions.COLUMNAR_MEMBERSHIP_FILTER, IndexVersion.current())
            : IndexVersions.COLUMNAR_NO_NULL_SLOTS;
    }

    // TODO: LUCENE11 (https://github.com/elastic/elasticsearch/issues/163164):
    // unmute when index.compound_format is wired to CompoundFormat; until then
    // force-merge packs .cfs and skipIndexBytes sees no top-level .cns.
    public void testAKeywordFieldWithoutAnIndexWritesFiltersAndKeepsTermQueriesExact() throws IOException {
        assumeTrue("behind a feature flag", PerFieldFormatSupplier.COLUMNAR_MEMBERSHIP_FILTER_FEATURE_FLAG.isEnabled());
        // Several chunks of the default size, none of them in order.
        final List<String> values = new ArrayList<>();
        for (int doc = 0; doc < 40_000; doc++) {
            values.add("k-" + Long.toHexString(randomLong()) + "-" + doc);
        }
        final Map<Boolean, Long> bytes = new LinkedHashMap<>();
        for (boolean filtered : new boolean[] { false, true }) {
            final String index = INDEX + "-filtered-" + filtered;
            final Settings.Builder settings = Settings.builder()
                .put(columnarSettings(IndexMode.COLUMNAR, true))
                .put(IndexMetadata.SETTING_VERSION_CREATED, versionWithFilters(filtered));
            indicesAdmin().prepareCreate(index).setSettings(settings.put("index.compound_format", false)).setMapping("""
                {
                  "properties": {
                    "kw": { "type": "keyword", "index": false, "doc_values": { "multi_value": false } }
                  }
                }""").get();
            for (int from = 0; from < values.size(); from += 10_000) {
                final BulkRequestBuilder bulk = client().prepareBulk();
                for (int doc = from; doc < from + 10_000; doc++) {
                    bulk.add(prepareIndex(index).setId(Integer.toString(doc)).setSource("kw", values.get(doc)));
                }
                final var response = bulk.get();
                assertFalse(response.buildFailureMessage(), response.hasFailures());
                indicesAdmin().prepareRefresh(index).get();
            }
            indicesAdmin().prepareForceMerge(index).setMaxNumSegments(1).get();
            indicesAdmin().prepareRefresh(index).get();
            assertKeywordFieldUsesColumnarFormat(index);
            for (int i = 0; i < 10; i++) {
                assertHitCount(client().prepareSearch(index).setQuery(QueryBuilders.termQuery("kw", randomFrom(values))), 1);
            }
            assertHitCount(client().prepareSearch(index).setQuery(QueryBuilders.termQuery("kw", "k-absent")), 0);
            bytes.put(filtered, skipIndexBytes(index));
        }
        assertThat("filters sit in the skip index: " + bytes, bytes.get(true), greaterThan(bytes.get(false) + 10_000));
    }

    /**
     * A keyword field without an index that sorts after the primary field is written with the bounds of its chunks as well as
     * the filters, from the version that has them. Queries answer the same either way, and the skip index holds the bounds.
     */
    public void testASecondarySortFieldWithoutAnIndexWritesBoundsAndKeepsQueriesExact() throws IOException {
        assumeTrue("behind a feature flag", PerFieldFormatSupplier.COLUMNAR_MEMBERSHIP_FILTER_FEATURE_FLAG.isEnabled());
        final List<String> values = new ArrayList<>();
        for (int doc = 0; doc < 40_000; doc++) {
            values.add("k-" + Long.toHexString(randomLong()) + "-" + doc);
        }
        final Map<Boolean, Long> bytes = new LinkedHashMap<>();
        for (boolean bounded : new boolean[] { false, true }) {
            final String index = INDEX + "-bounded-" + bounded;
            final IndexVersion created = bounded
                ? IndexVersionUtils.randomVersionBetween(IndexVersions.COLUMNAR_PLAIN_CHUNK_RANGE_SKIP, IndexVersion.current())
                : IndexVersionUtils.randomVersionBetween(
                    IndexVersions.COLUMNAR_MEMBERSHIP_FILTER,
                    IndexVersionUtils.getPreviousVersion(IndexVersions.COLUMNAR_PLAIN_CHUNK_RANGE_SKIP)
                );
            final Settings.Builder settings = Settings.builder()
                .put(columnarSettings(IndexMode.COLUMNAR, true))
                .put(IndexMetadata.SETTING_VERSION_CREATED, created)
                .putList("index.sort.field", "group", "kw")
                .putList("index.sort.order", "asc", "asc");
            indicesAdmin().prepareCreate(index).setSettings(settings.put("index.compound_format", false)).setMapping("""
                {
                  "properties": {
                    "group": { "type": "keyword", "index": false, "doc_values": { "multi_value": false } },
                    "kw": { "type": "keyword", "index": false, "doc_values": { "multi_value": false } }
                  }
                }""").get();
            for (int from = 0; from < values.size(); from += 10_000) {
                final BulkRequestBuilder bulk = client().prepareBulk();
                for (int doc = from; doc < from + 10_000; doc++) {
                    bulk.add(prepareIndex(index).setId(Integer.toString(doc)).setSource("group", "g" + doc % 4, "kw", values.get(doc)));
                }
                final var response = bulk.get();
                assertFalse(response.buildFailureMessage(), response.hasFailures());
                indicesAdmin().prepareRefresh(index).get();
            }
            indicesAdmin().prepareForceMerge(index).setMaxNumSegments(1).get();
            indicesAdmin().prepareRefresh(index).get();
            assertKeywordFieldUsesColumnarFormat(index);
            for (int i = 0; i < 5; i++) {
                final String value = randomFrom(values);
                assertHitCount(client().prepareSearch(index).setQuery(QueryBuilders.termQuery("kw", value)), 1);
                assertHitCount(
                    client().prepareSearch(index).setQuery(QueryBuilders.prefixQuery("kw", value.substring(0, 6))),
                    countWithPrefix(values, value.substring(0, 6))
                );
            }
            final String low = values.get(between(0, values.size() - 1));
            final String high = values.get(between(0, values.size() - 1));
            final String from = low.compareTo(high) <= 0 ? low : high;
            final String to = low.compareTo(high) <= 0 ? high : low;
            final long inRange = values.stream().filter(v -> v.compareTo(from) >= 0 && v.compareTo(to) <= 0).count();
            assertHitCount(
                client().prepareSearch(index).setQuery(QueryBuilders.rangeQuery("kw").gte(from).lte(to)).setSize(0).setTrackTotalHits(true),
                inRange
            );
            assertHitCount(client().prepareSearch(index).setQuery(QueryBuilders.termQuery("kw", "k-absent")), 0);
            bytes.put(bounded, skipIndexBytes(index));
        }
        assertThat("the bounds sit in the skip index beside the filters: " + bytes, bytes.get(true), greaterThan(bytes.get(false)));
    }

    private static long countWithPrefix(List<String> values, String prefix) {
        return values.stream().filter(v -> v.startsWith(prefix)).count();
    }

    /** An ip field without points is a ColumNAR string column, so it gets the same filters and its term queries skip chunks. */
    // TODO: LUCENE11 (https://github.com/elastic/elasticsearch/issues/163164):
    // unmute when index.compound_format is wired to CompoundFormat; until then
    // force-merge packs .cfs and skipIndexBytes sees no top-level .cns.
    public void testAnIpFieldWithoutPointsWritesFiltersAndKeepsTermQueriesExact() throws IOException {
        assumeTrue("behind a feature flag", PerFieldFormatSupplier.COLUMNAR_MEMBERSHIP_FILTER_FEATURE_FLAG.isEnabled());
        final List<String> values = new ArrayList<>();
        for (int doc = 0; doc < 40_000; doc++) {
            values.add(NetworkAddress.format(randomIp(randomBoolean())));
        }
        final Map<Boolean, Long> bytes = new LinkedHashMap<>();
        for (boolean filtered : new boolean[] { false, true }) {
            final String index = INDEX + "-ip-filtered-" + filtered;
            final Settings.Builder settings = Settings.builder()
                .put(columnarSettings(IndexMode.COLUMNAR, true))
                .put(IndexMetadata.SETTING_VERSION_CREATED, versionWithFilters(filtered));
            indicesAdmin().prepareCreate(index).setSettings(settings.put("index.compound_format", false)).setMapping("""
                {
                  "properties": {
                    "ip": { "type": "ip", "index": false, "multi_value": false }
                  }
                }""").get();
            for (int from = 0; from < values.size(); from += 10_000) {
                final BulkRequestBuilder bulk = client().prepareBulk();
                for (int doc = from; doc < from + 10_000; doc++) {
                    bulk.add(prepareIndex(index).setId(Integer.toString(doc)).setSource("ip", values.get(doc)));
                }
                final var response = bulk.get();
                assertFalse(response.buildFailureMessage(), response.hasFailures());
                indicesAdmin().prepareRefresh(index).get();
            }
            indicesAdmin().prepareForceMerge(index).setMaxNumSegments(1).get();
            indicesAdmin().prepareRefresh(index).get();
            assertEquals(ColumnarFormat.NAME, docValuesFormat(index, "ip"));
            for (int i = 0; i < 10; i++) {
                final String present = randomFrom(values);
                assertHitCount(
                    client().prepareSearch(index).setQuery(QueryBuilders.termQuery("ip", present)),
                    values.stream().filter(present::equals).count()
                );
            }
            assertHitCount(client().prepareSearch(index).setQuery(QueryBuilders.termQuery("ip", "203.0.113.77")), 0);
            bytes.put(filtered, skipIndexBytes(index));
        }
        assertThat("filters sit in the skip index: " + bytes, bytes.get(true), greaterThan(bytes.get(false) + 10_000));
    }

    /**
     * An index created on or after {@link IndexVersions#COLUMNAR_NO_NULL_SLOTS} writes {@link FormatVersion#VERSION_NO_NULL_SLOTS}
     * or later. One created before it keeps its older format, whether it drops nulls or keeps a document of only nulls.
     */
    // TODO: LUCENE11 (https://github.com/elastic/elasticsearch/issues/163164):
    // unmute when index.compound_format is wired to CompoundFormat; until then
    // force-merge packs .cfs and columnarFormatVersion sees no top-level .cnm.
    public void testAnIndexThatDropsNullsWritesNoNullSlots() throws IOException {
        final IndexMode mode = randomFrom(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR);
        final List<String> docs = List.of("[null]", "[\"a\", null]", "\"\"", "[]", "[null, null]", "\"b\"");
        final Map<IndexVersion, FormatVersion> formats = Map.of(
            IndexVersion.current(),
            FormatVersion.CURRENT,
            IndexVersions.COLUMNAR_NO_NULL_SLOTS,
            FormatVersion.VERSION_NO_NULL_SLOTS,
            IndexVersionUtils.getPreviousVersion(IndexVersions.COLUMNAR_NO_NULL_SLOTS),
            FormatVersion.VERSION_VALUES_LENGTH,
            legacyNullsVersion(),
            FormatVersion.VERSION_SKIP_INDEX_PLAIN
        );
        for (IndexVersion created : formats.keySet()) {
            final String index = INDEX + "-created-" + created.id();
            final Settings settings = Settings.builder().put(codecSettings(mode, created)).put("index.compound_format", false).build();
            createIndex(index, settings, "@timestamp", "type=date", "kw", "type=keyword");
            for (int i = 0; i < docs.size(); i++) {
                prepareIndex(index).setId(Integer.toString(i))
                    .setSource("{\"@timestamp\":\"2024-01-01T00:00:0" + i + "Z\",\"kw\":" + docs.get(i) + "}", XContentType.JSON)
                    .get();
                // One segment per document gives the force merge inputs.
                indicesAdmin().prepareFlush(index).get();
            }
            final boolean dropsNulls = ColumnarNullPolicy.dropsNulls(mode, created);
            // Documents 0 and 4 hold only nulls.
            final List<String> withValue = dropsNulls ? List.of("1", "2", "5") : List.of("0", "1", "2", "4", "5");
            indicesAdmin().prepareRefresh(index).get();
            assertKeywordFieldUsesColumnarFormat(index);
            assertEquals("flushed " + created, withValue, hits(index, QueryBuilders.existsQuery("kw")));

            // Flushes write compound files, which hide the format version. The merge writes separate files, so read it after.
            indicesAdmin().prepareForceMerge(index).setMaxNumSegments(1).get();
            indicesAdmin().prepareRefresh(index).get();
            assertEquals("merged " + created, formats.get(created).version(), columnarFormatVersion(index));
            assertEquals("merged " + created, withValue, hits(index, QueryBuilders.existsQuery("kw")));
        }
    }

    private int columnarFormatVersion(String index) throws IOException {
        final IndexShard shard = getInstanceFromNode(IndicesService.class).indexServiceSafe(resolveIndex(index)).getShard(0);
        try (Engine.Searcher searcher = shard.acquireSearcher("test")) {
            final Set<Integer> versions = new HashSet<>();
            for (LeafReaderContext leaf : searcher.getLeafContexts()) {
                for (String file : Lucene.segmentReader(leaf.reader()).getSegmentInfo().files()) {
                    if (file.endsWith(".cnm")) {
                        try (IndexInput in = shard.store().directory().openInput(file, IOContext.READONCE)) {
                            CodecUtil.readBEInt(in);
                            in.readString();
                            versions.add(CodecUtil.readBEInt(in));
                        }
                    }
                }
            }
            assertEquals("one format version across the segments of [" + index + "] ", 1, versions.size());
            return versions.iterator().next();
        }
    }

    private void assertQueriesMatch(String index, Map<String, String> values) {
        final List<String> present = new ArrayList<>(values.values());
        for (int i = 0; i < 10; i++) {
            final String value = present.get(between(0, present.size() - 1));
            assertHitCount(client().prepareSearch(index).setQuery(QueryBuilders.termQuery("kw", value)), 1);
        }
        assertHitCount(client().prepareSearch(index).setQuery(QueryBuilders.termQuery("kw", "v-absent")), 0);
        final String low = Strings.format("v-%06d", between(0, 1500));
        final String high = Strings.format("v-%06d", between(1500, 2999));
        assertHitCount(
            client().prepareSearch(index).setQuery(QueryBuilders.rangeQuery("kw").gte(low).lt(high)),
            present.stream().filter(v -> v.compareTo(low) >= 0 && v.compareTo(high) < 0).count()
        );
        assertHitCount(
            client().prepareSearch(index).setQuery(QueryBuilders.prefixQuery("kw", "v-001")),
            present.stream().filter(v -> v.startsWith("v-001")).count()
        );
    }

    private long skipIndexBytes(String index) throws IOException {
        final IndexShard shard = getInstanceFromNode(IndicesService.class).indexServiceSafe(resolveIndex(index)).getShard(0);
        long bytes = 0;
        try (Engine.Searcher searcher = shard.acquireSearcher("test")) {
            for (LeafReaderContext leaf : searcher.getLeafContexts()) {
                for (String file : Lucene.segmentReader(leaf.reader()).getSegmentInfo().files()) {
                    if (file.endsWith(".cns")) {
                        bytes += shard.store().directory().fileLength(file);
                    }
                }
            }
        }
        return bytes;
    }

    /**
     * An index sorted by a multi-valued keyword with a {@code min} or {@code max} sort mode, merged from several segments that hold
     * deleted documents. The flushed segments are sorted from the indexing buffer, but the merged segment is sorted from the column
     * and the deletes shift the document ids it is read through, so a wrong merged order would go unnoticed by anything that only
     * looks at one segment. The merged order is checked against the order the values themselves dictate, which holds whatever
     * doc-values format the index's codec picks for the keyword.
     */
    public void testIndexSortedByMultiValuedKeywordAcrossMergeWithDeletes() throws IOException {
        final boolean max = randomBoolean();
        final boolean descending = randomBoolean();
        final boolean missingFirst = randomBoolean();
        final String mapping = """
            {"properties":{"@timestamp":{"type":"date"},"kw":{"type":"keyword"}}}""";

        final int numDocs = between(100, 300);
        final List<List<String>> docs = new ArrayList<>();
        for (int i = 0; i < numDocs; i++) {
            docs.add(switch (i % 7) {
                case 0 -> null;
                case 1 -> List.of();
                case 2 -> Arrays.asList((String) null);
                case 3 -> List.of("term-" + (i % 5));
                case 4 -> Arrays.asList("term-" + (i % 5), null, "value-" + randomAlphaOfLength(between(1, 6)));
                case 5 -> List.of("", "term-" + (i % 3));
                default -> {
                    final List<String> values = new ArrayList<>();
                    for (int v = between(2, 5); v > 0; v--) {
                        values.add(randomBoolean() ? "term-" + between(0, 4) : "value-" + randomAlphaOfLength(between(1, 8)));
                    }
                    yield values;
                }
            });
        }
        final List<Integer> order = new ArrayList<>();
        for (int i = 0; i < numDocs; i++) {
            order.add(i);
        }
        Collections.shuffle(order, random());
        final Set<String> deleted = new HashSet<>();
        for (int i = 0; i < numDocs; i++) {
            if (randomInt(4) == 0) {
                deleted.add(Integer.toString(i));
            }
        }
        final int batches = between(3, 5);

        final String index = INDEX + "-multi-sorted";
        final Settings settings = Settings.builder()
            .put(IndexSettings.MODE.getKey(), IndexMode.LOGSDB_COLUMNAR)
            .put("index.sort.field", "kw")
            .put("index.sort.mode", max ? "max" : "min")
            .put("index.sort.order", descending ? "desc" : "asc")
            .put("index.sort.missing", missingFirst ? "_first" : "_last")
            .build();
        indicesAdmin().prepareCreate(index).setSettings(settings).setMapping(mapping).get();
        final int perBatch = (numDocs + batches - 1) / batches;
        for (int from = 0; from < numDocs; from += perBatch) {
            final BulkRequestBuilder bulk = client().prepareBulk();
            for (int i = from; i < Math.min(from + perBatch, numDocs); i++) {
                final int doc = order.get(i);
                final Map<String, Object> source = new LinkedHashMap<>();
                source.put("@timestamp", "2024-01-01T00:00:00Z");
                if (docs.get(doc) != null) {
                    source.put("kw", docs.get(doc));
                }
                bulk.add(prepareIndex(index).setId(Integer.toString(doc)).setSource(source));
            }
            final var response = bulk.get();
            assertFalse(response.buildFailureMessage(), response.hasFailures());
            indicesAdmin().prepareRefresh(index).get();
        }
        for (String id : deleted) {
            client().prepareDelete(index, id).get();
        }
        indicesAdmin().prepareRefresh(index).get();
        indicesAdmin().prepareForceMerge(index).setMaxNumSegments(1).get();
        indicesAdmin().prepareRefresh(index).get();

        final String description = "max=" + max + " desc=" + descending + " missingFirst=" + missingFirst;
        final Map<String, List<String>> merged = valuesByIdInIndexOrder(index, numDocs);
        assertEquals(description, numDocs - deleted.size(), merged.size());
        for (String id : deleted) {
            assertFalse("deleted [" + id + "] is gone", merged.containsKey(id));
        }

        // The merge rewrites every value it keeps, so each surviving document has to come back holding what was indexed for it, less
        // the null elements where the index drops them.
        final boolean dropsNulls = ColumnarNullPolicy.dropsNulls(IndexMode.LOGSDB_COLUMNAR, IndexVersion.current());
        for (var doc : merged.entrySet()) {
            final List<String> indexed = docs.get(Integer.parseInt(doc.getKey()));
            final List<String> expected = indexed == null ? List.of()
                : dropsNulls ? indexed.stream().filter(v -> v != null).toList()
                : indexed;
            assertEquals("values of [" + doc.getKey() + "], " + description, expected, doc.getValue());
        }

        // The sort keys the surviving documents were indexed with, in the order the merged segment holds them, against the order the
        // keys dictate.
        final List<String> actualKeys = new ArrayList<>();
        for (String id : merged.keySet()) {
            final List<String> indexed = docs.get(Integer.parseInt(id));
            actualKeys.add(indexed == null ? null : sortKey(indexed, max));
        }
        final List<String> expectedKeys = new ArrayList<>(actualKeys);
        final Comparator<String> byKey = descending ? Comparator.<String>reverseOrder() : Comparator.<String>naturalOrder();
        expectedKeys.sort(Comparator.nullsFirst(byKey));
        if (missingFirst == false) {
            final long nulls = expectedKeys.stream().filter(k -> k == null).count();
            expectedKeys.removeIf(k -> k == null);
            for (long n = 0; n < nulls; n++) {
                expectedKeys.add(null);
            }
        }
        assertEquals("merged sort keys, " + description, expectedKeys, actualKeys);
    }

    /** The one value of {@code values} that the sort looks at, or {@code null} where the document has none. */
    private static String sortKey(List<String> values, boolean max) {
        return values.stream()
            .filter(v -> v != null)
            .reduce((a, b) -> (max ? a.compareTo(b) >= 0 : a.compareTo(b) <= 0) ? a : b)
            .orElse(null);
    }

    /** Each live document's {@code kw} values by id, in the order the one segment of {@code index} holds them. */
    private Map<String, List<String>> valuesByIdInIndexOrder(String index, int size) {
        final var response = client().prepareSearch(index).addSort("_doc", org.elasticsearch.search.sort.SortOrder.ASC).setSize(size).get();
        try {
            final Map<String, List<String>> ordered = new LinkedHashMap<>();
            for (var hit : response.getHits().getHits()) {
                final Object kw = hit.getSourceAsMap().get("kw");
                final List<String> values = new ArrayList<>();
                if (kw instanceof List<?> list) {
                    for (Object value : list) {
                        values.add((String) value);
                    }
                } else if (kw != null) {
                    values.add((String) kw);
                }
                ordered.put(hit.getId(), values);
            }
            return ordered;
        } finally {
            response.decRef();
        }
    }

    /** Each document's {@code kw} in the order the one segment of {@code index} holds them, {@code null} where it has none. */
    private List<String> valuesInIndexOrder(String index) {
        final var response = client().prepareSearch(index).addSort("_doc", org.elasticsearch.search.sort.SortOrder.ASC).setSize(1000).get();
        try {
            final List<String> ordered = new ArrayList<>();
            for (var hit : response.getHits().getHits()) {
                ordered.add((String) hit.getSourceAsMap().get("kw"));
            }
            return ordered;
        } finally {
            response.decRef();
        }
    }

    /**
     * With no inverted index to fall back on, the term-family queries scan the binary doc values themselves. The columnar payload is not
     * told to them by the mapping: {@code KeywordFieldType} hands them its binary format, which says the blobs are payloads. This pins
     * that, including the empty-term case, which rewrites to a length query and has to recognise the payload again.
     */
    public void testDocValuesOnlyQueriesReadTheColumnarPayload() throws IOException {
        final IndexMode mode = randomFrom(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR);
        final String mapping = """
            {"properties":{"@timestamp":{"type":"date"},"kw":{"type":"keyword","index":false}}}""";
        indicesAdmin().prepareCreate(INDEX).setSettings(columnarSettings(mode)).setMapping(mapping).get();

        final List<String> docs = List.of("[\"red\", null, \"blue\"]", "[\"green\"]", "[\"\"]", "[null]", "[]");
        for (int i = 0; i < docs.size(); i++) {
            prepareIndex(INDEX).setId(Integer.toString(i))
                .setSource("{\"@timestamp\":\"2024-01-01T00:00:0" + i + "Z\",\"kw\":" + docs.get(i) + "}", XContentType.JSON)
                .get();
        }
        indicesAdmin().prepareRefresh(INDEX).get();

        assertKeywordFieldUsesColumnarFormat(INDEX);

        // A value in a multi-valued document, one in a single-valued document, and one that is not there at all.
        assertHitCount(client().prepareSearch(INDEX).setQuery(QueryBuilders.termQuery("kw", "red")), 1);
        assertHitCount(client().prepareSearch(INDEX).setQuery(QueryBuilders.termQuery("kw", "blue")), 1);
        assertHitCount(client().prepareSearch(INDEX).setQuery(QueryBuilders.termQuery("kw", "green")), 1);
        assertHitCount(client().prepareSearch(INDEX).setQuery(QueryBuilders.termQuery("kw", "yellow")), 0);
        assertHitCount(client().prepareSearch(INDEX).setQuery(QueryBuilders.termsQuery("kw", "red", "green")), 2);
        assertHitCount(client().prepareSearch(INDEX).setQuery(QueryBuilders.prefixQuery("kw", "bl")), 1);
        assertHitCount(client().prepareSearch(INDEX).setQuery(QueryBuilders.wildcardQuery("kw", "gr*n")), 1);
        // The empty string is a real value here; a null slot and an empty array are not, and must not match it.
        assertHitCount(client().prepareSearch(INDEX).setQuery(QueryBuilders.termQuery("kw", "")), 1);
    }

    /**
     * A field that is null in one document and a value in the next. The mapper writes a payload for the null
     * — that is what keeps an explicit null distinct from an absent field — so the column holds one slot per
     * document and one of them is nothing, which leaves the slots and the documents in step without the
     * column being single-valued in the sense that every slot holds a value.
     */
    public void testExplicitNullsAlongsideSingleValues() throws IOException {
        final IndexMode mode = randomFrom(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR);
        final String mapping = """
            {"properties":{"@timestamp":{"type":"date"},"kw":{"type":"keyword","index":false}}}""";
        indicesAdmin().prepareCreate(INDEX).setSettings(columnarSettings(mode)).setMapping(mapping).get();

        final List<String> docs = List.of("\"a\"", "null", "\"\"", "\"b\"", "null");
        for (int i = 0; i < docs.size(); i++) {
            prepareIndex(INDEX).setId(Integer.toString(i))
                .setSource("{\"@timestamp\":\"2024-01-01T00:00:0" + i + "Z\",\"kw\":" + docs.get(i) + "}", XContentType.JSON)
                .get();
        }
        indicesAdmin().prepareRefresh(INDEX).get();

        assertKeywordFieldUsesColumnarFormat(INDEX);

        assertHitCount(client().prepareSearch(INDEX).setQuery(QueryBuilders.termQuery("kw", "a")), 1);
        assertHitCount(client().prepareSearch(INDEX).setQuery(QueryBuilders.termQuery("kw", "b")), 1);
        // The empty string is a real value in one document; the two nulls are not it.
        assertHitCount(client().prepareSearch(INDEX).setQuery(QueryBuilders.termQuery("kw", "")), 1);
        // A pattern that accepts the empty string still must not accept a null.
        assertHitCount(client().prepareSearch(INDEX).setQuery(QueryBuilders.regexpQuery("kw", "[ab]*")), 3);
    }

    /**
     * Every query shape the mapper can build, answered by the column and by the format it replaces, over the same
     * documents. The columnar path bisects, matches over ordinals and tests a term once for every value naming it,
     * which is a different implementation of every one of these - so the only thing that says it is right is that it
     * agrees with the path it is standing in for, on documents holding several values, nulls, and the empty string. Both keep null
     * elements, see {@link #legacyNullsVersion()}.
     */
    public void testEveryQueryShapeAgreesWithTheFormatItReplaces() throws IOException {
        final IndexMode mode = randomFrom(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR);
        final String mapping = """
            {"properties":{"@timestamp":{"type":"date"},"kw":{"type":"keyword","index":false}}}""";
        final List<String> docs = List.of(
            "\"alpha\"",
            "[\"alpha\", \"beta\"]",
            "[\"gamma\", null, \"alpha\"]",
            "null",
            "[null]",
            "\"\"",
            "[\"\", null]",
            "\"ALPHA\"",
            "\"alphabet\"",
            "[\"delta\", \"delta\"]",
            "\"zeta\"",
            "[]"
        );

        final String withCodec = INDEX + "-codec";
        final String withoutCodec = INDEX + "-no-codec";
        for (boolean on : new boolean[] { true, false }) {
            final String index = on ? withCodec : withoutCodec;
            indicesAdmin().prepareCreate(index)
                .setSettings(on ? codecSettings(mode, legacyNullsVersion()) : columnarSettings(mode, false))
                .setMapping(mapping)
                .get();
            for (int i = 0; i < docs.size(); i++) {
                prepareIndex(index).setId(Integer.toString(i))
                    .setSource("{\"@timestamp\":\"2024-01-01T00:00:0" + (i % 10) + "Z\",\"kw\":" + docs.get(i) + "}", XContentType.JSON)
                    .get();
            }
            indicesAdmin().prepareRefresh(index).get();
        }
        // Without these the two agreeing would prove nothing, since neither would have reached the codec.
        assertKeywordFieldUsesColumnarFormat(withCodec);
        assertKeywordFieldAvoidsColumnarFormat(withoutCodec);

        final Map<String, QueryBuilder> shapes = new LinkedHashMap<>();
        shapes.put("term", QueryBuilders.termQuery("kw", "alpha"));
        shapes.put("term empty", QueryBuilders.termQuery("kw", ""));
        shapes.put("term absent", QueryBuilders.termQuery("kw", "nothing"));
        shapes.put("terms", QueryBuilders.termsQuery("kw", "alpha", "zeta", "nothing"));
        shapes.put("terms with empty", QueryBuilders.termsQuery("kw", "", "delta"));
        shapes.put("prefix", QueryBuilders.prefixQuery("kw", "alph"));
        shapes.put("prefix empty", QueryBuilders.prefixQuery("kw", ""));
        shapes.put("prefix ci", QueryBuilders.prefixQuery("kw", "ALPH").caseInsensitive(true));
        shapes.put("range", QueryBuilders.rangeQuery("kw").gte("alpha").lte("delta"));
        shapes.put("range open lower", QueryBuilders.rangeQuery("kw").lt("beta"));
        shapes.put("range open upper", QueryBuilders.rangeQuery("kw").gt("delta"));
        shapes.put("range exclusive", QueryBuilders.rangeQuery("kw").gt("alpha").lt("zeta"));
        shapes.put("wildcard", QueryBuilders.wildcardQuery("kw", "al*a"));
        shapes.put("wildcard contains", QueryBuilders.wildcardQuery("kw", "*lph*"));
        shapes.put("wildcard ci", QueryBuilders.wildcardQuery("kw", "al*A").caseInsensitive(true));
        shapes.put("regexp", QueryBuilders.regexpQuery("kw", "[ad].*a"));
        shapes.put("regexp accepting empty", QueryBuilders.regexpQuery("kw", "[a-z]*"));
        shapes.put("fuzzy", QueryBuilders.fuzzyQuery("kw", "alpxa"));
        shapes.put("term ci", QueryBuilders.termQuery("kw", "ALPHA").caseInsensitive(true));

        for (var shape : shapes.entrySet()) {
            final List<String> columnar = hits(withCodec, shape.getValue());
            final List<String> plain = hits(withoutCodec, shape.getValue());
            assertEquals(shape.getKey(), plain, columnar);
        }

        // exists agrees too, though the two reach it differently: the codec writes a payload for a document whose slots are all
        // null and answers from that, while the format it replaces writes only the companion count and answers from ".counts".
        // Document 4 ("[null]") is the case that tells them apart, and both find it. A bare null (document 3) is dropped outright
        // under both, since there is no array position to keep it for, and so is the empty array of document 11.
        final List<String> existsColumnar = hits(withCodec, QueryBuilders.existsQuery("kw"));
        final List<String> existsPlain = hits(withoutCodec, QueryBuilders.existsQuery("kw"));
        assertTrue("an all-null array is present with the codec", existsColumnar.contains("4"));
        assertTrue("and without it", existsPlain.contains("4"));
        assertFalse("a bare null is absent either way", existsColumnar.contains("3") || existsPlain.contains("3"));
        assertFalse("an empty array is absent either way", existsColumnar.contains("11") || existsPlain.contains("11"));
        assertEquals("and the two agree on every document", existsPlain, existsColumnar);
    }

    /** The ids a query matches, in order, so a disagreement names the documents rather than just a count. */
    private List<String> hits(String index, QueryBuilder query) {
        final var response = client().prepareSearch(index)
            .setQuery(query)
            .addSort("_id", org.elasticsearch.search.sort.SortOrder.ASC)
            .setSize(100)
            .get();
        try {
            final List<String> ids = new ArrayList<>();
            for (var hit : response.getHits().getHits()) {
                ids.add(hit.getId());
            }
            return ids;
        } finally {
            response.decRef();
        }
    }

    private static Settings columnarSettings(IndexMode mode) {
        return columnarSettings(mode, true);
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

    /** A strictly columnar index with the codec, created at {@code created}. */
    private static Settings codecSettings(IndexMode mode, IndexVersion created) {
        return Settings.builder().put(IndexSettings.MODE.getKey(), mode).put(IndexMetadata.SETTING_VERSION_CREATED, created).build();
    }

    /**
     * The last version that keeps the null elements of an array, as the format the codec replaces does. A comparison of the codec
     * against that format is only like for like in an index created at this version.
     */
    private static IndexVersion legacyNullsVersion() {
        return IndexVersionUtils.getPreviousVersion(IndexVersions.COLUMNAR_DROPS_NULL_ELEMENTS);
    }

    private void assertKeywordFieldUsesColumnarFormat(String index) throws IOException {
        assertEquals("doc-values format of [kw] in [" + index + "]", ColumnarFormat.NAME, keywordDocValuesFormat(index));
    }

    private void assertKeywordFieldAvoidsColumnarFormat(String index) throws IOException {
        assertNotEquals("doc-values format of [kw] in [" + index + "]", ColumnarFormat.NAME, keywordDocValuesFormat(index));
    }

    /** The doc-values format the {@code kw} field's values were written with in {@code index}. */
    private String keywordDocValuesFormat(String index) throws IOException {
        return docValuesFormat(index, "kw");
    }

    private String docValuesFormat(String index, String field) throws IOException {
        final IndexShard shard = getInstanceFromNode(IndicesService.class).indexServiceSafe(resolveIndex(index)).getShard(0);
        try (Engine.Searcher searcher = shard.acquireExternalSearcher("test", SplitShardCountSummary.IRRELEVANT)) {
            String format = null;
            boolean found = false;
            for (LeafReaderContext leaf : searcher.getLeafContexts()) {
                final FieldInfo fieldInfo = leaf.reader().getFieldInfos().fieldInfo(field);
                if (fieldInfo != null && fieldInfo.getDocValuesType() != DocValuesType.NONE) {
                    final String leafFormat = fieldInfo.getAttribute("PerFieldDocValuesFormat.format");
                    if (found) {
                        assertEquals("leaves of [" + index + "] disagree on the doc-values format", format, leafFormat);
                    }
                    format = leafFormat;
                    found = true;
                }
            }
            assertTrue("expected a keyword doc-values field in [" + index + "] to assert on", found);
            return format;
        }
    }
}
