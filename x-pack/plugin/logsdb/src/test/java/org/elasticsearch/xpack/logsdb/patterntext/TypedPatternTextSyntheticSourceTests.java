/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.logsdb.patterntext;

import org.apache.lucene.index.Term;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.TermQuery;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.MapperServiceTestCase;
import org.elasticsearch.index.mapper.ParsedDocument;
import org.elasticsearch.index.mapper.ValueFetcher;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xpack.logsdb.LogsDBPlugin;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;

/**
 * Tests reading {@code typed_pattern_text} messages back: synthetic {@code _source} and the value fetcher rebuild each message
 * from the template, the slots, the overflow records and {@code @timestamp}.
 */
public class TypedPatternTextSyntheticSourceTests extends MapperServiceTestCase {

    private static final long NANOS = Instant.parse("2026-12-10T05:55:00Z").getEpochSecond() * 1_000_000_000L + 123_456_789L;

    @Override
    protected Collection<Plugin> getPlugins() {
        return List.of(new LogsDBPlugin(Settings.EMPTY));
    }

    private static XContentBuilder typedMapping(CheckedConsumer<XContentBuilder, IOException> params) throws IOException {
        return fieldMapping(b -> {
            b.field("type", "typed_pattern_text");
            params.accept(b);
        });
    }

    private static XContentBuilder dataStreamMapping(String timestampType) throws IOException {
        return topMapping(
            b -> b.startObject("_data_stream_timestamp")
                .field("enabled", true)
                .endObject()
                .startObject("properties")
                .startObject("@timestamp")
                .field("type", timestampType)
                .endObject()
                .startObject("field")
                .field("type", "typed_pattern_text")
                .endObject()
                .endObject()
        );
    }

    private MapperService synthetic(XContentBuilder mapping) throws IOException {
        return createMapperService(
            IndexVersion.current(),
            Settings.builder().put("index.mapping.source.mode", "synthetic").build(),
            () -> true,
            mapping
        );
    }

    /** The synthetic {@code _source} of the one document {@code source} builds. */
    private String syntheticSourceOf(MapperService mapperService, CheckedConsumer<XContentBuilder, IOException> source) throws IOException {
        ParsedDocument doc = mapperService.documentMapper().parse(source(source));
        String[] result = new String[1];
        withLuceneIndex(
            mapperService,
            iw -> iw.addDocuments(doc.docs()),
            reader -> result[0] = syntheticSource(mapperService.documentMapper(), reader, 0)
        );
        return result[0];
    }

    private String rebuilt(MapperService mapperService, Object value) throws IOException {
        return syntheticSourceOf(mapperService, b -> b.field("field", value));
    }

    private static String json(String message) {
        return "{\"field\":\"" + message + "\"}";
    }

    public void testTypedArgumentsRenderAsWritten() throws IOException {
        MapperService mapperService = synthetic(typedMapping(b -> {}));
        assertEquals(
            json("value -42 and 1.5 from 10.0.0.1 at 12:00:00.000 user=bob id=deadbeef"),
            rebuilt(mapperService, TypedCarriers.mixed())
        );
    }

    public void testOverflowArgumentsKeepTheirText() throws IOException {
        MapperService mapperService = synthetic(typedMapping(b -> b.startObject("slots").field("I", 1).field("A", 1).endObject()));
        String message = "retry 3 then 007 for alice and bob";
        Map<String, Object> carrier = TypedCarriers.builder(message).i("3", 3).i("007", 7).text('A', "alice").text('A', "bob").carrier();
        assertEquals(json(message), rebuilt(mapperService, carrier));
    }

    public void testSlotNumbersRenderCanonically() throws IOException {
        MapperService mapperService = synthetic(typedMapping(b -> b.startObject("slots").field("F", 3).endObject()));
        Map<String, Object> carrier = TypedCarriers.builder("retry 007 of +3 at -0.0 or 1e3 or 1.50 from 010.0.0.1")
            .i("007", 7)
            .i("+3", 3)
            .f("-0.0", -0.0)
            .f("1e3", 1000.0)
            .f("1.50", 1.5)
            .ip("010.0.0.1", 10, 0, 0, 1)
            .carrier();
        assertEquals(json("retry 7 of 3 at -0.0 or 1000.0 or 1.5 from 10.0.0.1"), rebuilt(mapperService, carrier));
    }

    public void testPercentAndMultiByteLiterals() throws IOException {
        MapperService mapperService = synthetic(typedMapping(b -> {}));
        String message = "100% of café %s took 7 ms %";
        assertEquals(json(message), rebuilt(mapperService, TypedCarriers.builder(message).i("7", 7).carrier()));
    }

    public void testUnresolvedAndUnknownTypes() throws IOException {
        MapperService mapperService = synthetic(typedMapping(b -> {}));
        String message = "at yesterday noon or soon with 0x1f and x";
        Map<String, Object> carrier = TypedCarriers.builder(message)
            .unresolved("yesterday", 'T')
            .unresolved("noon", 'L')
            .text('V', "soon")
            .text('H', "0x1f")
            .text('U', "x")
            .carrier();
        assertEquals(json(message), rebuilt(mapperService, carrier));
    }

    public void testTimeRendersAsInstant() throws IOException {
        MapperService mapperService = synthetic(typedMapping(b -> {}));
        Map<String, Object> carrier = TypedCarriers.builder("started 2026-12-10 05:55:00,123456789 ok")
            .t("2026-12-10 05:55:00,123456789", NANOS, 3)
            .carrier();
        assertEquals(json("started 2026-12-10T05:55:00.123456789Z ok"), rebuilt(mapperService, carrier));
    }

    public void testWholeMessages() throws IOException {
        MapperService mapperService = synthetic(typedMapping(b -> {}));
        assertEquals(json("plain message 7"), rebuilt(mapperService, "plain message 7"));
        assertEquals(json("message only"), rebuilt(mapperService, Map.of("message", "message only")));
        assertEquals("{}", syntheticSourceOf(mapperService, b -> {}));
    }

    public void testTimestampArgumentFromMillisTimestamp() throws IOException {
        MapperService mapperService = synthetic(dataStreamMapping("date"));
        Map<String, Object> carrier = TypedCarriers.builder("2026-12-10 05:55:00,123456789 INFO")
            .t("2026-12-10 05:55:00,123456789", NANOS, 10)
            .carrier();
        String source = syntheticSourceOf(mapperService, b -> b.field("@timestamp", "2026-12-10T05:55:00.123Z").field("field", carrier));
        assertEquals("{\"@timestamp\":\"2026-12-10T05:55:00.123Z\",\"field\":\"2026-12-10T05:55:00.123456789Z INFO\"}", source);
    }

    public void testTimestampArgumentFromMillisTimestampWithoutSubMillis() throws IOException {
        MapperService mapperService = synthetic(dataStreamMapping("date"));
        long nanos = NANOS - 456_789L;
        Map<String, Object> carrier = TypedCarriers.builder("2026-12-10 05:55:00,123 INFO")
            .t("2026-12-10 05:55:00,123", nanos, 10)
            .carrier();
        String source = syntheticSourceOf(mapperService, b -> b.field("@timestamp", "2026-12-10T05:55:00.123Z").field("field", carrier));
        assertEquals("{\"@timestamp\":\"2026-12-10T05:55:00.123Z\",\"field\":\"2026-12-10T05:55:00.123Z INFO\"}", source);
    }

    public void testTimestampArgumentFromNanosTimestamp() throws IOException {
        MapperService mapperService = synthetic(dataStreamMapping("date_nanos"));
        Map<String, Object> carrier = TypedCarriers.builder("2026-12-10 05:55:00.123456789 INFO")
            .t("2026-12-10 05:55:00.123456789", NANOS, 10)
            .carrier();
        String source = syntheticSourceOf(
            mapperService,
            b -> b.field("@timestamp", "2026-12-10T05:55:00.123456789Z").field("field", carrier)
        );
        assertEquals("{\"@timestamp\":\"2026-12-10T05:55:00.123456789Z\",\"field\":\"2026-12-10T05:55:00.123456789Z INFO\"}", source);
    }

    public void testColumnarIndex() throws IOException {
        MapperService mapperService = createSytheticSourceMapperService(typedMapping(b -> {}), true);
        assertEquals(
            json("value -42 and 1.5 from 10.0.0.1 at 12:00:00.000 user=bob id=deadbeef"),
            rebuilt(mapperService, TypedCarriers.mixed())
        );
    }

    public void testIndexedMessageIsAnalyzedAndSearchable() throws IOException {
        MapperService mapperService = synthetic(typedMapping(b -> b.field("index", true)));
        ParsedDocument doc = mapperService.documentMapper().parse(source(b -> b.field("field", TypedCarriers.mixed())));
        withLuceneIndex(mapperService, iw -> iw.addDocuments(doc.docs()), reader -> {
            IndexSearcher searcher = newSearcher(reader);
            assertEquals(1, searcher.count(new TermQuery(new Term("field", "value"))));
            assertEquals(1, searcher.count(new TermQuery(new Term("field", "deadbeef"))));
            assertEquals(
                json("value -42 and 1.5 from 10.0.0.1 at 12:00:00.000 user=bob id=deadbeef"),
                syntheticSource(mapperService.documentMapper(), reader, 0)
            );
        });
    }

    public void testValueFetcher() throws IOException {
        MapperService mapperService = synthetic(typedMapping(b -> {}));
        ParsedDocument doc = mapperService.documentMapper().parse(source(b -> b.field("field", TypedCarriers.mixed())));
        withLuceneIndex(mapperService, iw -> iw.addDocuments(doc.docs()), reader -> {
            ValueFetcher fetcher = mapperService.fieldType("field").valueFetcher(createSearchExecutionContext(mapperService), null);
            fetcher.setNextReader(reader.leaves().get(0));
            assertEquals(
                List.of("value -42 and 1.5 from 10.0.0.1 at 12:00:00.000 user=bob id=deadbeef"),
                fetcher.fetchValues(null, 0, new ArrayList<>())
            );
        });
    }
}
