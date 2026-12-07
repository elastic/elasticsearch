/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.logsdb.patterntext;

import com.carrotsearch.randomizedtesting.annotations.ParametersFactory;

import org.apache.lucene.index.IndexableField;
import org.apache.lucene.index.LeafReaderContext;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.routing.SplitShardCountSummary;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.engine.Engine;
import org.elasticsearch.index.engine.EngineTestCase;
import org.elasticsearch.index.engine.TranslogOperationAsserter;
import org.elasticsearch.index.fieldvisitor.LeafStoredFieldLoader;
import org.elasticsearch.index.fieldvisitor.StoredFieldLoader;
import org.elasticsearch.index.mapper.FieldMapper;
import org.elasticsearch.index.mapper.IgnoredSourceFieldMapper;
import org.elasticsearch.index.mapper.LuceneDocument;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.ParsedDocument;
import org.elasticsearch.index.mapper.SeqNoFieldMapper;
import org.elasticsearch.index.mapper.SourceFieldMapper;
import org.elasticsearch.index.mapper.SourceFieldMetrics;
import org.elasticsearch.index.mapper.SourceLoader;
import org.elasticsearch.index.mapper.SourceToParse;
import org.elasticsearch.index.mapper.Uid;
import org.elasticsearch.index.translog.Translog;
import org.elasticsearch.plugins.MapperPlugin;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.logsdb.LogsDBPlugin;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import static org.elasticsearch.xpack.logsdb.patterntext.PreParsedTestUtils.M3;
import static org.elasticsearch.xpack.logsdb.patterntext.PreParsedTestUtils.encodeSpans;
import static org.elasticsearch.xpack.logsdb.patterntext.PreParsedTestUtils.esEquivalent;
import static org.elasticsearch.xpack.logsdb.patterntext.PreParsedTestUtils.messageOnly;
import static org.elasticsearch.xpack.logsdb.patterntext.PreParsedTestUtils.object;
import static org.elasticsearch.xpack.logsdb.patterntext.PreParsedTestUtils.randomTemplateId;
import static org.elasticsearch.xpack.logsdb.patterntext.PreParsedTestUtils.randomValid;
import static org.hamcrest.Matchers.instanceOf;

/**
 * Operation-based recovery replays each document's synthetic {@code _source}. A pre-parsed {@code pattern_text} value carries a
 * template id and arg boundaries that Elasticsearch's own split of the message would not reproduce, so these tests check that the
 * replayed operations index into exactly the Lucene fields the primary holds, and that values the replay can take verbatim are left
 * alone.
 */
public class PatternTextRecoverySourceTests extends EngineTestCase {

    private static final String TIMESTAMP = "2026-01-05T10:00:00Z";

    /** Where {@code body.text} sits, and the index mode around it. */
    enum Layout {
        OBJECT,
        SUBOBJECTS_FALSE,
        NESTED,
        COLUMNAR,
        LOGSDB
    }

    private final Layout layout;

    public PatternTextRecoverySourceTests(Layout layout) {
        this.layout = layout;
    }

    @ParametersFactory
    public static Iterable<Object[]> parameters() {
        return Arrays.stream(Layout.values()).map(layout -> new Object[] { layout }).toList();
    }

    @Override
    protected List<MapperPlugin> extraMappers() {
        return List.of(new LogsDBPlugin(Settings.EMPTY));
    }

    @Override
    protected Settings indexSettings() {
        Settings.Builder builder = Settings.builder().put(super.indexSettings());
        builder.put(IndexSettings.RECOVERY_USE_SYNTHETIC_SOURCE_SETTING.getKey(), true);
        switch (layout) {
            case OBJECT, SUBOBJECTS_FALSE, NESTED -> builder.put(
                IndexSettings.INDEX_MAPPER_SOURCE_MODE_SETTING.getKey(),
                SourceFieldMapper.Mode.SYNTHETIC.name()
            );
            case COLUMNAR -> builder.put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
                .put(IndexSettings.INDEX_MAPPER_SOURCE_MODE_SETTING.getKey(), SourceFieldMapper.Mode.COLUMNAR_STORED.name())
                .put(IndexSettings.SEQ_NO_INDEX_OPTIONS_SETTING.getKey(), SeqNoFieldMapper.SeqNoIndexOptions.DOC_VALUES_ONLY.name())
                .put(IndexSettings.DISABLE_SEQUENCE_NUMBERS.getKey(), randomBoolean());
            case LOGSDB -> builder.put(IndexSettings.MODE.getKey(), IndexMode.LOGSDB.getName());
        }
        return builder.build();
    }

    @Override
    protected String defaultMapping() {
        String body = switch (layout) {
            case SUBOBJECTS_FALSE -> """
                "body.text": { "type": "pattern_text" }""";
            case NESTED -> """
                "body": { "type": "nested", "properties": { "text": { "type": "pattern_text" } } }""";
            case OBJECT, COLUMNAR, LOGSDB -> """
                "body": { "properties": { "text": { "type": "pattern_text" } } }""";
        };
        String kept = keepsSource() == false ? "" : """
            ,
            "kept_parent": { "synthetic_source_keep": "all", "properties": { "text": { "type": "pattern_text" } } },
            "kept_field": { "type": "pattern_text", "synthetic_source_keep": "all" },
            "copy_src": { "type": "keyword", "copy_to": "copy_dest" },
            "copy_dest": { "type": "pattern_text" }""";
        // Columnar indices ignore dynamic: false, with a deprecation warning.
        String dynamic = layout == Layout.COLUMNAR ? "" : "\"dynamic\": false,";
        return String.format(Locale.ROOT, """
            {
              %s
              %s
              "properties": {
                %s,
                "raw": { "type": "pattern_text", "disable_templating": true }%s
              }
            }""", dynamic, layout == Layout.SUBOBJECTS_FALSE ? "\"subobjects\": false," : "", body, kept);
    }

    /**
     * Every replayed operation, parsed again, must produce the primary's Lucene fields. {@code _recovery_source_size} is the one
     * exception: it is the byte size of whichever source was parsed.
     */
    public void testReplayedSourceReindexesIdentically() throws IOException {
        int size = randomIntBetween(10, 50);
        List<BytesReference> sources = new ArrayList<>();
        for (int i = 0; i < size; i++) {
            sources.add(source(bodyText(randomBodyValues())));
            indexDoc(i, sources.get(i));
            if (frequently()) {
                engine.flush();
            }
        }
        engine.flush();

        List<Translog.Index> replayed = replayAll(size);
        for (int i = 0; i < size; i++) {
            Translog.Index op = replayed.get(i);
            assertEquals(
                "doc [" + i + "] replayed as " + op.source().utf8ToString(),
                describe(parse(i, sources.get(i))),
                describe(reparse(op))
            );
        }
    }

    /**
     * Values that synthetic {@code _source} reads back verbatim from {@code _ignored_source} already re-index identically, so the
     * replay must leave them as they are.
     */
    public void testKeptSourceIsNotPatched() throws IOException {
        assumeTrue("only these layouts map the fields that keep source", keepsSource());
        Map<String, Object> edge = edgeM3();
        List<BytesReference> sources = new ArrayList<>();
        sources.add(source(Map.of("kept_parent", Map.of("text", edge))));
        sources.add(source(Map.of("kept_field", edge)));
        sources.add(source(Map.of("copy_dest", edge)));
        sources.add(source(Map.of("copy_src", M3)));
        int keptArray = sources.size();
        if (layout == Layout.LOGSDB) {
            sources.add(source(Map.of("body", Map.of("text", List.of(edge)))));
        }

        for (int i = 0; i < sources.size(); i++) {
            indexDoc(i, sources.get(i));
        }
        engine.flush();

        Map<String, Map<String, Object>> primarySources = primarySyntheticSources();
        List<Translog.Index> replayed = replayAll(sources.size());
        for (int i = 0; i < sources.size(); i++) {
            Translog.Index op = replayed.get(i);
            assertEquals("doc [" + i + "]", primarySources.get(Uid.decodeId(op.uid())), sourceMap(op.source()));
            // a single-element array kept under synthetic_source_keep: arrays replays without its _ignored_source entry, as a
            // string does
            if (i != keptArray) {
                assertEquals("doc [" + i + "]", ignoredSource(parse(i, sources.get(i))), ignoredSource(reparse(op)));
            }
        }
    }

    /** A string, or an object that reproduces Elasticsearch's own split, replays as the plain message string. */
    public void testEsParsedDocumentsReplayAsStrings() throws IOException {
        int size = randomIntBetween(5, 20);
        List<String> messages = new ArrayList<>();
        for (int i = 0; i < size; i++) {
            String message = randomMessage();
            messages.add(message);
            indexDoc(i, source(bodyText(List.of(randomBoolean() ? message : esEquivalent(message)))));
        }
        engine.flush();

        List<Translog.Index> replayed = replayAll(size);
        for (int i = 0; i < size; i++) {
            assertEquals(List.of(messages.get(i)), bodyTextValues(sourceMap(replayed.get(i).source())));
        }
    }

    /** The replay rebuilds the object from the stored template and args: one span per stored arg, so a span with spaces splits. */
    public void testEdgeDocumentsReplayRebuiltObject() throws IOException {
        indexDoc(0, source(bodyText(List.of(edgeM3()))));
        engine.flush();

        Map<String, Object> expected = object(
            M3,
            "AAAAAAAAAAA",
            encodeSpans(new int[][] { { 3, 3, 'A' }, { 7, 3, 'A' }, { 11, 1, 'A' }, { 13, 8, 'A' }, { 22, 4, 'A' } })
        );
        assertEquals(List.of(expected), bodyTextValues(sourceMap(replayAll(1).get(0).source())));
    }

    /** A message over the length limit is stored raw; its replayed object keeps the given id and has no spans. */
    public void testLengthExceededReplaysEmptySpans() throws IOException {
        assumeTrue("raw text is not in strict columnar synthetic _source", supportsLengthExceeded());
        String message = longMessage();
        String id = randomTemplateId();
        indexDoc(0, source(bodyText(List.of(object(message, id, randomValid(message).get("spans").toString())))));
        engine.flush();

        assertEquals(List.of(object(message, id, "")), bodyTextValues(sourceMap(replayAll(1).get(0).source())));
    }

    /** With templating disabled the given id is not stored, so the plain message re-indexes identically. */
    public void testDisableTemplatingReplaysString() throws IOException {
        indexDoc(0, source(Map.of("raw", edgeM3())));
        engine.flush();

        assertEquals(M3, sourceMap(replayAll(1).get(0).source()).get("raw"));
    }

    public void testPatchLoaderOnlyForTemplatedFields() throws IOException {
        MapperService mapperService = mapperServiceAt(IndexVersion.current());
        assertNotNull(((FieldMapper) mapperService.mappingLookup().getMapper("body.text")).syntheticRecoverySourcePatchLoader());
        assertNotNull(mapperService.mappingLookup().syntheticRecoverySourcePatchLoader());
        assertNull(((FieldMapper) mapperService.mappingLookup().getMapper("raw")).syntheticRecoverySourcePatchLoader());
    }

    /**
     * Characterizes the translog asserter on a patched operation: it compares sources rather than Lucene fields, and accepts the
     * rebuilt object in place of the original one.
     */
    public void testTranslogOperationAsserterAcceptsPatchedOperation() throws IOException {
        int size = randomIntBetween(1, 10);
        List<Translog.Index> expected = new ArrayList<>();
        for (int i = 0; i < size; i++) {
            String message = randomMessage();
            ParsedDocument doc = parse(i, source(bodyText(List.of(randomValid(message)))));
            Engine.Index op = indexForDoc(doc);
            Engine.IndexResult result = engine.index(op);
            expected.add(
                new Translog.Index(
                    result.getId(),
                    result.getSeqNo(),
                    result.getTerm(),
                    result.getVersion(),
                    op.source().originalBytes(),
                    op.routing(),
                    op.getAutoGeneratedIdTimestamp()
                )
            );
        }
        engine.flush();

        TranslogOperationAsserter asserter = TranslogOperationAsserter.withEngineConfig(engine.config());
        List<Translog.Index> replayed = replayAll(size);
        for (int i = 0; i < size; i++) {
            assertTrue(asserter.assertSameIndexOperation(replayed.get(i), expected.get(i)));
        }
    }

    private MapperService mapperServiceAt(IndexVersion version) throws IOException {
        Settings settings = Settings.builder()
            .put(IndexSettings.INDEX_MAPPER_SOURCE_MODE_SETTING.getKey(), SourceFieldMapper.Mode.SYNTHETIC.name())
            .put(IndexMetadata.SETTING_VERSION_CREATED, version)
            .build();
        return createMapperService(settings, """
            { "properties": {
              "body": { "properties": { "text": { "type": "pattern_text" } } },
              "raw": { "type": "pattern_text", "disable_templating": true }
            } }""", extraMappers());
    }

    /**
     * Whether the mapping holds fields that keep their source in {@code _ignored_source}. Strict columnar mode keeps none, and
     * {@code subobjects: false} cannot flatten an object that keeps its source.
     */
    private boolean keepsSource() {
        return layout == Layout.OBJECT || layout == Layout.LOGSDB;
    }

    /**
     * Strict columnar synthetic {@code _source} omits a {@code pattern_text} value stored as raw text, a plain string included, so
     * the primary and the replay both lose it and there is nothing to compare.
     */
    private boolean supportsLengthExceeded() {
        return layout != Layout.COLUMNAR;
    }

    /** M3 with a made-up id and one span over the whole date, as an edge parser might send it. */
    private static Map<String, Object> edgeM3() {
        return object(M3, "AAAAAAAAAAA", encodeSpans(new int[][] { { 3, 23, 'T' } }));
    }

    /** The JSON source for {@code fields}, plus the timestamp a logsdb document carries. */
    private BytesReference source(Map<String, Object> fields) throws IOException {
        // first, where logsdb synthetic _source puts it, so that re-parsing keeps _ignored_source entries in the same order
        Map<String, Object> source = new LinkedHashMap<>();
        if (layout == Layout.LOGSDB) {
            source.put("@timestamp", TIMESTAMP);
        }
        source.putAll(fields);
        return BytesReference.bytes(JsonXContent.contentBuilder().map(source));
    }

    private ParsedDocument parse(int id, BytesReference source) {
        return mapperService.documentMapper().parse(new SourceToParse(Integer.toString(id), source, XContentType.JSON));
    }

    private void indexDoc(int id, BytesReference source) throws IOException {
        Engine.IndexResult result = engine.index(indexForDoc(parse(id, source)));
        if (result.getFailure() != null) {
            throw new AssertionError("failed to index doc [" + id + "]", result.getFailure());
        }
    }

    private ParsedDocument reparse(Translog.Index op) {
        XContentType type = XContentHelper.xContentType(op.source());
        return mapperService.documentMapper().parse(new SourceToParse(Uid.decodeId(op.uid()), op.source(), type, op.routing()));
    }

    /** Reads operations {@code 0..size-1} through the engine's changes snapshot, which replays synthetic source. */
    private List<Translog.Index> replayAll(int size) throws IOException {
        List<Translog.Index> operations = new ArrayList<>();
        try (
            Translog.Snapshot snapshot = engine.newChangesSnapshot(
                "test",
                0,
                size - 1,
                true,
                randomBoolean(),
                randomBoolean(),
                randomLongBetween(1, ByteSizeValue.ofMb(32).getBytes())
            )
        ) {
            Translog.Operation op;
            while ((op = snapshot.next()) != null) {
                assertThat(op, instanceOf(Translog.Index.class));
                operations.add((Translog.Index) op);
            }
        }
        assertEquals(size, operations.size());
        return operations;
    }

    /** The synthetic {@code _source} the primary serves to searches, by {@code _id}. */
    private Map<String, Map<String, Object>> primarySyntheticSources() throws IOException {
        engine.refresh("test");
        Map<String, Map<String, Object>> sources = new HashMap<>();
        SourceLoader loader = mapperService.mappingLookup().newSourceLoader(null, SourceFieldMetrics.NOOP, null);
        StoredFieldLoader storedFieldLoader = StoredFieldLoader.create(false, loader.requiredStoredFields());
        try (var searcher = engine.acquireSearcher("test", Engine.SearcherScope.INTERNAL, SplitShardCountSummary.IRRELEVANT)) {
            for (LeafReaderContext leaf : searcher.getIndexReader().leaves()) {
                LeafStoredFieldLoader leafStoredFields = storedFieldLoader.getLoader(leaf, null);
                SourceLoader.Leaf leafSource = loader.leaf(leaf, null);
                for (int doc = 0; doc < leaf.reader().maxDoc(); doc++) {
                    leafStoredFields.advanceTo(doc);
                    if (leafStoredFields.id() != null) {
                        sources.put(leafStoredFields.id(), leafSource.source(leafStoredFields, doc).source());
                    }
                }
            }
        }
        return sources;
    }

    private Map<String, Object> bodyText(List<Object> values) {
        return switch (layout) {
            case SUBOBJECTS_FALSE -> Map.of("body.text", values.get(0));
            case NESTED -> Map.of("body", values.stream().map(value -> Map.of("text", value)).toList());
            case OBJECT, COLUMNAR, LOGSDB -> Map.of("body", Map.of("text", values.get(0)));
        };
    }

    /** The {@code body.text} values of a source in any of the layouts, in document order. */
    private static List<Object> bodyTextValues(Map<String, Object> source) {
        List<Object> values = new ArrayList<>();
        if (source.containsKey("body.text")) {
            values.add(source.get("body.text"));
        }
        Object body = source.get("body");
        List<?> children = body instanceof List<?> list ? list : body == null ? List.of() : List.of(body);
        for (Object child : children) {
            if (child instanceof Map<?, ?> map && map.containsKey("text")) {
                values.add(map.get("text"));
            }
        }
        return values;
    }

    /** One value per document, or one to three for the nested layout. */
    private List<Object> randomBodyValues() {
        int count = layout == Layout.NESTED ? randomIntBetween(1, 3) : 1;
        List<Object> values = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            values.add(switch (randomValueOtherThanMany(kind -> kind == 3 && supportsLengthExceeded() == false, () -> between(0, 4))) {
                case 0 -> randomMessage();
                case 1 -> esEquivalent(randomMessage());
                case 2 -> randomValid(randomMessage());
                case 3 -> {
                    String message = longMessage();
                    yield randomBoolean()
                        ? esEquivalent(message)
                        : object(message, randomTemplateId(), randomValid(message).get("spans").toString());
                }
                default -> messageOnly(randomMessage());
            });
        }
        return values;
    }

    private static String randomMessage() {
        int words = randomIntBetween(1, 8);
        StringBuilder message = new StringBuilder();
        for (int i = 0; i < words; i++) {
            if (i > 0) {
                message.append(randomFrom(" ", "  ", "\t", " [", "] "));
            }
            message.append(switch (randomIntBetween(0, 4)) {
                case 0 -> randomAlphaOfLengthBetween(1, 8);
                case 1 -> Integer.toString(randomIntBetween(0, 100_000));
                case 2 -> randomFrom("naïve", "€uro", "日本語", "\uD83D\uDE00ok", "x\uD83D\uDE001");
                case 3 -> "10.0.0." + randomIntBetween(0, 255);
                default -> randomAlphanumericOfLength(randomIntBetween(1, 12));
            });
        }
        return message.toString();
    }

    private static String longMessage() {
        StringBuilder message = new StringBuilder();
        while (message.length() <= PatternTextValueProcessor.MAX_LOG_LEN_TO_STORE_AS_DOC_VALUE) {
            message.append(randomMessage()).append(' ');
        }
        return message.toString();
    }

    private static Map<String, Object> sourceMap(BytesReference source) {
        return XContentHelper.convertToMap(source, true, XContentHelper.xContentType(source)).v2();
    }

    /** Describes every Lucene field of every document (root and nested), except {@code _recovery_source_size}. */
    private static List<List<String>> describe(ParsedDocument doc) {
        List<List<String>> docs = new ArrayList<>();
        for (LuceneDocument luceneDoc : doc.docs()) {
            List<String> fields = new ArrayList<>();
            for (IndexableField field : luceneDoc) {
                if (field.name().equals(SourceFieldMapper.RECOVERY_SOURCE_SIZE_NAME) == false) {
                    fields.add(PreParsedTestUtils.describe(field));
                }
            }
            fields.sort(String::compareTo);
            docs.add(fields);
        }
        return docs;
    }

    private static List<String> ignoredSource(ParsedDocument doc) {
        List<String> fields = new ArrayList<>();
        for (LuceneDocument luceneDoc : doc.docs()) {
            for (IndexableField field : luceneDoc) {
                if (field.name().startsWith(IgnoredSourceFieldMapper.NAME)) {
                    fields.add(PreParsedTestUtils.describe(field));
                }
            }
        }
        fields.sort(String::compareTo);
        return fields;
    }
}
