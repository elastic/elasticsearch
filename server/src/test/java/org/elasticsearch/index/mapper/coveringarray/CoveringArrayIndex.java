/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper.coveringarray;

import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.DocValues;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.IndexableField;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.SortedNumericDocValues;
import org.apache.lucene.search.Sort;
import org.apache.lucene.store.Directory;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.lucene.index.ElasticsearchDirectoryReader;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.core.Booleans;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexSortConfig;
import org.elasticsearch.index.codec.CodecService;
import org.elasticsearch.index.fielddata.FieldDataContext;
import org.elasticsearch.index.mapper.DateFieldMapper;
import org.elasticsearch.index.mapper.IgnoredFieldMapper;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.ParsedDocument;
import org.elasticsearch.index.mapper.SourceToParse;
import org.elasticsearch.index.mapper.coveringarray.CoveringArrayDocuments.Input;
import org.elasticsearch.index.mapper.coveringarray.CoveringArrayDocuments.Outcome;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.test.coveringarray.CoveringArray.Row;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import static org.apache.lucene.tests.util.LuceneTestCase.newDirectory;
import static org.elasticsearch.index.mapper.coveringarray.CoveringArrayDocuments.TIMESTAMP;
import static org.elasticsearch.index.mapper.coveringarray.CoveringArrayField.FIELD;
import static org.elasticsearch.index.mapper.coveringarray.CoveringArrayField.OBJECT;
import static org.elasticsearch.index.mapper.coveringarray.CoveringArrayParameters.ABSENT;
import static org.elasticsearch.test.ESTestCase.assertNotNull;
import static org.elasticsearch.test.ESTestCase.assertNull;
import static org.elasticsearch.test.ESTestCase.assertThat;
import static org.elasticsearch.test.ESTestCase.assertTrue;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;

/**
 * The index a row creates: its settings and mapping, and the Lucene index its documents are written to.
 */
record CoveringArrayIndex(CoveringArrayField field) {

    private static final Logger logger = LogManager.getLogger(CoveringArrayIndex.class);

    /** Reads the index {@link #write} built, while it is open. */
    interface IndexedCheck {
        void check(DirectoryReader reader, List<Input> indexedDocs, MapperService mapperService) throws IOException;
    }

    Settings settings() {
        Row row = field.row();
        Settings.Builder b = Settings.builder()
            .put(IndexSettings.MODE.getKey(), row.get("index_mode"))
            .put("index.mapping.source.mode", row.get("source_mode"))
            .put("index.mapping.index_disabled_by_default", row.get("index.index_disabled_by_default"))
            .put("index.mapping.doc_values.multi_value", row.get("index.multi_value"))
            .put("index.mapping.doc_values.nullability", row.get("index.nullability"))
            .put("index.mapping.doc_values.on_failure", row.get("index.on_failure"))
            .put("index.mapping.use_doc_values_skipper", row.get("doc_values_skipper"))
            .put("index.mapping.use_columnar_id_mode_by_default", row.get("columnar_id_mode"))
            .put("index.mapping.dynamic_strings.auto_text", row.get("auto_text"))
            .put("index.mapping.ignore_malformed", row.get("index.ignore_malformed"))
            .put("index.mapping.ignore_above", row.get("index.ignore_above"))
            .put("index.codec", row.get("codec"));
        // the column exists only while the setting's feature flag is on (CoveringArrayParameters#STRICT_COLUMNAR)
        if (IndexSettings.BINARY_NUMERIC_DOC_VALUES_FEATURE_FLAG.isEnabled()) {
            b.put("index.binary_numeric_doc_values.enabled", row.get("index.binary_numeric_doc_values"));
        }
        if (row.is("index.sort", "default") == false) {
            b.put("index.sort.field", field.path())
                .put("index.sort.order", row.get("index.sort"))
                .put("index.sort.mode", row.get("index.sort.mode"))
                .put("index.sort.missing", row.get("index.sort.missing"));
        }
        return b.build();
    }

    /**
     * The deprecation warnings parsing the row's mapping gives: strict columnar ignores {@code dynamic: false} and warns once for each
     * object that sets it (ObjectMapper.TypeParser#ignoreDynamicFalse).
     */
    String[] warnings() {
        Row row = field.row();
        List<String> objects = new ArrayList<>();
        if (row.is("root_dynamic", "false")) {
            objects.add("_doc");
        }
        if (row.is("subobject_dynamic", "false")) {
            objects.add(OBJECT);
        }
        return objects.stream()
            .map(
                o -> "[dynamic: false] on object ["
                    + o
                    + "] is ignored in columnar index modes, because unmapped fields can't be kept in _source. "
                    + "The [dynamic] setting the object already has, or inherits, applies instead."
            )
            .toArray(String[]::new);
    }

    XContentBuilder mapping() throws IOException {
        Row row = field.row();
        XContentBuilder b = XContentFactory.jsonBuilder().startObject().startObject("_doc");
        b.field("dynamic", row.get("root_dynamic"));
        b.startObject("properties");
        if (field.inObject()) {
            b.startObject(OBJECT);
            if (row.is("subobject_dynamic", ABSENT) == false) {
                b.field("dynamic", row.get("subobject_dynamic"));
            }
            b.startObject("properties");
        }
        b.startObject(FIELD);
        b.field("type", field.type());
        if (row.is("field.index", ABSENT) == false) {
            b.field("index", Booleans.parseBoolean(row.get("field.index")));
        }
        if (row.is("field.multi_value", ABSENT) == false) {
            b.field("multi_value", Booleans.parseBoolean(row.get("field.multi_value")));
        }
        if (row.is("field.nullability", ABSENT) == false) {
            b.field("nullability", Booleans.parseBoolean(row.get("field.nullability")));
        }
        if (row.is("field.on_failure", ABSENT) == false) {
            b.field("on_failure", row.get("field.on_failure"));
        }
        if (row.is("field.ignore_malformed", "true") || row.is("field.ignore_malformed", "false")) {
            b.field("ignore_malformed", Booleans.parseBoolean(row.get("field.ignore_malformed")));
        }
        if (row.is("null_value", "set")) {
            b.field("null_value", field.nullValue());
        }
        if (row.is("field.ignore_above", ABSENT) == false) {
            b.field("ignore_above", Integer.parseInt(row.get("field.ignore_above")));
        }
        if (row.is("multi_field", "keyword")) {
            b.startObject("fields").startObject("sub").field("type", "keyword").endObject().endObject();
        }
        b.endObject();
        if (field.inObject()) {
            b.endObject().endObject();
        }
        b.endObject();
        return b.endObject().endObject();
    }

    /**
     * Parses every shape document, asserting the predicted rejections and which accepted documents name the field in {@code _ignored},
     * indexes the accepted ones with the index's real codec and sort,
     * and hands a single-segment reader to the check. Dynamic mapping updates are merged before reading so dynamically mapped fields
     * are known to the source loader, as they would be on a real shard.
     */
    void write(MapperService mapperService, CoveringArrayDocuments documents, IndexedCheck check) throws IOException {
        List<Input> indexed = new ArrayList<>();
        List<ParsedDocument> parsed = new ArrayList<>();

        // parse each shape document; its id is its position among the accepted ones
        for (Input input : documents.generate()) {
            SourceToParse source = new SourceToParse(
                Integer.toString(indexed.size()),
                BytesReference.bytes(XContentFactory.jsonBuilder().map(documents.asJson(input))),
                XContentType.JSON
            );
            ParsedDocument parsedDoc;
            try {
                parsedDoc = mapperService.documentMapper().parse(source);
            } catch (Exception e) {
                if (input.outcome() == Outcome.REJECTED) {
                    // the rule's message can sit in a cause: FieldMapper#rethrowAsDocumentParsingException leaves it out of its own message
                    StringBuilder messages = new StringBuilder();
                    for (Throwable t = e; t != null; t = t.getCause()) {
                        messages.append(t.getMessage()).append('\n');
                    }
                    String where = "shape [" + input.shape() + "] input " + input.source();
                    assertThat(where, messages.toString(), containsString(documents.rejection(input)));
                    if (input.shape().equals("malformed")) {
                        // the wrapper's message is the same for any exception, even a NullPointerException: check the value failed
                        assertThat(where, e.getCause(), instanceOf(IllegalArgumentException.class));
                        assertThat(where, e.getCause().getMessage(), containsString((String) input.source().get(FIELD)));
                    }
                    logger.debug("shape [{}] rejected as predicted: {}", input.shape(), e.getMessage());
                    continue;
                }
                throw new AssertionError(
                    "shape [" + input.shape() + "] input " + input.source() + " was rejected but predicted " + input.outcome(),
                    e
                );
            }

            if (input.outcome() == Outcome.REJECTED) {
                throw new AssertionError("shape [" + input.shape() + "] input " + input.source() + " was accepted but predicted REJECTED");
            }

            if (parsedDoc.dynamicMappingsUpdate() != null) {
                // like the shard write path: apply the dynamic mapping update, then parse again with the updated mapping
                mapperService.merge(null, parsedDoc.dynamicMappingsUpdate(), MapperService.MergeReason.MAPPING_UPDATE);
                parsedDoc = mapperService.documentMapper().parse(source);
                assertNull("second parse must not produce another mapping update", parsedDoc.dynamicMappingsUpdate());
            }

            // _ignored names the field when it broke a rule it ignores (DocumentParserContext#enforceSingleValue, #enforceRequiredFields)
            // or kept a malformed value, and only then; read oracles cannot tell FIELD_IGNORED from INDEXED for a missing or null value
            List<String> ignored = parsedDoc.rootDoc()
                .getFields(IgnoredFieldMapper.NAME)
                .stream()
                .map(IndexableField::stringValue)
                .filter(Objects::nonNull)
                .toList();

            boolean expectIgnored = input.outcome() == Outcome.FIELD_IGNORED || input.shape().equals("malformed");
            assertThat(
                "shape [" + input.shape() + "] input " + input.source() + " _ignored " + ignored,
                ignored.contains(field.path()),
                equalTo(expectIgnored)
            );

            // InternalEngine sets these on a shard; here the sequence number is the document's position, the primary term and version are 0
            parsedDoc.updateSeqID(indexed.size(), 0);
            parsedDoc.version().setLongValue(0);
            indexed.add(input);
            parsed.add(parsedDoc);
        }
        // build the Lucene index as a shard does, with the index's sort, analyzers and codec. The sort decides the doc ids, so the checks
        // get the documents in doc id order (inDocIdOrder)
        IndexSortConfig sortConfig = new IndexSortConfig(mapperService.getIndexSettings());
        Sort indexSort = sortConfig.buildIndexSort(
            mapperService::fieldType,
            (ft, s) -> ft.fielddataBuilder(FieldDataContext.noRuntimeFields("index", "")).build(null, null)
        );

        IndexWriterConfig iwc = new IndexWriterConfig(IndexShard.buildIndexAnalyzer(mapperService)).setCodec(
            new CodecService(mapperService, BigArrays.NON_RECYCLING_INSTANCE, null).codec(field.row().get("codec"))
        );

        if (indexSort != null) {
            iwc.setIndexSort(indexSort);
        }

        // segments=merged flushes one segment per document and merges them into one, so the codec's merge path writes what the checks read;
        // otherwise all documents go into the one segment written when the writer closes
        boolean merged = field.row().is("segments", "merged");
        try (Directory dir = newDirectory()) {
            try (IndexWriter iw = new IndexWriter(dir, iwc)) {
                for (ParsedDocument p : parsed) {
                    iw.addDocuments(p.docs());
                    if (merged) {
                        iw.flush();
                    }
                }
                if (merged) {
                    iw.forceMerge(1);
                }
            }
            // the checks read all documents from the one leaf; ElasticsearchDirectoryReader adds the shard id, as in MapperServiceTestCase
            ShardId shardId = new ShardId(new Index("index", "_na_"), 0);
            try (DirectoryReader reader = ElasticsearchDirectoryReader.wrap(DirectoryReader.open(dir), shardId)) {
                assertThat("expected a single segment", reader.leaves().size(), equalTo(1));
                check.check(reader, inDocIdOrder(reader, indexed), mapperService);
            }
        }
    }

    /**
     * Returns {@code indexed}, which is in the order the documents were written, reordered to the order Lucene stored them in after the
     * index sort. Lucene keeps no record of which document got which doc id, so each doc id is matched back to its document by its
     * timestamp, which is unique in this case. Whether that order is the sort's is the index sort oracle's check
     * (IndexSortCoveringArrayTests).
     */
    private List<Input> inDocIdOrder(DirectoryReader reader, List<Input> indexed) throws IOException {
        Map<Long, Input> byTimestamp = new HashMap<>();
        for (Input input : indexed) {
            byTimestamp.put(DateFieldMapper.DEFAULT_DATE_TIME_FORMATTER.parseMillis((String) input.source().get(TIMESTAMP)), input);
        }

        LeafReader leaf = reader.leaves().get(0).reader();
        assertThat("one Lucene document per indexed document", leaf.maxDoc(), equalTo(indexed.size()));
        SortedNumericDocValues timestamps = DocValues.getSortedNumeric(leaf, TIMESTAMP);
        List<Input> ordered = new ArrayList<>();
        for (int doc = 0; doc < leaf.maxDoc(); doc++) {
            assertTrue("doc " + doc + " has no timestamp", timestamps.advanceExact(doc));
            Input input = byTimestamp.get(timestamps.nextValue());
            assertNotNull("doc " + doc + " has a timestamp no indexed document has", input);
            ordered.add(input);
        }
        return ordered;
    }
}
