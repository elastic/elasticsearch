/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.plugin.analysis.icu;

import com.ibm.icu.text.Collator;
import com.ibm.icu.text.RawCollationKey;
import com.ibm.icu.util.ULocale;

import org.apache.lucene.index.DocValuesType;
import org.apache.lucene.index.IndexOptions;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexableField;
import org.apache.lucene.index.IndexableFieldType;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.index.mapper.DocumentMapper;
import org.elasticsearch.index.mapper.DocumentParsingException;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.MapperParsingException;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.MapperTestCase;
import org.elasticsearch.index.mapper.ParsedDocument;
import org.elasticsearch.index.mapper.SourceToParse;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentType;
import org.junit.AssumptionViolatedException;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;

public class ICUCollationKeywordFieldMapperTests extends MapperTestCase {

    private static final String FIELD_TYPE = "icu_collation_keyword";

    @Override
    protected Collection<? extends Plugin> getPlugins() {
        return List.of(new AnalysisICUPlugin());
    }

    @Override
    protected void registerParameters(ParameterChecker checker) throws IOException {
        checker.registerConflictCheck("strength", b -> b.field("strength", "secondary"));
        checker.registerConflictCheck("decomposition", b -> b.field("decomposition", "canonical"));
        checker.registerConflictCheck("alternate", b -> b.field("alternate", "non-ignorable"));
        checker.registerConflictCheck("case_level", b -> b.field("case_level", true));
        checker.registerConflictCheck("case_first", b -> b.field("case_first", "lower"));
        checker.registerConflictCheck("numeric", b -> b.field("numeric", true));
        checker.registerConflictCheck("variable_top", b -> b.field("variable_top", ":"));
        checker.registerConflictCheck("hiragana_quaternary_mode", b -> b.field("hiragana_quaternary_mode", true));
        checker.registerConflictCheck("language", b -> b.field("language", "tr"));
        checker.registerConflictCheck("country", b -> b.field("country", "US"));
        checker.registerConflictCheck("variant", b -> b.field("variant", "traditional"));
        checker.registerConflictCheck("rules", b -> b.field("rules", "&a<b"));
        checker.registerConflictCheck("null_value", b -> b.field("null_value", "foo"));
        checker.registerConflictCheck("index", b -> b.field("index", false));
        checker.registerConflictCheck("store", b -> b.field("store", true));
        checker.registerConflictCheck("doc_values", b -> b.field("doc_values", false));
        checker.registerIgnoredParameter("multi_value");
        checker.registerIgnoredParameter("nullability");
        checker.registerIgnoredParameter("on_failure");
        checker.registerConflictCheck("index_options", b -> b.field("index_options", "freqs"));
        checker.registerUpdateCheck("ignore_above", b -> b.field("ignore_above", 5), m -> {});
        checker.registerConflictCheck("norms", fieldMapping(b -> {
            minimalMapping(b);
            b.field("norms", false);
        }), fieldMapping(b -> {
            minimalMapping(b);
            b.field("norms", true);
        }));
        checker.registerConflictCheck("norms", fieldMapping(b -> {
            minimalMapping(b);
            b.field("norms", true);
        }), fieldMapping(b -> {
            minimalMapping(b);
            b.field("norms", false);
        }));
    }

    @Override
    protected void minimalMapping(XContentBuilder b) throws IOException {
        b.field("type", FIELD_TYPE);
    }

    @Override
    protected Object getSampleValueForDocument() {
        return 1234;
    }

    public void testDefaults() throws Exception {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(this::minimalMapping));
        assertEquals(Strings.toString(fieldMapping(this::minimalMapping)), mapper.mappingSource().toString());

        ParsedDocument doc = mapper.parse(source(b -> b.field("field", "1234")));
        List<IndexableField> fields = doc.rootDoc().getFields("field");
        assertEquals(2, fields.size());

        Collator collator = Collator.getInstance(ULocale.ROOT);
        RawCollationKey key = collator.getRawCollationKey("1234", null);
        BytesRef expected = new BytesRef(key.bytes, 0, key.size);

        assertEquals(expected, fields.get(0).binaryValue());
        IndexableFieldType fieldType = fields.get(0).fieldType();
        assertThat(fieldType.omitNorms(), equalTo(true));
        assertFalse(fieldType.tokenized());
        assertFalse(fieldType.stored());
        assertThat(fieldType.indexOptions(), equalTo(IndexOptions.DOCS));
        assertThat(fieldType.storeTermVectors(), equalTo(false));
        assertThat(fieldType.storeTermVectorOffsets(), equalTo(false));
        assertThat(fieldType.storeTermVectorPositions(), equalTo(false));
        assertThat(fieldType.storeTermVectorPayloads(), equalTo(false));
        assertEquals(DocValuesType.NONE, fieldType.docValuesType());

        assertEquals(expected, fields.get(1).binaryValue());
        fieldType = fields.get(1).fieldType();
        assertThat(fieldType.indexOptions(), equalTo(IndexOptions.NONE));
        assertEquals(DocValuesType.SORTED_SET, fieldType.docValuesType());
    }

    public void testColumnarModeRejected() {
        // icu_collation_keyword has no native synthetic source today, so its _source cannot be reconstructed from doc
        // values and it is rejected in columnar for now (a fixable follow-up in the columnar contract issue).
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> createColumnarModeDocumentMapper(fieldMapping(this::minimalMapping))
        );
        assertThat(e.getMessage(), containsString("cannot reconstruct _source from doc values"));
    }

    public void testNullValue() throws IOException {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(this::minimalMapping));
        ParsedDocument doc = mapper.parse(source(b -> b.nullField("field")));
        assertThat(doc.rootDoc().getFields("field"), empty());

        mapper = createDocumentMapper(fieldMapping(b -> b.field("type", FIELD_TYPE).field("null_value", "1234")));
        doc = mapper.parse(
            new SourceToParse("1", BytesReference.bytes(XContentFactory.jsonBuilder().startObject().endObject()), XContentType.JSON)
        );

        List<IndexableField> fields = doc.rootDoc().getFields("field");
        assertThat(fields, empty());

        doc = mapper.parse(source(b -> b.nullField("field")));
        Collator collator = Collator.getInstance(ULocale.ROOT);
        RawCollationKey key = collator.getRawCollationKey("1234", null);
        BytesRef expected = new BytesRef(key.bytes, 0, key.size);

        fields = doc.rootDoc().getFields("field");
        assertEquals(2, fields.size());
        assertEquals(expected, fields.get(0).binaryValue());
    }

    public void testEnableStore() throws IOException {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> b.field("type", FIELD_TYPE).field("store", true)));
        ParsedDocument doc = mapper.parse(source(b -> b.field("field", "1234")));
        List<IndexableField> fields = doc.rootDoc().getFields("field");
        assertEquals(2, fields.size());
        assertTrue(fields.get(0).fieldType().stored());
    }

    public void testDisableDocValues() throws IOException {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> b.field("type", FIELD_TYPE).field("doc_values", false)));
        ParsedDocument doc = mapper.parse(source(b -> b.field("field", "1234")));
        List<IndexableField> fields = doc.rootDoc().getFields("field");
        assertEquals(1, fields.size());
        assertEquals(DocValuesType.NONE, fields.get(0).fieldType().docValuesType());
    }

    public void testMultipleValues() throws IOException {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(this::minimalMapping));

        ParsedDocument doc = mapper.parse(source(b -> b.field("field", List.of("1234", "5678"))));
        List<IndexableField> fields = doc.rootDoc().getFields("field");
        assertEquals(4, fields.size());

        Collator collator = Collator.getInstance(ULocale.ROOT);
        RawCollationKey key = collator.getRawCollationKey("1234", null);
        BytesRef expected = new BytesRef(key.bytes, 0, key.size);

        assertEquals(expected, fields.get(0).binaryValue());
        IndexableFieldType fieldType = fields.get(0).fieldType();
        assertThat(fieldType.omitNorms(), equalTo(true));
        assertFalse(fieldType.tokenized());
        assertFalse(fieldType.stored());
        assertThat(fieldType.indexOptions(), equalTo(IndexOptions.DOCS));
        assertThat(fieldType.storeTermVectors(), equalTo(false));
        assertThat(fieldType.storeTermVectorOffsets(), equalTo(false));
        assertThat(fieldType.storeTermVectorPositions(), equalTo(false));
        assertThat(fieldType.storeTermVectorPayloads(), equalTo(false));
        assertEquals(DocValuesType.NONE, fieldType.docValuesType());

        assertEquals(expected, fields.get(1).binaryValue());
        fieldType = fields.get(1).fieldType();
        assertThat(fieldType.indexOptions(), equalTo(IndexOptions.NONE));
        assertEquals(DocValuesType.SORTED_SET, fieldType.docValuesType());

        collator = Collator.getInstance(ULocale.ROOT);
        key = collator.getRawCollationKey("5678", null);
        expected = new BytesRef(key.bytes, 0, key.size);

        assertEquals(expected, fields.get(2).binaryValue());
        fieldType = fields.get(2).fieldType();
        assertThat(fieldType.omitNorms(), equalTo(true));
        assertFalse(fieldType.tokenized());
        assertFalse(fieldType.stored());
        assertThat(fieldType.indexOptions(), equalTo(IndexOptions.DOCS));
        assertThat(fieldType.storeTermVectors(), equalTo(false));
        assertThat(fieldType.storeTermVectorOffsets(), equalTo(false));
        assertThat(fieldType.storeTermVectorPositions(), equalTo(false));
        assertThat(fieldType.storeTermVectorPayloads(), equalTo(false));
        assertEquals(DocValuesType.NONE, fieldType.docValuesType());

        assertEquals(expected, fields.get(3).binaryValue());
        fieldType = fields.get(3).fieldType();
        assertThat(fieldType.indexOptions(), equalTo(IndexOptions.NONE));
        assertEquals(DocValuesType.SORTED_SET, fieldType.docValuesType());
    }

    public void testIndexOptions() throws IOException {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> b.field("type", FIELD_TYPE).field("index_options", "freqs")));
        ParsedDocument doc = mapper.parse(source(b -> b.field("field", "1234")));
        List<IndexableField> fields = doc.rootDoc().getFields("field");
        assertEquals(2, fields.size());
        assertEquals(IndexOptions.DOCS_AND_FREQS, fields.get(0).fieldType().indexOptions());

        for (String indexOptions : Arrays.asList("positions", "offsets")) {
            Exception e = expectThrows(
                MapperParsingException.class,
                () -> createDocumentMapper(fieldMapping(b -> b.field("type", FIELD_TYPE).field("index_options", indexOptions)))
            );
            assertThat(
                e.getMessage(),
                containsString("Unknown value [" + indexOptions + "] for field [index_options] - accepted values are [docs, freqs]")
            );
        }
    }

    public void testEnableNorms() throws IOException {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> b.field("type", FIELD_TYPE).field("norms", true)));
        ParsedDocument doc = mapper.parse(source(b -> b.field("field", "1234")));
        List<IndexableField> fields = doc.rootDoc().getFields("field");
        assertEquals(2, fields.size());
        assertFalse(fields.get(0).fieldType().omitNorms());
    }

    public void testCollator() throws IOException {
        DocumentMapper mapper = createDocumentMapper(
            fieldMapping(b -> b.field("type", FIELD_TYPE).field("language", "tr").field("strength", "primary"))
        );
        ParsedDocument doc = mapper.parse(source(b -> b.field("field", "I WİLL USE TURKİSH CASING")));
        Collator collator = Collator.getInstance(new ULocale("tr"));
        collator.setStrength(Collator.PRIMARY);
        RawCollationKey key = collator.getRawCollationKey("ı will use turkish casıng", null); // should collate to same value
        BytesRef expected = new BytesRef(key.bytes, 0, key.size);

        List<IndexableField> fields = doc.rootDoc().getFields("field");
        assertEquals(2, fields.size());

        assertEquals(expected, fields.get(0).binaryValue());
        IndexableFieldType fieldType = fields.get(0).fieldType();
        assertThat(fieldType.omitNorms(), equalTo(true));
        assertFalse(fieldType.tokenized());
        assertFalse(fieldType.stored());
        assertThat(fieldType.indexOptions(), equalTo(IndexOptions.DOCS));
        assertThat(fieldType.storeTermVectors(), equalTo(false));
        assertThat(fieldType.storeTermVectorOffsets(), equalTo(false));
        assertThat(fieldType.storeTermVectorPositions(), equalTo(false));
        assertThat(fieldType.storeTermVectorPayloads(), equalTo(false));
        assertEquals(DocValuesType.NONE, fieldType.docValuesType());

        assertEquals(expected, fields.get(1).binaryValue());
        fieldType = fields.get(1).fieldType();
        assertThat(fieldType.indexOptions(), equalTo(IndexOptions.NONE));
        assertEquals(DocValuesType.SORTED_SET, fieldType.docValuesType());
    }

    public void testUpdateCollator() throws IOException {
        MapperService mapperService = createMapperService(
            fieldMapping(b -> b.field("type", FIELD_TYPE).field("language", "tr").field("strength", "primary"))
        );

        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> merge(mapperService, fieldMapping(b -> b.field("type", FIELD_TYPE).field("language", "en")))
        );
        assertThat(e.getMessage(), containsString("Cannot update parameter [language] from [tr] to [en]"));
    }

    public void testIgnoreAbove() throws IOException {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(b -> b.field("type", FIELD_TYPE).field("ignore_above", 5)));
        ParsedDocument doc = mapper.parse(source(b -> b.field("field", "elk")));
        List<IndexableField> fields = doc.rootDoc().getFields("field");
        assertEquals(2, fields.size());
        fields = doc.rootDoc().getFields("_ignored");
        assertThat(fields, empty());

        doc = mapper.parse(source(b -> b.field("field", "elasticsearch")));
        fields = doc.rootDoc().getFields("field");
        assertThat(fields, empty());
        fields = doc.rootDoc().getFields("_ignored");
        assertEquals(2, fields.size());
        assertTrue(fields.stream().anyMatch(field -> "field".equals(field.stringValue())));
    }

    public void testUpdateIgnoreAbove() throws IOException {
        MapperService mapperService = createMapperService(fieldMapping(this::minimalMapping));
        merge(mapperService, fieldMapping(b -> b.field("type", FIELD_TYPE).field("ignore_above", 5)));
        ParsedDocument doc = mapperService.documentMapper().parse(source(b -> b.field("field", "elasticsearch")));
        List<IndexableField> fields = doc.rootDoc().getFields("field");
        assertThat(fields, empty());
    }

    @Override
    protected String generateRandomInputValue(MappedFieldType ft) {
        assumeFalse("docvalue_fields is broken", true);
        // https://github.com/elastic/elasticsearch/issues/70276
        /*
         * docvalue_fields loads garbage bytes.
         */
        return null;
    }

    @Override
    protected boolean supportsIgnoreMalformed() {
        return false;
    }

    @Override
    protected SyntheticSourceSupport syntheticSourceSupport(boolean ignoreMalformed) {
        throw new AssumptionViolatedException("not supported");
    }

    @Override
    protected IngestScriptSupport ingestScriptSupport() {
        throw new AssumptionViolatedException("not supported");
    }

    @Override
    protected List<SortShortcutSupport> getSortShortcutSupport() {
        return List.of(new SortShortcutSupport(this::minimalMapping, this::writeField, true));
    }

    @Override
    protected boolean supportsDocValuesSkippers() {
        return false;
    }

    /**
     * Builds a columnar-mode mapping with a {@code parent} keyword field and an
     * {@code icu_collation_keyword} multi-field named {@code icu}. The caller provides the
     * extra parameters to write into the {@code icu} field object.
     */
    private XContentBuilder icuMultiFieldMapping(CheckedConsumer<XContentBuilder, IOException> addIcuParams) throws IOException {
        return mapping(b -> {
            b.startObject("parent");
            b.field("type", "keyword");
            b.startObject("fields");
            b.startObject("icu").field("type", FIELD_TYPE);
            addIcuParams.accept(b);
            b.endObject();
            b.endObject();
            b.endObject();
        });
    }

    /**
     * With {@code multi_value: false}, a document supplying more than one value for the ICU
     * multi-field must be rejected. This is the primary regression test for the missing
     * {@code shouldEnforceSingleValue()} override.
     */
    public void testMultiValueFalseRejectsMultipleValues() throws IOException {
        DocumentMapper mapper = createColumnarModeDocumentMapper(icuMultiFieldMapping(b -> b.field("multi_value", false)));
        Exception e = expectThrows(DocumentParsingException.class, () -> mapper.parse(source(b -> b.array("parent", "a", "b"))));
        assertThat(
            e.getCause().getMessage(),
            containsString("configured with [multi_value=false] but encountered multiple values in the same document")
        );
    }

    /**
     * With {@code multi_value: false}, a document supplying exactly one value is accepted and
     * the ICU multi-field's doc values are written.
     */
    public void testMultiValueFalseAcceptsSingleValue() throws IOException {
        DocumentMapper mapper = createColumnarModeDocumentMapper(icuMultiFieldMapping(b -> b.field("multi_value", false)));
        ParsedDocument doc = mapper.parse(source(b -> b.field("parent", "a")));
        assertFalse("parent.icu must have doc values", doc.rootDoc().getFields("parent.icu").isEmpty());
        assertThat(doc.rootDoc().getFields("_ignored"), empty());
    }

    /**
     * With {@code multi_value: false} and no {@code null_value} configured, a bare {@code null}
     * must not consume the single-value slot: {@code [null, "a"]} behaves as {@code ["a"]} and
     * the document is accepted. When {@code null_value} is set, the null is substituted and
     * does occupy the slot, so a subsequent real value triggers the multi-value violation.
     */
    public void testMultiValueFalseNullDoesNotConsumeSlot() throws IOException {
        DocumentMapper mapperNoNullValue = createColumnarModeDocumentMapper(icuMultiFieldMapping(b -> b.field("multi_value", false)));
        ParsedDocument doc = mapperNoNullValue.parse(source(b -> b.array("parent", (Object) null, "a")));
        assertThat("null must not occupy the single-value slot", doc.rootDoc().getFields("_ignored"), empty());

        DocumentMapper mapperWithNullValue = createColumnarModeDocumentMapper(
            icuMultiFieldMapping(b -> b.field("null_value", "NULL").field("multi_value", false))
        );
        expectThrows(DocumentParsingException.class, () -> mapperWithNullValue.parse(source(b -> b.array("parent", (Object) null, "a"))));
    }

    /**
     * With {@code multi_value: false, on_failure: ignore}, a document supplying two values is
     * accepted: the first value goes to the ICU multi-field's doc values and the second (the
     * violation) is redirected to the {@code parent.icu._on_failure} sidecar column. The field
     * is marked in {@code _ignored}.
     */
    public void testOnFailureIgnoreRedirectsExtraValue() throws IOException {
        DocumentMapper mapper = createColumnarModeDocumentMapper(
            icuMultiFieldMapping(b -> b.field("multi_value", false).field("on_failure", "ignore"))
        );
        ParsedDocument doc = mapper.parse(source(b -> b.array("parent", "a", "b")));
        assertFalse("parent.icu must have doc values for the first value", doc.rootDoc().getFields("parent.icu").isEmpty());
        assertFalse(
            "parent.icu._on_failure must hold the redirected second value",
            doc.rootDoc().getFields("parent.icu._on_failure").isEmpty()
        );
        assertTrue(
            "parent.icu must appear in _ignored",
            doc.rootDoc().getFields("_ignored").stream().anyMatch(f -> "parent.icu".equals(f.stringValue()))
        );
    }

    /**
     * With {@code nullability: false, on_failure: ignore} on the ICU multi-field, a document
     * that omits the parent field entirely must be accepted (the field is marked ignored) rather
     * than rejected. This is the direct regression test for the missing {@code onFailureBehavior()}
     * override, which previously always returned {@code FAIL} regardless of the configured value.
     */
    public void testOnFailureIgnoreHonoredForNullabilityViolation() throws IOException {
        DocumentMapper mapper = createColumnarModeDocumentMapper(
            icuMultiFieldMapping(b -> b.field("nullability", false).field("on_failure", "ignore"))
        );
        ParsedDocument doc = mapper.parse(source(b -> {}));
        assertTrue(
            "parent.icu must appear in _ignored when nullability is violated with on_failure=ignore",
            doc.rootDoc().getFields("_ignored").stream().anyMatch(f -> "parent.icu".equals(f.stringValue()))
        );
    }

    public void testImmenseCollationKeyIsRejected() throws IOException {
        DocumentMapper mapper = createDocumentMapper(fieldMapping(this::minimalMapping));
        String value = randomAlphanumericOfLength(IndexWriter.MAX_TERM_LENGTH + between(1, 100));
        DocumentParsingException e = expectThrows(DocumentParsingException.class, () -> mapper.parse(source(b -> b.field("field", value))));
        assertThat(e.getCause().getMessage(), containsString("immense term in field=\"field\""));
    }
}
