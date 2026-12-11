/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.logsdb.patterntext;

import org.apache.lucene.analysis.standard.StandardAnalyzer;
import org.apache.lucene.document.BinaryDocValuesField;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.FieldType;
import org.apache.lucene.document.SortedSetDocValuesField;
import org.apache.lucene.document.StoredField;
import org.apache.lucene.document.column.ObjectTupleCursor;
import org.apache.lucene.index.IndexOptions;
import org.apache.lucene.index.IndexableFieldType;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.recycler.Recycler;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.core.GroupedReleasables;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.escf.EscfColumn;
import org.elasticsearch.escf.EscfColumnBuilder;
import org.elasticsearch.escf.EscfColumnBuilder.CollisionPolicy;
import org.elasticsearch.escf.EscfColumnData;
import org.elasticsearch.escf.EscfColumnKind;
import org.elasticsearch.escf.EscfColumnTransforms;
import org.elasticsearch.escf.LuceneBinaryColumn;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.index.analysis.AnalyzerScope;
import org.elasticsearch.index.analysis.NamedAnalyzer;
import org.elasticsearch.index.mapper.BatchMappingContext;
import org.elasticsearch.index.mapper.BinaryDocValuesSyntheticFieldLoader;
import org.elasticsearch.index.mapper.CompositeSyntheticFieldLoader;
import org.elasticsearch.index.mapper.DocumentParserContext;
import org.elasticsearch.index.mapper.FieldMapper;
import org.elasticsearch.index.mapper.KeywordFieldMapper;
import org.elasticsearch.index.mapper.Mapper;
import org.elasticsearch.index.mapper.MapperBuilderContext;
import org.elasticsearch.index.mapper.MapperParsingException;
import org.elasticsearch.index.mapper.MappingParserContext;
import org.elasticsearch.index.mapper.SourceLoader;
import org.elasticsearch.index.mapper.StringStoredFieldFieldLoader;
import org.elasticsearch.index.mapper.SubFieldPath;
import org.elasticsearch.index.mapper.TextParams;
import org.elasticsearch.index.mapper.TextSearchInfo;
import org.elasticsearch.xcontent.FilterXContentParserWrapper;
import org.elasticsearch.xcontent.Text;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentString;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;

/**
 * A {@link FieldMapper} for full-text log fields that internally splits text into a low cardinality template component
 * and high cardinality argument component. Separating these pieces allows the template component to be highly compressed.
 */
public class PatternTextFieldMapper extends FieldMapper {

    private static final NamedAnalyzer STANDARD_ANALYZER = new NamedAnalyzer("standard", AnalyzerScope.GLOBAL, new StandardAnalyzer());

    /**
     * A setting that indicates that pattern text fields should disable templating, usually because there is
     * no valid enterprise license.
     */
    public static final Setting<Boolean> DISABLE_TEMPLATING_SETTING = Setting.boolSetting(
        "index.mapping.pattern_text.disable_templating",
        false,
        Setting.Property.IndexScope,
        Setting.Property.PrivateIndex
    );

    public static class Defaults {
        public static final FieldType FIELD_TYPE_DOCS;
        public static final FieldType FIELD_TYPE_POSITIONS;

        static {
            final FieldType ft = new FieldType();
            ft.setTokenized(true);
            ft.setStored(false);
            ft.setStoreTermVectors(false);
            ft.setOmitNorms(true);
            ft.setIndexOptions(IndexOptions.DOCS);
            FIELD_TYPE_DOCS = freezeAndDeduplicateFieldType(ft);
        }

        static {
            final FieldType ft = new FieldType();
            ft.setTokenized(true);
            ft.setStored(false);
            ft.setStoreTermVectors(false);
            ft.setOmitNorms(true);
            ft.setIndexOptions(IndexOptions.DOCS_AND_FREQS_AND_POSITIONS);
            FIELD_TYPE_POSITIONS = freezeAndDeduplicateFieldType(ft);
        }
    }

    public static class Builder extends TextFamilyBuilder {

        private final IndexSettings indexSettings;
        private final Parameter<Map<String, String>> meta = Parameter.metaParam();
        private final Parameter<String> indexOptions = patternTextIndexOptions();
        private final Parameter<NamedAnalyzer> analyzer;
        private final Parameter<Boolean> disableTemplating;
        private final IndexVersion indexCreatedVersion;
        private final boolean useBinaryDocValuesForRawText;

        public Builder(String name, MappingParserContext context) {
            this(
                name,
                context.indexVersionCreated(),
                context.getIndexSettings(),
                context.isWithinMultiField(),
                useBinaryDocValuesForRawText(context.getIndexSettings())
            );
        }

        public Builder(
            String name,
            IndexVersion indexCreatedVersion,
            IndexSettings indexSettings,
            boolean isWithinMultiField,
            boolean useBinaryDocValuesForRawText
        ) {
            super(name, indexCreatedVersion, isWithinMultiField);
            this.indexSettings = indexSettings;
            this.analyzer = analyzerParam(name);
            this.disableTemplating = disableTemplatingParameter(indexSettings);
            this.indexCreatedVersion = indexCreatedVersion;
            this.useBinaryDocValuesForRawText = useBinaryDocValuesForRawText;
        }

        private boolean useBinaryDocValuesForArgsColumn() {
            return indexCreatedVersion.onOrAfter(IndexVersions.PATTERN_TEXT_ARGS_IN_BINARY_DOC_VALUES);
        }

        /** Pre-parsed args can join to more than the SortedSet term limit, so the object form requires binary args. */
        private boolean preParsedEnabled() {
            return useBinaryDocValuesForArgsColumn();
        }

        @Override
        protected Parameter<?>[] getParameters() {
            return new Parameter<?>[] { meta, indexOptions, analyzer, disableTemplating };
        }

        private PatternTextFieldType buildFieldType(FieldType fieldType, MapperBuilderContext context) {
            NamedAnalyzer analyzer = this.analyzer.get();
            TextSearchInfo tsi = new TextSearchInfo(fieldType, null, analyzer, analyzer);
            return new PatternTextFieldType(
                context.buildFullName(leafName()),
                tsi,
                analyzer,
                disableTemplating.getValue(),
                meta.getValue(),
                context.isSourceSynthetic(),
                isWithinMultiField(),
                useBinaryDocValuesForArgsColumn(),
                useBinaryDocValuesForRawText
            );
        }

        private static FieldType buildLuceneFieldType(Supplier<String> indexOptionSupplier) {
            var indexOptions = TextParams.toIndexOptions(true, indexOptionSupplier.get());
            return indexOptions == IndexOptions.DOCS_AND_FREQS_AND_POSITIONS ? Defaults.FIELD_TYPE_POSITIONS : Defaults.FIELD_TYPE_DOCS;
        }

        private static Parameter<String> patternTextIndexOptions() {
            return Parameter.stringParam("index_options", false, "docs").addValidator(v -> {
                switch (v) {
                    case "positions":
                    case "docs":
                        return;
                    default:
                        throw new MapperParsingException(
                            "Unknown value [" + v + "] for field [index_options] - accepted values are [positions, docs]"
                        );
                }
            });
        }

        private static Parameter<NamedAnalyzer> analyzerParam(String name) {
            return new Parameter<>("analyzer", false, () -> DelimiterAnalyzer.INSTANCE, (n, c, o) -> {
                String analyzerName = o.toString();
                switch (analyzerName) {
                    case "standard":
                        return STANDARD_ANALYZER;
                    case "delimiter":
                        return DelimiterAnalyzer.INSTANCE;
                    default:
                        throw new IllegalArgumentException(
                            "unsupported analyzer [" + analyzerName + "] for field [" + name + "], supported analyzers are [standard, log]"
                        );
                }
            }, (b, n, v) -> b.field(n, v.name()), NamedAnalyzer::name);
        }

        /**
         * A parameter that indicates the pattern_text mapper should disable templating, usually
         * because there is no valid enterprise license.
         * <p>
         * The parameter should only be explicitly enabled or left unset. When left unset, it defaults to the value determined from the
         * associated index setting, which is set from the current license status.
         */
        private static Parameter<Boolean> disableTemplatingParameter(IndexSettings indexSettings) {
            boolean forceDisable = DISABLE_TEMPLATING_SETTING.get(indexSettings.getSettings());
            return Parameter.boolParam("disable_templating", false, forceDisable).addValidator(value -> {
                if (value == false && forceDisable) {
                    throw new MapperParsingException(
                        "value [false] for mapping parameter [disable_templating] contradicts value [true] for index setting ["
                            + DISABLE_TEMPLATING_SETTING.getKey()
                            + "]"
                    );
                }
            }).setSerializerCheck((includeDefaults, isConfigured, value) -> includeDefaults || isConfigured || value);
        }

        @Override
        public String contentType() {
            return PatternTextFieldType.CONTENT_TYPE;
        }

        @Override
        public PatternTextFieldMapper build(MapperBuilderContext context) {
            FieldType fieldType = buildLuceneFieldType(indexOptions);
            PatternTextFieldType patternTextFieldType = buildFieldType(fieldType, context);
            BuilderParams builderParams = builderParams(this, context);
            var templateIdMapper = KeywordFieldMapper.Builder.buildWithDocValuesSkipper(
                patternTextFieldType.templateIdFieldName(leafName()),
                indexSettings,
                isWithinMultiField()
                // Enforce LOW cardinality even if cardinality defaults to HIGH:
            ).indexed(false).docValues(DocValuesParameter.Values.Cardinality.LOW).build(context);
            return new PatternTextFieldMapper(leafName(), fieldType, patternTextFieldType, builderParams, this, templateIdMapper);
        }
    }

    public static final TypeParser PARSER = new TypeParser(Builder::new);

    static final String PRE_PARSED_MESSAGE = "message";
    static final String PRE_PARSED_ID = "id";
    static final String PRE_PARSED_SPANS = "spans";
    private static final SubFieldPath PRE_PARSED_MESSAGE_PATH = SubFieldPath.of(PRE_PARSED_MESSAGE);
    private static final SubFieldPath PRE_PARSED_ID_PATH = SubFieldPath.of(PRE_PARSED_ID);
    private static final SubFieldPath PRE_PARSED_SPANS_PATH = SubFieldPath.of(PRE_PARSED_SPANS);
    private static final Set<SubFieldPath> PRE_PARSED_PATHS = Set.of(PRE_PARSED_MESSAGE_PATH, PRE_PARSED_ID_PATH, PRE_PARSED_SPANS_PATH);

    static final int TEMPLATE_ID_LENGTH = 11;
    private static final boolean[] IS_BASE64URL = new boolean[256];
    static {
        for (char c : "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_".toCharArray()) {
            IS_BASE64URL[c] = true;
        }
    }

    private final NamedAnalyzer analyzer;
    private final FieldType fieldType;
    private final KeywordFieldMapper templateIdMapper;
    private final boolean useBinaryDocValueArgs;
    private final boolean useBinaryDocValuesForRawText;
    private final boolean preParsedEnabled;

    private PatternTextFieldMapper(
        String simpleName,
        FieldType fieldType,
        PatternTextFieldType mappedFieldType,
        BuilderParams builderParams,
        Builder builder,
        KeywordFieldMapper templateIdMapper
    ) {
        super(simpleName, mappedFieldType, builderParams);
        assert mappedFieldType.getTextSearchInfo().isTokenized();
        assert mappedFieldType.hasDocValues() == false;
        this.fieldType = fieldType;
        this.analyzer = builder.analyzer.get();
        this.templateIdMapper = templateIdMapper;
        this.useBinaryDocValueArgs = builder.useBinaryDocValuesForArgsColumn();
        this.useBinaryDocValuesForRawText = builder.useBinaryDocValuesForRawText;
        this.preParsedEnabled = builder.preParsedEnabled();
    }

    @Override
    public Map<String, NamedAnalyzer> indexAnalyzers() {
        return Map.of(mappedFieldType.name(), analyzer);
    }

    @Override
    public Iterator<Mapper> iterator() {
        List<Mapper> mappers = new ArrayList<>();
        Iterator<Mapper> m = super.iterator();
        while (m.hasNext()) {
            mappers.add(m.next());
        }
        mappers.add(templateIdMapper);
        return mappers.iterator();
    }

    /**
     * An object at this path is the pre-parsed form of the value, so under a parent with subobjects disabled it must reach this
     * mapper whole instead of being flattened into dotted leaves.
     */
    @Override
    protected boolean supportsParsingObject() {
        return preParsedEnabled;
    }

    @Override
    protected void parseCreateField(DocumentParserContext context) throws IOException {
        if (preParsedEnabled && context.parser().currentToken() == XContentParser.Token.START_OBJECT) {
            parsePreParsed(context);
            return;
        }
        final String value = context.parser().textOrNull();
        if (value == null) {
            return;
        }
        indexValue(context, value);
    }

    /**
     * Parses the pre-parsed form {@code {"message": ..., "id": ..., "spans": ...}}, sent by a producer that has already split the
     * message into a template and args. The args are cut at {@code spans} and {@code id} becomes the template id, so the stored
     * columns are the same as for a string, only with the producer's split. A value with only {@code message} is indexed exactly
     * like that string. An invalid value rejects the document; it is never re-parsed.
     */
    private void parsePreParsed(DocumentParserContext context) throws IOException {
        final XContentParser parser = context.parser();
        String message = null;
        String id = null;
        String spans = null;
        while (parser.nextToken() != XContentParser.Token.END_OBJECT) {
            final String key = parser.currentName();
            switch (key) {
                case PRE_PARSED_MESSAGE, PRE_PARSED_ID, PRE_PARSED_SPANS -> {
                    final XContentParser.Token token = parser.nextToken();
                    if (token != XContentParser.Token.VALUE_STRING) {
                        throw new IllegalArgumentException("[" + key + "] must be a string but was [" + token + "]");
                    }
                }
                default -> throw new IllegalArgumentException(
                    "unknown key [" + key + "]; a pre-parsed [pattern_text] value takes [message], [id] and [spans]"
                );
            }
            final String text = parser.text();
            switch (key) {
                case PRE_PARSED_MESSAGE -> message = requireFirst(key, message, text);
                case PRE_PARSED_ID -> id = requireFirst(key, id, text);
                case PRE_PARSED_SPANS -> spans = requireFirst(key, spans, text);
                default -> throw new AssertionError(key);
            }
        }
        if (message == null) {
            throw new IllegalArgumentException("a pre-parsed [pattern_text] value requires [message]");
        }
        if ((id == null) != (spans == null)) {
            throw new IllegalArgumentException("a pre-parsed [pattern_text] value takes [id] and [spans] together");
        }

        if (id == null) {
            indexValue(context, message);
        } else {
            final BytesRef messageBytes = new BytesRef(message);
            final BytesRef idBytes = new BytesRef(id);
            validateTemplateId(idBytes);
            final PreParsedSpans decodedSpans = new PreParsedSpans();
            decodedSpans.decode(new BytesRef(spans), messageBytes);
            indexPreParsed(context, message, messageBytes, decodedSpans, idBytes);
        }

        final String multiFieldValue = message;
        multiFields().parse(this, context, () -> context.switchParser(new PreParsedMessageParser(context.parser(), multiFieldValue)));
    }

    /**
     * Checks that {@code id} has the shape of a template id: exactly {@value #TEMPLATE_ID_LENGTH} unpadded base64url characters.
     *
     * @throws IllegalArgumentException if it does not
     */
    private static void validateTemplateId(BytesRef id) {
        boolean valid = id.length == TEMPLATE_ID_LENGTH;
        for (int i = 0; valid && i < id.length; i++) {
            valid = IS_BASE64URL[id.bytes[id.offset + i] & 0xFF];
        }
        if (valid == false) {
            throw new IllegalArgumentException(
                "[id] must be " + TEMPLATE_ID_LENGTH + " base64url characters but was [" + id.utf8ToString() + "]"
            );
        }
    }

    private static String requireFirst(String key, String previous, String value) {
        if (previous != null) {
            throw new IllegalArgumentException("duplicate key [" + key + "] in a pre-parsed [pattern_text] value");
        }
        return value;
    }

    private void indexPreParsed(
        DocumentParserContext context,
        String message,
        BytesRef messageBytes,
        PreParsedSpans spans,
        BytesRef templateId
    ) {
        addAnalyzedValue(context, message);
        if (fieldType().disableTemplating()) {
            storePatternAsRawText(context, message);
            return;
        }

        // A fresh splitter per value: the fields below keep references to its buffers until the document is indexed.
        final PatternTextUtf8Splitter splitter = new PatternTextUtf8Splitter();
        final PatternTextUtf8Splitter.Result result = splitter.splitPreParsed(messageBytes, spans, templateId);
        context.doc().add(templateIdMapper.buildKeywordField(splitter.templateId()));
        if (result == PatternTextUtf8Splitter.Result.LENGTH_EXCEEDED) {
            storePatternAsRawText(context, message);
        } else {
            addTemplateFields(context, splitter.template(), splitter.argsInfo(), splitter.argCount() > 0 ? splitter.joinedArgs() : null);
        }
    }

    /** The object branch of {@link #parsePreParsed} already ran the multi-fields, on the message. */
    @Override
    protected void doParseMultiFields(DocumentParserContext context) throws IOException {
        if (context.parser().currentToken() == XContentParser.Token.END_OBJECT) {
            return;
        }
        super.doParseMultiFields(context);
    }

    private void addAnalyzedValue(DocumentParserContext context, String value) {
        var existingValue = context.doc().getField(fieldType().name());
        if (existingValue != null) {
            throw new IllegalArgumentException("Multiple values are not allowed for field [" + fieldType().name() + "].");
        }

        // Add index on original value
        context.doc().add(new Field(fieldType().name(), value, fieldType));
    }

    private void indexValue(DocumentParserContext context, String value) throws IOException {
        addAnalyzedValue(context, value);

        if (fieldType().disableTemplating()) {
            storePatternAsRawText(context, value);
            return;
        }

        // Parse template and args
        PatternTextValueProcessor.Parts parts = PatternTextValueProcessor.split(value);

        // Add template_id doc_values
        context.doc().add(templateIdMapper.buildKeywordField(new BytesRef(parts.templateId())));

        if (parts.useBinaryDocValuesForRawText()) {
            storePatternAsRawText(context, value);
        } else {
            String argsInfoEncoded = Arg.encodeInfo(parts.argsInfo());
            BytesRef remainingArgs = parts.args().isEmpty() ? null : new BytesRef(Arg.encodeRemainingArgs(parts));
            addTemplateFields(context, new BytesRef(parts.template()), new BytesRef(argsInfoEncoded), remainingArgs);
        }
    }

    /** Adds the doc values of a templated value; {@code remainingArgs} is {@code null} when the value has no args. */
    private void addTemplateFields(DocumentParserContext context, BytesRef template, BytesRef argsInfo, @Nullable BytesRef remainingArgs) {
        // Add template doc_values
        context.doc().add(new SortedSetDocValuesField(fieldType().templateFieldName(), template));

        // Add args Info
        context.doc().add(new SortedSetDocValuesField(fieldType().argsInfoFieldName(), argsInfo));

        // Add args doc_values
        if (remainingArgs != null) {
            if (useBinaryDocValueArgs) {
                context.doc().add(new BinaryDocValuesField(fieldType().argsFieldName(), remainingArgs));
            } else {
                context.doc().add(new SortedSetDocValuesField(fieldType().argsFieldName(), remainingArgs));
            }
        }
    }

    /**
     * Store the value as a raw text field, without analyzing it. This can happen when templating is disabled or when the value is too long
     * to be analyzed.
     *
     * Values may be stored in binary doc values or in stored fields, both of which don't have the same length limitations as regular doc
     * values do.
     */
    private void storePatternAsRawText(DocumentParserContext context, final String value) {
        if (useBinaryDocValuesForRawText) {
            context.doc().add(new BinaryDocValuesField(fieldType().storedNamed(), new BytesRef(value)));
        } else {
            // for bwc, store in stored fields
            context.doc().add(new StoredField(fieldType().storedNamed(), new BytesRef(value)));
        }
    }

    /**
     * Presents the message of a pre-parsed value to multi-fields as if it were the string value. Multi-field mappers only read
     * the current text and never advance the parser, which this parser disallows.
     */
    private static class PreParsedMessageParser extends FilterXContentParserWrapper {
        private final String message;

        PreParsedMessageParser(XContentParser innerParser, String message) {
            super(innerParser);
            this.message = message;
        }

        @Override
        public Token currentToken() {
            return Token.VALUE_STRING;
        }

        @Override
        public String text() {
            return message;
        }

        @Override
        public String textOrNull() {
            return message;
        }

        @Override
        public XContentString optimizedText() {
            return new Text(message);
        }

        @Override
        public XContentString optimizedTextOrNull() {
            return new Text(message);
        }

        @Override
        public int textLength() {
            return message.length();
        }

        @Override
        public Token nextToken() {
            throw new UnsupportedOperationException();
        }
    }

    private static boolean useBinaryDocValuesForRawText(IndexSettings indexSettings) {
        return indexSettings.getIndexVersionCreated().onOrAfter(IndexVersions.STORE_PATTERN_TEXT_FIELDS_IN_BINARY_DOC_VALUES)
            && indexSettings.useTimeSeriesDocValuesFormat();
    }

    /**
     * The encoder explodes a pre-parsed object into {@code <field>.message}, {@code <field>.id} and {@code <field>.spans}, which have
     * no mapper. A group mapper cannot drive multi-fields, so with multi-fields such objects fall back to the row path, while strings
     * keep the batch path.
     */
    @Override
    public ColumnGroup resolvesColumnGroup() {
        return preParsedEnabled == false || multiFields().iterator().hasNext() ? ColumnGroup.NONE : ColumnGroup.SINGLE_OBJECT;
    }

    /**
     * A batch whose pre-parsed objects carry any key but {@code message}, {@code id} and {@code spans}, including a nested or dotted
     * one, or no {@code message} at all, falls back here; the row path then rejects the documents that are invalid.
     */
    @Override
    protected boolean doSupportsColumnarParse(IndexSettings settings, Set<SubFieldPath> relativePaths) {
        return useBinaryDocValueArgs            // only the binary-doc-values args encoding is handled
            && useBinaryDocValuesForRawText     // always true in columnar mode; required for correctness
            && fieldType().isWithinMultiField() == false
            && (relativePaths.isEmpty()
                || (relativePaths.contains(PRE_PARSED_MESSAGE_PATH) && PRE_PARSED_PATHS.containsAll(relativePaths)));
    }

    /**
     * Maps the pre-parsed objects of a batch, writing the same columns as {@link #parsePreParsed} does one document at a time.
     * Any shape the row path would handle differently, such as a value that is not a string, a document with only one of
     * {@code id} and {@code spans}, or invalid spans, throws so that the batch falls back to the row path, which indexes or rejects
     * each document on its own.
     */
    @Override
    public void mapColumnGroupBatch(BatchMappingContext ctx, EscfColumn[] columns, SubFieldPath[] relativePaths) {
        if (ctx.hasColumn(fieldType().name())) {
            throw unsupportedPreParsed("mixes strings and pre-parsed objects");
        }
        if (ctx.hasColumn(fieldType().templateIdFieldName())) {
            throw unsupportedPreParsed("has a [template_id] key");
        }
        EscfColumn message = null;
        EscfColumn id = null;
        EscfColumn spans = null;
        for (int i = 0; i < columns.length; i++) {
            if (columns[i].kind() != EscfColumnKind.STRING) {
                throw unsupportedPreParsed("has a [" + relativePaths[i].joined() + "] value that is not a string in every document");
            }
            if (relativePaths[i].equals(PRE_PARSED_MESSAGE_PATH) && message == null) {
                message = columns[i];
            } else if (relativePaths[i].equals(PRE_PARSED_ID_PATH) && id == null) {
                id = columns[i];
            } else if (relativePaths[i].equals(PRE_PARSED_SPANS_PATH) && spans == null) {
                spans = columns[i];
            } else {
                throw unsupportedPreParsed("has an unexpected or repeated key " + relativePaths[i]);
            }
        }
        if (message == null) {
            throw unsupportedPreParsed("has no [message]");
        }
        final int docCount = ctx.docCount();
        for (int doc = 0; doc < docCount; doc++) {
            final boolean hasId = id != null && id.isPresent(doc);
            final boolean hasSpans = spans != null && spans.isPresent(doc);
            if (hasId != hasSpans || (hasId && message.isPresent(doc) == false)) {
                throw unsupportedPreParsed("has a document with [id] or [spans] but not all of [message], [id] and [spans]");
            }
        }

        // retainValues=false: every value is consumed within one loop iteration, before the cursors advance.
        final ObjectTupleCursor<BytesRef> messages = message.bytesRefCursor(false);
        final ObjectTupleCursor<BytesRef> ids = id == null ? null : id.bytesRefCursor(false);
        final ObjectTupleCursor<BytesRef> spansValues = spans == null ? null : spans.bytesRefCursor(false);
        try (BatchColumns output = new BatchColumns(ctx.recycler())) {
            final PatternTextUtf8Splitter splitter = new PatternTextUtf8Splitter();
            final PreParsedSpans decodedSpans = new PreParsedSpans();
            boolean valuesProduced = false;
            int previousDoc = -1;
            for (int doc = messages.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = messages.nextDoc()) {
                if (doc == previousDoc) {
                    throw unsupportedPreParsed("has more than one value for doc [" + doc + "]");
                }
                previousDoc = doc;
                valuesProduced = true;
                final BytesRef messageBytes = messages.value();
                BytesRef idBytes = null;
                if (id != null && id.isPresent(doc)) {
                    final int idDoc = ids.nextDoc();
                    final int spansDoc = spansValues.nextDoc();
                    assert idDoc == doc && spansDoc == doc : idDoc + " " + spansDoc + " " + doc;
                    idBytes = ids.value();
                    validateTemplateId(idBytes);
                    decodedSpans.decode(spansValues.value(), messageBytes);
                }

                mapBatchValue(output, splitter, doc, messageBytes, decodedSpans, idBytes);
            }
            if (valuesProduced) {
                output.finish(ctx, docCount, message.columnData());
            }
        }
    }

    private UnsupportedOperationException unsupportedPreParsed(String reason) {
        return new UnsupportedOperationException(
            "mapColumnGroupBatch: the pre-parsed values of pattern_text field [" + fullPath() + "] " + reason
        );
    }

    /**
     * Maps a batch of documents for this {@code pattern_text} field from the supplied ESCF source
     * column.
     *
     * <p>Up to six columns may be emitted:
     * <ol>
     *   <li>Analyzed value (inverted index) — always, zero-copy when the source is a plain STRING
     *       column.</li>
     *   <li>{@code .template_id} — always (even for length-exceeded values).</li>
     *   <li>{@code .template} — for TEMPLATED values only.</li>
     *   <li>{@code .args_info} — for TEMPLATED values only.</li>
     *   <li>{@code .args} — for TEMPLATED values with at least one arg.</li>
     *   <li>{@code .stored} raw text — for length-exceeded values and when
     *       {@link PatternTextFieldType#disableTemplating()} is {@code true}.</li>
     * </ol>
     *
     * @throws UnsupportedOperationException when a document has more than one value (causes
     *         {@link org.elasticsearch.index.mapper.ShardBatchMapper} to fall back to the row path
     *         which raises the per-doc error with the correct {@code on_failure} behaviour)
     */
    @Override
    protected void doMapColumnBatch(BatchMappingContext ctx, EscfColumn source) {
        final int docCount = ctx.docCount();
        // retainValues=false: every value is consumed within one loop iteration, before the cursor advances.
        final ObjectTupleCursor<BytesRef> cursor = EscfColumnTransforms.utf8Cursor(source, false);

        try (BatchColumns columns = new BatchColumns(ctx.recycler())) {
            // Zero-copy path: when the source is a plain STRING column (no UNION wrapper for nulls)
            // the analyzed column can share the column data directly. Otherwise each value is copied.
            final boolean zeroCopyAnalyzed = source.leafValueKind() == EscfColumnKind.STRING;

            final PatternTextUtf8Splitter splitter = new PatternTextUtf8Splitter();
            boolean valuesProduced = false;
            int currentDoc = -1;
            boolean valueSeenThisDoc = false;

            while (true) {
                final int nextDoc = cursor.nextDoc();
                if (nextDoc == DocIdSetIterator.NO_MORE_DOCS) {
                    break;
                }
                if (nextDoc != currentDoc) {
                    currentDoc = nextDoc;
                    valueSeenThisDoc = false;
                }

                final BytesRef v = cursor.value();
                if (v == null) {
                    // JSON null: no fields emitted, mirroring the row path's textOrNull() == null check.
                    continue;
                }

                if (valueSeenThisDoc) {
                    // pattern_text is single-valued; bail so ShardBatchMapper falls back to the
                    // row path which raises the correct per-doc error (on_failure=FAIL).
                    // TODO: Improve and handle this here.
                    throw new UnsupportedOperationException(
                        "mapColumnBatch: pattern_text field [" + fullPath() + "] has more than one value for doc [" + currentDoc + "]"
                    );
                }
                valueSeenThisDoc = true;
                valuesProduced = true;

                if (zeroCopyAnalyzed == false) {
                    columns.analyzed(currentDoc, v);
                }

                mapBatchValue(columns, splitter, currentDoc, v, null, null);
            }

            if (valuesProduced == false) {
                return;
            }
            columns.finish(ctx, docCount, zeroCopyAnalyzed ? source.columnData() : null);
        }
    }

    /**
     * Writes every column of {@code value} except the analyzed one. The value is split by Elasticsearch when {@code templateId} is
     * {@code null}, and cut at {@code spans} with {@code templateId} as its id otherwise.
     */
    private void mapBatchValue(
        BatchColumns columns,
        PatternTextUtf8Splitter splitter,
        int doc,
        BytesRef value,
        @Nullable PreParsedSpans spans,
        @Nullable BytesRef templateId
    ) {
        if (fieldType().disableTemplating()) {
            // Templating disabled: emit the analyzed value and the full raw text only.
            columns.raw(doc, value);
            return;
        }

        // Run the byte-level split.
        final PatternTextUtf8Splitter.Result result = templateId == null
            ? splitter.split(value)
            : splitter.splitPreParsed(value, spans, templateId);
        columns.templateId(doc, splitter.templateId());
        if (result == PatternTextUtf8Splitter.Result.LENGTH_EXCEEDED) {
            // Value exceeds the length limit: store the full original value as raw text.
            columns.raw(doc, value);
        } else {
            columns.templated(doc, splitter);
        }
    }

    /**
     * The output columns of one batch, each builder created when a document first needs it so that, for example,
     * {@code disable_templating} or all-{@code LENGTH_EXCEEDED} batches allocate no template builders. Releases
     * whichever builders were created.
     */
    private final class BatchColumns implements Releasable {
        private final GroupedReleasables pending = new GroupedReleasables(6);
        private final Recycler<BytesRef> recycler;
        private EscfColumnBuilder analyzed;
        private EscfColumnBuilder templateId;
        private EscfColumnBuilder template;
        private EscfColumnBuilder argsInfo;
        private EscfColumnBuilder args;
        private EscfColumnBuilder raw;

        BatchColumns(Recycler<BytesRef> recycler) {
            this.recycler = recycler;
        }

        /** The analyzed value, when it cannot share the source column's data. */
        void analyzed(int doc, BytesRef value) {
            analyzed = lazyBuilder(analyzed);
            analyzed.setString(doc, value);
        }

        void templateId(int doc, BytesRef id) {
            templateId = lazyBuilder(templateId);
            templateId.setString(doc, id);
        }

        /** The template, args info and (when there are any) args of a {@link PatternTextUtf8Splitter.Result#TEMPLATED} split. */
        void templated(int doc, PatternTextUtf8Splitter splitter) {
            template = lazyBuilder(template);
            template.setString(doc, splitter.template());
            argsInfo = lazyBuilder(argsInfo);
            argsInfo.setString(doc, splitter.argsInfo());
            if (splitter.argCount() > 0) {
                args = lazyBuilder(args);
                args.setString(doc, splitter.joinedArgs());
            }
        }

        void raw(int doc, BytesRef value) {
            raw = lazyBuilder(raw);
            raw.setString(doc, value);
        }

        /**
         * Attaches every column written to {@code ctx}.
         *
         * @param zeroCopyAnalyzed the source column's data, shared as the analyzed column, or {@code null} when
         *                         {@link #analyzed} wrote it
         */
        void finish(BatchMappingContext ctx, int docCount, @Nullable EscfColumnData zeroCopyAnalyzed) {
            // Only a built column owns buffers; the zero-copy one aliases the source batch, which releases them itself.
            if (zeroCopyAnalyzed != null) {
                ctx.addColumn(LuceneBinaryColumn.of(zeroCopyAnalyzed, fieldType().name(), fieldType));
            } else {
                addOwnedColumn(ctx, analyzed, docCount, fieldType().name(), fieldType);
            }
            if (templateId != null) {
                addOwnedColumn(ctx, templateId, docCount, fieldType().templateIdFieldName(), templateIdMapper.luceneFieldType());
            }
            if (template != null) {
                addOwnedColumn(ctx, template, docCount, fieldType().templateFieldName(), SortedSetDocValuesField.TYPE);
            }
            if (argsInfo != null) {
                addOwnedColumn(ctx, argsInfo, docCount, fieldType().argsInfoFieldName(), SortedSetDocValuesField.TYPE);
            }
            if (args != null) {
                addOwnedColumn(ctx, args, docCount, fieldType().argsFieldName(), BinaryDocValuesField.TYPE);
            }
            if (raw != null) {
                addOwnedColumn(ctx, raw, docCount, fieldType().storedNamed(), BinaryDocValuesField.TYPE);
            }
        }

        private EscfColumnBuilder lazyBuilder(EscfColumnBuilder existing) {
            return existing != null ? existing : pending.add(newStringBuilder(recycler));
        }

        @Override
        public void close() {
            pending.close();
        }
    }

    /** Finishes {@code builder} into a binary column named {@code fieldName} and registers its buffers with the batch. */
    private static void addOwnedColumn(
        BatchMappingContext ctx,
        EscfColumnBuilder builder,
        int docCount,
        String fieldName,
        IndexableFieldType fieldType
    ) {
        final EscfColumnData data = builder.finish(docCount);
        ctx.addColumn(LuceneBinaryColumn.of(data, fieldName, fieldType), data);
    }

    private static EscfColumnBuilder newStringBuilder(Recycler<BytesRef> recycler) {
        EscfColumnBuilder b = new EscfColumnBuilder(CollisionPolicy.MERGE, recycler);
        b.lockScalar(EscfColumnKind.STRING);
        return b;
    }

    @Override
    protected String contentType() {
        return PatternTextFieldType.CONTENT_TYPE;
    }

    @Override
    public PatternTextFieldType fieldType() {
        return (PatternTextFieldType) super.fieldType();
    }

    /**
     * Pre-parsed values need their spans and id back when history is replayed. Without pre-parsed values, or without templating,
     * the replayed message re-indexes identically, so there is no loader.
     */
    @Override
    public SourceLoader.SyntheticVectorsLoader syntheticRecoverySourcePatchLoader() {
        if (preParsedEnabled == false || fieldType().disableTemplating() || fieldType().isWithinMultiField()) {
            return null;
        }
        return new PatternTextRecoverySourcePatchLoader(fullPath(), fieldType());
    }

    @Override
    protected SyntheticSourceSupport syntheticSourceSupport() {
        return new SyntheticSourceSupport.Native(this::getSyntheticFieldLoader);
    }

    private SourceLoader.SyntheticFieldLoader getSyntheticFieldLoader() {
        if (fieldType().disableTemplating()) {
            if (useBinaryDocValuesForRawText) {
                return new BinaryDocValuesSyntheticFieldLoader(fieldType().storedNamed()) {
                    @Override
                    protected void writeValue(XContentBuilder b, BytesRef value) throws IOException {
                        // pattern text fields are not multi-valued, so there is no special encoding here unlike other fields that use
                        // binary doc values. As a result, we don't need to much and this function remains simple
                        b.field(leafName(), value.utf8ToString());
                    }
                };
            }

            return new StringStoredFieldFieldLoader(fieldType().storedNamed(), fieldType().name(), leafName()) {
                @Override
                protected void write(XContentBuilder b, Object value) throws IOException {
                    b.value(((BytesRef) value).utf8ToString());
                }
            };
        }

        return new CompositeSyntheticFieldLoader(
            leafName(),
            fullPath(),
            new PatternTextSyntheticFieldLoaderLayer(
                fieldType().name(),
                leafReader -> PatternTextFallbackDocValues.fromEnabledPatternText(leafReader, fieldType())
            )
        );
    }

    NamedAnalyzer getAnalyzer() {
        return analyzer;
    }
}
