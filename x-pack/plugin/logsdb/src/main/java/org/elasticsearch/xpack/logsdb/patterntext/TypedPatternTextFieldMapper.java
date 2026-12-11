/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.logsdb.patterntext;

import org.apache.lucene.document.BinaryDocValuesField;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.column.ObjectTupleCursor;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexableField;
import org.apache.lucene.index.IndexableFieldType;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.recycler.Recycler;
import org.elasticsearch.core.GroupedReleasables;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.escf.EscfColumn;
import org.elasticsearch.escf.EscfColumnBuilder;
import org.elasticsearch.escf.EscfColumnBuilder.CollisionPolicy;
import org.elasticsearch.escf.EscfColumnData;
import org.elasticsearch.escf.EscfColumnKind;
import org.elasticsearch.escf.EscfColumnTransforms;
import org.elasticsearch.escf.EscfLongColumn;
import org.elasticsearch.escf.LuceneBinaryColumn;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.analysis.NamedAnalyzer;
import org.elasticsearch.index.mapper.BatchMappingContext;
import org.elasticsearch.index.mapper.CompositeSyntheticFieldLoader;
import org.elasticsearch.index.mapper.DataStreamTimestampFieldMapper;
import org.elasticsearch.index.mapper.DateFieldMapper;
import org.elasticsearch.index.mapper.DocumentParserContext;
import org.elasticsearch.index.mapper.FieldMapper;
import org.elasticsearch.index.mapper.IpFieldMapper;
import org.elasticsearch.index.mapper.KeywordFieldMapper;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.Mapper;
import org.elasticsearch.index.mapper.MapperBuilderContext;
import org.elasticsearch.index.mapper.MapperParsingException;
import org.elasticsearch.index.mapper.MappingLookup;
import org.elasticsearch.index.mapper.NumberFieldMapper;
import org.elasticsearch.index.mapper.SourceLoader;
import org.elasticsearch.index.mapper.SubFieldPath;
import org.elasticsearch.script.ScriptCompiler;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xpack.logsdb.patterntext.TypedLayout.Kind;

import java.io.IOException;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import static org.elasticsearch.xpack.logsdb.patterntext.PatternTextFieldMapper.PRE_PARSED_ID;
import static org.elasticsearch.xpack.logsdb.patterntext.PatternTextFieldMapper.PRE_PARSED_MESSAGE;
import static org.elasticsearch.xpack.logsdb.patterntext.PatternTextFieldMapper.PRE_PARSED_SPANS;

/**
 * A log message field for producers that parse messages themselves: its value is the producer's carrier
 * {@code {"message": ..., "id": ..., "spans": ..., "values": ...}}, with the template id, the argument spans and the argument
 * values the producer's parser computed. Nothing is parsed again here: the template and the typed arguments are stored in
 * sub-fields of their own types, which search, aggregations and ES|QL use as ordinary fields, and the message is rebuilt from
 * them when it is read. See {@link TypedLayout} for where each argument goes.
 * <p>
 * A plain string, or a carrier with only {@code message}, has no template and is stored whole. A carrier that breaks the
 * contract rejects the document.
 */
public class TypedPatternTextFieldMapper extends FieldMapper {

    static final String PRE_PARSED_VALUES = "values";
    private static final SubFieldPath MESSAGE_PATH = SubFieldPath.of(PRE_PARSED_MESSAGE);
    private static final SubFieldPath ID_PATH = SubFieldPath.of(PRE_PARSED_ID);
    private static final SubFieldPath SPANS_PATH = SubFieldPath.of(PRE_PARSED_SPANS);
    private static final SubFieldPath VALUES_PATH = SubFieldPath.of(PRE_PARSED_VALUES);
    private static final Set<SubFieldPath> CARRIER_PATHS = Set.of(MESSAGE_PATH, ID_PATH, SPANS_PATH, VALUES_PATH);
    private static final BytesRef NO_VALUES = new BytesRef();

    /** The most slots a kind can have. */
    static final int MAX_SLOTS = 64;
    /** The default number of slots of each kind, by the kind's type letter. */
    static final Map<String, Integer> DEFAULT_SLOTS = slotMap(14, 2, 2, 2, 1, 2, 4, 5);

    /** The longest template, in UTF-8 bytes; a message with a longer one is stored whole. */
    static final int MAX_TEMPLATE_BYTES = IndexWriter.MAX_TERM_LENGTH;

    public static final TypeParser PARSER = new TypeParser(
        (n, c) -> new Builder(n, c.getIndexSettings()),
        notInMultiFields(TypedPatternTextFieldType.CONTENT_TYPE)
    );

    public static class Builder extends FieldMapper.Builder {

        private final IndexSettings indexSettings;
        private final Parameter<Map<String, String>> meta = Parameter.metaParam();
        private final Parameter<Boolean> index = Parameter.boolParam("index", false, false);
        private final Parameter<Boolean> templateIdIndex = Parameter.boolParam("template_id_index", false, false);
        private final Parameter<Map<String, Integer>> slots = new Parameter<>(
            "slots",
            false,
            () -> DEFAULT_SLOTS,
            (n, c, o) -> parseSlots(n, o),
            TypedPatternTextFieldMapper::serializeSlots,
            Objects::toString
        );

        public Builder(String name, IndexSettings indexSettings) {
            super(name);
            this.indexSettings = indexSettings;
        }

        @Override
        protected Parameter<?>[] getParameters() {
            return new Parameter<?>[] { meta, index, templateIdIndex, slots };
        }

        @Override
        public String contentType() {
            return TypedPatternTextFieldType.CONTENT_TYPE;
        }

        @Override
        public TypedPatternTextFieldMapper build(MapperBuilderContext context) {
            if (multiFieldsBuilder.hasMultiFields()) {
                throw new MapperParsingException("field [" + leafName() + "] of type [" + contentType() + "] does not take multi-fields");
            }
            final Map<String, Integer> slotCounts = slots.getValue();
            final FieldMapper[][] slotMappers = new FieldMapper[Kind.VALUES.length][];
            final MappedFieldType[][] slotFieldTypes = new MappedFieldType[Kind.VALUES.length][];
            for (Kind kind : Kind.VALUES) {
                final int count = slotCounts.get(String.valueOf((char) kind.typeByte));
                slotMappers[kind.ordinal()] = new FieldMapper[count];
                slotFieldTypes[kind.ordinal()] = new MappedFieldType[count];
                for (int slot = 0; slot < count; slot++) {
                    slotMappers[kind.ordinal()][slot] = buildSlotMapper(context, kind, slot);
                    slotFieldTypes[kind.ordinal()][slot] = slotMappers[kind.ordinal()][slot].fieldType();
                }
            }
            final NumberFieldMapper subMillisMapper = buildSubMillisMapper(context);
            TypedPatternTextFieldType fieldType = new TypedPatternTextFieldType(
                context.buildFullName(leafName()),
                index.getValue(),
                meta.getValue(),
                indexSettings.getIndex().getName(),
                slotFieldTypes,
                subMillisMapper.fieldType()
            );
            return new TypedPatternTextFieldMapper(
                leafName(),
                fieldType,
                builderParams(this, context),
                this,
                buildTemplateIdMapper(context),
                buildTemplateMapper(context),
                slotMappers,
                subMillisMapper
            );
        }

        private KeywordFieldMapper buildTemplateIdMapper(MapperBuilderContext context) {
            String name = leafName() + ".template_id";
            KeywordFieldMapper.Builder builder = templateIdIndex.getValue()
                ? new KeywordFieldMapper.Builder(name, indexSettings).indexed(true)
                : KeywordFieldMapper.Builder.buildWithDocValuesSkipper(name, indexSettings, false).indexed(false);
            return builder.docValues(DocValuesParameter.Values.Cardinality.LOW).build(context);
        }

        private KeywordFieldMapper buildTemplateMapper(MapperBuilderContext context) {
            return new KeywordFieldMapper.Builder(leafName() + ".template", indexSettings).indexed(false)
                .docValues(DocValuesParameter.Values.Cardinality.LOW)
                .build(context);
        }

        private FieldMapper buildSlotMapper(MapperBuilderContext context, Kind kind, int slot) {
            String name = leafName() + ".a." + kind.slotPrefix + (slot + 1);
            return switch (kind) {
                case LONG, TIME_OF_DAY -> new NumberFieldMapper.Builder(
                    name,
                    NumberFieldMapper.NumberType.LONG,
                    ScriptCompiler.NONE,
                    indexSettings
                ).build(context);
                case DOUBLE -> new NumberFieldMapper.Builder(name, NumberFieldMapper.NumberType.DOUBLE, ScriptCompiler.NONE, indexSettings)
                    .build(context);
                case IP -> new IpFieldMapper.Builder(name, ScriptCompiler.NONE, indexSettings).build(context);
                case TIME -> new DateFieldMapper.Builder(
                    name,
                    DateFieldMapper.Resolution.NANOSECONDS,
                    null,
                    ScriptCompiler.NONE,
                    indexSettings
                ).build(context);
                case HEX, UUID, TEXT -> new KeywordFieldMapper.Builder(name, indexSettings).build(context);
            };
        }

        private NumberFieldMapper buildSubMillisMapper(MapperBuilderContext context) {
            return new NumberFieldMapper.Builder(
                leafName() + ".a.tr",
                NumberFieldMapper.NumberType.INTEGER,
                ScriptCompiler.NONE,
                indexSettings
            ).build(context);
        }
    }

    private static Map<String, Integer> slotMap(int... counts) {
        Map<String, Integer> map = new LinkedHashMap<>();
        for (Kind kind : Kind.VALUES) {
            map.put(String.valueOf((char) kind.typeByte), counts[kind.ordinal()]);
        }
        return Collections.unmodifiableMap(map);
    }

    private static void serializeSlots(XContentBuilder builder, String name, Map<String, Integer> slots) throws IOException {
        builder.startObject(name);
        for (Map.Entry<String, Integer> entry : slots.entrySet()) {
            builder.field(entry.getKey(), entry.getValue());
        }
        builder.endObject();
    }

    private static Map<String, Integer> parseSlots(String name, Object node) {
        if ((node instanceof Map<?, ?>) == false) {
            throw new MapperParsingException("[" + name + "] must be an object of slot counts by argument type");
        }
        int[] counts = new int[Kind.VALUES.length];
        for (Kind kind : Kind.VALUES) {
            counts[kind.ordinal()] = DEFAULT_SLOTS.get(String.valueOf((char) kind.typeByte));
        }
        for (Map.Entry<?, ?> entry : ((Map<?, ?>) node).entrySet()) {
            String type = entry.getKey().toString();
            Kind kind = type.length() == 1 ? Kind.of(type.charAt(0)) : null;
            if (kind == null || kind.typeByte != type.charAt(0)) {
                throw new MapperParsingException(
                    "[" + name + "] has unknown argument type [" + type + "]; known types are " + DEFAULT_SLOTS.keySet()
                );
            }
            int count = entry.getValue() instanceof Integer value ? value : -1;
            if (count < 0 || count > MAX_SLOTS) {
                throw new MapperParsingException(
                    Strings.format(
                        "[%s] for argument type [%s] must be an integer from 0 to %d but was [%s]",
                        name,
                        type,
                        MAX_SLOTS,
                        entry.getValue()
                    )
                );
            }
            counts[kind.ordinal()] = count;
        }
        return slotMap(counts);
    }

    private final boolean indexed;
    private final int[] slotCounts;
    private final int maxTextBytes;
    private final KeywordFieldMapper templateIdMapper;
    private final KeywordFieldMapper templateMapper;
    private final FieldMapper[][] slotMappers;
    private final NumberFieldMapper subMillisMapper;

    private TypedPatternTextFieldMapper(
        String leafName,
        TypedPatternTextFieldType fieldType,
        BuilderParams builderParams,
        Builder builder,
        KeywordFieldMapper templateIdMapper,
        KeywordFieldMapper templateMapper,
        FieldMapper[][] slotMappers,
        NumberFieldMapper subMillisMapper
    ) {
        super(leafName, fieldType, builderParams);
        this.indexed = builder.index.getValue();
        this.templateIdMapper = templateIdMapper;
        this.templateMapper = templateMapper;
        this.slotMappers = slotMappers;
        this.subMillisMapper = subMillisMapper;
        this.slotCounts = new int[Kind.VALUES.length];
        int maxTextBytes = Math.min(builder.indexSettings.maxValueLength(true), builder.indexSettings.maxValueLength(false));
        for (Kind kind : Kind.VALUES) {
            slotCounts[kind.ordinal()] = slotMappers[kind.ordinal()].length;
            for (FieldMapper mapper : slotMappers[kind.ordinal()]) {
                if (mapper instanceof KeywordFieldMapper keyword) {
                    // ignore_above counts characters, and a character takes at least one byte
                    maxTextBytes = Math.min(maxTextBytes, keyword.fieldType().ignoreAbove().get());
                }
            }
        }
        this.maxTextBytes = maxTextBytes;
    }

    @Override
    public TypedPatternTextFieldType fieldType() {
        return (TypedPatternTextFieldType) super.fieldType();
    }

    @Override
    protected String contentType() {
        return TypedPatternTextFieldType.CONTENT_TYPE;
    }

    @Override
    public Map<String, NamedAnalyzer> indexAnalyzers() {
        return indexed ? Map.of(fieldType().name(), DelimiterAnalyzer.INSTANCE) : Map.of();
    }

    @Override
    public Iterator<Mapper> iterator() {
        List<Mapper> mappers = new ArrayList<>();
        super.iterator().forEachRemaining(mappers::add);
        mappers.add(templateIdMapper);
        mappers.add(templateMapper);
        for (FieldMapper[] kindMappers : slotMappers) {
            mappers.addAll(List.of(kindMappers));
        }
        mappers.add(subMillisMapper);
        return mappers.iterator();
    }

    @Override
    protected boolean supportsParsingObject() {
        return true;
    }

    @Override
    protected void parseCreateField(DocumentParserContext context) throws IOException {
        final XContentParser parser = context.parser();
        if (parser.currentToken() == XContentParser.Token.START_OBJECT) {
            parseCarrier(context);
            return;
        }
        final String value = parser.textOrNull();
        if (value != null) {
            checkSingleValue(context);
            indexWithoutTemplate(context, value, new BytesRef(value));
        }
    }

    private void parseCarrier(DocumentParserContext context) throws IOException {
        final XContentParser parser = context.parser();
        String message = null;
        String id = null;
        String spans = null;
        String values = null;
        while (parser.nextToken() != XContentParser.Token.END_OBJECT) {
            final String key = parser.currentName();
            if (key.equals(PRE_PARSED_MESSAGE) == false
                && key.equals(PRE_PARSED_ID) == false
                && key.equals(PRE_PARSED_SPANS) == false
                && key.equals(PRE_PARSED_VALUES) == false) {
                throw new IllegalArgumentException(
                    "unknown key [" + key + "]; a [" + contentType() + "] value takes [message], [id], [spans] and [values]"
                );
            }
            final XContentParser.Token token = parser.nextToken();
            if (token != XContentParser.Token.VALUE_STRING) {
                throw new IllegalArgumentException("[" + key + "] must be a string but was [" + token + "]");
            }
            final String text = parser.text();
            switch (key) {
                case PRE_PARSED_MESSAGE -> message = requireFirst(key, message, text);
                case PRE_PARSED_ID -> id = requireFirst(key, id, text);
                case PRE_PARSED_SPANS -> spans = requireFirst(key, spans, text);
                case PRE_PARSED_VALUES -> values = requireFirst(key, values, text);
                default -> throw new AssertionError(key);
            }
        }
        if (message == null) {
            throw new IllegalArgumentException("a [" + contentType() + "] value requires [message]");
        }
        if ((id == null) != (spans == null)) {
            throw new IllegalArgumentException("a [" + contentType() + "] value takes [id] and [spans] together");
        }
        if (values != null && id == null) {
            throw new IllegalArgumentException("a [" + contentType() + "] value takes [values] only with [id] and [spans]");
        }
        checkSingleValue(context);
        final BytesRef messageBytes = new BytesRef(message);
        if (id == null) {
            indexWithoutTemplate(context, message, messageBytes);
            return;
        }
        final BytesRef idBytes = new BytesRef(id);
        PatternTextFieldMapper.validateTemplateId(idBytes);
        final PreParsedSpans decodedSpans = new PreParsedSpans();
        decodedSpans.decode(new BytesRef(spans), messageBytes);
        final PreParsedValues decodedValues = new PreParsedValues();
        decodedValues.decode(values == null ? NO_VALUES : new BytesRef(values), decodedSpans);
        final IndexableField timestamp = context.doc().getByKey(DataStreamTimestampFieldMapper.TIMESTAMP_VALUE_KEY);
        final TypedLayout layout = new TypedLayout(slotCounts, maxTextBytes);
        layout.layout(
            messageBytes,
            decodedSpans,
            decodedValues,
            timestamp != null,
            timestamp == null ? 0 : timestamp.numericValue().longValue(),
            timestampIsNanos(context.mappingLookup())
        );

        addAnalyzed(context, message);
        context.doc().add(templateIdMapper.buildKeywordField(idBytes));
        if (layout.template().length > MAX_TEMPLATE_BYTES) {
            addRaw(context, messageBytes);
            return;
        }
        context.doc().add(templateMapper.buildKeywordField(BytesRef.deepCopyOf(layout.template())));
        for (Kind kind : Kind.VALUES) {
            for (int slot = 0; slot < slotCounts[kind.ordinal()]; slot++) {
                final int arg = layout.slotArg(kind, slot);
                if (arg != TypedLayout.NO_ARG) {
                    indexSlot(context, slotMappers[kind.ordinal()][slot], kind, arg, messageBytes, decodedSpans, decodedValues);
                }
            }
        }
        if (layout.subMillis() != 0) {
            subMillisMapper.indexValue(context, layout.subMillis());
        }
        if (layout.overflow().length > 0) {
            context.doc().add(new BinaryDocValuesField(fieldType().overflowFieldName(), BytesRef.deepCopyOf(layout.overflow())));
        }
    }

    private static void indexSlot(
        DocumentParserContext context,
        FieldMapper mapper,
        Kind kind,
        int arg,
        BytesRef message,
        PreParsedSpans spans,
        PreParsedValues values
    ) throws IOException {
        switch (kind) {
            case LONG, TIME_OF_DAY -> ((NumberFieldMapper) mapper).indexValue(context, values.longValue(arg));
            case DOUBLE -> ((NumberFieldMapper) mapper).indexValue(context, values.doubleValue(arg));
            case IP -> ((IpFieldMapper) mapper).indexValue(context, ipv4Address(values.ipv4(arg)));
            case TIME -> ((DateFieldMapper) mapper).indexResolvedValue(context, values.longValue(arg));
            case HEX, UUID, TEXT -> {
                final String text = new BytesRef(message.bytes, message.offset + spans.start(arg), spans.end(arg) - spans.start(arg))
                    .utf8ToString();
                mapper.parse(context.switchParser(new PatternTextFieldMapper.PreParsedMessageParser(context.parser(), text)));
            }
        }
    }

    private static InetAddress ipv4Address(int octets) {
        try {
            return InetAddress.getByAddress(
                new byte[] { (byte) (octets >>> 24), (byte) (octets >>> 16), (byte) (octets >>> 8), (byte) octets }
            );
        } catch (UnknownHostException e) {
            throw new AssertionError("four bytes are always an IPv4 address", e);
        }
    }

    /** The document already has this field when a template id or a whole message was stored for it. */
    private void checkSingleValue(DocumentParserContext context) {
        if (context.doc().getField(fieldType().templateIdFieldName()) != null
            || context.doc().getField(fieldType().rawFieldName()) != null) {
            throw new IllegalArgumentException("Multiple values are not allowed for field [" + fieldType().name() + "].");
        }
    }

    private void indexWithoutTemplate(DocumentParserContext context, String message, BytesRef messageBytes) {
        addAnalyzed(context, message);
        addRaw(context, messageBytes);
    }

    private void addAnalyzed(DocumentParserContext context, String message) {
        if (indexed) {
            context.doc().add(new Field(fieldType().name(), message, PatternTextFieldMapper.Defaults.FIELD_TYPE_DOCS));
        }
    }

    private void addRaw(DocumentParserContext context, BytesRef message) {
        context.doc().add(new BinaryDocValuesField(fieldType().rawFieldName(), message));
    }

    private static String requireFirst(String key, String previous, String value) {
        if (previous != null) {
            throw new IllegalArgumentException("duplicate key [" + key + "] in a [" + TypedPatternTextFieldType.CONTENT_TYPE + "] value");
        }
        return value;
    }

    private static boolean timestampIsNanos(MappingLookup mappingLookup) {
        final MappedFieldType timestamp = mappingLookup.getFieldType(DataStreamTimestampFieldMapper.DEFAULT_PATH);
        return timestamp instanceof DateFieldMapper.DateFieldType date && date.resolution() == DateFieldMapper.Resolution.NANOSECONDS;
    }

    @Override
    protected SyntheticSourceSupport syntheticSourceSupport() {
        return new SyntheticSourceSupport.Native(
            () -> new CompositeSyntheticFieldLoader(
                leafName(),
                fullPath(),
                new PatternTextSyntheticFieldLoaderLayer(fieldType().name(), reader -> TypedMessageDocValues.from(reader, fieldType()))
            )
        );
    }

    /** Synthetic {@code _source} holds the message only; replaying history needs the producer's carrier back. */
    @Override
    public SourceLoader.SyntheticVectorsLoader syntheticRecoverySourcePatchLoader() {
        return new TypedPatternTextRecoverySourcePatchLoader(fullPath(), fieldType());
    }

    @Override
    public ColumnGroup resolvesColumnGroup() {
        return ColumnGroup.SINGLE_OBJECT;
    }

    /** A batch with any carrier key but {@code message}, {@code id}, {@code spans} and {@code values} falls back to the row path. */
    @Override
    protected boolean doSupportsColumnarParse(IndexSettings settings, Set<SubFieldPath> relativePaths) {
        return relativePaths.isEmpty() || (relativePaths.contains(MESSAGE_PATH) && CARRIER_PATHS.containsAll(relativePaths));
    }

    /**
     * Maps a batch of plain strings, which are stored whole. Any shape the row path would handle differently throws, so that the
     * batch falls back to the row path.
     */
    @Override
    protected void doMapColumnBatch(BatchMappingContext ctx, EscfColumn source) {
        checkNotMappedYet(ctx);
        final ObjectTupleCursor<BytesRef> cursor = EscfColumnTransforms.utf8Cursor(source, false);
        final boolean zeroCopyAnalyzed = source.leafValueKind() == EscfColumnKind.STRING;
        try (BatchColumns columns = new BatchColumns(ctx.recycler())) {
            int previousDoc = -1;
            for (int doc = cursor.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = cursor.nextDoc()) {
                final BytesRef value = cursor.value();
                if (value == null) {
                    continue;
                }
                if (doc == previousDoc) {
                    throw unsupported("has more than one value for doc [" + doc + "]");
                }
                previousDoc = doc;
                if (indexed && zeroCopyAnalyzed == false) {
                    columns.analyzed(doc, value);
                }
                columns.raw(doc, value);
            }
            columns.finish(ctx, indexed && zeroCopyAnalyzed ? source.columnData() : null);
        }
    }

    /**
     * Maps the carriers of a batch, writing the same fields as {@link #parseCarrier} does one document at a time. Any shape the
     * row path would handle differently, such as a value that is not a string, a document with only some of {@code id},
     * {@code spans} and {@code message}, or a carrier that breaks the contract, throws so that the batch falls back to the row
     * path, which indexes or rejects each document on its own.
     */
    @Override
    public void mapColumnGroupBatch(BatchMappingContext ctx, EscfColumn[] columns, SubFieldPath[] relativePaths) {
        checkNotMappedYet(ctx);
        EscfColumn message = null;
        EscfColumn id = null;
        EscfColumn spans = null;
        EscfColumn values = null;
        for (int i = 0; i < columns.length; i++) {
            if (columns[i].kind() != EscfColumnKind.STRING) {
                throw unsupported("has a [" + relativePaths[i].joined() + "] value that is not a string in every document");
            }
            if (relativePaths[i].equals(MESSAGE_PATH) && message == null) {
                message = columns[i];
            } else if (relativePaths[i].equals(ID_PATH) && id == null) {
                id = columns[i];
            } else if (relativePaths[i].equals(SPANS_PATH) && spans == null) {
                spans = columns[i];
            } else if (relativePaths[i].equals(VALUES_PATH) && values == null) {
                values = columns[i];
            } else {
                throw unsupported("has an unexpected or repeated key " + relativePaths[i]);
            }
        }
        if (message == null) {
            throw unsupported("has no [message]");
        }
        final int docCount = ctx.docCount();
        for (int doc = 0; doc < docCount; doc++) {
            final boolean hasId = id != null && id.isPresent(doc);
            final boolean hasSpans = spans != null && spans.isPresent(doc);
            final boolean hasValues = values != null && values.isPresent(doc);
            if (hasId != hasSpans || (hasValues && hasId == false) || (hasId && message.isPresent(doc) == false)) {
                throw unsupported("has a document with [id], [spans] or [values] but not all of [message], [id] and [spans]");
            }
        }

        final EscfLongColumn timestamps = ctx.hasTimestamps() ? ctx.timestamps() : null;
        final boolean timestampNanos = timestampIsNanos(ctx.mappingLookup());
        // retainValues=false: every value is consumed within one loop iteration, before the cursors advance.
        final ObjectTupleCursor<BytesRef> messages = message.bytesRefCursor(false);
        final ObjectTupleCursor<BytesRef> ids = id == null ? null : id.bytesRefCursor(false);
        final ObjectTupleCursor<BytesRef> spansValues = spans == null ? null : spans.bytesRefCursor(false);
        final ObjectTupleCursor<BytesRef> valuesValues = values == null ? null : values.bytesRefCursor(false);
        try (BatchColumns output = new BatchColumns(ctx.recycler())) {
            final PreParsedSpans decodedSpans = new PreParsedSpans();
            final PreParsedValues decodedValues = new PreParsedValues();
            final TypedLayout layout = new TypedLayout(slotCounts, maxTextBytes);
            int previousDoc = -1;
            for (int doc = messages.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = messages.nextDoc()) {
                if (doc == previousDoc) {
                    throw unsupported("has more than one value for doc [" + doc + "]");
                }
                previousDoc = doc;
                final BytesRef messageBytes = messages.value();
                if (id == null || id.isPresent(doc) == false) {
                    output.raw(doc, messageBytes);
                    continue;
                }
                final int idDoc = ids.nextDoc();
                final int spansDoc = spansValues.nextDoc();
                assert idDoc == doc && spansDoc == doc : idDoc + " " + spansDoc + " " + doc;
                final BytesRef idBytes = ids.value();
                PatternTextFieldMapper.validateTemplateId(idBytes);
                decodedSpans.decode(spansValues.value(), messageBytes);
                BytesRef valuesBytes = NO_VALUES;
                if (values != null && values.isPresent(doc)) {
                    final int valuesDoc = valuesValues.nextDoc();
                    assert valuesDoc == doc : valuesDoc + " " + doc;
                    valuesBytes = valuesValues.value();
                }
                decodedValues.decode(valuesBytes, decodedSpans);
                final boolean hasTimestamp = timestamps != null && timestamps.isPresent(doc);
                layout.layout(
                    messageBytes,
                    decodedSpans,
                    decodedValues,
                    hasTimestamp,
                    hasTimestamp ? timestamps.getLongValue(doc) : 0,
                    timestampNanos
                );
                output.templated(doc, idBytes, layout, messageBytes, decodedSpans, decodedValues);
            }
            output.finish(ctx, indexed ? message.columnData() : null);
        }
    }

    /** A batch whose documents hold strings in some documents and carriers in others falls back to the row path. */
    private void checkNotMappedYet(BatchMappingContext ctx) {
        if (ctx.hasColumn(fieldType().rawFieldName()) || ctx.hasColumn(fieldType().templateIdFieldName())) {
            throw unsupported("mixes strings and carriers");
        }
    }

    private UnsupportedOperationException unsupported(String reason) {
        return new UnsupportedOperationException("the values of " + contentType() + " field [" + fullPath() + "] " + reason);
    }

    /**
     * The output columns of one batch, each created when a document first needs it. Slot columns go through their sub-field
     * mappers, so a slot is indexed exactly as a field of its type with the same value would be.
     */
    private final class BatchColumns implements Releasable {
        private final GroupedReleasables pending = new GroupedReleasables(8);
        private final Recycler<BytesRef> recycler;
        private final EscfColumnBuilder[][] slotColumns = new EscfColumnBuilder[Kind.VALUES.length][];
        private final byte[] ipScratch = new byte[16];
        private EscfColumnBuilder analyzed;
        private EscfColumnBuilder templateId;
        private EscfColumnBuilder template;
        private EscfColumnBuilder overflow;
        private EscfColumnBuilder raw;
        private EscfColumnBuilder subMillis;

        BatchColumns(Recycler<BytesRef> recycler) {
            this.recycler = recycler;
            for (Kind kind : Kind.VALUES) {
                slotColumns[kind.ordinal()] = new EscfColumnBuilder[slotCounts[kind.ordinal()]];
            }
            // an IPv4 address in the 16-byte form of an ip field is the IPv4-mapped IPv6 address ::ffff:a.b.c.d
            ipScratch[10] = (byte) 0xFF;
            ipScratch[11] = (byte) 0xFF;
        }

        void analyzed(int doc, BytesRef value) {
            analyzed = lazy(analyzed, EscfColumnKind.STRING);
            analyzed.setString(doc, value);
        }

        void raw(int doc, BytesRef value) {
            raw = lazy(raw, EscfColumnKind.STRING);
            raw.setString(doc, value);
        }

        void templated(int doc, BytesRef id, TypedLayout layout, BytesRef message, PreParsedSpans spans, PreParsedValues values) {
            templateId = lazy(templateId, EscfColumnKind.STRING);
            templateId.setString(doc, id);
            if (layout.template().length > MAX_TEMPLATE_BYTES) {
                raw(doc, message);
                return;
            }
            template = lazy(template, EscfColumnKind.STRING);
            template.setString(doc, layout.template());
            for (Kind kind : Kind.VALUES) {
                final EscfColumnBuilder[] kindColumns = slotColumns[kind.ordinal()];
                for (int slot = 0; slot < kindColumns.length; slot++) {
                    final int arg = layout.slotArg(kind, slot);
                    if (arg == TypedLayout.NO_ARG) {
                        continue;
                    }
                    switch (kind) {
                        case LONG, TIME_OF_DAY, TIME -> slot(kind, slot, EscfColumnKind.LONG).setLong(doc, values.longValue(arg));
                        case DOUBLE -> slot(kind, slot, EscfColumnKind.DOUBLE).setDouble(doc, values.doubleValue(arg));
                        case IP -> {
                            final int octets = values.ipv4(arg);
                            ipScratch[12] = (byte) (octets >>> 24);
                            ipScratch[13] = (byte) (octets >>> 16);
                            ipScratch[14] = (byte) (octets >>> 8);
                            ipScratch[15] = (byte) octets;
                            slot(kind, slot, EscfColumnKind.STRING).setString(doc, ipScratch, 0, ipScratch.length);
                        }
                        case HEX, UUID, TEXT -> slot(kind, slot, EscfColumnKind.STRING).setString(
                            doc,
                            message.bytes,
                            message.offset + spans.start(arg),
                            spans.end(arg) - spans.start(arg)
                        );
                    }
                }
            }
            if (layout.subMillis() != 0) {
                subMillis = lazy(subMillis, EscfColumnKind.LONG);
                subMillis.setLong(doc, layout.subMillis());
            }
            if (layout.overflow().length > 0) {
                overflow = lazy(overflow, EscfColumnKind.STRING);
                overflow.setString(doc, layout.overflow());
            }
        }

        private EscfColumnBuilder slot(Kind kind, int slot, byte columnKind) {
            final EscfColumnBuilder[] kindColumns = slotColumns[kind.ordinal()];
            kindColumns[slot] = lazy(kindColumns[slot], columnKind);
            return kindColumns[slot];
        }

        /**
         * Attaches every column written to {@code ctx}.
         *
         * @param zeroCopyAnalyzed the source messages, shared as the analyzed column, or {@code null} when {@link #analyzed}
         *                         wrote it or the message is not indexed
         */
        void finish(BatchMappingContext ctx, @Nullable EscfColumnData zeroCopyAnalyzed) {
            final int docCount = ctx.docCount();
            if (zeroCopyAnalyzed != null) {
                ctx.addColumn(LuceneBinaryColumn.of(zeroCopyAnalyzed, fieldType().name(), PatternTextFieldMapper.Defaults.FIELD_TYPE_DOCS));
            } else if (analyzed != null) {
                addOwnedColumn(ctx, analyzed, docCount, fieldType().name(), PatternTextFieldMapper.Defaults.FIELD_TYPE_DOCS);
            }
            if (templateId != null) {
                addOwnedColumn(ctx, templateId, docCount, fieldType().templateIdFieldName(), templateIdMapper.luceneFieldType());
            }
            if (template != null) {
                addOwnedColumn(ctx, template, docCount, fieldType().templateFieldName(), templateMapper.luceneFieldType());
            }
            if (overflow != null) {
                addOwnedColumn(ctx, overflow, docCount, fieldType().overflowFieldName(), BinaryDocValuesField.TYPE);
            }
            if (raw != null) {
                addOwnedColumn(ctx, raw, docCount, fieldType().rawFieldName(), BinaryDocValuesField.TYPE);
            }
            for (Kind kind : Kind.VALUES) {
                final EscfColumnBuilder[] kindColumns = slotColumns[kind.ordinal()];
                for (int slot = 0; slot < kindColumns.length; slot++) {
                    if (kindColumns[slot] != null) {
                        mapSlotColumn(ctx, slotMappers[kind.ordinal()][slot], kind, finishOwned(ctx, kindColumns[slot], docCount));
                    }
                }
            }
            if (subMillis != null) {
                subMillisMapper.mapColumnBatch(ctx, EscfColumn.from(finishOwned(ctx, subMillis, docCount)));
            }
        }

        private EscfColumnBuilder lazy(EscfColumnBuilder existing, byte kind) {
            if (existing != null) {
                return existing;
            }
            final EscfColumnBuilder builder = pending.add(new EscfColumnBuilder(CollisionPolicy.MERGE, recycler));
            builder.lockScalar(kind);
            return builder;
        }

        @Override
        public void close() {
            pending.close();
        }
    }

    private static void mapSlotColumn(BatchMappingContext ctx, FieldMapper mapper, Kind kind, EscfColumnData data) {
        switch (kind) {
            case TIME -> ((DateFieldMapper) mapper).mapResolvedColumnBatch(ctx, data);
            case IP -> ((IpFieldMapper) mapper).mapEncodedColumnBatch(ctx, EscfColumn.from(data));
            case LONG, TIME_OF_DAY, DOUBLE, HEX, UUID, TEXT -> mapper.mapColumnBatch(ctx, EscfColumn.from(data));
        }
    }

    /** Finishes {@code builder} and registers its buffers with the batch, which may share them with the sub-field's columns. */
    private static EscfColumnData finishOwned(BatchMappingContext ctx, EscfColumnBuilder builder, int docCount) {
        final EscfColumnData data = builder.finish(docCount);
        ctx.addResource(data);
        return data;
    }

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
}
