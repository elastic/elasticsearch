/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper;

import org.apache.lucene.analysis.Analyzer;
import org.apache.lucene.analysis.TokenStream;
import org.apache.lucene.codecs.perfield.PerFieldPostingsFormat;
import org.apache.lucene.document.BinaryDocValuesField;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.FieldType;
import org.apache.lucene.document.InvertableType;
import org.apache.lucene.document.StoredValue;
import org.apache.lucene.document.StringField;
import org.apache.lucene.index.DocValuesType;
import org.apache.lucene.index.IndexOptions;
import org.apache.lucene.index.IndexableField;
import org.apache.lucene.index.IndexableFieldType;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.SortField;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.columnar.string.StringColumnOptions;
import org.elasticsearch.common.logging.DeprecationCategory;
import org.elasticsearch.common.logging.DeprecationLogger;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.xcontent.support.XContentMapValues;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.codec.columnar.ColumnarIdPostingsFormat;
import org.elasticsearch.index.fielddata.FieldData;
import org.elasticsearch.index.fielddata.FieldDataContext;
import org.elasticsearch.index.fielddata.IndexFieldData;
import org.elasticsearch.index.fielddata.IndexFieldData.XFieldComparatorSource.Nested;
import org.elasticsearch.index.fielddata.LeafFieldData;
import org.elasticsearch.index.fielddata.ScriptDocValues;
import org.elasticsearch.index.fielddata.SortableBinaryDocValues;
import org.elasticsearch.index.fielddata.fieldcomparator.BytesRefFieldComparatorSource;
import org.elasticsearch.index.fielddata.plain.BinaryIndexFieldData;
import org.elasticsearch.index.fielddata.plain.PagedBytesIndexFieldData;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.script.field.DelegateDocValuesField;
import org.elasticsearch.script.field.DocValuesScriptFieldFactory;
import org.elasticsearch.search.DocValueFormat;
import org.elasticsearch.search.MultiValueMode;
import org.elasticsearch.search.aggregations.support.CoreValuesSourceType;
import org.elasticsearch.search.aggregations.support.ValuesSourceType;
import org.elasticsearch.search.sort.BucketedSort;
import org.elasticsearch.search.sort.SortOrder;
import org.elasticsearch.sourcebatch.MappedColumns;

import java.io.IOException;
import java.util.Locale;
import java.util.Set;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

/**
 * A mapper for the {@code _id} field that reads the from the
 * {@link SourceToParse#id()}. It also supports field data
 * if the cluster is configured to allow it.
 */
public class ProvidedIdFieldMapper extends IdFieldMapper {
    private static final DeprecationLogger deprecationLogger = DeprecationLogger.getLogger(ProvidedIdFieldMapper.class);
    static final String ID_FIELD_DATA_DEPRECATION_MESSAGE =
        "Loading the fielddata on the _id field is deprecated and will be removed in future versions. "
            + "If you require sorting or aggregating on this field you should also include the id in the "
            + "body of your documents, and map this field as a keyword field that has [doc_values] enabled";

    public static final ProvidedIdFieldMapper DOCUMENT_ID = new ProvidedIdFieldMapper(Mode.DOCUMENT);
    static final ProvidedIdFieldMapper COLUMNAR_ID = new ProvidedIdFieldMapper(Mode.COLUMNAR);
    /** Columnar, with no inverted index: the indexed column of the doc values holds the ids, and a fake postings format reads it. */
    static final ProvidedIdFieldMapper COLUMNAR_INDEXED_ID = new ProvidedIdFieldMapper(Mode.COLUMNAR, null, true);

    /**
     * Builder for {@link ProvidedIdFieldMapper} that supports the {@code mode} and {@code bloom_filter} mapping parameters.
     */
    public static class Builder extends MetadataFieldMapper.Builder {

        private final Parameter<Mode> mode;
        // Null if not set. The codec then selects the default.
        private final Parameter<Boolean> bloomFilter = new Parameter<Boolean>(
            "bloom_filter",
            false,
            () -> null,
            (n, c, o) -> XContentMapValues.nodeBooleanValue(o),
            (b, n, v) -> b.field(n, v),
            v -> v == null ? "unset" : v.toString()
        ).setSerializerCheck((includeDefaults, isConfigured, value) -> value != null)
            .requiresFeatures(MapperFeatures.ID_FIELD_BLOOM_FILTER_MAPPING_ATTRIBUTE);

        private final boolean columnarIndexedId;

        Builder(boolean columnarIdByDefault, boolean columnarIndexedId) {
            super(NAME);
            this.columnarIndexedId = columnarIndexedId;
            mode = Parameter.enumParam(
                "mode",
                false,
                (Supplier<Mode>) () -> columnarIdByDefault ? Mode.COLUMNAR : Mode.DOCUMENT,
                Mode.class
            );
        }

        @Override
        protected Parameter<?>[] getParameters() {
            return new Parameter<?>[] { mode, bloomFilter };
        }

        @Override
        protected void mergeFromBuilder(FieldMapper.Builder incoming, Conflicts conflicts, MapperMergeContext mergeContext) {
            // A mapping update keeps the current value of each parameter that it omits.
            Builder incomingId = (Builder) incoming;
            if (incomingId.mode.isSet() == false) {
                incomingId.mode.setValue(mode.getValue());
            }
            if (incomingId.bloomFilter.isSet() == false) {
                incomingId.bloomFilter.setValue(bloomFilter.getValue());
            }
            super.mergeFromBuilder(incoming, conflicts, mergeContext);
        }

        @Override
        public MetadataFieldMapper build() {
            var mode = this.mode.getValue();
            var bloomFilter = this.bloomFilter.getValue();
            final boolean indexedId = columnarIndexedId && mode == Mode.COLUMNAR;
            if (bloomFilter != null) {
                return new ProvidedIdFieldMapper(mode, bloomFilter, indexedId);
            }
            switch (mode) {
                case COLUMNAR:
                    return indexedId ? COLUMNAR_INDEXED_ID : COLUMNAR_ID;
                case DOCUMENT:
                    return DOCUMENT_ID;
                default:
                    throw new IllegalArgumentException("Unsupported id field mode [" + mode + "]");
            }
        }

        @Override
        public String contentType() {
            return CONTENT_TYPE;
        }

        Mode getMode() {
            return mode.getValue();
        }
    }

    /**
     * Controls how the {@code _id} field is stored and retrieved.
     * <ul>
     *   <li>{@link #DOCUMENT} – document behaviour: stored as a stored field with an inverted index.</li>
     *   <li>{@link #COLUMNAR} – columnar behaviour: stored as sorted doc values with an inverted index,
     *       no stored field. Intended for use with the columnar index mode.</li>
     * </ul>
     */
    public enum Mode {
        DOCUMENT,
        COLUMNAR;

        @Override
        public String toString() {
            return super.toString().toLowerCase(Locale.ROOT);
        }
    }

    static final class IdFieldType extends AbstractIdFieldType {

        IdFieldType() {}

        @Override
        public boolean mayExistInIndex(SearchExecutionContext context) {
            return true;
        }

        @Override
        public boolean isAggregatable(BooleanSupplier idFieldDataEnabled) {
            return idFieldDataEnabled.getAsBoolean();
        }

        @Override
        public boolean isAggregatable() {
            return false;
        }

        @Override
        public IndexFieldData.Builder fielddataBuilder(FieldDataContext fieldDataContext) {
            final boolean idFieldDataEnabled = fieldDataContext.idFieldDataEnabled().getAsBoolean();
            if (idFieldDataEnabled == false) {
                throw new IllegalArgumentException(
                    "Fielddata access on the _id field is disallowed, "
                        + "you can re-enable it by updating the dynamic cluster setting: "
                        + IndicesService.INDICES_ID_FIELD_DATA_ENABLED_SETTING.getKey()
                );
            }
            final IndexFieldData.Builder fieldDataBuilder = new PagedBytesIndexFieldData.Builder(
                name(),
                TextFieldMapper.Defaults.FIELDDATA_MIN_FREQUENCY,
                TextFieldMapper.Defaults.FIELDDATA_MAX_FREQUENCY,
                TextFieldMapper.Defaults.FIELDDATA_MIN_SEGMENT_SIZE,
                CoreValuesSourceType.KEYWORD,
                (dv, n) -> new DelegateDocValuesField(
                    new ScriptDocValues.Strings(new ScriptDocValues.StringsSupplier(FieldData.toString(dv))),
                    n
                )
            );
            return (cache, breakerService) -> {
                deprecationLogger.warn(DeprecationCategory.AGGREGATIONS, "id_field_data", ID_FIELD_DATA_DEPRECATION_MESSAGE);
                return new WrappingIdFieldData(fieldDataBuilder.build(cache, breakerService));
            };
        }
    }

    static final class ColumnarIdFieldType extends AbstractIdFieldType {

        ColumnarIdFieldType() {
            super(true);
        }

        @Override
        public boolean mayExistInIndex(SearchExecutionContext context) {
            return true;
        }

        @Override
        public IndexFieldData.Builder fielddataBuilder(FieldDataContext fieldDataContext) {
            var actualFieldDataBuilder = new BinaryIndexFieldData.Builder(name(), CoreValuesSourceType.KEYWORD);
            return (cache, breakerService) -> new WrappingIdFieldData(actualFieldDataBuilder.build(cache, breakerService));
        }

    }

    private static final class WrappingIdFieldData implements IndexFieldData<LeafFieldData> {
        private final IndexFieldData<?> delegate;

        WrappingIdFieldData(IndexFieldData<?> delegate) {
            this.delegate = delegate;
        }

        @Override
        public String getFieldName() {
            return delegate.getFieldName();
        }

        @Override
        public ValuesSourceType getValuesSourceType() {
            return delegate.getValuesSourceType();
        }

        @Override
        public LeafFieldData load(LeafReaderContext context) {
            return wrap(delegate.load(context));
        }

        @Override
        public LeafFieldData loadDirect(LeafReaderContext context) throws Exception {
            return wrap(delegate.loadDirect(context));
        }

        @Override
        public SortField sortField(Object missingValue, MultiValueMode sortMode, Nested nested, boolean reverse) {
            XFieldComparatorSource source = new BytesRefFieldComparatorSource(this, missingValue, sortMode, nested);
            return new SortField(getFieldName(), source, reverse);
        }

        @Override
        public BucketedSort newBucketedSort(
            BigArrays bigArrays,
            Object missingValue,
            MultiValueMode sortMode,
            Nested nested,
            SortOrder sortOrder,
            DocValueFormat format,
            int bucketSize,
            BucketedSort.ExtraData extra
        ) {
            throw new IllegalArgumentException("Can't sort on the [" + CONTENT_TYPE + "] field");
        }

        private static LeafFieldData wrap(LeafFieldData in) {
            return new LeafFieldData() {

                @Override
                public long ramBytesUsed() {
                    return in.ramBytesUsed();
                }

                @Override
                public DocValuesScriptFieldFactory getScriptFieldFactory(String name) {
                    return new DelegateDocValuesField(
                        new ScriptDocValues.Strings(new ScriptDocValues.StringsSupplier(getBytesValues())),
                        name
                    );
                }

                @Override
                public SortableBinaryDocValues getBytesValues() {
                    SortableBinaryDocValues inValues = in.getBytesValues();
                    return new SortableBinaryDocValues(inValues.docIdIterator()) {

                        @Override
                        public BytesRef nextValue() throws IOException {
                            BytesRef encoded = inValues.nextValue();
                            String decoded = Uid.decodeId(encoded);
                            return new BytesRef(decoded);
                        }

                        @Override
                        public int docValueCount() {
                            final int count = inValues.docValueCount();
                            // If the count is not 1 then the impl is not correct as the binary representation
                            // does not preserve order. But id fields only have one value per doc so we are good.
                            assert count == 1;
                            return inValues.docValueCount();
                        }

                        @Override
                        public boolean advanceExact(int doc) throws IOException {
                            return inValues.advanceExact(doc);
                        }

                        @Override
                        public Sparsity getSparsity() {
                            return inValues.getSparsity();
                        }

                        @Override
                        public ValueMode getValueMode() {
                            return inValues.getValueMode();
                        }

                        @Override
                        public ValueOrder getValueOrder() {
                            return inValues.getValueOrder();
                        }
                    };
                }
            };
        }
    }

    private final Mode mode;
    @Nullable
    private final Boolean bloomFilter;
    private final boolean columnarIndexedId;

    public ProvidedIdFieldMapper(Mode mode) {
        this(mode, null, false);
    }

    private ProvidedIdFieldMapper(Mode mode, @Nullable Boolean bloomFilter, boolean columnarIndexedId) {
        super(mode == Mode.COLUMNAR ? new ColumnarIdFieldType() : new IdFieldType());
        assert columnarIndexedId == false || mode == Mode.COLUMNAR;
        this.mode = mode;
        this.bloomFilter = bloomFilter;
        this.columnarIndexedId = columnarIndexedId;
    }

    @Override
    public boolean usesColumnarIndexedId() {
        return columnarIndexedId;
    }

    @Override
    public boolean isColumnarMode() {
        return mode == Mode.COLUMNAR;
    }

    @Override
    public StringColumnOptions columnarStringOptions() {
        return mode == Mode.COLUMNAR ? COLUMNAR_STRING_OPTIONS : null;
    }

    @Override
    public Boolean bloomFilter() {
        return bloomFilter;
    }

    @Override
    protected boolean doSupportsColumnarParse(IndexSettings indexSettings, Set<SubFieldPath> relativePaths) {
        return true;
    }

    @Override
    public void preColumnarParse(BatchMappingContext context) {
        // Mirror preParse: in columnar storage mode _id is indexed + BINARY doc values; otherwise it
        // is indexed + stored.
        if (columnarIndexedId) {
            addIndexedIdColumns(context);
            return;
        }
        final IndexableFieldType idFieldType = mode == Mode.COLUMNAR ? ColumnarIdField.TYPE : StringField.TYPE_STORED;
        context.addColumn(MappedColumns.binaryColumn(context.uids(), NAME, idFieldType));
    }

    /** The doc values hold the ids, and the index has an empty token stream per document, so it has no terms. */
    private static void addIndexedIdColumns(BatchMappingContext context) {
        context.addColumn(MappedColumns.binaryDvOnlyColumn(context.uids(), NAME, ColumnarIndexedIdField.DV_ONLY_TYPE));
        context.addColumn(
            new IdTokenStreamColumn(context.uids(), 0, context.docCount(), ColumnarIndexedIdField.INDEXED_TYPE, ColumnarIndexedIdField::new)
        );
    }

    @Override
    public void postColumnarParseNested(BatchMappingContext nestedChildren) {
        if (columnarIndexedId) {
            addIndexedIdColumns(nestedChildren);
            return;
        }
        // Mirror createNestedContext and postParse: a nested document has the id as an indexed term, so that an update or a delete of
        // the root document by _id reaches its children, and in columnar mode also as binary doc values, as Lucene needs the same
        // fields in all the documents of a block.
        nestedChildren.addColumn(MappedColumns.binaryColumn(nestedChildren.uids(), NAME, StringField.TYPE_NOT_STORED));
        if (mode == Mode.COLUMNAR) {
            nestedChildren.addColumn(MappedColumns.binaryColumn(nestedChildren.uids(), NAME, BinaryDocValuesField.TYPE));
        }
    }

    @Override
    public void preParse(DocumentParserContext context) {
        if (context.sourceToParse().id() == null) {
            throw new IllegalStateException("_id should have been set on the coordinating node");
        }
        context.id(context.sourceToParse().id());
        if (columnarIndexedId) {
            context.doc().add(columnarIndexedIdField(Uid.encodeId(context.id())));
        } else if (mode == Mode.COLUMNAR) {
            context.doc().add(columnarIdField(context.id()));
        } else {
            context.doc().add(standardIdField(context.id()));
        }
    }

    @Override
    public void postParse(DocumentParserContext context) {
        // Nested children of an indexed id got their doc values with the field itself, see nestedIdentityField.
        if (mode == Mode.COLUMNAR && columnarIndexedId == false) {
            // Nested child documents are in the same Lucene updateDocuments batch as the root document.
            // Lucene requires all documents in a batch to have a consistent field schema, so nested
            // children must also carry the binary doc values field for _id.
            var iterator = context.nonRootDocuments().iterator();
            if (iterator.hasNext()) {
                BytesRef encoded = Uid.encodeId(context.id());
                while (iterator.hasNext()) {
                    var doc = iterator.next();
                    doc.add(new BinaryDocValuesField(NAME, encoded));
                }
            }
        }
    }

    @Override
    public String documentDescription(DocumentParserContext context) {
        return "document with id '" + context.sourceToParse().id() + "'";
    }

    @Override
    public String documentDescription(ParsedDocument parsedDocument) {
        return "[" + parsedDocument.id() + "]";
    }

    @Override
    Field nestedIdentityField(BytesRef identityTerm) {
        return columnarIndexedId ? columnarIndexedIdField(identityTerm) : super.nestedIdentityField(identityTerm);
    }

    /** {@code _id} of a columnar index that keeps ids only in an indexed column, for an already-encoded uid. */
    public static Field columnarIndexedIdField(BytesRef uid) {
        return new ColumnarIndexedIdField(uid);
    }

    public static IndexableField columnarIdField(String id) {
        BytesRef encoded = Uid.encodeId(id);
        return new ColumnarIdField(NAME, encoded);
    }

    /**
     * Columnar {@code _id} field for an already-encoded uid. Used by slice-enabled indices, whose identity term is the
     * compound {@code (slice, id)} uid rather than a plain {@link Uid#encodeId(String)}.
     */
    public static IndexableField columnarIdField(BytesRef uid) {
        return new ColumnarIdField(NAME, uid);
    }

    static final class ColumnarIdField extends Field {

        static final FieldType TYPE = new FieldType();

        static {
            TYPE.setOmitNorms(true);
            TYPE.setIndexOptions(IndexOptions.DOCS);
            TYPE.setTokenized(false);
            TYPE.setDocValuesType(DocValuesType.BINARY);
            TYPE.freeze();
        }

        private BytesRef binaryValue;

        ColumnarIdField(String name, BytesRef value) {
            super(name, value, TYPE);
            binaryValue = value;
        }

        @Override
        public InvertableType invertableType() {
            return InvertableType.BINARY;
        }

        @Override
        public BytesRef binaryValue() {
            return binaryValue;
        }

        @Override
        public void setStringValue(String value) {
            super.setStringValue(value);
            binaryValue = new BytesRef(value);
        }

        @Override
        public void setBytesValue(BytesRef value) {
            super.setBytesValue(value);
            binaryValue = value;
        }

        @Override
        public StoredValue storedValue() {
            return null;
        }

    }

    /**
     * The {@code _id} of a columnar index that keeps ids only in an indexed column: binary doc values, and an index that holds no
     * terms. It is indexed so that the segment reads its terms through {@link ColumnarIdPostingsFormat}, which Lucene finds by the
     * attributes, as it does not write them for a field with no terms.
     */
    static final class ColumnarIndexedIdField extends Field {

        static final FieldType TYPE = new FieldType();
        /** The doc values of the field alone, for the batch path, which adds an {@link IdTokenStreamColumn} for the index. */
        static final FieldType DV_ONLY_TYPE = new FieldType();
        /** The index of the field alone: it has no terms. */
        static final FieldType INDEXED_TYPE = new FieldType();

        static {
            TYPE.putAttribute(PerFieldPostingsFormat.PER_FIELD_FORMAT_KEY, ColumnarIdPostingsFormat.FORMAT_NAME);
            TYPE.putAttribute(PerFieldPostingsFormat.PER_FIELD_SUFFIX_KEY, ColumnarIdPostingsFormat.SUFFIX);
            TYPE.setIndexOptions(IndexOptions.DOCS);
            TYPE.setTokenized(false);
            TYPE.setOmitNorms(true);
            TYPE.setStored(false);
            TYPE.setDocValuesType(DocValuesType.BINARY);
            TYPE.freeze();

            DV_ONLY_TYPE.setIndexOptions(IndexOptions.NONE);
            DV_ONLY_TYPE.setDocValuesType(DocValuesType.BINARY);
            DV_ONLY_TYPE.freeze();

            INDEXED_TYPE.putAttribute(PerFieldPostingsFormat.PER_FIELD_FORMAT_KEY, ColumnarIdPostingsFormat.FORMAT_NAME);
            INDEXED_TYPE.putAttribute(PerFieldPostingsFormat.PER_FIELD_SUFFIX_KEY, ColumnarIdPostingsFormat.SUFFIX);
            INDEXED_TYPE.setIndexOptions(IndexOptions.DOCS);
            INDEXED_TYPE.setTokenized(true);
            INDEXED_TYPE.setOmitNorms(true);
            INDEXED_TYPE.setStored(false);
            INDEXED_TYPE.freeze();
        }

        ColumnarIndexedIdField(BytesRef uid) {
            super(NAME, uid, TYPE);
        }

        @Override
        public TokenStream tokenStream(Analyzer analyzer, TokenStream reuse) {
            if (reuse != null) {
                assert reuse instanceof SyntheticIdField.EmptyTokenStream : reuse;
                return reuse; // will be reset before reuse
            }
            return new SyntheticIdField.EmptyTokenStream();
        }

        @Override
        public void setTokenStream(TokenStream tokenStream) {
            assert false : "this should never be called";
            throw new UnsupportedOperationException();
        }

        @Override
        public StoredValue storedValue() {
            return null;
        }
    }
}
