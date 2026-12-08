/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper;

import org.apache.lucene.document.Field;
import org.apache.lucene.document.SortedSetDocValuesField;
import org.apache.lucene.document.StringField;
import org.apache.lucene.search.FieldExistsQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.TermRangeQuery;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.escf.EscfColumnData;
import org.elasticsearch.escf.LuceneBinaryColumn;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.index.fielddata.FieldData;
import org.elasticsearch.index.fielddata.FieldDataContext;
import org.elasticsearch.index.fielddata.IndexFieldData;
import org.elasticsearch.index.fielddata.plain.SortedSetOrdinalsIndexFieldData;
import org.elasticsearch.index.mapper.blockloader.docvalues.BytesRefsFromOrdsBlockLoader;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.script.field.KeywordDocValuesField;
import org.elasticsearch.search.aggregations.support.CoreValuesSourceType;
import org.elasticsearch.xcontent.XContentParser;

import java.io.IOException;
import java.util.Collections;
import java.util.Set;

/**
 * A field mapper that records fields that have been ignored because they were malformed.
 */
public final class IgnoredFieldMapper extends MetadataFieldMapper {

    public static final String NAME = "_ignored";

    public static final String CONTENT_TYPE = "_ignored";

    public static class Defaults {
        public static final String NAME = IgnoredFieldMapper.NAME;
    }

    public static final IgnoredFieldType FIELD_TYPE = new IgnoredFieldType();
    private static final IgnoredFieldMapper INSTANCE = new IgnoredFieldMapper(FIELD_TYPE);

    public static final LegacyIgnoredFieldType LEGACY_FIELD_TYPE = new LegacyIgnoredFieldType();
    private static final IgnoredFieldMapper LEGACY_INSTANCE = new IgnoredFieldMapper(LEGACY_FIELD_TYPE);

    public static final TypeParser PARSER = new FixedTypeParser(c -> getInstance(c.indexVersionCreated()));

    private static MetadataFieldMapper getInstance(IndexVersion indexVersion) {
        return indexVersion.onOrAfter(IndexVersions.DOC_VALUES_FOR_IGNORED_META_FIELD) ? INSTANCE : LEGACY_INSTANCE;
    }

    public static final class LegacyIgnoredFieldType extends StringFieldType {

        private LegacyIgnoredFieldType() {
            super(NAME, IndexType.terms(true, false), true, TextSearchInfo.SIMPLE_MATCH_ONLY, Collections.emptyMap());
        }

        @Override
        public String typeName() {
            return CONTENT_TYPE;
        }

        @Override
        public BlockLoader blockLoader(BlockLoaderContext blContext) {
            return new BlockStoredFieldsReader.BytesFromStringsBlockLoader(NAME);
        }

        @Override
        public ValueFetcher valueFetcher(SearchExecutionContext context, String format) {
            return new StoredValueFetcher(context.lookup(), NAME);
        }

        @Override
        public Query existsQuery(SearchExecutionContext context) {
            // This query is not performance sensitive, it only helps assess
            // quality of the data, so we may use a slow query. It shouldn't
            // be too slow in practice since the number of unique terms in this
            // field is bounded by the number of fields in the mappings.
            return new TermRangeQuery(name(), null, null, true, true);
        }
    }

    public static final class IgnoredFieldType extends StringFieldType {

        private IgnoredFieldType() {
            super(NAME, IndexType.terms(true, true), false, TextSearchInfo.SIMPLE_MATCH_ONLY, Collections.emptyMap());
        }

        @Override
        public String typeName() {
            return CONTENT_TYPE;
        }

        @Override
        public BlockLoader blockLoader(BlockLoaderContext blContext) {
            return new BytesRefsFromOrdsBlockLoader(NAME, blContext.ordinalsByteSize());
        }

        @Override
        public ValueFetcher valueFetcher(SearchExecutionContext context, String format) {
            return new DocValueFetcher(docValueFormat(format, null), context.getForField(this, FielddataOperation.SEARCH));
        }

        public Query existsQuery(SearchExecutionContext context) {
            return new FieldExistsQuery(name());
        }

        @Override
        public IndexFieldData.Builder fielddataBuilder(FieldDataContext fieldDataContext) {
            return new SortedSetOrdinalsIndexFieldData.Builder(
                name(),
                CoreValuesSourceType.KEYWORD,
                (dv, n) -> new KeywordDocValuesField(FieldData.toString(dv), n)
            );
        }
    }

    private final boolean inSyntheticSource;

    private IgnoredFieldMapper(StringFieldType fieldType) {
        this(fieldType, false);
    }

    private IgnoredFieldMapper(StringFieldType fieldType, boolean inSyntheticSource) {
        super(fieldType);
        this.inSyntheticSource = inSyntheticSource;
    }

    /**
     * A mapper that also writes {@code _ignored} into a synthetic source. Recovery needs it to replay the names that parsing the rebuilt
     * source cannot derive (e.g. dynamic fields dropped beyond the limit).
     */
    IgnoredFieldMapper withSyntheticSource() {
        return new IgnoredFieldMapper((StringFieldType) fieldType(), true);
    }

    @Override
    protected SyntheticSourceSupport syntheticSourceSupport() {
        if (inSyntheticSource == false) {
            return super.syntheticSourceSupport();
        }
        return new SyntheticSourceSupport.Native(
            () -> new CompositeSyntheticFieldLoader(NAME, NAME, new SortedSetDocValuesSyntheticFieldLoaderLayer(NAME) {
                @Override
                protected BytesRef convert(BytesRef value) {
                    return value;
                }

                @Override
                protected BytesRef preserve(BytesRef value) {
                    return BytesRef.deepCopyOf(value);
                }
            })
        );
    }

    @Override
    protected void parseCreateField(DocumentParserContext context) throws IOException {
        // Recovery rebuilds the source of strict columnar indices from doc values, which lose the names of dropped fields.
        if (context.sourceToParse().replayed()
            && carriesIgnoredFieldsInReplayedSource(context.indexSettings())
            && context.parser().currentToken() == XContentParser.Token.VALUE_STRING) {
            context.addIgnoredField(context.parser().text());
            return;
        }
        super.parseCreateField(context);
    }

    /**
     * Whether the recovered source of operations of an index with these settings carries {@code _ignored}.
     */
    public static boolean carriesIgnoredFieldsInReplayedSource(IndexSettings indexSettings) {
        final IndexVersion created = indexSettings.getIndexVersionCreated();
        return indexSettings.getMode().isStrictColumnar()
            && (created.onOrAfter(IndexVersions.COLUMNAR_IGNORED_FIELD_IN_REPLAYED_SOURCE)
                || created.between(
                    IndexVersions.COLUMNAR_IGNORED_FIELD_IN_REPLAYED_SOURCE_BACKPORT_9_6,
                    IndexVersions.TSID_PREFIXED_DIMENSIONS_HASH
                ));
    }

    @Override
    public void postParse(DocumentParserContext context) {
        if (context.indexSettings().getIndexVersionCreated().onOrAfter(IndexVersions.DOC_VALUES_FOR_IGNORED_META_FIELD)) {
            for (String ignoredField : context.getIgnoredFields()) {
                context.doc().add(new SortedSetDocValuesField(NAME, new BytesRef(ignoredField)));
                context.doc().add(new StringField(NAME, ignoredField, Field.Store.NO));
            }
        } else {
            for (String ignoredField : context.getIgnoredFields()) {
                context.doc().add(new StringField(NAME, ignoredField, Field.Store.YES));
            }
        }
    }

    @Override
    protected String contentType() {
        return CONTENT_TYPE;
    }

    @Override
    protected boolean doSupportsColumnarParse(IndexSettings indexSettings, Set<SubFieldPath> relativePaths) {
        // Field mappers that support columnar parsing call BatchMappingContext#addIgnoredFieldColumnar
        // (the columnar equivalent of DocumentParserContext#addIgnoredField) when a value is dropped
        // (e.g. ignore_above on keyword). postColumnarParse drains that accumulator and writes the
        // resulting _ignored doc-values column.
        return true;
    }

    @Override
    public void postColumnarParse(BatchMappingContext context) {
        final DeduplicatingStringColumnAccumulator acc = context.ignoredFieldsAccumulator();
        if (acc == null || acc.isEmpty()) {
            return;
        }

        final EscfColumnData data = acc.finish(context.recycler());
        // One serialization, up to two field-type wrappers, so ownership is registered once.
        context.addResource(data);
        if (context.indexSettings().getIndexVersionCreated().onOrAfter(IndexVersions.DOC_VALUES_FOR_IGNORED_META_FIELD)) {
            context.addColumn(LuceneBinaryColumn.of(data, NAME, SortedSetDocValuesField.TYPE));
            context.addColumn(LuceneBinaryColumn.of(data, NAME, StringField.TYPE_NOT_STORED));
        } else {
            context.addColumn(LuceneBinaryColumn.of(data, NAME, StringField.TYPE_STORED));
        }
    }
}
