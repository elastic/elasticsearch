/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.logsdb.patterntext;

import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.FieldExistsQuery;
import org.apache.lucene.search.Query;
import org.elasticsearch.index.mapper.BlockLoader;
import org.elasticsearch.index.mapper.IndexType;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.StringFieldType;
import org.elasticsearch.index.mapper.TextFieldMapper;
import org.elasticsearch.index.mapper.TextSearchInfo;
import org.elasticsearch.index.mapper.ValueFetcher;
import org.elasticsearch.index.mapper.blockloader.docvalues.BytesRefsFromBinaryBlockLoader;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.search.fetch.StoredFieldsSpec;
import org.elasticsearch.search.lookup.Source;
import org.elasticsearch.xpack.logsdb.patterntext.TypedLayout.Kind;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.Map;

/**
 * The field type of a {@code typed_pattern_text} field. The message is searchable only when it is indexed; its parts are the
 * sub-fields, which are ordinary keyword, numeric, ip and date fields that search, aggregations and ES|QL use directly. Reading
 * the message rebuilds it from the sub-fields, see {@link TypedMessageDocValues}.
 */
public final class TypedPatternTextFieldType extends StringFieldType {

    public static final String CONTENT_TYPE = "typed_pattern_text";

    private static final TextSearchInfo INDEXED_SEARCH_INFO = new TextSearchInfo(
        PatternTextFieldMapper.Defaults.FIELD_TYPE_DOCS,
        null,
        DelimiterAnalyzer.INSTANCE,
        DelimiterAnalyzer.INSTANCE
    );

    private final String indexName;
    private final MappedFieldType[][] slotFieldTypes;
    private final MappedFieldType subMillisFieldType;

    /**
     * @param slotFieldTypes the field types of the slots of each {@link Kind}, by ordinal
     */
    TypedPatternTextFieldType(
        String name,
        boolean indexed,
        Map<String, String> meta,
        String indexName,
        MappedFieldType[][] slotFieldTypes,
        MappedFieldType subMillisFieldType
    ) {
        super(
            name,
            indexed ? IndexType.terms(true, false) : IndexType.NONE,
            false,
            indexed ? INDEXED_SEARCH_INFO : TextSearchInfo.NONE,
            meta
        );
        this.indexName = indexName;
        this.slotFieldTypes = slotFieldTypes;
        this.subMillisFieldType = subMillisFieldType;
    }

    @Override
    public String typeName() {
        return CONTENT_TYPE;
    }

    /**
     * Reported as {@code text}, as {@code pattern_text} is: ES|QL resolves a field by its family type, and treats an unknown family,
     * and every sub-field of such a field, as unsupported.
     */
    @Override
    public String familyTypeName() {
        return TextFieldMapper.CONTENT_TYPE;
    }

    String indexName() {
        return indexName;
    }

    int slotCount(Kind kind) {
        return slotFieldTypes[kind.ordinal()].length;
    }

    MappedFieldType slotFieldType(Kind kind, int slot) {
        return slotFieldTypes[kind.ordinal()][slot];
    }

    MappedFieldType subMillisFieldType() {
        return subMillisFieldType;
    }

    /** The producer's template id. */
    String templateIdFieldName() {
        return name() + ".template_id";
    }

    /** The template: the literal text, with {@code %} doubled, and {@code %} plus the type byte of each argument kind. */
    String templateFieldName() {
        return name() + ".template";
    }

    /** Slot {@code slot} of {@code kind}, numbered from 0 here and from 1 in the field name. */
    String slotFieldName(Kind kind, int slot) {
        return name() + ".a." + kind.slotPrefix + (slot + 1);
    }

    /** The nanoseconds within the millisecond of a time argument that a millisecond {@code @timestamp} holds. */
    String subMillisFieldName() {
        return name() + ".a.tr";
    }

    /** The text of the arguments without a slot, in {@link TypedLayout#overflow()} records. */
    String overflowFieldName() {
        return name() + ".x";
    }

    /** The whole message of a document without a template: one sent without a carrier, or with an over-long template. */
    String rawFieldName() {
        return name() + ".raw";
    }

    @Override
    public Query existsQuery(SearchExecutionContext context) {
        return new BooleanQuery.Builder().add(new FieldExistsQuery(templateIdFieldName()), BooleanClause.Occur.SHOULD)
            .add(new FieldExistsQuery(rawFieldName()), BooleanClause.Occur.SHOULD)
            .build();
    }

    @Override
    public ValueFetcher valueFetcher(SearchExecutionContext context, String format) {
        if (format != null) {
            throw new IllegalArgumentException("Field [" + name() + "] of type [" + typeName() + "] doesn't support formats.");
        }
        return new ValueFetcher() {
            TypedMessageDocValues messages;

            @Override
            public void setNextReader(LeafReaderContext context) {
                try {
                    messages = TypedMessageDocValues.from(context.reader(), TypedPatternTextFieldType.this);
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            }

            @Override
            public List<Object> fetchValues(Source source, int doc, List<Object> ignoredValues) throws IOException {
                if (messages == null || messages.advanceExact(doc) == false) {
                    return List.of();
                }
                return List.of(messages.binaryValue().utf8ToString());
            }

            @Override
            public StoredFieldsSpec storedFieldsSpec() {
                return StoredFieldsSpec.NO_REQUIREMENTS;
            }
        };
    }

    @Override
    public BlockLoader blockLoader(BlockLoaderContext blContext) {
        return new BytesRefsFromBinaryBlockLoader(context -> TypedMessageDocValues.from(context.reader(), this));
    }
}
