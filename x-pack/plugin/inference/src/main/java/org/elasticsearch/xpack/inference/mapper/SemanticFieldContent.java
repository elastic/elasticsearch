/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.mapper;

import org.apache.lucene.index.FilterLeafReader;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.fielddata.MultiValuedSortableBinaryDocValues;
import org.elasticsearch.index.fieldvisitor.StoredFieldLoader;
import org.elasticsearch.index.mapper.IgnoredSourceFieldMapper;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.MappingLookup;
import org.elasticsearch.index.mapper.ValueFetcher;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.inference.InferenceString;
import org.elasticsearch.search.lookup.Source;
import org.elasticsearch.search.lookup.SourceFilter;
import org.elasticsearch.xpack.core.security.authz.accesscontrol.FieldSubsetReader;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.xpack.inference.mapper.OffsetSourceFieldMapper.OffsetSource;

public class SemanticFieldContent {
    private final List<String> textValues;
    private final Map<Integer, Map<?, ?>> mapValues;

    public SemanticFieldContent(Object fieldValue) {
        if (fieldValue == null) {
            this.textValues = List.of();
            this.mapValues = Map.of();
        } else if (fieldValue instanceof List<?> list) {
            this.textValues = new ArrayList<>(list.size());
            this.mapValues = new HashMap<>(list.size());
            parseFieldValues(list, textValues, mapValues);
        } else {
            this.textValues = new ArrayList<>(1);
            this.mapValues = new HashMap<>(1);
            parseFieldValues(List.of(fieldValue), textValues, mapValues);
        }
    }

    /**
     * Selects the representation whose values the chunk offsets reference. A semantic multi-field's input column preserves its parent's
     * original order and duplicates, which native synthetic source may lose. However, that column also receives values copied to
     * the parent. Synthetic source preserves a copy destination's direct values in {@code _ignored_source}, so a preserved parent
     * or ancestor takes precedence, including after {@code copy_to} is removed from the mapping and for copies that produce no
     * chunks. A void entry is also authoritative: the parent had no direct value.
     * <p>
     * The caller's filtered reader governs both the provenance and the content. No decoded provenance is retained between rows.
     * While the emergency settings disable writing or reading ignored source, the parent-source path remains in use. Values
     * indexed while writing was disabled permanently lack this provenance, even after the setting is reset.
     */
    public static ChunkContentSource chunkContentSource(
        SemanticFieldMapper.SemanticFieldType chunkField,
        MappedFieldType sourceField,
        MappingLookup mappingLookup,
        IndexSettings indexSettings,
        LeafReaderContext readerContext,
        int docId
    ) throws IOException {
        if (chunkField instanceof SemanticTextFieldMapper.SemanticTextFieldType == false) {
            return new ChunkContentSource(sourceField, false);
        }
        // An independently named input column must not bypass the logical source path's field-level security.
        LeafReader reader = readerContext.reader();
        while (reader instanceof FilterLeafReader filter) {
            if (filter instanceof FieldSubsetReader subset && subset.grantsAccessTo(sourceField.name()) == false) {
                throw new IllegalStateException("Field [" + sourceField.name() + "] is not accessible");
            }
            reader = filter.getDelegate();
        }
        if (sourceField.name().equals(mappingLookup.parentField(chunkField.name())) == false) {
            return new ChunkContentSource(sourceField, false);
        }
        if (chunkField.readsOriginalValuesFromDocValues(mappingLookup) == false
            || mappingLookup.isSourceColumnarStored()
            || indexSettings.getSkipIgnoredSourceRead()
            || indexSettings.getSkipIgnoredSourceWrite()) {
            return new ChunkContentSource(sourceField, true);
        }
        // Strict columnar modes prohibit copy_to and preserve arrays natively; they have no per-field ignored source.
        if (indexSettings.getMode().isStrictColumnar()
            || hasPreservedSource(sourceField.name(), indexSettings, readerContext, docId) == false) {
            return new ChunkContentSource(chunkField, false);
        }
        return new ChunkContentSource(sourceField, true);
    }

    /** A selected representation: preserved source must not be redirected to a semantic parent's separate input column. */
    public record ChunkContentSource(MappedFieldType fieldType, boolean fromSource) {
        /** Loads the selected representation for the DSL highlighter. */
        public SemanticFieldContent load(SearchExecutionContext context, LeafReaderContext reader, Source source, int docId)
            throws IOException {
            return fromSource
                ? fetch(directFetcher(fieldType, context.getIndexSettings()), reader, source, docId)
                : SemanticFieldContent.load(fieldType, context, reader, source, docId);
        }

        /** Loads the selected representation for a block loader. */
        SemanticFieldContent load(MappedFieldType.BlockLoaderContext context, LeafReaderContext reader, Source source, int docId)
            throws IOException {
            return fromSource
                ? loadFromSource(fieldType, context, reader, source, docId)
                : SemanticFieldContent.load(fieldType, context, reader, source, docId);
        }
    }

    private static boolean hasPreservedSource(String sourceField, IndexSettings indexSettings, LeafReaderContext readerContext, int docId)
        throws IOException {
        var format = indexSettings.getIgnoredSourceFormat();
        Map<String, List<Object>> storedFields = Map.of();
        MultiValuedSortableBinaryDocValues docValues = null;
        switch (format) {
            case NO_IGNORED_SOURCE -> {
                return false;
            }
            case DOC_VALUES_IGNORED_SOURCE -> {
                docValues = MultiValuedSortableBinaryDocValues.fromMultiValued(readerContext.reader(), IgnoredSourceFieldMapper.NAME);
                if (docValues == null) {
                    return false;
                }
            }
            case LEGACY_SINGLE_IGNORED_SOURCE, COALESCED_SINGLE_IGNORED_SOURCE -> {
                var loader = StoredFieldLoader.create(false, Set.of(IgnoredSourceFieldMapper.NAME)).getLoader(readerContext, null);
                loader.advanceTo(docId);
                storedFields = loader.storedFields();
            }
        }
        var values = format.loadIgnoredFields(new SourceFilter(new String[] { sourceField }, null), storedFields, docId, docValues);
        for (var entries : values.values()) {
            for (var entry : entries) {
                // The field-scoped filter retains a strict ancestor only for an encoded object or array, not a scalar.
                if (entry.name().equals(sourceField) || sourceField.startsWith(entry.name() + ".")) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * Loads a field's original-value representation. For a semantic multi-field, chunk readers must first use
     * {@link #chunkContentSource} to exclude values copied to its parent without losing original order and duplicates.
     */
    public static SemanticFieldContent load(
        MappedFieldType fieldType,
        SearchExecutionContext context,
        LeafReaderContext readerContext,
        Source source,
        int docId
    ) throws IOException {
        ValueFetcher fetcher;
        if (fieldType instanceof SemanticFieldMapper.SemanticFieldType semanticFieldType) {
            fetcher = semanticFieldType.directValueFetcher(context);
        } else {
            fetcher = directFetcher(fieldType, context.getIndexSettings());
        }
        return fetch(fetcher, readerContext, source, docId);
    }

    /**
     * Same as {@link #load(MappedFieldType, SearchExecutionContext, LeafReaderContext, Source, int)}, for block loaders, which have no
     * {@link SearchExecutionContext}.
     * <p>
     * Unlike the {@link SearchExecutionContext} overload, this does not handle the legacy {@code semantic_text} format, whose original
     * values are read differently. Callers must not pass a legacy field; they have to rule it out before calling.
     */
    public static SemanticFieldContent load(
        MappedFieldType fieldType,
        MappedFieldType.BlockLoaderContext blContext,
        LeafReaderContext readerContext,
        Source source,
        int docId
    ) throws IOException {
        ValueFetcher fetcher;
        if (fieldType instanceof SemanticFieldMapper.SemanticFieldType semanticFieldType) {
            fetcher = semanticFieldType.directValueFetcher(blContext);
        } else {
            fetcher = directFetcher(fieldType, blContext.indexSettings());
        }
        return fetch(fetcher, readerContext, source, docId);
    }

    /**
     * Same as {@link #load(MappedFieldType, MappedFieldType.BlockLoaderContext, LeafReaderContext, Source, int)}, except that the values
     * are always read from {@code _source}, also for a semantic field that keeps them in doc values.
     */
    static SemanticFieldContent loadFromSource(
        MappedFieldType fieldType,
        MappedFieldType.BlockLoaderContext blContext,
        LeafReaderContext readerContext,
        Source source,
        int docId
    ) throws IOException {
        return fetch(directFetcher(fieldType, blContext.indexSettings()), readerContext, source, docId);
    }

    private static ValueFetcher directFetcher(MappedFieldType fieldType, IndexSettings indexSettings) {
        return new OriginalValuesSemanticFieldValueFetcher(Set.of(fieldType.name()), indexSettings.getIgnoredSourceFormat());
    }

    private static SemanticFieldContent fetch(ValueFetcher fetcher, LeafReaderContext readerContext, Source source, int docId)
        throws IOException {
        fetcher.setNextReader(readerContext);
        return fetch(fetcher, source, docId);
    }

    /** Reads a document through a fetcher that its caller keeps open on the segment. */
    static SemanticFieldContent fetch(ValueFetcher fetcher, Source source, int docId) throws IOException {
        return new SemanticFieldContent(fetcher.fetchValues(source, docId, new ArrayList<>()));
    }

    /** The heap held by the text values; object values are not counted. */
    public long ramBytesUsed() {
        long bytes = 0;
        for (String text : textValues) {
            bytes += RamUsageEstimator.sizeOf(text);
        }
        return bytes;
    }

    /**
     * Resolves the content referenced by the given {@link OffsetSource}.
     * Returns a {@link Map} for object inputs (representing an {@link InferenceString}) or a {@link String} for text chunk inputs.
     *
     * @param offset The offset to use the resolve the content
     * @return The resolved content
     * @throws IllegalArgumentException If the offset refers to an object input, but the referenced object is missing
     * @throws IndexOutOfBoundsException If the offset refers to a text input, but the start or end offset is out of bounds
     */
    public Object resolve(OffsetSource offset) {
        if (offset.inputIndex() != null) {
            Map<?, ?> mapValue = getMapValue(offset.inputIndex());
            if (mapValue == null) {
                throw new IllegalArgumentException("Missing object value at input index [" + offset.inputIndex() + "]");
            }
            return mapValue;
        }

        return getChunkText(offset.start(), offset.end());
    }

    /**
     * Resolves a {@code (startOffset, endOffset)} pair back to the original substring of one of the underlying text values.
     * <p>
     * Offsets are expressed against a <em>virtual concatenation</em> of all string inputs, with a single separator character inserted
     * between adjacent values. This matches the representation produced by
     * {@code ShardBulkInferenceActionFilter#addInferenceRequestsForSourceFieldValues}, which accumulates an {@code offsetAdjustment} of
     * {@code string.length() + 1} per value so that every text chunk offset is global within that virtual string.
     * <p>
     * Because inference never produces chunks that straddle two source values, this method rejects spans that cross a value boundary
     * or whose start falls on a separator position.
     *
     * @param startOffset the start offset (inclusive) of the chunk within the virtual concatenated string
     * @param endOffset   the end offset (exclusive) of the chunk within the virtual concatenated string
     * @return the substring of the source text value identified by the offsets
     * @throws IndexOutOfBoundsException if the start or end offset is invalid
     */
    String getChunkText(int startOffset, int endOffset) {
        if (textValues.isEmpty()) {
            throw new IndexOutOfBoundsException("Chunk text offset [" + startOffset + ", " + endOffset + "] is out of bounds");
        }

        // Find the text value that corresponds with the offest
        int textValueIndex = 0;
        int currentStartOffset = startOffset;
        int currentEndOffset = endOffset;
        String currentTextValue = textValues.get(textValueIndex);
        while (currentStartOffset >= currentTextValue.length()) {
            if (++textValueIndex >= textValues.size()) {
                throw new IndexOutOfBoundsException("Chunk text offset [" + startOffset + ", " + endOffset + "] is out of bounds");
            }

            // Add one to account for separator character between text values
            int offsetAdjustment = currentTextValue.length() + 1;
            currentStartOffset -= offsetAdjustment;
            currentEndOffset -= offsetAdjustment;
            if (currentStartOffset < 0) {
                throw new IndexOutOfBoundsException("Start offset [" + startOffset + "] refers to a separator character");
            }

            currentTextValue = textValues.get(textValueIndex);
        }

        if (currentEndOffset > currentTextValue.length()) {
            throw new IndexOutOfBoundsException("End offset [" + endOffset + "] crosses a text value boundary");
        }

        return currentTextValue.substring(currentStartOffset, currentEndOffset);
    }

    Map<?, ?> getMapValue(int inputIndex) {
        var mapValue = mapValues.get(inputIndex);
        if (mapValue == null) {
            return null;
        } else {
            return Collections.unmodifiableMap(mapValue);
        }
    }

    /** Whether no value was loaded, so that no offset can be resolved. */
    boolean isEmpty() {
        return textValues.isEmpty() && mapValues.isEmpty();
    }

    private static void parseFieldValues(List<?> fieldValues, List<String> textValues, Map<Integer, Map<?, ?>> mapValues) {
        int valueIndex = 0;
        for (Object value : fieldValues) {
            if (value instanceof Map<?, ?> map) {
                mapValues.put(valueIndex, map);
            } else {
                textValues.add(value.toString());
            }

            valueIndex++;
        }
    }
}
