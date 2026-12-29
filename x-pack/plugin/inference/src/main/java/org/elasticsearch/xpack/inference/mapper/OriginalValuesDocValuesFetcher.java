/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.mapper;

import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.core.BytesChargeable;
import org.elasticsearch.core.CheckedFunction;
import org.elasticsearch.index.fielddata.SortableBinaryDocValues;
import org.elasticsearch.index.mapper.ValueFetcher;
import org.elasticsearch.search.fetch.StoredFieldsSpec;
import org.elasticsearch.search.lookup.Source;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.List;

/**
 * Fetches a semantic field's original input value(s) from its internal binary doc values store
 * ({@link SemanticTextField#getOriginalValuesFieldName}) instead of from {@code _source}.
 * <p>
 * Used in synthetic-source and columnar indices: reading the doc values column directly lets retrieval (the {@code fields} option,
 * highlighting) skip rebuilding {@code _source}, so this fetcher declares {@link StoredFieldsSpec#NO_REQUIREMENTS}. The {@code
 * decoder} turns each stored value into its {@code _source} form ({@code semantic_text} stores raw UTF-8).
 */
class OriginalValuesDocValuesFetcher implements ValueFetcher, BytesChargeable {
    private final SemanticFieldMapper.SemanticFieldType fieldType;
    private final CheckedFunction<BytesRef, Object, IOException> decoder;
    private SortableBinaryDocValues values;

    OriginalValuesDocValuesFetcher(
        SemanticFieldMapper.SemanticFieldType fieldType,
        CheckedFunction<BytesRef, Object, IOException> decoder
    ) {
        this.fieldType = fieldType;
        this.decoder = decoder;
    }

    @Override
    public void setNextReader(LeafReaderContext context) {
        try {
            // The values come back in the document order they were written (the store uses ValueOrdering.UNSORTED), so array order
            // round-trips exactly.
            values = fieldType.originalValues(context.reader());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public List<Object> fetchValues(Source source, int doc, List<Object> ignoredValues) throws IOException {
        if (values == null || values.advanceExact(doc) == false) {
            return List.of();
        }
        int count = values.docValueCount();
        List<Object> result = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            result.add(decoder.apply(values.nextValue()));
        }
        return result;
    }

    @Override
    public StoredFieldsSpec storedFieldsSpec() {
        return StoredFieldsSpec.NO_REQUIREMENTS;
    }

    /** The decode buffer of the doc values opened by {@link #setNextReader}, for a caller that keeps this fetcher open on a segment. */
    @Override
    public long bytesToCharge() {
        return values == null ? 0 : values.bytesToCharge();
    }
}
