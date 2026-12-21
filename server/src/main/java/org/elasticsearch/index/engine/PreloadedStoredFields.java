/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.engine;

import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.index.fieldvisitor.LeafStoredFieldLoader;
import org.elasticsearch.index.mapper.RoutingFieldMapper;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * The stored fields of one document, copied out of a {@link LeafStoredFieldLoader} so that they can
 * be used after the loader has moved on to other documents. A snapshot reads the stored fields of a
 * whole window of documents in one pass, in doc ID order, and then builds the operations in
 * sequence number order.
 */
final class PreloadedStoredFields implements LeafStoredFieldLoader {
    private static final long OBJECT_BYTES = 48;
    private static final long MAP_ENTRY_BYTES = 80;

    private final String id;
    private final Map<String, List<Object>> storedFields;
    private final long estimatedBytes;

    /** Copies the fields of the document that {@code loader} is positioned at. */
    static PreloadedStoredFields copyOf(LeafStoredFieldLoader loader) {
        // the lists and their values are not reused by the loader, but the map that holds them is
        return new PreloadedStoredFields(loader.id(), new HashMap<>(loader.storedFields()));
    }

    private PreloadedStoredFields(String id, Map<String, List<Object>> storedFields) {
        this.id = id;
        this.storedFields = storedFields;
        this.estimatedBytes = estimateBytes(id, storedFields);
    }

    private static long estimateBytes(String id, Map<String, List<Object>> storedFields) {
        long bytes = OBJECT_BYTES;
        if (id != null) {
            bytes += RamUsageEstimator.sizeOf(id);
        }
        for (List<Object> values : storedFields.values()) {
            bytes += MAP_ENTRY_BYTES + RamUsageEstimator.NUM_BYTES_OBJECT_REF * (long) values.size();
            for (Object value : values) {
                bytes += switch (value) {
                    case BytesRef bytesRef -> OBJECT_BYTES + bytesRef.length;
                    case String string -> RamUsageEstimator.sizeOf(string);
                    case Number ignored -> RamUsageEstimator.NUM_BYTES_OBJECT_HEADER + Long.BYTES;
                    default -> OBJECT_BYTES;
                };
            }
        }
        return bytes;
    }

    /** An estimate of the heap that this object holds. */
    long estimatedBytes() {
        return estimatedBytes;
    }

    @Override
    public void advanceTo(int doc) {
        // the document was chosen when the fields were copied
    }

    @Override
    public BytesReference source() {
        return null;
    }

    @Override
    public String id() {
        return id;
    }

    @Override
    public String routing() {
        List<Object> values = storedFields.get(RoutingFieldMapper.NAME);
        if (values == null || values.isEmpty()) {
            return null;
        }
        assert values.size() == 1;
        return values.getFirst().toString();
    }

    @Override
    public Map<String, List<Object>> storedFields() {
        return storedFields;
    }
}
