/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.action.ExternalPlanningReservation;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.HeapEstimates;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Shares file-schema objects inside one path resolve.
 * <p>
 * Each file's metadata carries a list of {@link DatasetField}s, one per column: the reader's own, or on a schema-cache
 * hit the cache entry's shared list. This interner keeps one instance of each distinct column, shape, mapping, and file
 * schema, and charges the breaker only for the overflow above
 * the listing credit ({@code SCHEMA_MAP_BYTES_PER_FILE} per file), which is already held until query close.
 * A later pin, shadowed mapping, or overlay does not refund what it replaced. Nothing here is written
 * back into the schema cache, and nothing is shared across queries.
 * <p>
 * The metadata fan-out invokes {@link #canonicalize} from up to {@code metadataReadConcurrency} callbacks at once,
 * so every method takes the instance lock. Call {@link #setAllowance} before the first canonicalize when the file
 * count is not known at construction.
 */
public final class SchemaInterner {

    /** First time a shape list is kept: list shell plus one pointer per column. */
    private static final long SHAPE_BASE_BYTES = 32L;
    private static final long SHAPE_PER_COLUMN_BYTES = 8L;

    /** First time a mapping is kept: shell plus the index array, and the cast array when present. */
    private static final long MAPPING_BASE_BYTES = 24L;
    private static final long MAPPING_INDEX_SLOT_BYTES = 4L;
    private static final long MAPPING_CAST_SLOT_BYTES = 8L;

    /** First time an {@link ExternalSchema} is kept for a shape list: shell plus its name-to-type index. */
    private static final long SCHEMA_BASE_BYTES = 64L;
    private static final long SCHEMA_INDEX_BYTES_PER_COLUMN = 16L;

    @Nullable
    private final ExternalPlanningReservation reservation;
    private long allowance;
    private long retained;
    private long extraCharged;

    private final Map<DatasetField, DatasetField> columns = new HashMap<>();
    private final Map<List<DatasetField>, List<DatasetField>> shapes = new HashMap<>();
    private final Map<ColumnMapping, ColumnMapping> mappings = new HashMap<>();
    private final Map<List<DatasetField>, ExternalSchema> schemas = new HashMap<>();

    /**
     * @param reservation query reservation, or {@code null} to share without charging (unit tests, and resolvers
     *                    that have no planning reservation)
     * @param allowance   bytes already credited for this resolve, typically
     *                    {@code fileCount * ExternalSourceResolver.SCHEMA_MAP_BYTES_PER_FILE}
     */
    public SchemaInterner(@Nullable ExternalPlanningReservation reservation, long allowance) {
        this.reservation = reservation;
        this.allowance = allowance;
    }

    /**
     * Sets the credited allowance once the listing's file count is known. Must run before any
     * {@link #canonicalize} on this instance; the listing credit is not measured schema size.
     */
    public synchronized void setAllowance(long allowance) {
        this.allowance = allowance;
    }

    /**
     * Credits {@code allowance} when this resolve has not already set one. A resolve that never took the
     * per-file listing credit passes {@link Long#MAX_VALUE}, so sharing does not open a queryHeld charge.
     */
    public synchronized void ensureAllowance(long allowance) {
        if (this.allowance == 0L) {
            this.allowance = allowance;
        }
    }

    /**
     * Bytes of one file's schema list, charged as if the file held it privately; on a schema-cache hit the list is the
     * cache entry's shared list and is still charged. {@link HeapEstimates#columnBytes(DatasetField)} per column, which
     * includes the column name and its children, plus the list shell. Charged on a resolve-scoped run for the gather, not
     * on {@code queryHeld}. Not a measured deep size.
     */
    static long privateListBytes(List<DatasetField> columns) {
        long bytes = SHAPE_BASE_BYTES + SHAPE_PER_COLUMN_BYTES * columns.size();
        for (int i = 0; i < columns.size(); i++) {
            bytes += HeapEstimates.columnBytes(columns.get(i));
        }
        return bytes;
    }

    /**
     * Returns the canonical attribute list for {@code raw}: each column is the first instance kept that equals it,
     * and the sequence itself is the first list kept
     * for that series of instances.
     */
    public synchronized List<DatasetField> canonicalize(List<DatasetField> raw) {
        List<DatasetField> existing = shapes.get(raw);
        if (existing != null) {
            return existing;
        }
        List<DatasetField> interned = new ArrayList<>(raw.size());
        for (int i = 0; i < raw.size(); i++) {
            interned.add(internColumn(raw.get(i)));
        }
        List<DatasetField> candidate = List.copyOf(interned);
        existing = shapes.get(candidate);
        if (existing != null) {
            return existing;
        }
        retain(SHAPE_BASE_BYTES + SHAPE_PER_COLUMN_BYTES * candidate.size());
        shapes.put(candidate, candidate);
        return candidate;
    }

    /**
     * Returns the first {@link ColumnMapping} equal to {@code mapping}.
     */
    public synchronized ColumnMapping intern(ColumnMapping mapping) {
        ColumnMapping existing = mappings.get(mapping);
        if (existing != null) {
            return existing;
        }
        retain(mappingBytes(mapping));
        mappings.put(mapping, mapping);
        return mapping;
    }

    /**
     * Returns the one {@link ExternalSchema} for {@code canonicalList}. {@code canonicalList} must be a list
     * already returned by {@link #canonicalize}.
     */
    public synchronized ExternalSchema intern(List<DatasetField> canonicalList) {
        ExternalSchema existing = schemas.get(canonicalList);
        if (existing != null) {
            return existing;
        }
        ExternalSchema candidate = new ExternalSchema(canonicalList);
        retain(SCHEMA_BASE_BYTES + SCHEMA_INDEX_BYTES_PER_COLUMN * canonicalList.size());
        schemas.put(canonicalList, candidate);
        return candidate;
    }

    private DatasetField internColumn(DatasetField raw) {
        DatasetField existing = columns.get(raw);
        if (existing != null) {
            return existing;
        }
        retain(HeapEstimates.columnBytes(raw));
        columns.put(raw, raw);
        return raw;
    }

    private static long mappingBytes(ColumnMapping mapping) {
        long bytes = MAPPING_BASE_BYTES + MAPPING_INDEX_SLOT_BYTES * mapping.width();
        int castLength = mapping.castArrayLength();
        if (castLength > 0) {
            bytes += MAPPING_CAST_SLOT_BYTES * castLength;
        }
        return bytes;
    }

    /**
     * Charges the overflow of {@code cost} above {@link #allowance} against the running retained total, then
     * records the cost. {@code chargeQuery} runs before the caller publishes, and a throw leaves both the maps
     * and this total unchanged. Replaced objects stay in the total until query close.
     */
    private void retain(long cost) {
        // No listing credit was taken. Overflow stays 0; do not subtract from Long.MAX_VALUE.
        if (allowance == Long.MAX_VALUE) {
            retained += cost;
            return;
        }
        long charge = Math.max(0L, retained + cost - allowance) - extraCharged;
        if (reservation != null && charge > 0) {
            reservation.chargeQuery(charge);
        }
        extraCharged += charge;
        retained += cost;
    }
}
