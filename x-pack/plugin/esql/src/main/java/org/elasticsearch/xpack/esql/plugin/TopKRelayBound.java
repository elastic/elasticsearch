/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.type.DataType;

import java.io.IOException;
import java.util.Objects;

/**
 * Type-safe leading-key competitive bound relayed between external workers and the coordinator
 * split broker. Carries only the leading sort key (never null and never raw multi-key encoded
 * bytes), so ties on the leading key are preserved across workers and mismatched descriptors
 * (such as {@link DataType#DATETIME} vs {@link DataType#DATE_NANOS}) are safely rejected.
 */
public final class TopKRelayBound implements Writeable {

    /** Upper bound on relayed byte-string keys to keep broker state and RPCs bounded. */
    public static final int MAX_BYTES_LENGTH = 4 * 1024;

    private final String fieldName;
    private final DataType dataType;
    private final boolean ascending;
    private final boolean nullsFirst;
    private final long longValue;
    @Nullable
    private final BytesRef bytesValue;

    private TopKRelayBound(
        String fieldName,
        DataType dataType,
        boolean ascending,
        boolean nullsFirst,
        long longValue,
        @Nullable BytesRef bytesValue
    ) {
        if (fieldName == null || fieldName.isEmpty()) {
            throw new IllegalArgumentException("fieldName must not be empty");
        }
        if (dataType == null || isSupportedDataType(dataType) == false) {
            throw new IllegalArgumentException("unsupported TopK relay dataType [" + dataType + "]");
        }
        if (isBytesDataType(dataType)) {
            if (bytesValue == null) {
                throw new IllegalArgumentException("bytesValue must not be null for [" + dataType + "]");
            }
            if (bytesValue.length > MAX_BYTES_LENGTH) {
                throw new IllegalArgumentException("bytesValue length [" + bytesValue.length + "] exceeds max [" + MAX_BYTES_LENGTH + "]");
            }
            this.bytesValue = BytesRef.deepCopyOf(bytesValue);
            this.longValue = 0L;
        } else {
            if (bytesValue != null) {
                throw new IllegalArgumentException("bytesValue must be null for numeric type [" + dataType + "]");
            }
            this.longValue = longValue;
            this.bytesValue = null;
        }
        this.fieldName = fieldName;
        this.dataType = dataType;
        this.ascending = ascending;
        this.nullsFirst = nullsFirst;
    }

    public static TopKRelayBound ofLong(String fieldName, DataType dataType, boolean ascending, boolean nullsFirst, long longValue) {
        if (isNumericDataType(dataType) == false) {
            throw new IllegalArgumentException("expected numeric TopK relay dataType, got [" + dataType + "]");
        }
        return new TopKRelayBound(fieldName, dataType, ascending, nullsFirst, longValue, null);
    }

    public static TopKRelayBound ofBytes(String fieldName, DataType dataType, boolean ascending, boolean nullsFirst, BytesRef bytesValue) {
        if (isBytesDataType(dataType) == false) {
            throw new IllegalArgumentException("expected bytes TopK relay dataType, got [" + dataType + "]");
        }
        return new TopKRelayBound(fieldName, dataType, ascending, nullsFirst, 0L, bytesValue);
    }

    public static TopKRelayBound readFrom(StreamInput in) throws IOException {
        String fieldName = in.readString();
        DataType dataType = DataType.readFrom(in.readString());
        boolean ascending = in.readBoolean();
        boolean nullsFirst = in.readBoolean();
        if (isBytesDataType(dataType)) {
            int len = in.readVInt();
            if (len < 0 || len > MAX_BYTES_LENGTH) {
                throw new IOException("invalid TopKRelayBound bytes length [" + len + "]");
            }
            byte[] bytes = new byte[len];
            in.readFully(bytes);
            return new TopKRelayBound(fieldName, dataType, ascending, nullsFirst, 0L, new BytesRef(bytes));
        }
        if (isNumericDataType(dataType)) {
            return new TopKRelayBound(fieldName, dataType, ascending, nullsFirst, in.readLong(), null);
        }
        throw new IOException("unsupported TopKRelayBound dataType [" + dataType + "]");
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeString(fieldName);
        out.writeString(dataType.typeName());
        out.writeBoolean(ascending);
        out.writeBoolean(nullsFirst);
        if (bytesValue != null) {
            out.writeVInt(bytesValue.length);
            out.write(bytesValue.bytes, bytesValue.offset, bytesValue.length);
        } else {
            out.writeLong(longValue);
        }
    }

    public static boolean isNumericDataType(@Nullable DataType dataType) {
        return dataType == DataType.LONG
            || dataType == DataType.INTEGER
            || dataType == DataType.DOUBLE
            || dataType == DataType.BOOLEAN
            || dataType == DataType.DATETIME
            || dataType == DataType.DATE_NANOS
            || dataType == DataType.UNSIGNED_LONG;
    }

    public static boolean isBytesDataType(@Nullable DataType dataType) {
        return dataType == DataType.KEYWORD || dataType == DataType.TEXT;
    }

    /**
     * Returns whether {@code dataType} may be carried in a relayed bound.
     * <p>
     * Widening this set requires a new {@code TransportVersion}: {@link #readFrom(StreamInput)}
     * throws on unknown or unsupported types, which fails the enclosing pull RPC.
     */
    public static boolean isSupportedDataType(@Nullable DataType dataType) {
        return isNumericDataType(dataType) || isBytesDataType(dataType);
    }

    public String fieldName() {
        return fieldName;
    }

    public DataType dataType() {
        return dataType;
    }

    public boolean ascending() {
        return ascending;
    }

    public boolean nullsFirst() {
        return nullsFirst;
    }

    public long longValue() {
        if (bytesValue != null) {
            throw new IllegalStateException("longValue requested on bytes TopKRelayBound [" + dataType + "]");
        }
        return longValue;
    }

    /** Returns a read-only view of the non-null bytes bound. Callers must not mutate the backing array. */
    public BytesRef bytesValue() {
        if (bytesValue == null) {
            throw new IllegalStateException("bytesValue requested on numeric TopKRelayBound [" + dataType + "]");
        }
        return new BytesRef(bytesValue.bytes, bytesValue.offset, bytesValue.length);
    }

    public boolean matchesDescriptor(TopKRelayBound other) {
        return other != null && matchesDescriptor(other.fieldName, other.dataType, other.ascending, other.nullsFirst);
    }

    public boolean matchesDescriptor(String fieldName, DataType dataType, boolean ascending, boolean nullsFirst) {
        return this.ascending == ascending
            && this.nullsFirst == nullsFirst
            && this.dataType == dataType
            && this.fieldName.equals(fieldName);
    }

    /**
     * Returns {@code true} if {@code this} and {@code other} share the same descriptor and
     * {@code this} is strictly more competitive than {@code other} ({@code <} for ASC, {@code >}
     * for DESC).
     */
    public boolean isStrictlyMoreCompetitiveThan(TopKRelayBound other) {
        if (matchesDescriptor(other) == false) {
            return false;
        }
        int cmp = bytesValue != null ? bytesValue.compareTo(other.bytesValue) : Long.compare(longValue, other.longValue);
        return ascending ? cmp < 0 : cmp > 0;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o instanceof TopKRelayBound other) {
            return ascending == other.ascending
                && nullsFirst == other.nullsFirst
                && longValue == other.longValue
                && fieldName.equals(other.fieldName)
                && dataType == other.dataType
                && Objects.equals(bytesValue, other.bytesValue);
        }
        return false;
    }

    @Override
    public int hashCode() {
        return Objects.hash(fieldName, dataType, ascending, nullsFirst, longValue, bytesValue);
    }

    @Override
    public String toString() {
        return "TopKRelayBound[field="
            + fieldName
            + ", type="
            + dataType
            + ", asc="
            + ascending
            + ", nullsFirst="
            + nullsFirst
            + ", value="
            + (bytesValue != null ? bytesValue.utf8ToString() : longValue)
            + "]";
    }
}
