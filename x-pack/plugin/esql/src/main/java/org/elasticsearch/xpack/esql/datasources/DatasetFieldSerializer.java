/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.util.Maps;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;

import java.io.IOException;
import java.util.Map;

/**
 * The wire encoding of a {@link DatasetField}: (name, type name, nullable), then, toward a peer that reads them,
 * its children as a count followed by each child encoded the same way.
 * Child order is not carried; children are looked up by name.
 */
public final class DatasetFieldSerializer {

    private DatasetFieldSerializer() {}

    /** Writes {@code field}, and its children if {@code withChildren}. */
    static void writeField(StreamOutput out, DatasetField field, boolean withChildren) throws IOException {
        out.writeString(field.name());
        out.writeString(field.dataType().typeName());
        out.writeBoolean(field.nullable());
        if (withChildren) {
            writeChildren(out, field);
        }
    }

    /** Reads a field written by {@link #writeField} with the same {@code withChildren}. */
    static DatasetField readField(StreamInput in, boolean withChildren) throws IOException {
        String name = in.readString();
        // DataType.readFrom throws IOException on unknown; DataType.fromTypeName returns null.
        DataType type = DataType.readFrom(in.readString());
        boolean nullable = in.readBoolean();
        Map<String, DatasetField> children = withChildren ? readChildren(in) : Map.of();
        return new DatasetField(name, type, nullable, children);
    }

    /** Writes {@code field} with its children. */
    public static void writeField(StreamOutput out, DatasetField field) throws IOException {
        writeField(out, field, true);
    }

    /** Reads a field written by {@link #writeField(StreamOutput, DatasetField)}. */
    public static DatasetField readField(StreamInput in) throws IOException {
        return readField(in, true);
    }

    /** Writes {@code field}'s children, recursively. A field without children writes a zero count. */
    static void writeChildren(StreamOutput out, DatasetField field) throws IOException {
        out.writeVInt(field.children().size());
        for (DatasetField child : field.children().values()) {
            writeField(out, child, true);
        }
    }

    /** Reads children written by {@link #writeChildren}, keyed by name. */
    static Map<String, DatasetField> readChildren(StreamInput in) throws IOException {
        int count = in.readVInt();
        if (count == 0) {
            return Map.of();
        }
        Map<String, DatasetField> children = Maps.newHashMapWithExpectedSize(count);
        for (int i = 0; i < count; i++) {
            DatasetField child = readField(in, true);
            children.put(child.name(), child);
        }
        return children;
    }
}
