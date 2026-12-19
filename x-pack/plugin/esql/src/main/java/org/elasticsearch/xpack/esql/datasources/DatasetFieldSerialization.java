/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

/**
 * The wire form of a {@link DatasetField}: a tag for its kind, then only what that kind has. A value has its type; a struct
 * its fields; a list its element; a map its key and value. The type of a struct, list or map and the names a list or a map
 * gives its children are not written, as the factories that read them back set both.
 * <p>
 * The streams must be the plan streams, which write a type by name.
 */
public final class DatasetFieldSerialization {
    private static final byte VALUE = 0;
    private static final byte STRUCT = 1;
    private static final byte LIST = 2;
    private static final byte MAP = 3;

    private DatasetFieldSerialization() {}

    public static void writeTo(StreamOutput out, DatasetField field) throws IOException {
        out.writeByte(tag(field.kind()));
        out.writeString(field.name());
        out.writeBoolean(field.nullable());
        switch (field.kind()) {
            case VALUE -> field.dataType().writeTo(out);
            case STRUCT -> {
                out.writeVInt(field.children().size());
                for (DatasetField child : field.children().values()) {
                    writeTo(out, child);
                }
            }
            case LIST -> writeTo(out, field.element());
            case MAP -> {
                writeTo(out, field.key());
                writeTo(out, field.value());
            }
        }
    }

    /** A switch expression, so that a new kind does not compile until it has a tag and is written. */
    private static byte tag(DatasetField.Kind kind) {
        return switch (kind) {
            case VALUE -> VALUE;
            case STRUCT -> STRUCT;
            case LIST -> LIST;
            case MAP -> MAP;
        };
    }

    /** Reads a field written by {@link #writeTo}. A field nested more than {@link DatasetField#MAX_DEPTH} levels is refused. */
    public static DatasetField readFrom(StreamInput in) throws IOException {
        return readFrom(in, 0);
    }

    private static DatasetField readFrom(StreamInput in, int depth) throws IOException {
        if (depth > DatasetField.MAX_DEPTH) {
            throw new IOException("dataset field is nested more than [" + DatasetField.MAX_DEPTH + "] levels deep");
        }
        byte kind = in.readByte();
        String name = in.readString();
        boolean nullable = in.readBoolean();
        return switch (kind) {
            case VALUE -> DatasetField.value(name, DataType.readFrom(in), nullable);
            case STRUCT -> {
                int size = in.readVInt();
                Map<String, DatasetField> fields = new HashMap<>(size);
                for (int i = 0; i < size; i++) {
                    DatasetField child = readFrom(in, depth + 1);
                    fields.put(child.name(), child);
                }
                yield DatasetField.struct(name, nullable, fields);
            }
            case LIST -> DatasetField.list(name, nullable, readFrom(in, depth + 1));
            case MAP -> DatasetField.map(name, nullable, readFrom(in, depth + 1), readFrom(in, depth + 1));
            default -> throw new IOException("unknown dataset field kind [" + kind + "]");
        };
    }
}
