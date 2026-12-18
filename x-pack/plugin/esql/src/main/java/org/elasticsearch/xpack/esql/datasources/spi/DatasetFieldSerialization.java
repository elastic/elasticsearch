/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.xpack.esql.core.type.DataType;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * The wire format of a {@link DatasetField}. A field is not {@code Writeable} itself because a dataset's schema is resolved
 * where the query is planned and is not otherwise sent anywhere; a plan node that carries one part of a schema writes it
 * through this class.
 * <p>
 * The format is the field's own state followed by its children, so it is as deep as the schema. Both sides stop at
 * {@link DatasetField#MAX_DEPTH}, which is as deep as a source describes its schema, rather than following a stream into
 * unbounded recursion.
 */
public final class DatasetFieldSerialization {
    private DatasetFieldSerialization() {}

    public static void writeDatasetField(StreamOutput out, DatasetField field) throws IOException {
        write(out, field, 1);
    }

    public static DatasetField readDatasetField(StreamInput in) throws IOException {
        return read(in, 1);
    }

    private static void write(StreamOutput out, DatasetField field, int depth) throws IOException {
        checkDepth(depth, field.name());
        out.writeString(field.name());
        out.writeEnum(field.kind());
        field.dataType().writeTo(out);
        out.writeBoolean(field.nullable());
        List<DatasetField> children = List.copyOf(field.children().values());
        out.writeVInt(children.size());
        for (DatasetField child : children) {
            write(out, child, depth + 1);
        }
    }

    private static DatasetField read(StreamInput in, int depth) throws IOException {
        String name = in.readString();
        checkDepth(depth, name);
        DatasetField.Kind kind = in.readEnum(DatasetField.Kind.class);
        DataType dataType = DataType.readFrom(in);
        boolean nullable = in.readBoolean();
        int size = in.readVInt();
        Map<String, DatasetField> children = new HashMap<>(size);
        for (int i = 0; i < size; i++) {
            DatasetField child = read(in, depth + 1);
            children.put(child.name(), child);
        }
        return new DatasetField(name, kind, dataType, nullable, children);
    }

    private static void checkDepth(int depth, String name) throws IOException {
        if (depth > DatasetField.MAX_DEPTH) {
            throw new IOException("dataset field [" + name + "] is deeper than the " + DatasetField.MAX_DEPTH + " levels supported");
        }
    }
}
