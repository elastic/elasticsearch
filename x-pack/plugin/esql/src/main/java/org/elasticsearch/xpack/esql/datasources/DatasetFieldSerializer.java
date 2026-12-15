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
import org.elasticsearch.xpack.esql.io.stream.PlanStreamInput;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamOutput;

import java.io.IOException;
import java.util.List;
import java.util.Map;

/**
 * The encoding of a {@link DatasetField} in a plan: name, type, nullable, kind, then its children as a count followed by
 * each child encoded the same way. The name is a cached string and the type is written by {@link DataType#writeTo}, as
 * {@code EsField} writes its own. Child order is not carried.
 */
public final class DatasetFieldSerializer {

    private static final byte VALUE = 0;
    private static final byte STRUCT = 1;
    private static final byte LIST = 2;
    private static final byte MAP = 3;

    private DatasetFieldSerializer() {}

    public static void writeField(StreamOutput out, DatasetField field) throws IOException {
        ((PlanStreamOutput) out).writeCachedString(field.name());
        field.dataType().writeTo(out);
        out.writeBoolean(field.nullable());
        out.writeByte(kindByte(field.kind()));
        out.writeVInt(field.children().size());
        for (DatasetField child : field.children().values()) {
            writeField(out, child);
        }
    }

    public static DatasetField readField(StreamInput in) throws IOException {
        return readField(in, 1);
    }

    /** {@code depth} is the level of the field being read: 1 for a column. */
    private static DatasetField readField(StreamInput in, int depth) throws IOException {
        String name = ((PlanStreamInput) in).readCachedString();
        DataType type = DataType.readFrom(in);
        boolean nullable = in.readBoolean();
        byte kind = in.readByte();
        Map<String, DatasetField> children = readChildren(in, depth + 1);
        DatasetField field = switch (kind) {
            case VALUE -> children.isEmpty() ? DatasetField.value(name, type, nullable) : null;
            case STRUCT -> DatasetField.struct(name, nullable, children);
            case LIST -> {
                DatasetField element = children.get(DatasetField.ELEMENT_NAME);
                yield element != null && children.size() == 1 ? DatasetField.list(name, nullable, element) : null;
            }
            case MAP -> {
                DatasetField key = children.get(DatasetField.KEY_NAME);
                DatasetField value = children.get(DatasetField.VALUE_NAME);
                yield key != null && value != null && children.size() == 2 ? DatasetField.map(name, nullable, key, value) : null;
            }
            default -> throw new IOException("dataset field [" + name + "] has unknown kind [" + kind + "]");
        };
        // A stream is not trusted to hold what the create methods would have made.
        if (field == null || field.dataType() != type) {
            throw new IOException(
                "dataset field [" + name + "] of kind [" + kind + "] and type [" + type + "] has children " + children.keySet()
            );
        }
        return field;
    }

    /** {@code depth} is the level of the children being read. Inference describes nothing deeper than one past its limit. */
    private static Map<String, DatasetField> readChildren(StreamInput in, int depth) throws IOException {
        if (depth > DatasetField.MAX_DEPTH + 1) {
            // Only "no children" is read here, and anything else is refused before the count sizes a collection.
            if (in.readVInt() != 0) {
                throw new IOException("dataset field children nest deeper than [" + DatasetField.MAX_DEPTH + "] levels");
            }
            return Map.of();
        }
        // The collection read checks the count against the bytes left, so a corrupt count cannot size the map.
        List<DatasetField> read = in.readCollectionAsList(i -> readField(i, depth));
        if (read.isEmpty()) {
            return Map.of();
        }
        Map<String, DatasetField> children = Maps.newHashMapWithExpectedSize(read.size());
        for (DatasetField child : read) {
            if (children.put(child.name(), child) != null) {
                throw new IOException("dataset field has two children named [" + child.name() + "]");
            }
        }
        return children;
    }

    private static byte kindByte(DatasetField.Kind kind) {
        return switch (kind) {
            case VALUE -> VALUE;
            case STRUCT -> STRUCT;
            case LIST -> LIST;
            case MAP -> MAP;
        };
    }
}
