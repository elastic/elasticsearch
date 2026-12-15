/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.Build;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.util.Maps;
import org.elasticsearch.xpack.esql.core.QlIllegalArgumentException;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;

import java.io.IOException;
import java.util.List;
import java.util.Map;

/**
 * The wire encoding of a {@link DatasetField}: (name, type name, nullable), then, toward a peer that reads them, its
 * kind and its children, as a count followed by each child encoded the same way. Child order is not carried.
 */
public final class DatasetFieldSerializer {

    /** Bounds the recursion on a corrupt stream; the writer refuses what the reader would. */
    static final int MAX_CHILD_DEPTH = DatasetField.MAX_DEPTH;

    private DatasetFieldSerializer() {}

    /** Writes {@code field}, and its children if {@code withChildren}. */
    static void writeField(StreamOutput out, DatasetField field, boolean withChildren) throws IOException {
        writeField(out, field, withChildren, 0);
    }

    private static void writeField(StreamOutput out, DatasetField field, boolean withChildren, int depth) throws IOException {
        DataType type = field.dataType();
        if (type.supportedVersion().supportedOn(out.getTransportVersion(), Build.current().isSnapshot()) == false) {
            // As DataType#writeTo refuses it: the type is written by name here, so the name is checked here.
            throw new QlIllegalArgumentException(
                "remote node at version [" + out.getTransportVersion() + "] doesn't understand data type [" + type + "]"
            );
        }
        out.writeString(field.name());
        out.writeString(type.typeName());
        out.writeBoolean(field.nullable());
        if (withChildren) {
            out.writeByte(kindByte(field.kind()));
            writeChildren(out, field, depth + 1);
        }
    }

    /** Reads a field written by {@link #writeField} with the same {@code withChildren}. */
    static DatasetField readField(StreamInput in, boolean withChildren) throws IOException {
        return readField(in, withChildren, 0);
    }

    private static DatasetField readField(StreamInput in, boolean withChildren, int depth) throws IOException {
        String name = in.readString();
        // DataType.readFrom throws IOException on unknown; DataType.fromTypeName returns null.
        DataType type = DataType.readFrom(in.readString());
        boolean nullable = in.readBoolean();
        if (withChildren == false) {
            // A peer that carries no structure sends each field as a value, as before.
            return DatasetField.value(name, type, nullable);
        }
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

    private static final byte VALUE = 0;
    private static final byte STRUCT = 1;
    private static final byte LIST = 2;
    private static final byte MAP = 3;

    private static byte kindByte(DatasetField.Kind kind) {
        return switch (kind) {
            case VALUE -> VALUE;
            case STRUCT -> STRUCT;
            case LIST -> LIST;
            case MAP -> MAP;
        };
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
        writeChildren(out, field, 1);
    }

    private static void writeChildren(StreamOutput out, DatasetField field, int depth) throws IOException {
        if (depth > MAX_CHILD_DEPTH && field.children().isEmpty() == false) {
            // What the reader would refuse is refused here, where the schema was built, not on every node it is sent to.
            throw new IOException("dataset field children nest deeper than [" + MAX_CHILD_DEPTH + "] levels");
        }
        out.writeVInt(field.children().size());
        for (DatasetField child : field.children().values()) {
            writeField(out, child, true, depth);
        }
    }

    /** Reads children written by {@link #writeChildren}, keyed by name. */
    static Map<String, DatasetField> readChildren(StreamInput in) throws IOException {
        return readChildren(in, 1);
    }

    /** {@code depth} is the level of the children being read: 1 for a column's own. */
    private static Map<String, DatasetField> readChildren(StreamInput in, int depth) throws IOException {
        if (depth > MAX_CHILD_DEPTH) {
            // Past the limit only "no children" is read, and it is refused before anything is sized from the count.
            if (in.readVInt() != 0) {
                throw new IOException("dataset field children nest deeper than [" + MAX_CHILD_DEPTH + "] levels");
            }
            return Map.of();
        }
        // The collection read checks the count against the bytes left, so a corrupt count cannot size the map.
        List<DatasetField> read = in.readCollectionAsList(i -> readField(i, true, depth));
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
}
