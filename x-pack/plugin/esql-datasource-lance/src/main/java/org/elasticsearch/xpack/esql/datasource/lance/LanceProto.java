/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.lance;

import com.google.protobuf.ByteString;
import com.google.protobuf.CodedInputStream;
import com.google.protobuf.UnknownFieldSet;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

/** Reads the wire fields used by the supported subset of Lance's published protobuf schemas. */
record LanceProto(UnknownFieldSet fields) {
    static LanceProto parse(ByteBuffer bytes) throws IOException {
        return new LanceProto(UnknownFieldSet.parseFrom(CodedInputStream.newInstance(bytes)));
    }

    boolean has(int tag) {
        return fields.hasField(tag);
    }

    long number(int tag) throws IOException {
        var field = fields.getField(tag);
        var values = field.getVarintList();
        if (has(tag) && (values.size() != 1 || field.getLengthDelimitedList().isEmpty() == false)) {
            throw new IOException("Invalid Lance numeric protobuf field [" + tag + "]");
        }
        return values.isEmpty() ? 0L : values.getFirst();
    }

    ByteString bytes(int tag) throws IOException {
        var values = fields.getField(tag).getLengthDelimitedList();
        if (values.size() != 1) {
            throw new IOException("Missing or duplicate Lance protobuf field [" + tag + "]");
        }
        return values.getFirst();
    }

    String string(int tag) throws IOException {
        ByteString value = bytes(tag);
        if (value.isValidUtf8() == false) {
            throw new IOException("Invalid UTF-8 in Lance metadata");
        }
        return value.toStringUtf8();
    }

    LanceProto message(int tag) throws IOException {
        return parse(bytes(tag).asReadOnlyByteBuffer());
    }

    List<LanceProto> messages(int tag) throws IOException {
        var result = new ArrayList<LanceProto>();
        for (ByteString value : fields.getField(tag).getLengthDelimitedList()) {
            result.add(parse(value.asReadOnlyByteBuffer()));
        }
        return result;
    }

    List<Long> numbers(int tag) throws IOException {
        var field = fields.getField(tag);
        var result = new ArrayList<>(field.getVarintList());
        for (ByteString packed : field.getLengthDelimitedList()) {
            CodedInputStream stream = packed.newCodedInput();
            while (stream.isAtEnd() == false) {
                result.add(stream.readUInt64());
            }
        }
        return result;
    }

    int variant(String name) throws IOException {
        var tags = fields.asMap().keySet();
        if (tags.size() != 1) {
            throw new IOException("Invalid Lance " + name + " encoding");
        }
        return tags.iterator().next();
    }

    LanceProto encoding(String type) throws IOException {
        if (variant("encoding location") != 2) {
            throw new IOException("Unsupported indirect Lance encoding");
        }
        LanceProto any = message(2).message(1);
        String url = any.string(1);
        if (url.substring(url.lastIndexOf('/') + 1).equals(type) == false) {
            throw new IOException("Unexpected Lance encoding [" + url + "]");
        }
        return any.message(2);
    }
}
