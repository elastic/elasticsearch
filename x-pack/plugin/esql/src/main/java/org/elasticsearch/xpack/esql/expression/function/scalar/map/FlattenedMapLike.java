/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.map;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.xcontent.XContentParseException;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.FieldExtract;

import java.io.IOException;

/**
 * {@code flattened} as a {@link MapLike}: every name is a key, except the empty one, and every key is a {@code keyword}.
 * <p>
 * A name is the key as it is written, whatever its characters: {@code a[0]} is the key of that name and not the first value of
 * {@code a}. This differs from {@code FIELD_EXTRACT}, which refuses a key with brackets.
 */
final class FlattenedMapLike implements MapLike {

    static final FlattenedMapLike INSTANCE = new FlattenedMapLike();

    private FlattenedMapLike() {}

    @Override
    public DataType childType(String path) {
        return path.isEmpty() ? null : DataType.KEYWORD;
    }

    @Override
    public BytesChildReader bytesChildReader(String path) {
        return new KeyReader(path);
    }

    /**
     * A {@code flattened} field keeps every key by itself. Only a name that {@code FIELD_EXTRACT} takes as a key is one here, so
     * that both are loaded and queried alike, see {@link FieldExtract#validateFieldExtractPath}.
     */
    @Override
    public String keyInIndex(String path) {
        try {
            FieldExtract.validateFieldExtractPath(path);
            return path;
        } catch (IllegalArgumentException e) {
            return null;
        }
    }

    /**
     * A {@code flattened} value is a JSON object with the keys of the field, where a key with dots is one key. A value that does
     * not start as an object holds no key, whatever else it is: another JSON value, nothing at all, or the start of one. The
     * value is read up to the key: JSON that cannot be parsed on the way there is a failure, and what follows the key is not
     * looked at.
     */
    private record KeyReader(String key) implements BytesChildReader {
        @Override
        public void read(BytesRef map, BytesChildren previousChildren) {
            collectKey(map, key, previousChildren);
        }
    }

    /**
     * Adds the values that the JSON object {@code map} holds under {@code key} to {@code values}, in the order of the document.
     * They are the values that {@code FIELD_EXTRACT} gives for the key: the search for the key and the reading of its value
     * are its code, see {@link FieldExtract#collectValueAtCurrentToken}.
     * <p>
     * Unlike {@code FIELD_EXTRACT}, this adds nothing, and does not fail, when {@code map} does not hold {@code key}.
     *
     * @throws IllegalArgumentException when {@code map} cannot be parsed up to the key
     */
    private static void collectKey(BytesRef map, String key, BytesChildren values) {
        try (
            XContentParser parser = XContentType.JSON.xContent()
                .createParser(XContentParserConfiguration.EMPTY, map.bytes, map.offset, map.length)
        ) {
            if (FieldExtract.advanceToTopLevelKey(parser, key) == false) {
                return;
            }
            FieldExtract.collectValueAtCurrentToken(parser, values::add, key);
        } catch (IOException | XContentParseException e) {
            throw new IllegalArgumentException("invalid JSON input");
        }
    }
}
