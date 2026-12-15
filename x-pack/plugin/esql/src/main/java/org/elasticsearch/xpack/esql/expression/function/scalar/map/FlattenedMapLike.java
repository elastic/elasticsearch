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
import java.util.List;

/**
 * {@code flattened} as a {@link MapLike}: every name is a key, except the empty one, and every key is a {@code keyword}.
 */
final class FlattenedMapLike implements MapLike {

    static final FlattenedMapLike INSTANCE = new FlattenedMapLike();

    private static final BytesRef TRUE = new BytesRef("true");
    private static final BytesRef FALSE = new BytesRef("false");

    private FlattenedMapLike() {}

    @Override
    public DataType childType(String path) {
        return path.isEmpty() ? null : DataType.KEYWORD;
    }

    @Override
    public ChildReader childReader(String path) {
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
    private record KeyReader(String key) implements ChildReader {
        @Override
        public void read(BytesRef map, List<BytesRef> children) {
            collectKey(map, key, children);
        }
    }

    /**
     * Adds the values that the JSON object {@code map} holds under {@code key} to {@code values}, in the order of the document.
     * They are the values that {@code FIELD_EXTRACT} gives for the key, and the search for the key and the reading of an array
     * are its code: one value for a scalar, with a number or a boolean as its text, the scalar leaves of an array, and nothing
     * for a JSON {@code null} or a JSON object, whose leaves are the values of the keys below {@code key}.
     * <p>
     * Unlike {@code FIELD_EXTRACT}, this adds nothing, and does not fail, when {@code map} does not hold {@code key}.
     *
     * @throws IllegalArgumentException when {@code map} cannot be parsed up to the key
     */
    private static void collectKey(BytesRef map, String key, List<BytesRef> values) {
        try (
            XContentParser parser = XContentType.JSON.xContent()
                .createParser(XContentParserConfiguration.EMPTY, map.bytes, map.offset, map.length)
        ) {
            if (FieldExtract.advanceToTopLevelKey(parser, key) == false) {
                return;
            }
            XContentParser.Token token = parser.currentToken();
            switch (token) {
                case VALUE_STRING, VALUE_NUMBER -> values.add(new BytesRef(parser.text()));
                case VALUE_BOOLEAN -> values.add(parser.booleanValue() ? TRUE : FALSE);
                case VALUE_NULL -> {
                    // no value
                }
                case START_OBJECT -> parser.skipChildren();
                case START_ARRAY -> FieldExtract.collectScalarLeavesFromCurrentArray(parser, values, key);
                default -> throw new IllegalArgumentException("unexpected token [" + token + "] at path [" + key + "]");
            }
        } catch (IOException | XContentParseException e) {
            throw new IllegalArgumentException("invalid JSON input");
        }
    }
}
