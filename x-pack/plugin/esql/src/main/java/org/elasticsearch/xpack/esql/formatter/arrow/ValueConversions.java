/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.formatter.arrow;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.esql.action.ResponseValueUtils;
import org.elasticsearch.xpack.versionfield.Version;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.ZoneOffset;

/**
 * Utilities to convert some of byte-encoded ESQL values into to a format more suitable
 * for Arrow output.
 */
public class ValueConversions {

    /**
     * Convert binary-encoded versions to strings
     */
    public static BytesRef versionToString(BytesRef value, BytesRef scratch) {
        return new BytesRef(new Version(value).toString());
    }

    /**
     * Convert the value of a column of the nested type to a json array of its nested objects
     */
    public static BytesRef nestedToJson(BytesRef value, BytesRef scratch) {
        try (XContentBuilder builder = XContentFactory.jsonBuilder()) {
            builder.value(ResponseValueUtils.nestedObjects(value, ZoneOffset.UTC));
            return BytesReference.bytes(builder).toBytesRef();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * Convert any xcontent source to json
     */
    public static BytesRef sourceToJson(BytesRef value, BytesRef scratch) {
        try {
            var valueArray = new BytesArray(value);
            XContentType xContentType = XContentHelper.xContentType(valueArray);
            if (xContentType == XContentType.JSON) {
                return value;
            } else {
                String json = XContentHelper.convertToJson(valueArray, false, xContentType);
                return new BytesRef(json);
            }
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }
}
