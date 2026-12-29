/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.formatter.arrow;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.compress.NotXContentException;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.versionfield.Version;

import java.io.IOException;
import java.io.UncheckedIOException;

/**
 * Utilities to convert some of byte-encoded ESQL values into to a format more suitable
 * for Arrow output.
 */
public class ValueConversions {

    /**
     * Shorten ipv6-mapped ipv4 IP addresses to 4 bytes
     */
    public static BytesRef shortenIpV4Addresses(BytesRef value, BytesRef scratch) {
        // Same logic as sun.net.util.IPAddressUtil#isIPv4MappedAddress
        // See https://datatracker.ietf.org/doc/html/rfc4291#section-2.5.5.2
        if (value.length == 16) {
            int pos = value.offset;
            byte[] bytes = value.bytes;
            boolean isIpV4 = bytes[pos++] == 0
                && bytes[pos++] == 0
                && bytes[pos++] == 0
                && bytes[pos++] == 0
                && bytes[pos++] == 0
                && bytes[pos++] == 0
                && bytes[pos++] == 0
                && bytes[pos++] == 0
                && bytes[pos++] == 0
                && bytes[pos++] == 0
                && bytes[pos++] == (byte) 0xFF
                && bytes[pos] == (byte) 0xFF;

            if (isIpV4) {
                scratch.bytes = value.bytes;
                scratch.offset = value.offset + 12;
                scratch.length = 4;
                return scratch;
            }
        }
        return value;
    }

    /**
     * Convert binary-encoded versions to strings
     */
    public static BytesRef versionToString(BytesRef value, BytesRef scratch) {
        return new BytesRef(new Version(value).toString());
    }

    /**
     * Convert any xcontent source to json, or {@code null} if the value cannot be recognised as xcontent, e.g. a value that is
     * neither valid nor compressed xcontent, and not YAML stored without its leading "---" either.
     */
    public static BytesRef sourceToJson(BytesRef value, BytesRef scratch) {
        var valueArray = new BytesArray(value);
        // A non-decompressing sniff is enough to fast-path the common case of an already-JSON source; anything else, including a
        // compressed source, falls through to the general-purpose, decompression-aware parser below.
        if (XContentHelper.xContentType(valueArray) == XContentType.JSON) {
            return value;
        }
        try {
            XContentType sourceType = XContentHelper.xContentTypeOfSource(valueArray);
            try (
                XContentParser parser = sourceType != null
                    ? XContentHelper.createParserNotCompressed(XContentParserConfiguration.EMPTY, valueArray, sourceType)
                    : XContentHelper.createParser(XContentParserConfiguration.EMPTY, valueArray)
            ) {
                parser.nextToken();
                XContentBuilder builder = XContentFactory.jsonBuilder();
                builder.copyCurrentStructure(parser);
                return new BytesRef(Strings.toString(builder));
            }
        } catch (NotXContentException e) {
            return null;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
