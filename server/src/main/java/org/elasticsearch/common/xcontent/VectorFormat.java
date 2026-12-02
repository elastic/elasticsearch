/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.common.xcontent;

import org.elasticsearch.xcontent.ToXContent;

import java.util.Arrays;
import java.util.Locale;

/**
 * How vectors are written by XContent serialization, e.g. when a query is logged.
 */
public enum VectorFormat {
    /** The vector as it is, float vectors as a JSON array of numbers and byte vectors and encoded strings as strings. */
    RAW,
    /** Float vectors as a base64 string of the big endian float bytes, about half the size of the array.
     * Other vectors are unchanged.
     * */
    BASE64,
    /**
     * No vector contents at all, for every kind of vector: an empty array for a float vector and an empty string for the rest.
     * For when the vectors are not wanted, e.g. to keep logged queries small.
     */
    ELIDED;

    public static final String PARAM = "vector_format";

    /** Returns the value accepted by settings and serialization parameters. */
    public String paramValue() {
        return name().toLowerCase(Locale.ROOT);
    }

    /** Parses a format name, rejecting unsupported values instead of silently changing the output. */
    public static VectorFormat fromString(String value) {
        try {
            return valueOf(value.toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException(
                "unknown vector format [" + value + "], expected one of " + Arrays.toString(paramValues()),
                e
            );
        }
    }

    /** Preserves the original vector representation unless the caller explicitly selects another format. */
    public static VectorFormat fromParams(ToXContent.Params params) {
        String format = params.param(PARAM);
        return format == null ? RAW : fromString(format);
    }

    private static String[] paramValues() {
        return Arrays.stream(values()).map(VectorFormat::paramValue).toArray(String[]::new);
    }
}
