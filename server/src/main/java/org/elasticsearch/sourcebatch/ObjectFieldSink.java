/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.sourcebatch;

import org.elasticsearch.xcontent.XContentString;

/**
 * Takes the fields of one object, such as the latitude and the longitude of a point, from a writer that knows the layout
 * of a field type. The sub-schemas of the field types write to it, so that the layout of a value is spelled out once,
 * wherever the object goes: to a column for each field, or into the payload of one object.
 *
 * <p>A field is written at most once for an object. A field that is not written is absent from it.
 */
public interface ObjectFieldSink {

    void longField(String name, long value);

    void doubleField(String name, double value);

    void stringField(String name, XContentString.UTF8Bytes value);

    void nullField(String name);

    /** Writes an array of longs from {@code values[0, count)}. The values are copied, so the caller may reuse the array. */
    void longArrayField(String name, long[] values, int count);

    /**
     * Writes an array of doubles from the raw bits ({@link Double#doubleToRawLongBits}) in {@code rawBits[0, count)}. The
     * values are copied, so the caller may reuse the array.
     */
    void doubleArrayField(String name, long[] rawBits, int count);
}
