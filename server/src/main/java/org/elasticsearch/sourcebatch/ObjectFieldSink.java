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
 * <p>A field is written at most once for an object. A field that is not written is absent from it. The fields that one
 * sink is given are those of one field type, as their {@link ObjectField#id() ids} tell them apart: the fields of the objects
 * within the object have ids of their own.
 */
public interface ObjectFieldSink {

    void longField(ObjectField field, long value);

    void doubleField(ObjectField field, double value);

    void stringField(ObjectField field, XContentString.UTF8Bytes value);

    void nullField(ObjectField field);

    /** Writes an array of longs from {@code values[0, count)}. The values are copied, so the caller may reuse the array. */
    void longArrayField(ObjectField field, long[] values, int count);

    /**
     * Writes an array of doubles from the raw bits ({@link Double#doubleToRawLongBits}) in {@code rawBits[0, count)}. The
     * values are copied, so the caller may reuse the array.
     */
    void doubleArrayField(ObjectField field, long[] rawBits, int count);

    /**
     * Starts the object that is the field {@code field}: the fields that are written until {@link #endObject()} are those whose
     * {@link ObjectField#parent() parent} it is. An object that no field is written to is absent, or empty, depending on the
     * sink.
     */
    void startObject(ObjectField field);

    /** Ends the object that the last {@link #startObject} without an end started. */
    void endObject();
}
