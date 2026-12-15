/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.escf;

import org.elasticsearch.sourcebatch.ArrayReader;
import org.elasticsearch.sourcebatch.KeyValueReader;
import org.elasticsearch.xcontent.Text;

/**
 * An {@link ArrayReader} over an {@link EscfArrayColumn} row: it walks a cursor over the child sub-column across the row's
 * elements and reads each element from it. Columnar arrays hold only homogeneous primitives, so {@link #nestedArray()} and
 * {@link #nestedKeyValue()} are unreachable and throw.
 */
final class ColumnarArrayReader implements ArrayReader {

    private final EscfColumnCursor elements;
    private final int count;
    private int read;

    /**
     * @param elements a cursor over the child column standing on the row's first element, which the reader owns and moves
     * @param count    the number of elements of the row
     */
    ColumnarArrayReader(EscfColumnCursor elements, int count) {
        this.elements = elements;
        this.count = count;
    }

    @Override
    public boolean next() {
        if (read == count) {
            return false;
        }
        if (read++ > 0) {
            elements.next();
        }
        return true;
    }

    @Override
    public byte type() {
        return elements.typeByteForPresent();
    }

    @Override
    public boolean isNull() {
        // TODO: this is an encoder detail not a guarantee and should change. Due to two bitsets there actually can be nulls.
        return false;
    }

    @Override
    public boolean booleanValue() {
        return elements.booleanValue();
    }

    @Override
    public int intValue() {
        return elements.intValue();
    }

    @Override
    public float floatValue() {
        return elements.floatValue();
    }

    @Override
    public long longValue() {
        return elements.longValue();
    }

    @Override
    public double doubleValue() {
        return elements.doubleValue();
    }

    @Override
    public String stringValue() {
        return elements.stringValue().string();
    }

    @Override
    public Text textValue() {
        return elements.stringValue();
    }

    @Override
    public int valueLength() {
        return elements.valueLength();
    }

    @Override
    public ArrayReader nestedArray() {
        throw new UnsupportedOperationException("ESCF columnar arrays hold only leaf elements");
    }

    @Override
    public KeyValueReader nestedKeyValue() {
        throw new UnsupportedOperationException("ESCF columnar arrays hold only leaf elements");
    }
}
