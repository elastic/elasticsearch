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
 * An {@link ArrayReader} over an {@link EscfArrayColumn} row: a forward walk over the row's run of elements in the child
 * sub-column, through a cursor over the child of its own that starts on the run's first element. The child is a dense column of a
 * single primitive kind, so the element cursor answers every read as it would for a row of the child. Columnar arrays hold only
 * homogeneous primitives, so {@link #nestedArray()} and {@link #nestedKeyValue()} are unreachable and throw.
 */
final class ColumnarArrayReader implements ArrayReader {

    private final EscfColumnCursor elements;
    private int remaining;
    private boolean started;

    /** A reader over the {@code count} elements from {@code elements}'s current row on, which it moves forward and so owns. */
    ColumnarArrayReader(EscfColumnCursor elements, int count) {
        this.elements = elements;
        this.remaining = count;
    }

    @Override
    public boolean next() {
        if (remaining == 0) {
            return false;
        }
        remaining--;
        if (started) {
            elements.next();
        } else {
            started = true;
        }
        return true;
    }

    @Override
    public byte type() {
        return elements.typeByte();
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
