/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.escf;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.sourcebatch.ObjectFieldSink;
import org.elasticsearch.xcontent.XContentString;

import java.util.HashMap;
import java.util.Map;

/**
 * The columns of an {@link EscfColumnBatchBuilder} that the values of one field are written to, when a value is an object:
 * a column for each field of the object, under an object with the name of the field. As an {@link ObjectFieldSink}, it
 * takes the fields of the object of one row, which is the row that {@link #row(int)} was last called with.
 *
 * <p>A column is added when its field is first written, so a field that no row has takes no column, and neither does the
 * object when no row writes a field of it. A row writes only some of the columns: each is brought up to the row before it
 * is written, and {@link EscfColumnBatchBuilder#commitRows(int)} makes the rows after its last value absent.
 *
 * <p>A value that has no such form, such as an array of objects, goes to {@link #whole()}, a column with the name of the
 * field itself.
 */
public final class EscfObjectColumns implements ObjectFieldSink {

    private final EscfColumnBatchBuilder batch;
    private final String name;
    private int row;
    private int object = -1;
    /** The columns of the fields of the object, added when they are first written. */
    private final Map<String, EscfColumnBuilder> columns = new HashMap<>();
    @Nullable
    private EscfColumnBuilder whole;

    EscfObjectColumns(EscfColumnBatchBuilder batch, String name) {
        this.batch = batch;
        this.name = name;
    }

    /** Sets the row of the batch that the next fields are written for. Rows are written in order. */
    public void row(int row) {
        assert row >= this.row : "row [" + row + "] is before row [" + this.row + "]";
        this.row = row;
    }

    /** The index of the object that holds the fields, for {@link #object(int, String)} and {@link #column(int, String)}. */
    public int object() {
        if (object < 0) {
            object = batch.object(EscfColumnBatchBuilder.ROOT, name);
        }
        return object;
    }

    /** Returns the index of the object {@code name} under {@code parent}, which is {@link #object()} or an object below it. */
    public int object(int parent, String name) {
        return batch.object(parent, name);
    }

    /** The column of the field {@code field} of the object, at the row that is written. */
    private EscfColumnBuilder column(String field) {
        EscfColumnBuilder column = columns.get(field);
        if (column == null) {
            column = batch.sparseColumn(object(), field);
            columns.put(field, column);
        }
        return at(column);
    }

    /**
     * The column of the field {@code field} of {@code parent}, which is {@link #object()} or an object below it, at the row that
     * is written. For a field whose value is none of those that the sink takes, such as a boolean.
     */
    public EscfColumnBuilder column(int parent, String field) {
        return parent == object() ? column(field) : at(batch.sparseColumn(parent, field));
    }

    /** The column of a value that is not written as fields, at the row that is written. It has the name of the object. */
    public EscfColumnBuilder whole() {
        if (whole == null) {
            whole = batch.sparseColumn(EscfColumnBatchBuilder.ROOT, name);
        }
        return at(whole);
    }

    /** Makes the rows of {@code column} before the row that have no value absent, so that its next value is that row's. */
    private EscfColumnBuilder at(EscfColumnBuilder column) {
        int missing = row - column.nextAppendRow();
        assert missing >= 0 : "row [" + row + "] is written twice";
        column.addAbsents(missing);
        return column;
    }

    @Override
    public void longField(String field, long value) {
        column(field).addLong(value);
    }

    @Override
    public void doubleField(String field, double value) {
        column(field).addDouble(value);
    }

    @Override
    public void stringField(String field, XContentString.UTF8Bytes value) {
        column(field).addString(value);
    }

    @Override
    public void nullField(String field) {
        column(field).addNull();
    }

    @Override
    public void longArrayField(String field, long[] values, int count) {
        column(field).addLongArray(values, count);
    }

    @Override
    public void doubleArrayField(String field, long[] rawBits, int count) {
        column(field).addDoubleArray(rawBits, count);
    }
}
