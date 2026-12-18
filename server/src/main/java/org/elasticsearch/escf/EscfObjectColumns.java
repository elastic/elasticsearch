/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.escf;

import org.apache.lucene.util.ArrayUtil;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.sourcebatch.ObjectField;
import org.elasticsearch.sourcebatch.ObjectFieldSink;
import org.elasticsearch.xcontent.XContentString;

import java.util.Objects;

/**
 * The columns of an {@link EscfColumnBatchBuilder} that the values of one field are written to, when a value is an object:
 * a column for each field of the object, under an object with the name of the field. As an {@link ObjectFieldSink}, it
 * takes the fields of the object of one row, which is the row that {@link #row(int)} was last called with.
 *
 * <p>The fields are those of one field type, and a column is found by the {@link ObjectField#id() id} of its field, with no
 * lookup by name. A column is added when its field is first written, so a field that no row has takes no column, and neither does the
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
    /** The columns of the fields of the object, by the id of the field, added when the field is first written. */
    private EscfColumnBuilder[] columns = new EscfColumnBuilder[4];
    /** The field of each column, to tell the fields of two field types apart. Only kept when assertions are enabled. */
    private ObjectField[] fields = new ObjectField[4];
    /** The index in the batch of each object within the object, by the id of its field, or 0 while it has none. */
    private int[] objects = new int[4];
    /** The object that is started and not ended, to check that a field is written within its parent. Only kept by assertions. */
    @Nullable
    private ObjectField started;
    @Nullable
    private EscfColumnBuilder whole;

    EscfObjectColumns(EscfColumnBatchBuilder batch, String name) {
        this.batch = batch;
        this.name = name;
    }

    /** Sets the row of the batch that the next fields are written for. Rows are written in order. */
    public void row(int row) {
        assert row >= this.row : "row [" + row + "] is before row [" + this.row + "]";
        assert started == null : "row set within the object [" + started.name() + "], which is not ended";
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
    private EscfColumnBuilder column(ObjectField field) {
        int id = field.id();
        if (id >= columns.length) {
            columns = ArrayUtil.grow(columns, id + 1);
            fields = ArrayUtil.grow(fields, id + 1);
        }
        EscfColumnBuilder column = columns[id];
        if (column == null) {
            column = batch.sparseColumn(objectOf(field.parent()), field.name());
            columns[id] = column;
            fields[id] = field;
        }
        assert fields[id].equals(field) : "fields [" + fields[id].name() + "] and [" + field.name() + "] share the id [" + id + "]";
        assert Objects.equals(field.parent(), started) : "field [" + field.name() + "] written outside the object that holds it";
        return at(column);
    }

    /**
     * The column of the field named {@code field} of {@code parent}, which is {@link #object()} or an object below it, at the row
     * that is written. For an object whose fields are not known up front, so that they are not {@link ObjectField}s: this looks
     * the column up by its name each time. A field is written either this way or through the sink, not both.
     */
    public EscfColumnBuilder column(int parent, String field) {
        return at(batch.sparseColumn(parent, field));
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

    /**
     * The index in the batch of the object that is the field {@code parent}, or of the object itself for {@code null}. An object
     * within the object is added to the batch here, with the first column below it, and looked up by its name only then.
     */
    private int objectOf(@Nullable ObjectField parent) {
        if (parent == null) {
            return object();
        }
        int id = parent.id();
        if (id >= objects.length) {
            objects = ArrayUtil.grow(objects, id + 1);
        }
        // The root of the batch is 0, which is no object within this one
        if (objects[id] == 0) {
            objects[id] = batch.object(objectOf(parent.parent()), parent.name());
        }
        return objects[id];
    }

    /**
     * Does nothing but check, when assertions are enabled, that the objects are started and ended in order: a column is found by
     * its field, which says what its parent is, so an object without fields is absent.
     */
    @Override
    public void startObject(ObjectField field) {
        assert started(field);
    }

    @Override
    public void endObject() {
        assert ended();
    }

    private boolean started(ObjectField field) {
        assert Objects.equals(field.parent(), started) : "object [" + field.name() + "] started outside the object that holds it";
        started = field;
        return true;
    }

    private boolean ended() {
        assert started != null : "no object to end";
        started = started.parent();
        return true;
    }

    @Override
    public void longField(ObjectField field, long value) {
        column(field).addLong(value);
    }

    @Override
    public void doubleField(ObjectField field, double value) {
        column(field).addDouble(value);
    }

    @Override
    public void stringField(ObjectField field, XContentString.UTF8Bytes value) {
        column(field).addString(value);
    }

    @Override
    public void nullField(ObjectField field) {
        column(field).addNull();
    }

    @Override
    public void longArrayField(ObjectField field, long[] values, int count) {
        column(field).addLongArray(values, count);
    }

    @Override
    public void doubleArrayField(ObjectField field, long[] rawBits, int count) {
        column(field).addDoubleArray(rawBits, count);
    }
}
