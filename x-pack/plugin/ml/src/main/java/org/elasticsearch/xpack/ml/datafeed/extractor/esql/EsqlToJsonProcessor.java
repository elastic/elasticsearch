/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.ml.datafeed.extractor.esql;

import org.elasticsearch.core.Releasable;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.core.esql.action.ColumnInfo;
import org.elasticsearch.xpack.core.ml.job.messages.Messages;

import java.io.IOException;
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Writes ES|QL rows as newline-delimited JSON documents for autodetect. While it writes a row it checks the row's time against the
 * extraction window, so the rows are never copied.
 */
class EsqlToJsonProcessor implements Releasable {

    /** The extraction window the time column of every row must fall in, {@code [start, end)}. */
    record TimeWindow(String jobId, String timeField, long start, long end) {}

    private final List<? extends ColumnInfo> columns;
    private final TimeWindow timeWindow;
    private final int timeColumnIndex;
    private final boolean[] isDateColumn;
    private final OutputStream outputStream;
    private final XContentBuilder jsonBuilder;
    private long writtenDocumentCount;

    EsqlToJsonProcessor(List<? extends ColumnInfo> columns, TimeWindow timeWindow, OutputStream outputStream) throws IOException {
        this.columns = Objects.requireNonNull(columns);
        this.timeWindow = Objects.requireNonNull(timeWindow);
        this.timeColumnIndex = indexOfColumn(columns, timeWindow.timeField());
        this.outputStream = Objects.requireNonNull(outputStream);
        this.isDateColumn = new boolean[columns.size()];
        for (int i = 0; i < columns.size(); i++) {
            isDateColumn[i] = EsqlDatafeedColumnValues.isDateColumnType(columns.get(i).outputType());
        }
        this.jsonBuilder = new XContentBuilder(JsonXContent.jsonXContent, outputStream);
    }

    /** The position of the time column in every row. */
    int timeColumnIndex() {
        return timeColumnIndex;
    }

    /**
     * Writes {@code row}, or fails without writing it when its time is null, multi-valued or outside the window.
     *
     * @param timeValue the value of the time column in {@code row}, read by the caller through the response's column accessor
     */
    void process(Iterable<Object> row, Object timeValue) throws IOException {
        // Check before starting the object, so a failing row leaves no partial document behind.
        process(row, validatedTime(timeValue));
    }

    /** Checks the time of a row against the window and returns it, so the caller can decide where the row goes before writing it. */
    long validatedTime(Object timeValue) {
        return checkedTime(timeValue);
    }

    /** Writes {@code row}, whose time {@link #validatedTime} already returned. */
    void process(Iterable<Object> row, long time) throws IOException {
        jsonBuilder.startObject();
        int columnIndex = 0;
        for (Object value : row) {
            if (columnIndex == timeColumnIndex) {
                jsonBuilder.field(columns.get(columnIndex).name(), time);
            } else if (value != null) {
                writeField(columns.get(columnIndex).name(), value, isDateColumn[columnIndex]);
            }
            columnIndex++;
        }
        jsonBuilder.endObject();
        jsonBuilder.flush();
        outputStream.write('\n');
        writtenDocumentCount++;
    }

    private long checkedTime(Object value) {
        return EsqlDatafeedQueryValidator.validateEmittedTimeValueInSourceWindow(
            timeWindow.jobId(),
            timeWindow.timeField(),
            value,
            timeWindow.start(),
            timeWindow.end()
        );
    }

    private static int indexOfColumn(List<? extends ColumnInfo> columns, String columnName) {
        for (int index = 0; index < columns.size(); index++) {
            if (columnName.equals(columns.get(index).name())) {
                return index;
            }
        }
        throw new IllegalArgumentException(Messages.getMessage(Messages.DATAFEED_ESQL_RESPONSE_MISSING_COLUMN, columnName));
    }

    long getWrittenDocumentCount() {
        return writtenDocumentCount;
    }

    private void writeField(String name, Object value, boolean isDate) throws IOException {
        if (isDate) {
            if (value instanceof List<?> list) {
                List<Long> epochMillis = new ArrayList<>(list.size());
                for (Object element : list) {
                    epochMillis.add(EsqlDatafeedColumnValues.toEpochMillis(element));
                }
                jsonBuilder.field(name, epochMillis);
            } else {
                jsonBuilder.field(name, EsqlDatafeedColumnValues.toEpochMillis(value));
            }
        } else if (value instanceof List<?> list) {
            jsonBuilder.field(name, list);
        } else {
            jsonBuilder.field(name, value);
        }
    }

    @Override
    public void close() {
        jsonBuilder.close();
    }
}
