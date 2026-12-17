/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.into;

import org.apache.lucene.util.ArrayUtil;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.io.stream.ByteArrayStreamInput;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.compute.data.AggregateMetricDoubleBlock;
import org.elasticsearch.compute.data.AggregateMetricDoubleBlockBuilder.Metric;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.DoubleRangeBlock;
import org.elasticsearch.compute.data.FloatBlock;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.LongRangeBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.escf.EscfColumnBatchBuilder;
import org.elasticsearch.escf.EscfColumnBuilder;
import org.elasticsearch.geometry.Point;
import org.elasticsearch.index.mapper.GeoPointEscfSchema;
import org.elasticsearch.index.mapper.RangeEscfSchema;
import org.elasticsearch.sourcebatch.KeyValueWriter;
import org.elasticsearch.sourcebatch.SourceBatchEncodeHelper;
import org.elasticsearch.sourcebatch.SourceValueType;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentString;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.core.aggregatemetric.AggregateMetricDoubleEscfSchema;
import org.elasticsearch.xpack.core.analytics.mapper.HistogramEscfSchema;
import org.elasticsearch.xpack.esql.EsqlIllegalArgumentException;
import org.elasticsearch.xpack.esql.action.ResponseValueUtils;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.util.NumericUtils;
import org.elasticsearch.xpack.esql.core.util.SpatialCoordinateTypes;
import org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Appends an ES|QL {@link Page} into an {@link EscfColumnBatchBuilder}, one column at a time: a page holds its values by column, and
 * so does the batch, so each block is read in one pass and its type is resolved once, not for every row.
 */
final class PageToEscfBatch {
    private PageToEscfBatch() { /* static class */ }

    private static final int NO_SKIPPED_COLUMN = -1;

    /** Appends the page to {@code batch}. */
    static void append(EscfColumnBatchBuilder batch, Page page, List<String> names, List<DataType> types) {
        append(batch, page, names, types, NO_SKIPPED_COLUMN);
    }

    /**
     * As {@link #append(EscfColumnBatchBuilder, Page, List, List)}, but leaves out the column at {@code skippedColumn}, unless that is
     * {@link #NO_SKIPPED_COLUMN}.
     */
    static void append(EscfColumnBatchBuilder batch, Page page, List<String> names, List<DataType> types, int skippedColumn) {
        append(batch, page, names, types, skippedColumn, null);
    }

    /**
     * As {@link #append(EscfColumnBatchBuilder, Page, List, List, int)}, but appends only the rows at the positions {@code rows}, in that
     * order, unless that is {@code null}, which appends all of them. Reads the page in place, with no copy of it. If it throws,
     * {@code batch} may hold some columns of the page and must be discarded.
     */
    static void append(
        EscfColumnBatchBuilder batch,
        Page page,
        List<String> names,
        List<DataType> types,
        int skippedColumn,
        @Nullable int[] rows
    ) {
        int count = rows == null ? page.getPositionCount() : rows.length;
        if (count == 0) {
            return;
        }
        Scratch scratch = new Scratch();
        int firstRow = batch.docCount();
        for (int c = 0; c < names.size(); c++) {
            Block block = page.getBlock(c);
            if (c == skippedColumn || block.areAllValuesNull()) {
                continue;
            }
            appendColumn(batch, names.get(c), types.get(c), block, rows, count, firstRow, scratch);
        }
        batch.commitRows(count);
    }

    /** What the columns of a page share while they are appended. */
    private static final class Scratch {
        final BytesRef bytes = new BytesRef();
        long[] numeric = new long[8];
        long[] moreNumeric = new long[8];
        @Nullable
        ArrayElement element;

        long[] numeric(int count) {
            if (numeric.length < count) {
                numeric = new long[ArrayUtil.oversize(count, Long.BYTES)];
            }
            return numeric;
        }

        /** A second array, for a value that fills two at once. */
        long[] moreNumeric(int count) {
            if (moreNumeric.length < count) {
                moreNumeric = new long[ArrayUtil.oversize(count, Long.BYTES)];
            }
            return moreNumeric;
        }

        /** An empty object, for one element of an array of objects. */
        ArrayElement element() {
            if (element == null) {
                element = new ArrayElement();
            }
            element.writer.reset();
            return element;
        }
    }

    /**
     * Appends the values of one column of the page for the {@code count} rows, the first of which is row {@code firstRow} of the
     * batch. A type with one value form has one column, with an absent value for a null and an array for several values. A type
     * whose value is an object has a column for each field of the object.
     */
    private static void appendColumn(
        EscfColumnBatchBuilder batch,
        String name,
        DataType type,
        Block block,
        @Nullable int[] rows,
        int count,
        int firstRow,
        Scratch scratch
    ) {
        switch (toKind(type)) {
            case LONG -> appendLongs(batch.column(name), (LongBlock) block, rows, count, scratch);
            case INT -> appendInts(batch.column(name), (IntBlock) block, rows, count, scratch);
            case DOUBLE -> appendDoubles(batch.column(name), (DoubleBlock) block, rows, count, scratch);
            case DENSE_VECTOR -> appendDenseVectors(batch.column(name), (FloatBlock) block, rows, count, scratch);
            case BOOLEAN -> appendBooleans(batch.column(name), (BooleanBlock) block, rows, count);
            case UNSIGNED_LONG -> appendUnsignedLongs(batch.column(name), (LongBlock) block, rows, count);
            case KEYWORD -> appendKeywords(batch.column(name), (BytesRefBlock) block, rows, count, scratch);
            case SOURCE -> appendSources(batch.column(name), (BytesRefBlock) block, rows, count, scratch);
            case STRINGIFIED -> appendStringified(batch.column(name), type, block, rows, count, scratch);
            case GEO_POINT -> appendObjects(
                new Fields(batch, name),
                block,
                rows,
                count,
                firstRow,
                scratch,
                geoPoints((BytesRefBlock) block, scratch)
            );
            case DATE_RANGE -> appendObjects(
                new Fields(batch, name),
                block,
                rows,
                count,
                firstRow,
                scratch,
                dateRanges((LongRangeBlock) block)
            );
            case DOUBLE_RANGE -> appendObjects(
                new Fields(batch, name),
                block,
                rows,
                count,
                firstRow,
                scratch,
                doubleRanges((DoubleRangeBlock) block)
            );
            case AGGREGATE_METRIC_DOUBLE -> appendAggregateMetricDoubles(
                new Fields(batch, name),
                (AggregateMetricDoubleBlock) block,
                rows,
                count,
                firstRow
            );
            case HISTOGRAM -> appendHistograms(new Fields(batch, name), (BytesRefBlock) block, rows, count, firstRow, scratch);
            case JSON_OBJECT -> appendJsonObjects(new Fields(batch, name), type, block, rows, count, firstRow, scratch);
        }
    }

    private static void appendLongs(EscfColumnBuilder column, LongBlock block, @Nullable int[] rows, int count, Scratch scratch) {
        for (int i = 0; i < count; i++) {
            int position = rows == null ? i : rows[i];
            if (block.isNull(position)) {
                column.addAbsent();
                continue;
            }
            int start = block.getFirstValueIndex(position);
            int values = block.getValueCount(position);
            if (values == 1) {
                column.addLong(block.getLong(start));
                continue;
            }
            long[] numeric = scratch.numeric(values);
            for (int v = 0; v < values; v++) {
                numeric[v] = block.getLong(start + v);
            }
            column.addLongArray(numeric, values);
        }
    }

    private static void appendInts(EscfColumnBuilder column, IntBlock block, @Nullable int[] rows, int count, Scratch scratch) {
        for (int i = 0; i < count; i++) {
            int position = rows == null ? i : rows[i];
            if (block.isNull(position)) {
                column.addAbsent();
                continue;
            }
            int start = block.getFirstValueIndex(position);
            int values = block.getValueCount(position);
            if (values == 1) {
                column.addLong(block.getInt(start));
                continue;
            }
            long[] numeric = scratch.numeric(values);
            for (int v = 0; v < values; v++) {
                numeric[v] = block.getInt(start + v);
            }
            column.addLongArray(numeric, values);
        }
    }

    private static void appendDoubles(EscfColumnBuilder column, DoubleBlock block, @Nullable int[] rows, int count, Scratch scratch) {
        for (int i = 0; i < count; i++) {
            int position = rows == null ? i : rows[i];
            if (block.isNull(position)) {
                column.addAbsent();
                continue;
            }
            int start = block.getFirstValueIndex(position);
            int values = block.getValueCount(position);
            if (values == 1) {
                column.addDouble(block.getDouble(start));
                continue;
            }
            long[] numeric = scratch.numeric(values);
            for (int v = 0; v < values; v++) {
                numeric[v] = Double.doubleToRawLongBits(block.getDouble(start + v));
            }
            column.addDoubleArray(numeric, values);
        }
    }

    private static void appendDenseVectors(EscfColumnBuilder column, FloatBlock block, @Nullable int[] rows, int count, Scratch scratch) {
        for (int i = 0; i < count; i++) {
            int position = rows == null ? i : rows[i];
            if (block.isNull(position)) {
                column.addAbsent();
                continue;
            }
            int start = block.getFirstValueIndex(position);
            int values = block.getValueCount(position);
            if (values == 1) {
                column.addDouble(shortestDouble(block.getFloat(start)));
                continue;
            }
            long[] numeric = scratch.numeric(values);
            for (int v = 0; v < values; v++) {
                numeric[v] = Double.doubleToRawLongBits(shortestDouble(block.getFloat(start + v)));
            }
            column.addDoubleArray(numeric, values);
        }
    }

    /** The double with the shortest decimal form of {@code value}, so that {@code 0.1f} is written as 0.1 and not 0.10000000149. */
    private static double shortestDouble(float value) {
        return Double.parseDouble(Float.toString(value));
    }

    private static void appendBooleans(EscfColumnBuilder column, BooleanBlock block, @Nullable int[] rows, int count) {
        for (int i = 0; i < count; i++) {
            int position = rows == null ? i : rows[i];
            if (block.isNull(position)) {
                column.addAbsent();
                continue;
            }
            int start = block.getFirstValueIndex(position);
            int values = block.getValueCount(position);
            if (values == 1) {
                column.addBoolean(block.getBoolean(start));
                continue;
            }
            byte[] types = new byte[values];
            boolean mixed = false;
            for (int v = 0; v < values; v++) {
                types[v] = block.getBoolean(start + v) ? SourceValueType.TRUE : SourceValueType.FALSE;
                mixed |= types[v] != types[0];
            }
            addPacked(column, SourceBatchEncodeHelper.packAccumulatedElements(types, new long[values], new Object[values], values, mixed));
        }
    }

    private static void appendUnsignedLongs(EscfColumnBuilder column, LongBlock block, @Nullable int[] rows, int count) {
        for (int i = 0; i < count; i++) {
            int position = rows == null ? i : rows[i];
            if (block.isNull(position)) {
                column.addAbsent();
                continue;
            }
            int start = block.getFirstValueIndex(position);
            int values = block.getValueCount(position);
            if (values == 1) {
                long encoded = block.getLong(start);
                if (fitsInLong(encoded)) {
                    column.addLong(NumericUtils.unsignedLongAsLongExact(encoded));
                } else {
                    column.addString(unsignedLongText(encoded));
                }
                continue;
            }
            byte[] types = new byte[values];
            long[] numeric = new long[values];
            Object[] vars = new Object[values];
            for (int v = 0; v < values; v++) {
                long encoded = block.getLong(start + v);
                if (fitsInLong(encoded)) {
                    types[v] = SourceValueType.LONG;
                    numeric[v] = NumericUtils.unsignedLongAsLongExact(encoded);
                } else {
                    types[v] = SourceValueType.STRING;
                    vars[v] = unsignedLongText(encoded);
                }
            }
            addPacked(column, SourceBatchEncodeHelper.packAccumulatedElements(types, numeric, vars, values, false));
        }
    }

    private static void appendKeywords(EscfColumnBuilder column, BytesRefBlock block, @Nullable int[] rows, int count, Scratch scratch) {
        for (int i = 0; i < count; i++) {
            int position = rows == null ? i : rows[i];
            if (block.isNull(position)) {
                column.addAbsent();
                continue;
            }
            int start = block.getFirstValueIndex(position);
            int values = block.getValueCount(position);
            if (values == 1) {
                // The column copies the bytes
                column.setString(column.nextAppendRow(), block.getBytesRef(start, scratch.bytes));
                continue;
            }
            Object[] vars = new Object[values];
            for (int v = 0; v < values; v++) {
                vars[v] = copyUtf8(block.getBytesRef(start + v, scratch.bytes));
            }
            addStrings(column, vars);
        }
    }

    private static void appendSources(EscfColumnBuilder column, BytesRefBlock block, @Nullable int[] rows, int count, Scratch scratch) {
        for (int i = 0; i < count; i++) {
            int position = rows == null ? i : rows[i];
            if (block.isNull(position)) {
                column.addAbsent();
                continue;
            }
            if (block.getValueCount(position) != 1) {
                throw new EsqlIllegalArgumentException("INTO cannot write a multi-value SOURCE column");
            }
            byte[] packed = keyValue(block.getBytesRef(block.getFirstValueIndex(position), scratch.bytes));
            if (packed == null) {
                throw new EsqlIllegalArgumentException("INTO cannot write a SOURCE value that contains a big integer or big decimal");
            }
            column.addKeyValue(packed);
        }
    }

    /** Appends the values of a type that has no column form as the strings that ES|QL shows. */
    private static void appendStringified(
        EscfColumnBuilder column,
        DataType type,
        Block block,
        @Nullable int[] rows,
        int count,
        Scratch scratch
    ) {
        ResponseValueUtils.BlockValueExtractor extractor = ResponseValueUtils.valueExtractorFor(type, ZoneOffset.UTC);
        for (int i = 0; i < count; i++) {
            int position = rows == null ? i : rows[i];
            if (block.isNull(position)) {
                column.addAbsent();
                continue;
            }
            int start = block.getFirstValueIndex(position);
            int values = block.getValueCount(position);
            if (values == 1) {
                column.addString(utf8(extractor.extract(block, start, scratch.bytes).toString()));
                continue;
            }
            Object[] vars = new Object[values];
            for (int v = 0; v < values; v++) {
                vars[v] = utf8(extractor.extract(block, start + v, scratch.bytes).toString());
            }
            addStrings(column, vars);
        }
    }

    /** Takes the fields of one object, whether they go to a column each or into one element of an array of objects. */
    private interface ObjectSink {
        void doubleField(String field, double value);

        void stringField(String field, String value);

        void nullField(String field);
    }

    /** Writes the fields of the value at {@code index} of a block, each of whose values is an object. */
    @FunctionalInterface
    private interface ObjectWriter {
        void write(int index, ObjectSink sink);
    }

    /** One element of an array of objects. */
    private static final class ArrayElement implements ObjectSink {
        final KeyValueWriter writer = KeyValueWriter.forObjectPayload();

        @Override
        public void doubleField(String field, double value) {
            writer.writeDoubleField(field, value);
        }

        @Override
        public void stringField(String field, String value) {
            byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
            writer.writeStringField(field, bytes, 0, bytes.length);
        }

        @Override
        public void nullField(String field) {
            writer.writeNullField(field);
        }
    }

    /**
     * The columns that the values of one column of the page are written to, when a value is an object: a column for each field of
     * the object, under an object with the name of the page column, and a column with that name for a value that has no such form.
     * A row writes only some of them, so each is brought up to {@link #row} before it is written, and the others are absent in it.
     */
    private static final class Fields implements ObjectSink {
        private final EscfColumnBatchBuilder batch;
        private final String name;
        /** The row of the batch that is written. */
        int row;
        private int object = -1;
        /** The columns of the fields of the object, added when they are first written. */
        private final Map<String, EscfColumnBuilder> columns = new HashMap<>();
        @Nullable
        private EscfColumnBuilder whole;

        Fields(EscfColumnBatchBuilder batch, String name) {
            this.batch = batch;
            this.name = name;
        }

        /** The index of the object that holds the fields. */
        int object() {
            if (object < 0) {
                object = batch.object(EscfColumnBatchBuilder.ROOT, name);
            }
            return object;
        }

        /** The column of the field {@code field} of the object, at {@link #row}. */
        EscfColumnBuilder field(String field) {
            EscfColumnBuilder column = columns.get(field);
            if (column == null) {
                column = batch.sparseColumn(object(), field);
                columns.put(field, column);
            }
            return at(column);
        }

        /** The column of the field {@code field} of the object {@code parent}, which is below the object, at {@link #row}. */
        EscfColumnBuilder field(int parent, String field) {
            return parent == object() ? field(field) : at(batch.sparseColumn(parent, field));
        }

        /** The column of a value that is written whole: an array of objects, an object that has no column form, or strings. */
        EscfColumnBuilder whole() {
            if (whole == null) {
                whole = batch.sparseColumn(EscfColumnBatchBuilder.ROOT, name);
            }
            return at(whole);
        }

        /** Makes the rows of {@code column} before {@link #row} that have no value absent, so that its next value is that row's. */
        private EscfColumnBuilder at(EscfColumnBuilder column) {
            int missing = row - column.nextAppendRow();
            assert missing >= 0 : "row [" + row + "] is written twice";
            column.addAbsents(missing);
            return column;
        }

        @Override
        public void doubleField(String field, double value) {
            field(field).addDouble(value);
        }

        @Override
        public void stringField(String field, String value) {
            field(field).addString(utf8(value));
        }

        @Override
        public void nullField(String field) {
            field(field).addNull();
        }
    }

    /**
     * Appends the values of a block whose values are objects with a fixed set of fields. A single value goes to a column for each
     * field. Several values go as an array of objects, so that a dynamic destination sees the same shape as for a single value.
     */
    private static void appendObjects(
        Fields fields,
        Block block,
        @Nullable int[] rows,
        int count,
        int firstRow,
        Scratch scratch,
        ObjectWriter writer
    ) {
        for (int i = 0; i < count; i++) {
            int position = rows == null ? i : rows[i];
            if (block.isNull(position)) {
                continue;
            }
            fields.row = firstRow + i;
            int start = block.getFirstValueIndex(position);
            int values = block.getValueCount(position);
            if (values == 1) {
                writer.write(start, fields);
                continue;
            }
            Object[] objects = new Object[values];
            for (int v = 0; v < values; v++) {
                ArrayElement element = scratch.element();
                writer.write(start + v, element);
                objects[v] = element.writer.toBytes();
            }
            addObjects(fields.whole(), objects);
        }
    }

    // The mapper of a geo_point reads the batch path from lat and lon columns, and not from the WKT text that ES|QL shows.
    private static ObjectWriter geoPoints(BytesRefBlock block, Scratch scratch) {
        return (index, sink) -> {
            Point point = SpatialCoordinateTypes.GEO.wkbAsPoint(block.getBytesRef(index, scratch.bytes));
            sink.doubleField(GeoPointEscfSchema.LAT_FIELD, point.getY());
            sink.doubleField(GeoPointEscfSchema.LON_FIELD, point.getX());
        };
    }

    // A range is half-open, so its upper bound is excluded. An open bound goes as null.
    private static final String RANGE_FROM = RangeEscfSchema.lowerField(true);
    private static final String RANGE_TO = RangeEscfSchema.upperField(false);

    private static ObjectWriter dateRanges(LongRangeBlock block) {
        LongBlock from = block.getFromBlock();
        LongBlock to = block.getToBlock();
        return (index, sink) -> {
            dateBound(sink, RANGE_FROM, from.getLong(index), Long.MIN_VALUE);
            dateBound(sink, RANGE_TO, to.getLong(index), Long.MAX_VALUE);
        };
    }

    private static void dateBound(ObjectSink sink, String field, long millis, long open) {
        if (millis == open) {
            sink.nullField(field);
        } else {
            sink.stringField(field, EsqlDataTypeConverter.dateTimeToString(millis));
        }
    }

    private static ObjectWriter doubleRanges(DoubleRangeBlock block) {
        DoubleBlock from = block.getDoubleFromBlock();
        DoubleBlock to = block.getDoubleToBlock();
        return (index, sink) -> {
            doubleBound(sink, RANGE_FROM, from.getDouble(index), Double.NEGATIVE_INFINITY);
            doubleBound(sink, RANGE_TO, to.getDouble(index), Double.POSITIVE_INFINITY);
        };
    }

    private static void doubleBound(ObjectSink sink, String field, double value, double open) {
        if (value == open) {
            sink.nullField(field);
        } else {
            sink.doubleField(field, value);
        }
    }

    private static final Metric[] METRICS = { Metric.MIN, Metric.MAX, Metric.SUM, Metric.COUNT };
    private static final String[] METRIC_FIELDS = {
        AggregateMetricDoubleEscfSchema.MIN_FIELD,
        AggregateMetricDoubleEscfSchema.MAX_FIELD,
        AggregateMetricDoubleEscfSchema.SUM_FIELD,
        AggregateMetricDoubleEscfSchema.VALUE_COUNT_FIELD };

    /** Writes the metrics that each value has, as {@link EsqlDataTypeConverter#aggregateMetricDoubleBlockToString} shows them. */
    private static void appendAggregateMetricDoubles(
        Fields fields,
        AggregateMetricDoubleBlock block,
        @Nullable int[] rows,
        int count,
        int firstRow
    ) {
        Block[] metrics = new Block[METRICS.length];
        for (int m = 0; m < METRICS.length; m++) {
            metrics[m] = block.getMetricBlock(METRICS[m].getIndex());
        }
        for (int i = 0; i < count; i++) {
            int position = rows == null ? i : rows[i];
            if (block.isNull(position)) {
                continue;
            }
            fields.row = firstRow + i;
            boolean empty = true;
            for (int m = 0; m < METRICS.length; m++) {
                // Each metric is a block of its own: a field that is mapped without one reads it as a block of nulls only, whose
                // index of a value says nothing about the other metrics, so each block is asked for its own.
                if (metrics[m].isNull(position)) {
                    continue;
                }
                int index = metrics[m].getFirstValueIndex(position);
                empty = false;
                EscfColumnBuilder column = fields.field(METRIC_FIELDS[m]);
                if (METRICS[m] == Metric.COUNT) {
                    column.addLong(((IntBlock) metrics[m]).getInt(index));
                } else {
                    column.addDouble(((DoubleBlock) metrics[m]).getDouble(index));
                }
            }
            if (empty) {
                fields.whole().addKeyValue(BytesRef.EMPTY_BYTES);
            }
        }
    }

    /**
     * Writes each histogram as the {@code values} and {@code counts} arrays that {@link EsqlDataTypeConverter#histogramToString}
     * shows, decoded from the same bytes. A histogram with no buckets has no array form, so it is written whole.
     */
    private static void appendHistograms(
        Fields fields,
        BytesRefBlock block,
        @Nullable int[] rows,
        int count,
        int firstRow,
        Scratch scratch
    ) {
        ByteArrayStreamInput in = new ByteArrayStreamInput();
        for (int i = 0; i < count; i++) {
            int position = rows == null ? i : rows[i];
            if (block.isNull(position)) {
                continue;
            }
            fields.row = firstRow + i;
            int start = block.getFirstValueIndex(position);
            int values = block.getValueCount(position);
            if (values > 1) {
                Object[] objects = new Object[values];
                for (int v = 0; v < values; v++) {
                    String json = EsqlDataTypeConverter.histogramToString(block.getBytesRef(start + v, scratch.bytes));
                    objects[v] = packObject(DataType.HISTOGRAM, new BytesRef(json));
                }
                addObjects(fields.whole(), objects);
                continue;
            }
            BytesRef histogram = block.getBytesRef(start, scratch.bytes);
            // A bucket takes at least a byte for its count and eight for its value
            int capacity = histogram.length / (1 + Long.BYTES);
            long[] valueBits = scratch.numeric(capacity);
            long[] counts = scratch.moreNumeric(capacity);
            int buckets = 0;
            in.reset(histogram.bytes, histogram.offset, histogram.length);
            try {
                while (in.available() > 0) {
                    counts[buckets] = in.readVLong();
                    valueBits[buckets] = in.readLong();
                    buckets++;
                }
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            if (buckets == 0) {
                addWholeObject(fields.whole(), DataType.HISTOGRAM, new BytesRef(EsqlDataTypeConverter.histogramToString(histogram)));
                continue;
            }
            fields.field(HistogramEscfSchema.VALUES_FIELD).addDoubleArray(valueBits, buckets);
            fields.field(HistogramEscfSchema.COUNTS_FIELD).addLongArray(counts, buckets);
        }
    }

    /**
     * Writes values that are JSON objects: a flattened value is JSON already, and any other value of this kind is rendered as JSON
     * by ES|QL. An object goes as a column for each of its fields, or, when it has no such form, whole.
     */
    private static void appendJsonObjects(
        Fields fields,
        DataType type,
        Block block,
        @Nullable int[] rows,
        int count,
        int firstRow,
        Scratch scratch
    ) {
        ResponseValueUtils.BlockValueExtractor extractor = block instanceof BytesRefBlock
            ? null
            : ResponseValueUtils.valueExtractorFor(type, ZoneOffset.UTC);
        for (int i = 0; i < count; i++) {
            int position = rows == null ? i : rows[i];
            if (block.isNull(position)) {
                continue;
            }
            fields.row = firstRow + i;
            int index = block.getFirstValueIndex(position);
            int values = block.getValueCount(position);
            if (values > 1) {
                // An array of objects, as for the other types whose values are objects
                Object[] objects = new Object[values];
                for (int v = 0; v < values; v++) {
                    objects[v] = packObject(type, json(block, index + v, extractor, scratch));
                }
                addObjects(fields.whole(), objects);
                continue;
            }
            BytesRef json = json(block, index, extractor, scratch);
            Map<String, Object> object = parseObject(json);
            if (object.isEmpty() || hasFields(object) == false) {
                addWholeObject(fields.whole(), type, json);
            } else {
                addFields(fields, fields.object(), object);
            }
        }
    }

    /** The JSON of the value at {@code index}: the value itself if it is JSON already, and how ES|QL renders it otherwise. */
    private static BytesRef json(Block block, int index, @Nullable ResponseValueUtils.BlockValueExtractor extractor, Scratch scratch) {
        return extractor == null
            ? ((BytesRefBlock) block).getBytesRef(index, scratch.bytes)
            : new BytesRef(extractor.extract(block, index, scratch.bytes).toString());
    }

    private static void addWholeObject(EscfColumnBuilder column, DataType type, BytesRef json) {
        column.addKeyValue(packObject(type, json));
    }

    private static byte[] packObject(DataType type, BytesRef json) {
        byte[] packed = keyValue(json);
        if (packed == null) {
            throw new EsqlIllegalArgumentException("INTO cannot write a [{}] value that contains a big integer or big decimal", type);
        }
        return packed;
    }

    private static Map<String, Object> parseObject(BytesRef json) {
        try (XContentParser parser = createParser(json)) {
            parser.nextToken();
            return parser.mapOrdered();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** Whether the object is made of objects, scalars, and arrays of numbers or of strings, with names that are not paths. */
    private static boolean hasFields(Map<?, ?> object) {
        for (Map.Entry<?, ?> entry : object.entrySet()) {
            String key = entry.getKey().toString();
            if (key.isEmpty() || key.contains(".")) {
                return false;
            }
            boolean hasColumnForm = switch (entry.getValue()) {
                case null -> true;
                case String ignored -> true;
                case Boolean ignored -> true;
                case Integer ignored -> true;
                case Long ignored -> true;
                case Double ignored -> true;
                case BigInteger ignored -> false;
                case BigDecimal ignored -> false;
                case Map<?, ?> nested -> hasFields(nested);
                case List<?> list -> elementType(list) != null;
                default -> throw new IllegalStateException("unexpected value [" + entry.getValue() + "] of [" + key + "]");
            };
            if (hasColumnForm == false) {
                return false;
            }
        }
        return true;
    }

    /**
     * The {@link SourceValueType} of the elements of a non-empty array whose elements are all strings, all doubles, or all integers, or
     * {@code null} for any other array. A mix of integers and doubles is not one of them, as writing it as doubles would change its
     * integers.
     */
    @Nullable
    private static Byte elementType(List<?> list) {
        Byte shared = null;
        for (Object value : list) {
            Byte type = switch (value) {
                case String ignored -> SourceValueType.STRING;
                case Double ignored -> SourceValueType.DOUBLE;
                case Integer ignored -> SourceValueType.LONG;
                case Long ignored -> SourceValueType.LONG;
                case null, default -> null;
            };
            if (type == null || (shared != null && shared.equals(type) == false)) {
                return null;
            }
            shared = type;
        }
        return shared;
    }

    /** Writes the fields of {@code object}, which {@link #hasFields} accepted, to the columns under the object {@code parent}. */
    private static void addFields(Fields fields, int parent, Map<?, ?> object) {
        for (Map.Entry<?, ?> entry : object.entrySet()) {
            String field = entry.getKey().toString();
            if (entry.getValue() instanceof Map<?, ?> nested && nested.isEmpty() == false) {
                addFields(fields, fields.batch.object(parent, field), nested);
                continue;
            }
            EscfColumnBuilder column = fields.field(parent, field);
            switch (entry.getValue()) {
                case null -> column.addNull();
                case String text -> column.addString(utf8(text));
                case Boolean bool -> column.addBoolean(bool);
                case Integer number -> column.addLong(number);
                case Long number -> column.addLong(number);
                case Double number -> column.addDouble(number);
                case Map<?, ?> empty -> column.addKeyValue(BytesRef.EMPTY_BYTES);
                case List<?> list -> addJsonArray(column, list);
                default -> throw new IllegalStateException("unexpected value [" + entry.getValue() + "] of [" + field + "]");
            }
        }
    }

    private static void addJsonArray(EscfColumnBuilder column, List<?> list) {
        int count = list.size();
        // hasFields has accepted this array, so it has an element type
        byte type = Objects.requireNonNull(elementType(list));
        switch (type) {
            case SourceValueType.STRING -> {
                Object[] strings = new Object[count];
                for (int i = 0; i < count; i++) {
                    strings[i] = utf8(list.get(i).toString());
                }
                addStrings(column, strings);
            }
            case SourceValueType.DOUBLE -> {
                long[] bits = new long[count];
                for (int i = 0; i < count; i++) {
                    bits[i] = Double.doubleToRawLongBits(((Number) list.get(i)).doubleValue());
                }
                column.addDoubleArray(bits, count);
            }
            case SourceValueType.LONG -> {
                long[] longs = new long[count];
                for (int i = 0; i < count; i++) {
                    longs[i] = ((Number) list.get(i)).longValue();
                }
                column.addLongArray(longs, count);
            }
            default -> throw new IllegalStateException("unexpected element type [" + type + "]");
        }
    }

    /** Adds an array of objects, each of them what a {@link KeyValueWriter} wrote. */
    private static void addObjects(EscfColumnBuilder column, Object[] objects) {
        byte[] types = new byte[objects.length];
        Arrays.fill(types, SourceValueType.KEY_VALUE);
        addPacked(column, SourceBatchEncodeHelper.packAccumulatedElements(types, new long[objects.length], objects, objects.length, true));
    }

    private static void addStrings(EscfColumnBuilder column, Object[] strings) {
        column.addArray(
            SourceValueType.FIXED_ARRAY,
            SourceBatchEncodeHelper.packFixedArray(SourceValueType.STRING, new long[strings.length], strings, strings.length)
        );
    }

    private static void addPacked(EscfColumnBuilder column, SourceBatchEncodeHelper.PackedArray packed) {
        column.addArray(packed.arrayType(), packed.packed());
    }

    private enum Kind {
        LONG,
        INT,
        DOUBLE,
        DENSE_VECTOR,
        BOOLEAN,
        UNSIGNED_LONG,
        KEYWORD,
        SOURCE,
        STRINGIFIED,
        GEO_POINT,
        DATE_RANGE,
        DOUBLE_RANGE,
        AGGREGATE_METRIC_DOUBLE,
        HISTOGRAM,
        JSON_OBJECT
    }

    /**
     * Whether the values of {@code type} are written as objects, with a column for each of their fields. A destination that maps
     * such a column on its own maps it as an object, which the column is then written to again.
     */
    static boolean writesObjects(DataType type) {
        return switch (toKind(type)) {
            case SOURCE, GEO_POINT, DATE_RANGE, DOUBLE_RANGE, AGGREGATE_METRIC_DOUBLE, HISTOGRAM, JSON_OBJECT -> true;
            case LONG, INT, DOUBLE, DENSE_VECTOR, BOOLEAN, UNSIGNED_LONG, KEYWORD, STRINGIFIED -> false;
        };
    }

    private static Kind toKind(DataType type) {
        return switch (type) {
            case LONG, COUNTER_LONG -> Kind.LONG;
            case INTEGER, COUNTER_INTEGER -> Kind.INT;
            case DOUBLE, COUNTER_DOUBLE -> Kind.DOUBLE;
            case DENSE_VECTOR -> Kind.DENSE_VECTOR;
            case BOOLEAN -> Kind.BOOLEAN;
            case UNSIGNED_LONG -> Kind.UNSIGNED_LONG;
            case KEYWORD, TEXT -> Kind.KEYWORD;
            case SOURCE -> Kind.SOURCE;
            case IP, VERSION, DATETIME, DATE_NANOS, GEO_SHAPE, CARTESIAN_POINT, CARTESIAN_SHAPE, GEOHASH, GEOTILE, GEOHEX, TSID_DATA_TYPE ->
                Kind.STRINGIFIED;
            case GEO_POINT -> Kind.GEO_POINT;
            case DATE_RANGE -> Kind.DATE_RANGE;
            case DOUBLE_RANGE -> Kind.DOUBLE_RANGE;
            case AGGREGATE_METRIC_DOUBLE -> Kind.AGGREGATE_METRIC_DOUBLE;
            case HISTOGRAM -> Kind.HISTOGRAM;
            case EXPONENTIAL_HISTOGRAM, FLATTENED, TDIGEST -> Kind.JSON_OBJECT;
            default -> throw EsqlIllegalArgumentException.illegalDataType(type);
        };
    }

    private static XContentString.UTF8Bytes utf8(String text) {
        return new XContentString.UTF8Bytes(text.getBytes(StandardCharsets.UTF_8));
    }

    private static XContentString.UTF8Bytes copyUtf8(BytesRef ref) {
        byte[] copy = new byte[ref.length];
        System.arraycopy(ref.bytes, ref.offset, copy, 0, ref.length);
        return new XContentString.UTF8Bytes(copy);
    }

    /**
     * Whether an {@code unsigned_long} is at most {@link Long#MAX_VALUE}, so that it fits in a long. ES|QL keeps it as a long with its
     * sign bit flipped (see {@link NumericUtils#TWOS_COMPLEMENT_BITMASK}), so the values that fit are the negative ones.
     */
    private static boolean fitsInLong(long encodedUnsignedLong) {
        return encodedUnsignedLong < 0;
    }

    // A value above Long.MAX_VALUE has no long, so it goes as its decimal string, which an unsigned_long field parses exactly. A field
    // that is not mapped explicitly takes its type from the first value it sees, so it becomes a text field when that is such a value.
    private static XContentString.UTF8Bytes unsignedLongText(long encodedUnsignedLong) {
        return utf8(NumericUtils.unsignedLongAsBigInteger(encodedUnsignedLong).toString());
    }

    private static XContentParser createParser(BytesRef json) throws IOException {
        return XContentHelper.createParser(
            XContentParserConfiguration.EMPTY,
            new BytesArray(json.bytes, json.offset, json.length),
            XContentType.JSON
        );
    }

    @Nullable
    private static byte[] keyValue(BytesRef json) {
        try (XContentParser parser = createParser(json)) {
            if (parser.nextToken() != XContentParser.Token.START_OBJECT) {
                throw new IllegalArgumentException("SOURCE value must be a JSON object");
            }
            return SourceBatchEncodeHelper.serializeKeyValue(parser, true);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

}
