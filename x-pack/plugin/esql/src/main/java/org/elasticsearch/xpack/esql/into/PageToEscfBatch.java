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
import org.elasticsearch.compute.data.ExponentialHistogramBlock;
import org.elasticsearch.compute.data.ExponentialHistogramScratch;
import org.elasticsearch.compute.data.FloatBlock;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.LongRangeBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.data.TDigestBlock;
import org.elasticsearch.compute.data.TDigestHolder;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.escf.EscfColumnBatchBuilder;
import org.elasticsearch.escf.EscfColumnBuilder;
import org.elasticsearch.escf.EscfObjectColumns;
import org.elasticsearch.geometry.Point;
import org.elasticsearch.index.mapper.GeoPointEscfSchema;
import org.elasticsearch.index.mapper.RangeEscfSchema;
import org.elasticsearch.sourcebatch.KeyValueWriter;
import org.elasticsearch.sourcebatch.ObjectField;
import org.elasticsearch.sourcebatch.ObjectFieldSink;
import org.elasticsearch.sourcebatch.SourceBatchEncodeHelper;
import org.elasticsearch.sourcebatch.SourceValueType;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentString;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.core.aggregatemetric.AggregateMetricDoubleEscfSchema;
import org.elasticsearch.xpack.core.analytics.mapper.HistogramEscfSchema;
import org.elasticsearch.xpack.core.analytics.mapper.TDigestEscfSchema;
import org.elasticsearch.xpack.core.exponentialhistogram.ExponentialHistogramEscfSchema;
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
        append(batch, page, names, types, skippedColumn, rows, null);
    }

    /**
     * As {@link #append(EscfColumnBatchBuilder, Page, List, List, int, int[])}, but writes a column whose {@code objectFields} entry is
     * not {@code null} as a key of the object with the name of that field, which must be a prefix of the name of the column, followed
     * by a dot. A column with no entry, or all of them with {@code objectFields} {@code null}, is written by its name, as one top-level
     * key. Only the columns of a type with one column are written by the field: the others are objects of their own.
     */
    static void append(
        EscfColumnBatchBuilder batch,
        Page page,
        List<String> names,
        List<DataType> types,
        int skippedColumn,
        @Nullable int[] rows,
        @Nullable String[] objectFields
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
            appendColumn(
                batch,
                names.get(c),
                objectFields == null ? null : objectFields[c],
                types.get(c),
                block,
                rows,
                count,
                firstRow,
                scratch
            );
        }
        batch.commitRows(count);
    }

    /** What the columns of a page share while they are appended. */
    private static final class Scratch {
        final BytesRef bytes = new BytesRef();
        long[] numeric = new long[8];
        long[] moreNumeric = new long[8];
        @Nullable
        KeyValueWriter element;
        @Nullable
        ExponentialHistogramScratch histogram;
        @Nullable
        ExponentialHistogramEscfSchema.Writer histogramWriter;
        @Nullable
        TDigestHolder digest;
        @Nullable
        TDigestEscfSchema.Writer digestWriter;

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
        KeyValueWriter element() {
            if (element == null) {
                element = KeyValueWriter.forObjectPayload();
            }
            element.reset();
            return element;
        }
    }

    /** The column of {@code name}, which is a key of the object {@code objectField}, unless that is {@code null}. */
    private static EscfColumnBuilder column(EscfColumnBatchBuilder batch, String name, @Nullable String objectField) {
        return objectField == null ? batch.column(name) : batch.columnUnder(objectField, name.substring(objectField.length() + 1));
    }

    /**
     * Appends the values of one column of the page for the {@code count} rows, the first of which is row {@code firstRow} of the
     * batch. A type with one value form has one column, with an absent value for a null and an array for several values. A type
     * whose value is an object has a column for each field of the object.
     */
    private static void appendColumn(
        EscfColumnBatchBuilder batch,
        String name,
        @Nullable String objectField,
        DataType type,
        Block block,
        @Nullable int[] rows,
        int count,
        int firstRow,
        Scratch scratch
    ) {
        switch (toKind(type)) {
            case LONG -> appendLongs(column(batch, name, objectField), (LongBlock) block, rows, count, scratch);
            case INT -> appendInts(column(batch, name, objectField), (IntBlock) block, rows, count, scratch);
            case DOUBLE -> appendDoubles(column(batch, name, objectField), (DoubleBlock) block, rows, count, scratch);
            case DENSE_VECTOR -> appendDenseVectors(column(batch, name, objectField), (FloatBlock) block, rows, count, scratch);
            case BOOLEAN -> appendBooleans(column(batch, name, objectField), (BooleanBlock) block, rows, count);
            case UNSIGNED_LONG -> appendUnsignedLongs(column(batch, name, objectField), (LongBlock) block, rows, count);
            case KEYWORD -> appendKeywords(column(batch, name, objectField), (BytesRefBlock) block, rows, count, scratch);
            case SOURCE -> appendSources(column(batch, name, objectField), (BytesRefBlock) block, rows, count, scratch);
            case STRINGIFIED -> appendStringified(column(batch, name, objectField), type, block, rows, count, scratch);
            case GEO_POINT -> appendObjects(
                batch.objectColumns(name),
                block,
                rows,
                count,
                firstRow,
                scratch,
                geoPoints((BytesRefBlock) block, scratch)
            );
            case DATE_RANGE -> appendObjects(
                batch.objectColumns(name),
                block,
                rows,
                count,
                firstRow,
                scratch,
                dateRanges((LongRangeBlock) block)
            );
            case DOUBLE_RANGE -> appendObjects(
                batch.objectColumns(name),
                block,
                rows,
                count,
                firstRow,
                scratch,
                doubleRanges((DoubleRangeBlock) block)
            );
            case AGGREGATE_METRIC_DOUBLE -> appendAggregateMetricDoubles(
                batch.objectColumns(name),
                (AggregateMetricDoubleBlock) block,
                rows,
                count,
                firstRow
            );
            case HISTOGRAM -> appendHistograms(batch.objectColumns(name), (BytesRefBlock) block, rows, count, firstRow, scratch);
            case EXPONENTIAL_HISTOGRAM -> appendObjects(
                batch.objectColumns(name),
                block,
                rows,
                count,
                firstRow,
                scratch,
                exponentialHistograms((ExponentialHistogramBlock) block, scratch)
            );
            case TDIGEST -> appendObjects(
                batch.objectColumns(name),
                block,
                rows,
                count,
                firstRow,
                scratch,
                tDigests((TDigestBlock) block, scratch)
            );
            case FLATTENED -> appendFlattened(batch.objectColumns(name), (BytesRefBlock) block, rows, count, firstRow, scratch);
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

    /** Writes the fields of the value at {@code index} of a block, each of whose values is an object. */
    @FunctionalInterface
    private interface ObjectWriter {
        void write(int index, ObjectFieldSink sink);

        /**
         * Whether the value at {@code index} can go to a column for each of its fields. One that cannot, such as a value whose
         * arrays are empty, which a column cannot tell the type of, is written whole.
         */
        default boolean hasColumnForm(int index) {
            return true;
        }
    }

    /**
     * Appends the values of a block whose values are objects with a fixed set of fields. A single value goes to a column for each
     * field. Several values go as an array of objects, so that a dynamic destination sees the same shape as for a single value.
     */
    private static void appendObjects(
        EscfObjectColumns fields,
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
            fields.row(firstRow + i);
            int start = block.getFirstValueIndex(position);
            int values = block.getValueCount(position);
            if (values == 1) {
                if (writer.hasColumnForm(start)) {
                    writer.write(start, fields);
                } else {
                    KeyValueWriter whole = scratch.element();
                    writer.write(start, whole);
                    fields.whole().addKeyValue(whole.toBytes());
                }
                continue;
            }
            Object[] objects = new Object[values];
            for (int v = 0; v < values; v++) {
                KeyValueWriter element = scratch.element();
                writer.write(start + v, element);
                objects[v] = element.toBytes();
            }
            addObjects(fields.whole(), objects);
        }
    }

    private static ObjectWriter exponentialHistograms(ExponentialHistogramBlock block, Scratch scratch) {
        if (scratch.histogram == null) {
            scratch.histogram = new ExponentialHistogramScratch();
            scratch.histogramWriter = new ExponentialHistogramEscfSchema.Writer();
        }
        ExponentialHistogramScratch histogram = scratch.histogram;
        ExponentialHistogramEscfSchema.Writer writer = scratch.histogramWriter;
        return (index, sink) -> writer.write(sink, block.getExponentialHistogram(index, histogram));
    }

    // A digest without centroids has empty arrays, which a column cannot tell the type of, so it is written whole
    private static ObjectWriter tDigests(TDigestBlock block, Scratch scratch) {
        if (scratch.digest == null) {
            scratch.digest = new TDigestHolder();
            scratch.digestWriter = new TDigestEscfSchema.Writer();
        }
        TDigestHolder holder = scratch.digest;
        TDigestEscfSchema.Writer writer = scratch.digestWriter;
        return new ObjectWriter() {
            @Override
            public void write(int index, ObjectFieldSink sink) {
                TDigestHolder digest = block.getTDigestHolder(index, holder);
                writer.write(sink, digest.getEncodedDigest(), digest.getMin(), digest.getMax(), digest.getSum());
            }

            @Override
            public boolean hasColumnForm(int index) {
                return block.getTDigestHolder(index, holder).getEncodedDigest().length > 0;
            }
        };
    }

    // The mapper of a geo_point reads the batch path from lat and lon columns, and not from the WKT text that ES|QL shows.
    private static ObjectWriter geoPoints(BytesRefBlock block, Scratch scratch) {
        return (index, sink) -> {
            Point point = SpatialCoordinateTypes.GEO.wkbAsPoint(block.getBytesRef(index, scratch.bytes));
            GeoPointEscfSchema.write(sink, point.getY(), point.getX());
        };
    }

    // A range is half-open, so its upper bound is excluded. An open bound goes as null.
    private static final ObjectField RANGE_FROM = RangeEscfSchema.lower(true);
    private static final ObjectField RANGE_TO = RangeEscfSchema.upper(false);

    private static ObjectWriter dateRanges(LongRangeBlock block) {
        LongBlock from = block.getFromBlock();
        LongBlock to = block.getToBlock();
        return (index, sink) -> {
            dateBound(sink, RANGE_FROM, from.getLong(index), Long.MIN_VALUE);
            dateBound(sink, RANGE_TO, to.getLong(index), Long.MAX_VALUE);
        };
    }

    private static void dateBound(ObjectFieldSink sink, ObjectField field, long millis, long open) {
        if (millis == open) {
            sink.nullField(field);
        } else {
            sink.stringField(field, utf8(EsqlDataTypeConverter.dateTimeToString(millis)));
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

    private static void doubleBound(ObjectFieldSink sink, ObjectField field, double value, double open) {
        if (value == open) {
            sink.nullField(field);
        } else {
            sink.doubleField(field, value);
        }
    }

    private static final Metric[] METRICS = { Metric.MIN, Metric.MAX, Metric.SUM, Metric.COUNT };

    /** Writes the metrics that each value has, as {@link EsqlDataTypeConverter#aggregateMetricDoubleBlockToString} shows them. */
    private static void appendAggregateMetricDoubles(
        EscfObjectColumns fields,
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
            fields.row(firstRow + i);
            boolean empty = true;
            for (int m = 0; m < METRICS.length; m++) {
                // Each metric is a block of its own: a field that is mapped without one reads it as a block of nulls only, whose
                // index of a value says nothing about the other metrics, so each block is asked for its own.
                if (metrics[m].isNull(position)) {
                    continue;
                }
                int index = metrics[m].getFirstValueIndex(position);
                empty = false;
                switch (METRICS[m]) {
                    case MIN -> AggregateMetricDoubleEscfSchema.writeMin(fields, ((DoubleBlock) metrics[m]).getDouble(index));
                    case MAX -> AggregateMetricDoubleEscfSchema.writeMax(fields, ((DoubleBlock) metrics[m]).getDouble(index));
                    case SUM -> AggregateMetricDoubleEscfSchema.writeSum(fields, ((DoubleBlock) metrics[m]).getDouble(index));
                    case COUNT -> AggregateMetricDoubleEscfSchema.writeValueCount(fields, ((IntBlock) metrics[m]).getInt(index));
                    case DEFAULT -> throw new IllegalStateException("the default metric is not a metric of its own");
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
        EscfObjectColumns fields,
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
            fields.row(firstRow + i);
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
            HistogramEscfSchema.write(fields, valueBits, counts, buckets);
        }
    }

    /**
     * Writes flattened values, which are JSON objects whose fields are not known up front. An object goes as a column for each
     * of its fields, or, when it has no such form, whole.
     */
    private static void appendFlattened(
        EscfObjectColumns fields,
        BytesRefBlock block,
        @Nullable int[] rows,
        int count,
        int firstRow,
        Scratch scratch
    ) {
        for (int i = 0; i < count; i++) {
            int position = rows == null ? i : rows[i];
            if (block.isNull(position)) {
                continue;
            }
            fields.row(firstRow + i);
            int index = block.getFirstValueIndex(position);
            int values = block.getValueCount(position);
            if (values > 1) {
                // An array of objects, as for the other types whose values are objects
                Object[] objects = new Object[values];
                for (int v = 0; v < values; v++) {
                    objects[v] = packObject(DataType.FLATTENED, block.getBytesRef(index + v, scratch.bytes));
                }
                addObjects(fields.whole(), objects);
                continue;
            }
            BytesRef json = block.getBytesRef(index, scratch.bytes);
            Map<String, Object> object = parseObject(json);
            if (object.isEmpty() || hasFields(object) == false) {
                addWholeObject(fields.whole(), DataType.FLATTENED, json);
            } else {
                addFields(fields, fields.object(), object);
            }
        }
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
    private static void addFields(EscfObjectColumns fields, int parent, Map<?, ?> object) {
        for (Map.Entry<?, ?> entry : object.entrySet()) {
            String field = entry.getKey().toString();
            if (entry.getValue() instanceof Map<?, ?> nested && nested.isEmpty() == false) {
                addFields(fields, fields.object(parent, field), nested);
                continue;
            }
            EscfColumnBuilder column = fields.column(parent, field);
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
        EXPONENTIAL_HISTOGRAM,
        TDIGEST,
        FLATTENED
    }

    /**
     * Whether the values of {@code type} are written as objects, with a column for each of their fields. A destination that maps
     * such a column on its own maps it as an object, which the column is then written to again.
     */
    static boolean writesObjects(DataType type) {
        return switch (toKind(type)) {
            case SOURCE, GEO_POINT, DATE_RANGE, DOUBLE_RANGE, AGGREGATE_METRIC_DOUBLE, HISTOGRAM, EXPONENTIAL_HISTOGRAM, TDIGEST,
                FLATTENED -> true;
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
            case EXPONENTIAL_HISTOGRAM -> Kind.EXPONENTIAL_HISTOGRAM;
            case TDIGEST -> Kind.TDIGEST;
            case FLATTENED -> Kind.FLATTENED;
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
