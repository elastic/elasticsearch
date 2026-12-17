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
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BooleanBlock;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.FloatBlock;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.escf.EscfColumnBatchBuilder;
import org.elasticsearch.escf.EscfColumnBuilder;
import org.elasticsearch.sourcebatch.SourceBatchEncodeHelper;
import org.elasticsearch.sourcebatch.SourceValueType;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentString;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.esql.EsqlIllegalArgumentException;
import org.elasticsearch.xpack.esql.action.ResponseValueUtils;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.util.NumericUtils;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.time.ZoneOffset;
import java.util.List;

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
        for (int c = 0; c < names.size(); c++) {
            Block block = page.getBlock(c);
            if (c == skippedColumn || block.areAllValuesNull()) {
                continue;
            }
            appendColumn(batch.column(names.get(c)), types.get(c), block, rows, count, scratch);
        }
        batch.commitRows(count);
    }

    /** What the columns of a page share while they are appended. */
    private static final class Scratch {
        final BytesRef bytes = new BytesRef();
        long[] numeric = new long[8];

        long[] numeric(int count) {
            if (numeric.length < count) {
                numeric = new long[ArrayUtil.oversize(count, Long.BYTES)];
            }
            return numeric;
        }
    }

    /** Appends one value of {@code column} for each of the {@code count} rows: absent for a null, an array for several values. */
    private static void appendColumn(
        EscfColumnBuilder column,
        DataType type,
        Block block,
        @Nullable int[] rows,
        int count,
        Scratch scratch
    ) {
        switch (toKind(type)) {
            case LONG -> appendLongs(column, (LongBlock) block, rows, count, scratch);
            case INT -> appendInts(column, (IntBlock) block, rows, count, scratch);
            case DOUBLE -> appendDoubles(column, (DoubleBlock) block, rows, count, scratch);
            case DENSE_VECTOR -> appendDenseVectors(column, (FloatBlock) block, rows, count, scratch);
            case BOOLEAN -> appendBooleans(column, (BooleanBlock) block, rows, count);
            case UNSIGNED_LONG -> appendUnsignedLongs(column, (LongBlock) block, rows, count);
            case KEYWORD -> appendKeywords(column, (BytesRefBlock) block, rows, count, scratch);
            case SOURCE -> appendSources(column, (BytesRefBlock) block, rows, count, scratch);
            case STRINGIFIED -> appendStringified(column, type, block, rows, count, scratch);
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
        STRINGIFIED
    }

    private static Kind toKind(DataType type) {
        return switch (type) {
            case LONG, COUNTER_LONG -> Kind.LONG;
            case INTEGER, COUNTER_INTEGER -> Kind.INT;
            case DOUBLE, COUNTER_DOUBLE -> Kind.DOUBLE;
            case DENSE_VECTOR -> Kind.DENSE_VECTOR;
            case BOOLEAN -> Kind.BOOLEAN;
            case UNSIGNED_LONG -> Kind.UNSIGNED_LONG;
            case KEYWORD, TEXT, FLATTENED -> Kind.KEYWORD;
            case SOURCE -> Kind.SOURCE;
            case IP, VERSION, DATETIME, DATE_NANOS, GEO_POINT, GEO_SHAPE, CARTESIAN_POINT, CARTESIAN_SHAPE, GEOHASH, GEOTILE, GEOHEX,
                AGGREGATE_METRIC_DOUBLE, EXPONENTIAL_HISTOGRAM, DATE_RANGE, DOUBLE_RANGE, HISTOGRAM, TSID_DATA_TYPE -> Kind.STRINGIFIED;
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

    @Nullable
    private static byte[] keyValue(BytesRef json) {
        try (
            XContentParser parser = XContentHelper.createParser(
                XContentParserConfiguration.EMPTY,
                new BytesArray(json.bytes, json.offset, json.length),
                XContentType.JSON
            )
        ) {
            if (parser.nextToken() != XContentParser.Token.START_OBJECT) {
                throw new IllegalArgumentException("SOURCE value must be a JSON object");
            }
            return SourceBatchEncodeHelper.serializeKeyValue(parser, true);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

}
