/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.into;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.xcontent.XContentHelper;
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
import org.elasticsearch.escf.EscfBatchBuilder;
import org.elasticsearch.escf.EscfRowBuffer;
import org.elasticsearch.geometry.Point;
import org.elasticsearch.sourcebatch.SourceBatchEncodeHelper;
import org.elasticsearch.sourcebatch.SourceValueType;
import org.elasticsearch.xcontent.Text;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentString;
import org.elasticsearch.xcontent.XContentType;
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
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;

/**
 * Appends an ES|QL {@link Page} into an {@link EscfBatchBuilder}, one row at a time.
 */
final class PageToEscfBatch {
    private PageToEscfBatch() { /* static class */ }

    private static final int NO_SKIPPED_COLUMN = -1;

    /** Appends the page to partition 0 of {@code batch}, one row at a time. */
    static void append(EscfBatchBuilder batch, Page page, List<String> names, List<DataType> types) {
        append(batch, page, names, types, NO_SKIPPED_COLUMN);
    }

    /**
     * As {@link #append(EscfBatchBuilder, Page, List, List)}, but leaves out the column at {@code skippedColumn}, unless that is
     * {@link #NO_SKIPPED_COLUMN}.
     */
    static void append(EscfBatchBuilder batch, Page page, List<String> names, List<DataType> types, int skippedColumn) {
        append(batch, page, names, types, skippedColumn, null);
    }

    /**
     * As {@link #append(EscfBatchBuilder, Page, List, List, int)}, but appends only the rows at the positions {@code rows}, in that
     * order, unless that is {@code null}, which appends all of them. Reads the page in place, with no copy of it.
     */
    static void append(
        EscfBatchBuilder batch,
        Page page,
        List<String> names,
        List<DataType> types,
        int skippedColumn,
        @Nullable int[] rows
    ) {
        boolean[] absent = new boolean[names.size()];
        for (int c = 0; c < names.size(); c++) {
            absent[c] = c == skippedColumn || page.getBlock(c).areAllValuesNull();
        }
        BytesRef scratch = new BytesRef();
        int count = rows == null ? page.getPositionCount() : rows.length;
        for (int i = 0; i < count; i++) {
            int row = rows == null ? i : rows[i];
            EscfRowBuffer buffer = batch.beginRow();
            for (int c = 0; c < names.size(); c++) {
                if (absent[c]) {
                    continue;
                }
                Block block = page.getBlock(c);
                if (block.isNull(row)) {
                    continue;
                }
                writeRowValue(buffer, names.get(c), types.get(c), block, row, scratch);
            }
            buffer.finishRow();
            batch.commit(0);
        }
    }

    private static void writeRowValue(EscfRowBuffer row, String name, DataType type, Block block, int position, BytesRef scratch) {
        int count = block.getValueCount(position);
        int start = block.getFirstValueIndex(position);
        if (count == 1) {
            writeScalar(row, name, type, block, start, scratch);
        } else {
            writeArray(row, name, type, block, start, count, scratch);
        }
    }

    private static void writeScalar(EscfRowBuffer row, String name, DataType type, Block block, int index, BytesRef scratch) {
        switch (toKind(type)) {
            case LONG -> row.longField(name, ((LongBlock) block).getLong(index));
            case INT -> row.longField(name, ((IntBlock) block).getInt(index));
            case DOUBLE -> row.doubleField(name, ((DoubleBlock) block).getDouble(index));
            case DENSE_VECTOR -> row.doubleField(name, Double.parseDouble(Float.toString(((FloatBlock) block).getFloat(index))));
            case BOOLEAN -> row.booleanField(name, ((BooleanBlock) block).getBoolean(index));
            case UNSIGNED_LONG -> {
                long encoded = ((LongBlock) block).getLong(index);
                if (fitsInLong(encoded)) {
                    row.longField(name, NumericUtils.unsignedLongAsLongExact(encoded));
                } else {
                    row.stringField(name, unsignedLongText(encoded));
                }
            }
            case KEYWORD -> row.stringField(name, copyUtf8(((BytesRefBlock) block).getBytesRef(index, scratch)));
            case SOURCE -> {
                byte[] packed = keyValue(((BytesRefBlock) block).getBytesRef(index, scratch));
                if (packed == null) {
                    throw new EsqlIllegalArgumentException("INTO cannot write a SOURCE value that contains a big integer or big decimal");
                }
                row.keyValueField(name, packed);
            }
            case STRINGIFIED -> {
                String text = ResponseValueUtils.valueExtractorFor(type, ZoneOffset.UTC).extract(block, index, scratch).toString();
                row.stringField(name, new Text(text).bytes());
            }
            case GEO_POINT -> {
                // The mapper of a geo_point reads the batch path from lat and lon sub-columns, and not from the WKT text that ES|QL shows.
                Point point = SpatialCoordinateTypes.GEO.wkbAsPoint(((BytesRefBlock) block).getBytesRef(index, scratch));
                row.startObject(name);
                row.doubleField("lat", point.getY());
                row.doubleField("lon", point.getX());
                row.endObject();
            }
            case OBJECT -> writeObjectValue(row, name, type, block, index, scratch);
        }
    }

    private static void writeArray(EscfRowBuffer row, String name, DataType type, Block block, int start, int count, BytesRef scratch) {
        long[] numeric = new long[count];
        Object[] vars = new Object[count];
        boolean mixed = false;
        Byte elemType = switch (toKind(type)) {
            case LONG -> {
                LongBlock longs = (LongBlock) block;
                for (int i = 0; i < count; i++) {
                    numeric[i] = longs.getLong(start + i);
                }
                yield SourceValueType.LONG;
            }
            case INT -> {
                IntBlock ints = (IntBlock) block;
                for (int i = 0; i < count; i++) {
                    numeric[i] = ints.getInt(start + i);
                }
                yield SourceValueType.LONG;
            }
            case DOUBLE -> {
                DoubleBlock doubles = (DoubleBlock) block;
                for (int i = 0; i < count; i++) {
                    numeric[i] = Double.doubleToRawLongBits(doubles.getDouble(start + i));
                }
                yield SourceValueType.DOUBLE;
            }
            case BOOLEAN -> {
                BooleanBlock bools = (BooleanBlock) block;
                byte[] types = new byte[count];
                for (int i = 0; i < count; i++) {
                    types[i] = bools.getBoolean(start + i) ? SourceValueType.TRUE : SourceValueType.FALSE;
                    mixed |= types[i] != types[0];
                }
                var packed = SourceBatchEncodeHelper.packAccumulatedElements(types, numeric, vars, count, mixed);
                row.arrayField(name, packed.arrayType(), packed.packed());
                yield null;
            }
            case UNSIGNED_LONG -> {
                LongBlock longs = (LongBlock) block;
                byte[] types = new byte[count];
                for (int i = 0; i < count; i++) {
                    long encoded = longs.getLong(start + i);
                    if (fitsInLong(encoded)) {
                        types[i] = SourceValueType.LONG;
                        numeric[i] = NumericUtils.unsignedLongAsLongExact(encoded);
                    } else {
                        types[i] = SourceValueType.STRING;
                        vars[i] = unsignedLongText(encoded);
                    }
                }
                var packed = SourceBatchEncodeHelper.packAccumulatedElements(types, numeric, vars, count, false);
                row.arrayField(name, packed.arrayType(), packed.packed());
                yield null;
            }
            case DENSE_VECTOR -> {
                FloatBlock floats = (FloatBlock) block;
                for (int i = 0; i < count; i++) {
                    numeric[i] = Double.doubleToRawLongBits(Double.parseDouble(Float.toString(floats.getFloat(start + i))));
                }
                yield SourceValueType.DOUBLE;
            }
            case KEYWORD -> {
                BytesRefBlock refs = (BytesRefBlock) block;
                for (int i = 0; i < count; i++) {
                    vars[i] = copyUtf8(refs.getBytesRef(start + i, scratch));
                }
                yield SourceValueType.STRING;
            }
            case SOURCE -> throw new EsqlIllegalArgumentException("INTO cannot write a multi-value SOURCE column");
            // A multi-value position of an object-valued type, or of a geo_point, has no sub-column form: its values go as the array of
            // the strings that ES|QL shows, as they did before these types were written as objects. A dynamic destination therefore sees
            // a geo_point as a lat and lon object when it is single-valued, and as an array of WKT strings when it is multi-valued.
            case STRINGIFIED, OBJECT, GEO_POINT -> {
                ResponseValueUtils.BlockValueExtractor extractor = ResponseValueUtils.valueExtractorFor(type, ZoneOffset.UTC);
                for (int i = 0; i < count; i++) {
                    vars[i] = new Text(extractor.extract(block, start + i, scratch).toString()).bytes();
                }
                yield SourceValueType.STRING;
            }
        };
        if (elemType != null) {
            row.arrayField(name, SourceValueType.FIXED_ARRAY, SourceBatchEncodeHelper.packFixedArray(elemType, numeric, vars, count));
        }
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
        OBJECT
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
            case AGGREGATE_METRIC_DOUBLE, EXPONENTIAL_HISTOGRAM, DATE_RANGE, DOUBLE_RANGE, HISTOGRAM, FLATTENED -> Kind.OBJECT;
            default -> throw EsqlIllegalArgumentException.illegalDataType(type);
        };
    }

    /**
     * Writes a value of a {@link Kind#OBJECT} type as the sub-columns of {@code name}. A range is half-open, so its upper bound goes as
     * {@code lt}, and an open bound as {@code null}. A value with no sub-column form goes as one key-value leaf.
     */
    private static void writeObjectValue(EscfRowBuffer row, String name, DataType type, Block block, int index, BytesRef scratch) {
        switch (type) {
            case DATE_RANGE -> {
                long from = ((LongRangeBlock) block).getFromBlock().getLong(index);
                long to = ((LongRangeBlock) block).getToBlock().getLong(index);
                writeRange(
                    row,
                    name,
                    from == Long.MIN_VALUE ? null : new Text(EsqlDataTypeConverter.dateTimeToString(from)).bytes(),
                    to == Long.MAX_VALUE ? null : new Text(EsqlDataTypeConverter.dateTimeToString(to)).bytes()
                );
            }
            case DOUBLE_RANGE -> {
                double from = ((DoubleRangeBlock) block).getDoubleFromBlock().getDouble(index);
                double to = ((DoubleRangeBlock) block).getDoubleToBlock().getDouble(index);
                writeRange(row, name, from == Double.NEGATIVE_INFINITY ? null : from, to == Double.POSITIVE_INFINITY ? null : to);
            }
            case AGGREGATE_METRIC_DOUBLE, EXPONENTIAL_HISTOGRAM, HISTOGRAM, FLATTENED -> {
                String json = ResponseValueUtils.valueExtractorFor(type, ZoneOffset.UTC).extract(block, index, scratch).toString();
                Map<String, Object> object = parseObject(json);
                if (hasSubColumns(object)) {
                    writeSubColumns(row, name, object);
                    return;
                }
                byte[] packed = keyValue(new BytesRef(json));
                if (packed == null) {
                    throw new EsqlIllegalArgumentException(
                        "INTO cannot write a [{}] value that contains a big integer or big decimal",
                        type
                    );
                }
                row.keyValueField(name, packed);
            }
            default -> throw EsqlIllegalArgumentException.illegalDataType(type);
        }
    }

    /** Writes a range as an object; a bound is a {@code Double} or {@link XContentString.UTF8Bytes}, or {@code null} when it is open. */
    private static void writeRange(EscfRowBuffer row, String name, @Nullable Object from, @Nullable Object to) {
        row.startObject(name);
        writeBound(row, "gte", from);
        writeBound(row, "lt", to);
        row.endObject();
    }

    private static void writeBound(EscfRowBuffer row, String field, @Nullable Object bound) {
        switch (bound) {
            case null -> row.nullField(field);
            case Double number -> row.doubleField(field, number);
            case XContentString.UTF8Bytes text -> row.stringField(field, text);
            default -> throw new IllegalStateException("unexpected bound [" + bound + "] of [" + field + "]");
        }
    }

    private static Map<String, Object> parseObject(String json) {
        try (
            XContentParser parser = XContentHelper.createParser(XContentParserConfiguration.EMPTY, new BytesArray(json), XContentType.JSON)
        ) {
            parser.nextToken();
            return parser.mapOrdered();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** Whether the object is made of objects, scalars, and arrays of numbers or of strings, with names that are not paths. */
    private static boolean hasSubColumns(Map<?, ?> object) {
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
                case Map<?, ?> nested -> hasSubColumns(nested);
                case List<?> list -> arrayElementType(list) != null;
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
    private static Byte arrayElementType(List<?> list) {
        if (list.isEmpty()) {
            return null;
        }
        if (list.stream().allMatch(value -> value instanceof String)) {
            return SourceValueType.STRING;
        }
        if (list.stream().allMatch(value -> value instanceof Double)) {
            return SourceValueType.DOUBLE;
        }
        if (list.stream().allMatch(value -> value instanceof Integer || value instanceof Long)) {
            return SourceValueType.LONG;
        }
        return null;
    }

    private static void writeSubColumns(EscfRowBuffer row, String name, Map<?, ?> object) {
        if (object.isEmpty()) {
            row.emptyObject(name);
            return;
        }
        row.startObject(name);
        for (Map.Entry<?, ?> entry : object.entrySet()) {
            String field = entry.getKey().toString();
            switch (entry.getValue()) {
                case null -> row.nullField(field);
                case String text -> row.stringField(field, new Text(text).bytes());
                case Boolean bool -> row.booleanField(field, bool);
                case Integer number -> row.longField(field, number);
                case Long number -> row.longField(field, number);
                case Double number -> row.doubleField(field, number);
                case Map<?, ?> nested -> writeSubColumns(row, field, nested);
                case List<?> list -> writeJsonArray(row, field, list);
                default -> throw new IllegalStateException("unexpected value [" + entry.getValue() + "] of [" + field + "]");
            }
        }
        row.endObject();
    }

    private static void writeJsonArray(EscfRowBuffer row, String name, List<?> list) {
        int count = list.size();
        long[] numeric = new long[count];
        Object[] vars = new Object[count];
        byte elemType = arrayElementType(list);
        switch (elemType) {
            case SourceValueType.STRING -> {
                for (int i = 0; i < count; i++) {
                    vars[i] = new Text(list.get(i).toString()).bytes();
                }
            }
            case SourceValueType.DOUBLE -> {
                for (int i = 0; i < count; i++) {
                    numeric[i] = Double.doubleToRawLongBits(((Number) list.get(i)).doubleValue());
                }
            }
            case SourceValueType.LONG -> {
                for (int i = 0; i < count; i++) {
                    numeric[i] = ((Number) list.get(i)).longValue();
                }
            }
            default -> throw new IllegalStateException("unexpected element type [" + elemType + "] of [" + name + "]");
        }
        row.arrayField(name, SourceValueType.FIXED_ARRAY, SourceBatchEncodeHelper.packFixedArray(elemType, numeric, vars, count));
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
        return new Text(NumericUtils.unsignedLongAsBigInteger(encodedUnsignedLong).toString()).bytes();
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
