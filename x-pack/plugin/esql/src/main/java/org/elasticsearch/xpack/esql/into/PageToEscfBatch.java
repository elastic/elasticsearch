/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.into;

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
import java.util.Objects;
import java.util.function.IntFunction;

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
            case DATE_RANGE -> {
                LongRangeBlock range = (LongRangeBlock) block;
                row.startObject(name);
                dateBound(row, "gte", range.getFromBlock().getLong(index), Long.MIN_VALUE);
                dateBound(row, "lt", range.getToBlock().getLong(index), Long.MAX_VALUE);
                row.endObject();
            }
            case DOUBLE_RANGE -> {
                DoubleRangeBlock range = (DoubleRangeBlock) block;
                row.startObject(name);
                doubleBound(row, "gte", range.getDoubleFromBlock().getDouble(index), Double.NEGATIVE_INFINITY);
                doubleBound(row, "lt", range.getDoubleToBlock().getDouble(index), Double.POSITIVE_INFINITY);
                row.endObject();
            }
            case AGGREGATE_METRIC_DOUBLE -> writeAggregateMetricDouble(row, name, (AggregateMetricDoubleBlock) block, index);
            case HISTOGRAM -> writeHistogram(row, name, ((BytesRefBlock) block).getBytesRef(index, scratch));
            case JSON_OBJECT -> {
                // A flattened value is JSON already, and any other value of this kind is rendered as JSON by ES|QL.
                BytesRef json = block instanceof BytesRefBlock refs
                    ? refs.getBytesRef(index, scratch)
                    : new BytesRef(ResponseValueUtils.valueExtractorFor(type, ZoneOffset.UTC).extract(block, index, scratch).toString());
                writeJsonObject(row, name, type, json);
            }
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
            // An array of objects, so that a dynamic destination sees the same shape as for a single value.
            case GEO_POINT -> {
                BytesRefBlock points = (BytesRefBlock) block;
                writeObjectArray(row, name, count, i -> {
                    Point point = SpatialCoordinateTypes.GEO.wkbAsPoint(points.getBytesRef(start + i, scratch));
                    return "{\"lat\":" + point.getY() + ",\"lon\":" + point.getX() + "}";
                });
                yield null;
            }
            case DATE_RANGE -> {
                LongRangeBlock ranges = (LongRangeBlock) block;
                writeObjectArray(row, name, count, i -> {
                    long from = ranges.getFromBlock().getLong(start + i);
                    long to = ranges.getToBlock().getLong(start + i);
                    return "{\"gte\":" + dateBoundJson(from, Long.MIN_VALUE) + ",\"lt\":" + dateBoundJson(to, Long.MAX_VALUE) + "}";
                });
                yield null;
            }
            case DOUBLE_RANGE -> {
                DoubleRangeBlock ranges = (DoubleRangeBlock) block;
                writeObjectArray(row, name, count, i -> {
                    double from = ranges.getDoubleFromBlock().getDouble(start + i);
                    double to = ranges.getDoubleToBlock().getDouble(start + i);
                    return "{\"gte\":"
                        + doubleBoundJson(from, Double.NEGATIVE_INFINITY)
                        + ",\"lt\":"
                        + doubleBoundJson(to, Double.POSITIVE_INFINITY)
                        + "}";
                });
                yield null;
            }
            // A multi-value position of any other object-valued type has no sub-column form: its values go as the array of the strings
            // that ES|QL shows, as they did before these types were written as objects.
            case STRINGIFIED, AGGREGATE_METRIC_DOUBLE, HISTOGRAM, JSON_OBJECT -> {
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

    private static void writeObjectArray(EscfRowBuffer row, String name, int count, IntFunction<String> json) {
        byte[] types = new byte[count];
        Object[] vars = new Object[count];
        for (int i = 0; i < count; i++) {
            types[i] = SourceValueType.KEY_VALUE;
            vars[i] = keyValue(new BytesRef(json.apply(i)));
        }
        var packed = SourceBatchEncodeHelper.packAccumulatedElements(types, new long[count], vars, count, true);
        row.arrayField(name, packed.arrayType(), packed.packed());
    }

    private static String dateBoundJson(long millis, long open) {
        return millis == open ? "null" : "\"" + EsqlDataTypeConverter.dateTimeToString(millis) + "\"";
    }

    private static String doubleBoundJson(double value, double open) {
        return value == open ? "null" : Double.toString(value);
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

    /** A range is half-open, so its upper bound goes as {@code lt}; an open bound, which is {@code open}, goes as {@code null}. */
    private static void dateBound(EscfRowBuffer row, String field, long millis, long open) {
        if (millis == open) {
            row.nullField(field);
        } else {
            row.stringField(field, new Text(EsqlDataTypeConverter.dateTimeToString(millis)).bytes());
        }
    }

    private static void doubleBound(EscfRowBuffer row, String field, double value, double open) {
        if (value == open) {
            row.nullField(field);
        } else {
            row.doubleField(field, value);
        }
    }

    /** Writes the metrics that the value has, as {@link EsqlDataTypeConverter#aggregateMetricDoubleBlockToString} shows them. */
    private static void writeAggregateMetricDouble(EscfRowBuffer row, String name, AggregateMetricDoubleBlock block, int index) {
        boolean empty = true;
        for (Metric metric : List.of(Metric.MIN, Metric.MAX, Metric.SUM, Metric.COUNT)) {
            Block metricBlock = block.getMetricBlock(metric.getIndex());
            if (metricBlock.isNull(index)) {
                continue;
            }
            if (empty) {
                row.startObject(name);
                empty = false;
            }
            if (metric == Metric.COUNT) {
                row.longField(metric.getLabel(), ((IntBlock) metricBlock).getInt(index));
            } else {
                row.doubleField(metric.getLabel(), ((DoubleBlock) metricBlock).getDouble(index));
            }
        }
        if (empty) {
            row.emptyObject(name);
        } else {
            row.endObject();
        }
    }

    /**
     * Writes a histogram as the {@code values} and {@code counts} arrays that {@link EsqlDataTypeConverter#histogramToString} shows,
     * decoded from the same bytes. A histogram with no buckets has no array form, so it goes as one key-value leaf.
     */
    private static void writeHistogram(EscfRowBuffer row, String name, BytesRef histogram) {
        // A bucket takes at least a byte for its count and eight for its value
        int capacity = histogram.length / (1 + Long.BYTES);
        long[] valueBits = new long[capacity];
        long[] counts = new long[capacity];
        int buckets = 0;
        ByteArrayStreamInput in = new ByteArrayStreamInput();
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
            writeJsonObject(row, name, DataType.HISTOGRAM, new BytesRef(EsqlDataTypeConverter.histogramToString(histogram)));
            return;
        }
        Object[] noVars = new Object[buckets];
        row.startObject(name);
        row.arrayField(
            "values",
            SourceValueType.FIXED_ARRAY,
            SourceBatchEncodeHelper.packFixedArray(SourceValueType.DOUBLE, valueBits, noVars, buckets)
        );
        row.arrayField(
            "counts",
            SourceValueType.FIXED_ARRAY,
            SourceBatchEncodeHelper.packFixedArray(SourceValueType.LONG, counts, noVars, buckets)
        );
        row.endObject();
    }

    /** Writes JSON as the sub-columns of {@code name}, or, when it has no sub-column form, as one key-value leaf. */
    private static void writeJsonObject(EscfRowBuffer row, String name, DataType type, BytesRef json) {
        Map<String, Object> object = parseObject(json);
        if (hasSubColumns(object)) {
            writeSubColumns(row, name, object);
            return;
        }
        byte[] packed = keyValue(json);
        if (packed == null) {
            throw new EsqlIllegalArgumentException("INTO cannot write a [{}] value that contains a big integer or big decimal", type);
        }
        row.keyValueField(name, packed);
    }

    private static XContentParser createParser(BytesRef json) {
        try {
            return XContentHelper.createParser(
                XContentParserConfiguration.EMPTY,
                new BytesArray(json.bytes, json.offset, json.length),
                XContentType.JSON
            );
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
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
        Byte shared = null;
        for (Object value : list) {
            Byte type = elementType(value);
            if (type == null || (shared != null && shared.equals(type) == false)) {
                return null;
            }
            shared = type;
        }
        return shared;
    }

    @Nullable
    private static Byte elementType(Object value) {
        if (value instanceof String) {
            return SourceValueType.STRING;
        }
        if (value instanceof Double) {
            return SourceValueType.DOUBLE;
        }
        if (value instanceof Integer || value instanceof Long) {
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
        // hasSubColumns has accepted this array, so it has an element type
        byte elemType = Objects.requireNonNull(arrayElementType(list), () -> "no element type of the array [" + name + "]");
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
