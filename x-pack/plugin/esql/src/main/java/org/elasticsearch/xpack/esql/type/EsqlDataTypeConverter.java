/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.type;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.TriFunction;
import org.elasticsearch.common.io.stream.ByteArrayStreamInput;
import org.elasticsearch.common.logging.LoggerMessageFormat;
import org.elasticsearch.common.lucene.BytesRefs;
import org.elasticsearch.common.time.DateFormatter;
import org.elasticsearch.common.time.DateFormatters;
import org.elasticsearch.common.time.DateUtils;
import org.elasticsearch.common.unit.ByteSizeUnit;
import org.elasticsearch.compute.data.AggregateMetricDoubleBlock;
import org.elasticsearch.compute.data.AggregateMetricDoubleBlockBuilder;
import org.elasticsearch.compute.data.AggregateMetricDoubleBlockBuilder.Metric;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.DoubleRangeBlockBuilder;
import org.elasticsearch.compute.data.ExponentialHistogramBlock;
import org.elasticsearch.compute.data.ExponentialHistogramScratch;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.LongRangeBlockBuilder;
import org.elasticsearch.compute.data.TDigestBlock;
import org.elasticsearch.compute.data.TDigestHolder;
import org.elasticsearch.core.Booleans;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.exponentialhistogram.ExponentialHistogram;
import org.elasticsearch.exponentialhistogram.ExponentialHistogramXContent;
import org.elasticsearch.geometry.utils.Geohash;
import org.elasticsearch.h3.H3;
import org.elasticsearch.search.DocValueFormat;
import org.elasticsearch.search.aggregations.bucket.geogrid.GeoTileUtils;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.esql.capabilities.ConfigurationAware;
import org.elasticsearch.xpack.esql.core.InvalidArgumentException;
import org.elasticsearch.xpack.esql.core.QlIllegalArgumentException;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.Converter;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.DataTypeConverter;
import org.elasticsearch.xpack.esql.core.util.NumericUtils;
import org.elasticsearch.xpack.esql.core.util.StringUtils;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.AbstractConvertFunction;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToAggregateMetricDouble;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToBoolean;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToCartesianPoint;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToCartesianShape;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToDateNanos;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToDatePeriod;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToDateRange;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToDatetime;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToDenseVector;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToDouble;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToDoubleRange;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToExponentialHistogram;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToGeoPoint;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToGeoShape;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToGeohash;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToGeohex;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToGeotile;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToInteger;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToIpLeadingZerosRejected;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToLong;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToString;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToTDigest;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToTimeDuration;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToUnsignedLong;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToVersion;
import org.elasticsearch.xpack.esql.expression.function.scalar.spatial.StGeohash;
import org.elasticsearch.xpack.esql.expression.function.scalar.spatial.StGeohex;
import org.elasticsearch.xpack.esql.expression.function.scalar.spatial.StGeotile;
import org.elasticsearch.xpack.esql.parser.ParsingException;
import org.elasticsearch.xpack.esql.plan.QuerySettings;
import org.elasticsearch.xpack.esql.session.Configuration;
import org.elasticsearch.xpack.versionfield.Version;

import java.io.IOException;
import java.math.BigInteger;
import java.time.DateTimeException;
import java.time.Duration;
import java.time.Instant;
import java.time.Period;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.temporal.ChronoField;
import java.time.temporal.TemporalAmount;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.BiFunction;

import static org.elasticsearch.xpack.esql.core.type.DataType.AGGREGATE_METRIC_DOUBLE;
import static org.elasticsearch.xpack.esql.core.type.DataType.BOOLEAN;
import static org.elasticsearch.xpack.esql.core.type.DataType.CARTESIAN_POINT;
import static org.elasticsearch.xpack.esql.core.type.DataType.CARTESIAN_SHAPE;
import static org.elasticsearch.xpack.esql.core.type.DataType.DATETIME;
import static org.elasticsearch.xpack.esql.core.type.DataType.DATE_NANOS;
import static org.elasticsearch.xpack.esql.core.type.DataType.DATE_PERIOD;
import static org.elasticsearch.xpack.esql.core.type.DataType.DATE_RANGE;
import static org.elasticsearch.xpack.esql.core.type.DataType.DENSE_VECTOR;
import static org.elasticsearch.xpack.esql.core.type.DataType.DOUBLE;
import static org.elasticsearch.xpack.esql.core.type.DataType.DOUBLE_RANGE;
import static org.elasticsearch.xpack.esql.core.type.DataType.EXPONENTIAL_HISTOGRAM;
import static org.elasticsearch.xpack.esql.core.type.DataType.GEOHASH;
import static org.elasticsearch.xpack.esql.core.type.DataType.GEOHEX;
import static org.elasticsearch.xpack.esql.core.type.DataType.GEOTILE;
import static org.elasticsearch.xpack.esql.core.type.DataType.GEO_POINT;
import static org.elasticsearch.xpack.esql.core.type.DataType.GEO_SHAPE;
import static org.elasticsearch.xpack.esql.core.type.DataType.INTEGER;
import static org.elasticsearch.xpack.esql.core.type.DataType.IP;
import static org.elasticsearch.xpack.esql.core.type.DataType.KEYWORD;
import static org.elasticsearch.xpack.esql.core.type.DataType.LONG;
import static org.elasticsearch.xpack.esql.core.type.DataType.NULL;
import static org.elasticsearch.xpack.esql.core.type.DataType.TDIGEST;
import static org.elasticsearch.xpack.esql.core.type.DataType.TIME_DURATION;
import static org.elasticsearch.xpack.esql.core.type.DataType.UNSIGNED_LONG;
import static org.elasticsearch.xpack.esql.core.type.DataType.VERSION;
import static org.elasticsearch.xpack.esql.core.type.DataType.isDateTime;
import static org.elasticsearch.xpack.esql.core.type.DataType.isDateTimeOrNanosOrTemporal;
import static org.elasticsearch.xpack.esql.core.type.DataType.isNullOrDatePeriod;
import static org.elasticsearch.xpack.esql.core.type.DataType.isNullOrTemporalAmount;
import static org.elasticsearch.xpack.esql.core.type.DataType.isNullOrTimeDuration;
import static org.elasticsearch.xpack.esql.core.type.DataType.isString;
import static org.elasticsearch.xpack.esql.core.type.DataTypeConverter.safeDoubleToLong;
import static org.elasticsearch.xpack.esql.core.type.DataTypeConverter.safeToInt;
import static org.elasticsearch.xpack.esql.core.type.DataTypeConverter.safeToLong;
import static org.elasticsearch.xpack.esql.core.type.DataTypeConverter.safeToUnsignedLong;
import static org.elasticsearch.xpack.esql.core.util.NumericUtils.ONE_AS_UNSIGNED_LONG;
import static org.elasticsearch.xpack.esql.core.util.NumericUtils.ZERO_AS_UNSIGNED_LONG;
import static org.elasticsearch.xpack.esql.core.util.NumericUtils.asLongUnsigned;
import static org.elasticsearch.xpack.esql.core.util.NumericUtils.asUnsignedLong;
import static org.elasticsearch.xpack.esql.core.util.NumericUtils.unsignedLongAsNumber;
import static org.elasticsearch.xpack.esql.core.util.SpatialCoordinateTypes.CARTESIAN;
import static org.elasticsearch.xpack.esql.core.util.SpatialCoordinateTypes.GEO;
import static org.elasticsearch.xpack.esql.core.util.SpatialCoordinateTypes.UNSPECIFIED;

public class EsqlDataTypeConverter {

    public static final DateFormatter DEFAULT_DATE_TIME_FORMATTER = DateFormatter.forPattern("strict_date_optional_time");
    public static final DateFormatter DEFAULT_DATE_NANOS_FORMATTER = DateFormatter.forPattern("strict_date_optional_time_nanos");

    public static final DateFormatter HOUR_MINUTE_SECOND = DateFormatter.forPattern("strict_hour_minute_second_fraction");

    /**
     * Converters that don't require a Configuration.
     */
    private static final Map<DataType, BiFunction<Source, Expression, AbstractConvertFunction>> TYPE_TO_CONVERTER_FUNCTION = Map.ofEntries(
        Map.entry(AGGREGATE_METRIC_DOUBLE, ToAggregateMetricDouble::new),
        Map.entry(BOOLEAN, ToBoolean::new),
        Map.entry(CARTESIAN_POINT, ToCartesianPoint::new),
        Map.entry(CARTESIAN_SHAPE, ToCartesianShape::new),
        Map.entry(DATE_PERIOD, ToDatePeriod::new),
        // ToDegrees, typeless
        Map.entry(DENSE_VECTOR, ToDenseVector::new),
        Map.entry(DOUBLE, ToDouble::new),
        Map.entry(DOUBLE_RANGE, ToDoubleRange::new),
        Map.entry(EXPONENTIAL_HISTOGRAM, ToExponentialHistogram::new),
        Map.entry(GEO_POINT, ToGeoPoint::new),
        Map.entry(GEO_SHAPE, ToGeoShape::new),
        Map.entry(GEOHASH, ToGeohash::new),
        Map.entry(GEOTILE, ToGeotile::new),
        Map.entry(GEOHEX, ToGeohex::new),
        Map.entry(INTEGER, ToInteger::new),
        Map.entry(IP, ToIpLeadingZerosRejected::new),
        Map.entry(LONG, ToLong::new),
        // ToRadians, typeless
        Map.entry(TDIGEST, ToTDigest::new),
        // TODO: `ToText` conversion needs to be added, but it break implicit conversion for unmapped fields
        Map.entry(TIME_DURATION, ToTimeDuration::new),
        Map.entry(UNSIGNED_LONG, ToUnsignedLong::new),
        Map.entry(VERSION, ToVersion::new)
    );

    /**
     * Converters that need the configuration for resolution.
     * <p>
     *     Converters here <b>must implement</b> {@link ConfigurationAware},
     *     as they may be instanced in the parser without a real configuration.
     * </p>
     */
    static final Map<
        DataType,
        TriFunction<Source, Expression, Configuration, AbstractConvertFunction>> TYPE_AND_CONFIG_TO_CONVERTER_FUNCTION = Map.ofEntries(
            Map.entry(DATETIME, ToDatetime::new),
            Map.entry(DATE_NANOS, ToDateNanos::new),
            Map.entry(DATE_RANGE, ToDateRange::new),
            Map.entry(KEYWORD, ToString::new)
        );

    public enum INTERVALS {
        // TIME_DURATION,
        MILLISECOND,
        MILLISECONDS,
        MS,
        SECOND,
        SECONDS,
        SEC,
        S,
        MINUTE,
        MINUTES,
        MIN,
        M,
        HOUR,
        HOURS,
        H,
        // DATE_PERIOD
        DAY,
        DAYS,
        D,
        WEEK,
        WEEKS,
        W,
        MONTH,
        MONTHS,
        MO,
        QUARTER,
        QUARTERS,
        Q,
        YEAR,
        YEARS,
        YR,
        Y;
    }

    public static List<INTERVALS> TIME_DURATIONS = List.of(
        INTERVALS.MILLISECOND,
        INTERVALS.MILLISECONDS,
        INTERVALS.MS,
        INTERVALS.SECOND,
        INTERVALS.SECONDS,
        INTERVALS.SEC,
        INTERVALS.S,
        INTERVALS.MINUTE,
        INTERVALS.MINUTES,
        INTERVALS.MIN,
        INTERVALS.M,
        INTERVALS.HOUR,
        INTERVALS.HOURS,
        INTERVALS.H
    );

    public static List<INTERVALS> DATE_PERIODS = List.of(
        INTERVALS.DAY,
        INTERVALS.DAYS,
        INTERVALS.D,
        INTERVALS.WEEK,
        INTERVALS.WEEKS,
        INTERVALS.W,
        INTERVALS.MONTH,
        INTERVALS.MONTHS,
        INTERVALS.MO,
        INTERVALS.QUARTER,
        INTERVALS.QUARTERS,
        INTERVALS.Q,
        INTERVALS.YEAR,
        INTERVALS.YEARS,
        INTERVALS.YR,
        INTERVALS.Y
    );

    public static final String INVALID_INTERVAL_ERROR =
        "Invalid interval value in [{}], expected integer followed by one of {} but got [{}]";

    public static boolean isStringImplicitlyCastableTo(DataType type) {
        return type == DATETIME || type == DATE_NANOS || type == IP || type == VERSION || type == BOOLEAN;
    }

    public static Converter converterFor(DataType from, DataType to, Configuration configuration) {
        // TODO move EXPRESSION_TO_LONG here if there is no regression
        if (isString(from)) {
            if (to == DataType.DATETIME) {
                return l -> EsqlDataTypeConverter.dateTimeToLong(
                    BytesRefs.toString(l),
                    DEFAULT_DATE_TIME_FORMATTER.withZone(QuerySettings.TIME_ZONE.get(configuration.resolvedSettings()))
                );
            }
            if (to == DATE_NANOS) {
                return l -> EsqlDataTypeConverter.dateNanosToLong(
                    BytesRefs.toString(l),
                    DEFAULT_DATE_NANOS_FORMATTER.withZone(QuerySettings.TIME_ZONE.get(configuration.resolvedSettings()))
                );
            }
            if (to == DataType.IP) {
                return l -> EsqlDataTypeConverter.stringToIP(BytesRefs.toString(l));
            }
            if (to == DataType.VERSION) {
                return l -> EsqlDataTypeConverter.stringToVersion(BytesRefs.toString(l));
            }
            if (to == DataType.DOUBLE) {
                return l -> EsqlDataTypeConverter.stringToDouble(BytesRefs.toString(l));
            }
            if (to == DataType.LONG) {
                return l -> EsqlDataTypeConverter.stringToLong(BytesRefs.toString(l));
            }
            if (to == DataType.INTEGER) {
                return l -> EsqlDataTypeConverter.stringToInt(BytesRefs.toString(l));
            }
            if (to == DataType.BOOLEAN) {
                return l -> EsqlDataTypeConverter.stringToBoolean(BytesRefs.toString(l));
            }
            if (DataType.isSpatialGeo(to)) {
                return l -> EsqlDataTypeConverter.stringToGeo(BytesRefs.toString(l));
            }
            if (DataType.isSpatial(to)) {
                return l -> EsqlDataTypeConverter.stringToSpatial(BytesRefs.toString(l));
            }
            if (to == DataType.GEOHASH) {
                return l -> EsqlDataTypeConverter.stringToGeohash(BytesRefs.toString(l));
            }
            if (to == DataType.GEOTILE) {
                return l -> EsqlDataTypeConverter.stringToGeotile(BytesRefs.toString(l));
            }
            if (to == DataType.GEOHEX) {
                return l -> EsqlDataTypeConverter.stringToGeohex(BytesRefs.toString(l));
            }
            if (to == DataType.TIME_DURATION) {
                return l -> EsqlDataTypeConverter.parseTemporalAmount(l, DataType.TIME_DURATION);
            }
            if (to == DataType.DATE_PERIOD) {
                return l -> EsqlDataTypeConverter.parseTemporalAmount(l, DataType.DATE_PERIOD);
            }
            if (to == DENSE_VECTOR) {
                return l -> EsqlDataTypeConverter.stringToDenseVector(BytesRefs.toString(l));
            }
        }
        Converter converter = DataTypeConverter.converterFor(from, to);
        if (converter != null) {
            return converter;
        }
        return null;
    }

    public static TemporalAmount foldToTemporalAmount(FoldContext ctx, Expression field, String sourceText, DataType expectedType) {
        if (field.foldable()) {
            Object v = field.fold(ctx);
            if (v instanceof BytesRef b) {
                try {
                    return EsqlDataTypeConverter.parseTemporalAmount(b.utf8ToString(), expectedType);
                } catch (ParsingException e) {
                    throw new IllegalArgumentException(
                        LoggerMessageFormat.format(
                            null,
                            INVALID_INTERVAL_ERROR,
                            sourceText,
                            expectedType == DATE_PERIOD ? DATE_PERIODS : TIME_DURATIONS,
                            b.utf8ToString()
                        )
                    );
                }
            } else if (v instanceof TemporalAmount t) {
                return t;
            }
        }

        throw new IllegalArgumentException(
            LoggerMessageFormat.format(
                null,
                "argument of [{}] must be a constant, received [{}]",
                field.sourceText(),
                Expressions.name(field)
            )
        );
    }

    public static TemporalAmount parseTemporalAmount(Object val, DataType expectedType) {
        String errorMessage = "Cannot parse [{}] to {}";
        String str = String.valueOf(val);
        if (str == null) {
            return null;
        }
        StringBuilder value = new StringBuilder();
        StringBuilder temporalUnit = new StringBuilder();
        separateValueAndTemporalUnitForTemporalAmount(str.strip(), value, temporalUnit, errorMessage, expectedType.toString());
        if ((value.isEmpty() || temporalUnit.isEmpty()) == false) {
            try {
                TemporalAmount result = parseTemporalAmount(Integer.parseInt(value.toString()), temporalUnit.toString(), Source.EMPTY);
                if (DataType.DATE_PERIOD == expectedType && result instanceof Period
                    || DataType.TIME_DURATION == expectedType && result instanceof Duration) {
                    return result;
                }
                if (result instanceof Period && expectedType == DataType.TIME_DURATION) {
                    errorMessage += ", did you mean " + DataType.DATE_PERIOD + "?";
                }
                if (result instanceof Duration && expectedType == DataType.DATE_PERIOD) {
                    errorMessage += ", did you mean " + DataType.TIME_DURATION + "?";
                }
            } catch (NumberFormatException ex) {
                // wrong pattern
            }
        }
        throw new ParsingException(Source.EMPTY, errorMessage, val, expectedType);
    }

    public static TemporalAmount maybeParseTemporalAmount(String str) {
        // The string literal can be either Date_Period or Time_Duration, derive the data type from its temporal unit
        String errorMessage = "Cannot parse [{}] to {}";
        String expectedTypes = DATE_PERIOD + " or " + TIME_DURATION;
        StringBuilder value = new StringBuilder();
        StringBuilder temporalUnit = new StringBuilder();
        separateValueAndTemporalUnitForTemporalAmount(str, value, temporalUnit, errorMessage, expectedTypes);
        if ((value.isEmpty() || temporalUnit.isEmpty()) == false) {
            try {
                return parseTemporalAmount(Integer.parseInt(value.toString()), temporalUnit.toString(), Source.EMPTY);
            } catch (NumberFormatException ex) {
                throw new ParsingException(Source.EMPTY, errorMessage, str, expectedTypes);
            }
        }
        return null;
    }

    private static void separateValueAndTemporalUnitForTemporalAmount(
        String temporalAmount,
        StringBuilder value,
        StringBuilder temporalUnit,
        String errorMessage,
        String expectedType
    ) {
        StringBuilder nextBuffer = value;
        boolean lastWasSpace = false;
        for (char c : temporalAmount.toCharArray()) {
            if (c == ' ') {
                if (lastWasSpace == false) {
                    nextBuffer = nextBuffer == value ? temporalUnit : null;
                }
                lastWasSpace = true;
                continue;
            }
            if (nextBuffer == null) {
                throw new ParsingException(Source.EMPTY, errorMessage, temporalAmount, expectedType);
            }
            nextBuffer.append(c);
            lastWasSpace = false;
        }
    }

    /**
     * Converts arbitrary object to the desired data type.
     * <p>
     *     Throws QlIllegalArgumentException if such conversion is not possible
     * </p>
     */
    public static Object convert(Object value, DataType dataType, Configuration configuration) {
        DataType detectedType = DataType.fromJava(value);
        if (detectedType == dataType || value == null) {
            return value;
        }
        Converter converter = converterFor(detectedType, dataType, configuration);

        if (converter == null) {
            throw new QlIllegalArgumentException(
                "cannot convert from [{}], type [{}] to [{}]",
                value,
                detectedType.typeName(),
                dataType.typeName()
            );
        }

        return converter.convert(value);
    }

    /**
     * Returns the type compatible with both left and right types
     * <p>
     * If one of the types is null - returns another type
     * If both types are numeric - returns type with the highest precision int &lt; long &lt; float &lt; double
     */
    public static DataType commonType(DataType left, DataType right) {
        if (left == right) {
            return left;
        }
        if (left == NULL) {
            return right;
        }
        if (right == NULL) {
            return left;
        }
        if (isDateTimeOrNanosOrTemporal(left) || isDateTimeOrNanosOrTemporal(right)) {
            if ((isDateTime(left) && isNullOrTemporalAmount(right)) || (isNullOrTemporalAmount(left) && isDateTime(right))) {
                return DATETIME;
            }
            if ((left == DATE_NANOS && isNullOrTemporalAmount(right)) || (isNullOrTemporalAmount(left) && right == DATE_NANOS)) {
                return DATE_NANOS;
            }
            if (isNullOrTimeDuration(left) && isNullOrTimeDuration(right)) {
                return TIME_DURATION;
            }
            if (isNullOrDatePeriod(left) && isNullOrDatePeriod(right)) {
                return DATE_PERIOD;
            }
        }
        if (isString(left) && isString(right)) {
            // Both TEXT and SEMANTIC_TEXT are processed as KEYWORD
            return KEYWORD;
        }
        if ((left == DENSE_VECTOR && right.isNumeric()) || (right == DENSE_VECTOR && left.isNumeric())) {
            return DENSE_VECTOR;
        }
        if (left.isNumeric() && right.isNumeric()) {
            int lsize = left.estimatedSize();
            int rsize = right.estimatedSize();
            // if one is int
            if (left.isWholeNumber()) {
                // promote the highest int
                if (right.isWholeNumber()) {
                    if (left == UNSIGNED_LONG || right == UNSIGNED_LONG) {
                        return UNSIGNED_LONG;
                    }
                    return lsize > rsize ? left : right;
                }
                // promote the rational
                return right;
            }
            // try the other side
            if (right.isWholeNumber()) {
                return left;
            }
            // promote the highest rational
            return lsize > rsize ? left : right;
        }
        // none found
        return null;
    }

    // generally supporting abbreviations from https://en.wikipedia.org/wiki/Unit_of_time
    public static TemporalAmount parseTemporalAmount(Number value, String temporalUnit, Source source) throws InvalidArgumentException,
        ArithmeticException, ParsingException {
        try {
            return switch (INTERVALS.valueOf(temporalUnit.toUpperCase(Locale.ROOT))) {
                case MILLISECOND, MILLISECONDS, MS -> Duration.ofMillis(safeToLong(value));
                case SECOND, SECONDS, SEC, S -> Duration.ofSeconds(safeToLong(value));
                case MINUTE, MINUTES, MIN, M -> Duration.ofMinutes(safeToLong(value));
                case HOUR, HOURS, H -> Duration.ofHours(safeToLong(value));

                case DAY, DAYS, D -> Period.ofDays(safeToInt(safeToLong(value)));
                case WEEK, WEEKS, W -> Period.ofWeeks(safeToInt(safeToLong(value)));
                case MONTH, MONTHS, MO -> Period.ofMonths(safeToInt(safeToLong(value)));
                case QUARTER, QUARTERS, Q -> Period.ofMonths(safeToInt(Math.multiplyExact(3L, safeToLong(value))));
                case YEAR, YEARS, YR, Y -> Period.ofYears(safeToInt(safeToLong(value)));
            };
        } catch (IllegalArgumentException e) {
            throw new ParsingException(source, "Unexpected temporal unit: '{}'", temporalUnit);
        }
    }

    /**
     * The following conversions are used by DateExtract.
     */
    public static ChronoField stringToChrono(Object field) {
        ChronoField chronoField = null;
        try {
            BytesRef br = BytesRefs.toBytesRef(field);
            chronoField = ChronoField.valueOf(br.utf8ToString().toUpperCase(Locale.ROOT));
        } catch (Exception e) {
            return null;
        }
        return chronoField;
    }

    public static long chronoToLong(long dateTime, BytesRef chronoField, ZoneId zone) {
        ChronoField chrono = ChronoField.valueOf(chronoField.utf8ToString().toUpperCase(Locale.ROOT));
        return chronoToLong(dateTime, chrono, zone);
    }

    public static long chronoToLong(long dateTime, ChronoField chronoField, ZoneId zone) {
        if (zone instanceof ZoneOffset offset) {
            final long fast = fixedOffsetField(
                Math.floorDiv(dateTime, MILLIS_PER_SECOND) + offset.getTotalSeconds(),
                Math.floorMod(dateTime, MILLIS_PER_SECOND) * NANOS_PER_MILLI,
                chronoField
            );
            if (fast != NOT_COMPUTED) {
                return fast;
            }
        }
        return Instant.ofEpochMilli(dateTime).atZone(zone).getLong(chronoField);
    }

    private static final long MILLIS_PER_SECOND = 1_000L;
    private static final long NANOS_PER_MILLI = 1_000_000L;
    private static final long NANOS_PER_SECOND = 1_000_000_000L;
    private static final long SECONDS_PER_DAY = 86_400L;

    /** Returned by {@link #fixedOffsetField} for a field it does not compute. Every field it does compute is non-negative. */
    private static final long NOT_COMPUTED = -1L;

    /**
     * Extracts the time-of-day fields, and the day of the week, with arithmetic from a local time, so a fixed offset zone does not
     * allocate a {@code LocalDate} and a {@code LocalTime} per value as {@code Instant.atZone(zone).getLong(field)} does once the JIT
     * has seen more than one kind of field in the process.
     * Anything else, including every date based field, returns {@link #NOT_COMPUTED} so the caller uses {@code java.time}.
     *
     * @param localSecond the seconds since the epoch of the local date time, that is the instant plus the zone offset
     * @param nanoOfSecond the nanoseconds within that second, from 0 to 999,999,999
     */
    private static long fixedOffsetField(long localSecond, long nanoOfSecond, ChronoField field) {
        final long secondOfDay = Math.floorMod(localSecond, SECONDS_PER_DAY);
        if (field == ChronoField.MINUTE_OF_HOUR) {
            return (secondOfDay / 60) % 60;
        }
        if (field == ChronoField.HOUR_OF_DAY) {
            return secondOfDay / 3600;
        }
        if (field == ChronoField.SECOND_OF_MINUTE) {
            return secondOfDay % 60;
        }
        if (field == ChronoField.MILLI_OF_SECOND) {
            return nanoOfSecond / NANOS_PER_MILLI;
        }
        if (field == ChronoField.MICRO_OF_SECOND) {
            return nanoOfSecond / 1_000L;
        }
        if (field == ChronoField.NANO_OF_SECOND) {
            return nanoOfSecond;
        }
        if (field == ChronoField.SECOND_OF_DAY) {
            return secondOfDay;
        }
        if (field == ChronoField.MINUTE_OF_DAY) {
            return secondOfDay / 60;
        }
        if (field == ChronoField.DAY_OF_WEEK) {
            // The epoch day 0 is a Thursday, which is 4 with Monday as 1.
            return Math.floorMod(Math.floorDiv(localSecond, SECONDS_PER_DAY) + 3, 7L) + 1;
        }
        return NOT_COMPUTED;
    }

    /**
     * Extract the given {@link ChronoField} value from a date specified as a long number of nanoseconds since epoch
     * @param dateNanos - long nanoseconds since epoch
     * @param chronoField - The field to extract
     * @param zone - Timezone for the given date
     * @return - long representing the given ChronoField value
     */
    public static long chronoToLongNanos(long dateNanos, BytesRef chronoField, ZoneId zone) {
        ChronoField chrono = ChronoField.valueOf(chronoField.utf8ToString().toUpperCase(Locale.ROOT));
        return chronoToLongNanos(dateNanos, chrono, zone);
    }

    /**
     * Extract the given {@link ChronoField} value from a date specified as a long number of nanoseconds since epoch
     * @param dateNanos - long nanoseconds since epoch
     * @param chronoField - The field to extract
     * @param zone - Timezone for the given date
     * @return - long representing the given ChronoField value
     */
    public static long chronoToLongNanos(long dateNanos, ChronoField chronoField, ZoneId zone) {
        // A negative value is left to DateUtils.toInstant, which rejects it.
        if (dateNanos >= 0 && zone instanceof ZoneOffset offset) {
            final long fast = fixedOffsetField(
                dateNanos / NANOS_PER_SECOND + offset.getTotalSeconds(),
                dateNanos % NANOS_PER_SECOND,
                chronoField
            );
            if (fast != NOT_COMPUTED) {
                return fast;
            }
        }
        return DateUtils.toInstant(dateNanos).atZone(zone).getLong(chronoField);
    }

    /**
     * The following conversions are between String and other data types.
     */
    public static BytesRef stringToIP(BytesRef field) {
        return StringUtils.parseIP(field.utf8ToString());
    }

    public static BytesRef stringToIP(String field) {
        return StringUtils.parseIP(field);
    }

    public static String ipToString(BytesRef field) {
        return DocValueFormat.IP.format(field);
    }

    public static BytesRef stringToVersion(BytesRef field) {
        return new Version(field.utf8ToString()).toBytesRef();
    }

    public static BytesRef stringToVersion(String field) {
        return new Version(field).toBytesRef();
    }

    public static String versionToString(BytesRef field) {
        return new Version(field).toString();
    }

    public static String versionToString(Version field) {
        return field.toString();
    }

    public static String spatialToString(BytesRef field) {
        return UNSPECIFIED.wkbToWkt(field);
    }

    public static String geoGridToString(long field, DataType dataType) {
        return switch (dataType) {
            case GEOHASH -> Geohash.stringEncode(field);
            case GEOTILE -> GeoTileUtils.stringEncode(field);
            case GEOHEX -> H3.h3ToString(field);
            default -> throw new IllegalArgumentException("Unsupported data type for geo grid: " + dataType);
        };
    }

    /*
     * Validation of geo-grid values. Without these checks an invalid value would only fail (or produce garbage)
     * much later, when rendered in the results. Error messages always show the input as the user provided it,
     * so long inputs are reported as longs, and string inputs as strings.
     */

    public static long stringToGeohash(String field) {
        if (field.isEmpty() || field.length() > Geohash.PRECISION) {
            throw new IllegalArgumentException(
                "Invalid geohash [" + field + "]: length must be between 1 and " + Geohash.PRECISION + " characters"
            );
        }
        long geohash = Geohash.longEncode(field);
        // Geohash.longEncode does not reject characters outside the geohash alphabet, but they do not survive a round trip
        if (Geohash.stringEncode(geohash).equals(field) == false) {
            throw new IllegalArgumentException("Invalid geohash [" + field + "]: contains characters outside the geohash alphabet");
        }
        return geohash;
    }

    /**
     * A valid geohash long has the level (1 to 12) in the four least significant bits, and five bits per level above that,
     * with all higher bits unset. At level 12 all 64 bits are used, so some valid geohash longs are negative.
     */
    public static long longToGeohash(long field) {
        int level = (int) (field & 15);
        if (level < 1 || level > Geohash.PRECISION) {
            throw new IllegalArgumentException(
                "Invalid geohash long [" + field + "]: level [" + level + "] must be between 1 and " + Geohash.PRECISION
            );
        }
        if (((field >>> 4) >>> (5 * level)) != 0) {
            throw new IllegalArgumentException("Invalid geohash long [" + field + "]: has bits set above level [" + level + "]");
        }
        return field;
    }

    /**
     * A valid geotile has a zoom between 0 and 29, and x and y tiles between 0 and 2^zoom - 1.
     */
    public static long stringToGeotile(String field) {
        // parseHash and checkPrecisionRange throw IllegalArgumentException with messages containing the original string
        int[] zxy = GeoTileUtils.parseHash(field);
        int tiles = 1 << GeoTileUtils.checkPrecisionRange(zxy[0]);
        if (zxy[1] < 0 || zxy[2] < 0 || zxy[1] >= tiles || zxy[2] >= tiles) {
            throw new IllegalArgumentException(
                "Invalid geotile [" + field + "]: x and y must be between 0 and " + (tiles - 1) + " for zoom " + zxy[0]
            );
        }
        return GeoTileUtils.longEncodeTiles(zxy[0], zxy[1], zxy[2]);
    }

    /**
     * A valid geotile long has the zoom (0 to 29) in the high bits, followed by the x and y tiles,
     * each between 0 and 2^zoom - 1. Since the highest bit is never used, all negative longs are invalid geotiles.
     */
    public static long longToGeotile(long field) {
        try {
            // stringEncode validates the zoom, x and y values, and throws an IllegalArgumentException if any are invalid
            GeoTileUtils.stringEncode(field);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("Invalid geotile long [" + field + "]: " + e.getMessage(), e);
        }
        return field;
    }

    public static long stringToGeohex(String field) {
        // stringToH3 throws a NumberFormatException (an IllegalArgumentException) containing the string if it is not hexadecimal
        long geohex = H3.stringToH3(field);
        if (H3.h3IsValid(geohex) == false) {
            throw new IllegalArgumentException("Invalid geohex [" + field + "]: not a valid H3 cell address");
        }
        return geohex;
    }

    /**
     * A valid geohex long is a valid H3 cell index. Since the highest bit is never used, all negative longs are invalid geohexes.
     */
    public static long longToGeohex(long field) {
        if (H3.h3IsValid(field) == false) {
            throw new IllegalArgumentException("Invalid geohex long [" + field + "]: not a valid H3 cell index");
        }
        return field;
    }

    public static BytesRef geoGridToShape(long field, DataType dataType) {
        return switch (dataType) {
            case GEOHASH -> StGeohash.toBounds(field);
            case GEOTILE -> StGeotile.toBounds(field);
            case GEOHEX -> StGeohex.toBounds(field);
            default -> throw new IllegalArgumentException("Unsupported data type for geo grid: " + dataType);
        };
    }

    public static BytesRef stringToGeo(String field) {
        return GEO.wktToWkb(field);
    }

    /**
     * Anything spatial that isn't geo (i.e. anything not caught by {@link DataType#isSpatialGeo}) is assumed
     * to be cartesian.
     */
    public static BytesRef stringToSpatial(String field) {
        return CARTESIAN.wktToWkb(field);
    }

    public static long dateTimeToLong(String dateTime) {
        return dateTimeToLong(dateTime, DEFAULT_DATE_TIME_FORMATTER);
    }

    public static long dateTimeToLong(String dateTime, DateFormatter formatter) {
        try {
            return formatter == null ? dateTimeToLong(dateTime) : formatter.parseMillis(dateTime);
        } catch (DateTimeException e) {
            throw new IllegalArgumentException(e.getMessage(), e);
        } catch (ArithmeticException e) {
            // An in-range epoch (e.g. a huge epoch_second) can parse to a valid Instant and then overflow when
            // Instant.toEpochMilli scales it. Remap so it flows through the readers' per-cell error policy (null/warn
            // or fail_fast) rather than escaping as an ArithmeticException that hard-fails the whole read — the same
            // contract coerceToUnsignedLong keeps for its overflow.
            throw new IllegalArgumentException("epoch value overflows a long when scaled to milliseconds: " + dateTime, e);
        }
    }

    public static long dateNanosToLong(String dateNano) {
        return dateNanosToLong(dateNano, DEFAULT_DATE_NANOS_FORMATTER);
    }

    /**
     * Null {@code formatter} means ISO-8601 ({@link #DEFAULT_DATE_NANOS_FORMATTER}), matching
     * {@link #dateTimeToLong(String, DateFormatter)}. The two sibling converters must agree on the null contract:
     * a caller that threads an optional declared format through cannot be made to null-check one and not the other.
     */
    public static long dateNanosToLong(String dateNano, @Nullable DateFormatter formatter) {
        try {
            DateFormatter effective = formatter == null ? DEFAULT_DATE_NANOS_FORMATTER : formatter;
            Instant parsed = DateFormatters.from(effective.parse(dateNano)).toInstant();
            return DateUtils.toLong(parsed);
        } catch (DateTimeException e) {
            throw new IllegalArgumentException(e.getMessage(), e);
        }
    }

    public static String dateWithTypeToString(long dateTime, DataType type) {
        if (type == DATETIME) {
            return dateTimeToString(dateTime);
        }
        if (type == DATE_NANOS) {
            return nanoTimeToString(dateTime);
        }
        throw new IllegalArgumentException("Unsupported data type [" + type + "]");
    }

    public static String dateTimeToString(long dateTime) {
        return DEFAULT_DATE_TIME_FORMATTER.formatMillis(dateTime);
    }

    public static String nanoTimeToString(long dateTime) {
        return DEFAULT_DATE_NANOS_FORMATTER.formatNanos(dateTime);
    }

    public static String dateTimeToString(long dateTime, DateFormatter formatter) {
        return formatter == null ? dateTimeToString(dateTime) : formatter.formatMillis(dateTime);
    }

    public static String nanoTimeToString(long dateTime, DateFormatter formatter) {
        return formatter == null ? nanoTimeToString(dateTime) : formatter.formatNanos(dateTime);
    }

    public static LongRangeBlockBuilder.LongRange parseDateRange(String s, ZoneId zoneId) {
        return parseDateRange(s, DEFAULT_DATE_TIME_FORMATTER.withZone(zoneId));
    }

    public static LongRangeBlockBuilder.LongRange parseDateRange(String s, DateFormatter formatter) {
        // limit -1 so trailing empty strings are preserved, otherwise "..2024-01-01" splits to length 1.
        var ss = s.split("\\.\\.", -1);
        if (ss.length != 2) {
            throw new IllegalArgumentException("expected date range in the form 'from..to', got [" + s + "]");
        }
        long from = dateTimeToLong(ss[0], formatter);
        long to = dateTimeToLong(ss[1], formatter);
        if (from >= to) {
            throw new IllegalArgumentException("date range 'from' [" + ss[0] + "] must be less than 'to' [" + ss[1] + "]");
        }
        return new LongRangeBlockBuilder.LongRange(from, to);
    }

    public static String dateRangeToString(LongRangeBlockBuilder.LongRange range) {
        return dateRangeToString(range.from(), range.to());
    }

    public static String dateRangeToString(long from, long to) {
        return dateRangeToString(from, to, DEFAULT_DATE_TIME_FORMATTER);
    }

    /** Formats a half-open [from, to) range using the block's stored millis for both bounds. */
    public static String dateRangeToString(long from, long to, DateFormatter formatter) {
        return dateTimeToString(from, formatter) + ".." + dateTimeToString(to, formatter);
    }

    /**
     * Parses the string representation used for double range response values.
     */
    public static DoubleRangeBlockBuilder.DoubleRange parseDoubleRange(String value) {
        String[] bounds = value.split("\\.\\.", -1);
        if (bounds.length != 2) {
            throw new IllegalArgumentException("expected double range in the form 'from..to', got [" + value + "]");
        }
        double from = Double.parseDouble(bounds[0]);
        double to = Double.parseDouble(bounds[1]);
        if (Double.isNaN(from) || Double.isNaN(to) || from >= to) {
            throw new IllegalArgumentException("double range 'from' [" + bounds[0] + "] must be less than 'to' [" + bounds[1] + "]");
        }
        return new DoubleRangeBlockBuilder.DoubleRange(from, to);
    }

    /**
     * Formats a half-open double range for response serialization.
     */
    public static String doubleRangeToString(DoubleRangeBlockBuilder.DoubleRange range) {
        return doubleRangeToString(range.from(), range.to());
    }

    /**
     * Formats half-open double range bounds for response serialization.
     */
    public static String doubleRangeToString(double from, double to) {
        return Double.toString(from) + ".." + Double.toString(to);
    }

    public static BytesRef numericBooleanToString(Object field) {
        return new BytesRef(String.valueOf(field));
    }

    private static final BytesRef BYTES_TRUE = new BytesRef("true");
    private static final BytesRef BYTES_FALSE = new BytesRef("false");

    public static BytesRef booleanToString(boolean b) {
        return b ? BYTES_TRUE : BYTES_FALSE;
    }

    public static BytesRef intToString(int integer) {
        byte[] buf = new byte[11]; // "-2147483648" is 11 bytes
        int pos = 11;
        boolean negative = integer < 0;
        int q = negative ? integer : -integer;
        while (q <= -10) {
            buf[--pos] = (byte) ('0' - (q % 10));
            q /= 10;
        }
        buf[--pos] = (byte) ('0' - q);
        if (negative) {
            buf[--pos] = (byte) '-';
        }
        return new BytesRef(buf, pos, 11 - pos);
    }

    public static BytesRef longToString(long lng) {
        // Work in negated space throughout to handle Long.MIN_VALUE without overflow.
        byte[] buf = new byte[20]; // "-9223372036854775808" needs 20 bytes
        int pos = 20;
        boolean negative = lng < 0;
        long q = negative ? lng : -lng;
        while (q <= -10) {
            buf[--pos] = (byte) ('0' - (int) (q % 10));
            q /= 10;
        }
        buf[--pos] = (byte) ('0' - (int) q);
        if (negative) {
            buf[--pos] = (byte) '-';
        }
        return new BytesRef(buf, pos, 20 - pos);
    }

    public static boolean stringToBoolean(String field) {
        return Booleans.parseBooleanLenient(field, false);
    }

    public static int stringToInt(String field) {
        try {
            return Integer.parseInt(field);
        } catch (NumberFormatException nfe) {
            try {
                return safeToInt(stringToDouble(field));
            } catch (Exception e) {
                throw new InvalidArgumentException(nfe, "Cannot parse number [{}]", field);
            }
        }
    }

    public static long stringToLong(String field) {
        try {
            return StringUtils.parseLong(field);
        } catch (InvalidArgumentException iae) {
            try {
                return safeDoubleToLong(stringToDouble(field));
            } catch (Exception e) {
                throw new InvalidArgumentException(iae, "Cannot parse number [{}]", field);
            }
        }
    }

    public static double stringToDouble(String field) {
        return StringUtils.parseDouble(field);
    }

    public static BytesRef unsignedLongToString(long number) {
        if (number < 0) {
            // stored biased value < 0 means unsigned value <= Long.MAX_VALUE: recover it and write directly
            return longToString(number ^ Long.MIN_VALUE);
        }
        return new BytesRef(unsignedLongAsNumber(number).toString());
    }

    public static long stringToUnsignedLong(String field) {
        return asLongUnsigned(safeToUnsignedLong(field));
    }

    public static Number stringToIntegral(String field) {
        return StringUtils.parseIntegral(field);
    }

    /**
     * The following conversion are between unsignedLong and other numeric data types.
     */
    public static double unsignedLongToDouble(long number) {
        return NumericUtils.unsignedLongAsNumber(number).doubleValue();
    }

    public static long doubleToUnsignedLong(double number) {
        return NumericUtils.asLongUnsigned(safeToUnsignedLong(number));
    }

    public static int unsignedLongToInt(long number) {
        Number n = NumericUtils.unsignedLongAsNumber(number);
        int i = n.intValue();
        // Values of 2^63 and above come back as a BigInteger, whose intValue() and longValue() can agree on a negative number.
        if (n instanceof Long == false || i != n.longValue()) {
            throw new InvalidArgumentException("[{}] out of [integer] range", n);
        }
        return i;
    }

    public static long intToUnsignedLong(int number) {
        return longToUnsignedLong(number, false);
    }

    public static long unsignedLongToLong(long number) {
        return DataTypeConverter.safeToLong(unsignedLongAsNumber(number));
    }

    public static long longToUnsignedLong(long number, boolean allowNegative) {
        return allowNegative == false ? NumericUtils.asLongUnsigned(safeToUnsignedLong(number)) : NumericUtils.asLongUnsigned(number);
    }

    public static long bigIntegerToUnsignedLong(BigInteger field) {
        BigInteger unsignedLong = asUnsignedLong(field);
        return NumericUtils.asLongUnsigned(unsignedLong);
    }

    public static BigInteger unsignedLongToBigInteger(long number) {
        return NumericUtils.unsignedLongAsBigInteger(number);
    }

    public static boolean unsignedLongToBoolean(long number) {
        Number n = NumericUtils.unsignedLongAsNumber(number);
        return n instanceof BigInteger || n.longValue() != 0;
    }

    public static List<Float> stringToDenseVector(String field) {
        try {
            byte[] bytes = HexFormat.of().parseHex(field);
            List<Float> vector = new ArrayList<>(bytes.length);
            for (byte value : bytes) {
                vector.add((float) value);
            }
            return vector;
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(String.format(Locale.ROOT, "%s is not a valid hex string: %s", field, e.getMessage()));
        }
    }

    public static long booleanToUnsignedLong(boolean number) {
        return number ? ONE_AS_UNSIGNED_LONG : ZERO_AS_UNSIGNED_LONG;
    }

    public static String aggregateMetricDoubleBlockToString(AggregateMetricDoubleBlock aggBlock, int index) {
        try (XContentBuilder builder = JsonXContent.contentBuilder()) {
            builder.startObject();
            for (Metric metric : List.of(Metric.MIN, Metric.MAX, Metric.SUM)) {
                var block = aggBlock.getMetricBlock(metric.getIndex());
                if (block.isNull(index) == false) {
                    builder.field(metric.getLabel(), ((DoubleBlock) block).getDouble(index));
                }
            }
            var countBlock = aggBlock.getMetricBlock(Metric.COUNT.getIndex());
            if (countBlock.isNull(index) == false) {
                builder.field(Metric.COUNT.getLabel(), ((IntBlock) countBlock).getInt(index));
            }
            builder.endObject();
            return Strings.toString(builder);
        } catch (IOException e) {
            throw new IllegalStateException("error rendering aggregate metric double", e);
        }
    }

    public static String exponentialHistogramToString(ExponentialHistogram histo) {
        int totalBucketCount = histo.negativeBuckets().bucketCount() + histo.positiveBuckets().bucketCount();
        if (totalBucketCount >= 100_000) {
            throw new IllegalArgumentException("Exponential histogram is too big to be converted to a string");
        }
        try (XContentBuilder builder = JsonXContent.contentBuilder()) {
            ExponentialHistogramXContent.serialize(builder, histo);
            return Strings.toString(builder);
        } catch (IOException e) {
            throw new IllegalStateException("error rendering exponential histogram", e);
        }
    }

    public static String exponentialHistogramBlockToString(ExponentialHistogramBlock histoBlock, int index) {
        ExponentialHistogram histo = histoBlock.getExponentialHistogram(index, new ExponentialHistogramScratch());
        return exponentialHistogramToString(histo);
    }

    public static String tDigestBlockToString(TDigestBlock tDigestBlock, int index) {
        TDigestHolder digest = tDigestBlock.getTDigestHolder(index, new TDigestHolder());
        return tDigestToString(digest);
    }

    public static String tDigestToString(TDigestHolder digest) {
        return digest.toString();
    }

    public static String histogramBlockToString(BytesRefBlock histogramBlock, int index) {
        // TODO: should we be creating a new bytesref here?
        return histogramToString(histogramBlock.getBytesRef(index, new BytesRef()));
    }

    public static String histogramToString(BytesRef histogram) {
        if (histogram.length > ByteSizeUnit.MB.toBytes(2)) {
            throw new IllegalArgumentException("Histogram length is greater than 2MB");
        }
        // TODO: reuse the nearly identical code from HistogramFieldMapper
        try (XContentBuilder builder = JsonXContent.contentBuilder()) {
            builder.startObject();
            ByteArrayStreamInput streamInput = new ByteArrayStreamInput();

            // write values field
            builder.startArray("values");
            streamInput.reset(histogram.bytes, histogram.offset, histogram.length);
            while (streamInput.available() > 0) {
                long count = streamInput.readVLong();
                double value = Double.longBitsToDouble(streamInput.readLong());
                builder.value(value);
            }
            builder.endArray();

            // write counts field
            builder.startArray("counts");
            streamInput.reset(histogram.bytes, histogram.offset, histogram.length);
            while (streamInput.available() > 0) {
                long count = streamInput.readVLong();
                double value = Double.longBitsToDouble(streamInput.readLong());
                builder.value(count);
            }
            builder.endArray();
            builder.endObject();

            return Strings.toString(builder);
        } catch (IOException e) {
            throw new IllegalStateException("error rendering histogram", e);
        }
    }

    public static String aggregateMetricDoubleLiteralToString(AggregateMetricDoubleBlockBuilder.AggregateMetricDoubleLiteral aggMetric) {
        try (XContentBuilder builder = JsonXContent.contentBuilder()) {
            builder.startObject();
            if (aggMetric.min() != null) {
                builder.field(Metric.MIN.getLabel(), aggMetric.min());
            }
            if (aggMetric.max() != null) {
                builder.field(Metric.MAX.getLabel(), aggMetric.max());
            }
            if (aggMetric.sum() != null) {
                builder.field(Metric.SUM.getLabel(), aggMetric.sum());
            }
            if (aggMetric.count() != null) {
                builder.field(Metric.COUNT.getLabel(), aggMetric.count());
            }
            builder.endObject();
            return Strings.toString(builder);
        } catch (IOException e) {
            throw new IllegalStateException("error rendering aggregate metric double", e);
        }
    }

    public static AggregateMetricDoubleBlockBuilder.AggregateMetricDoubleLiteral stringToAggregateMetricDoubleLiteral(String s) {
        Double min = null;
        Double max = null;
        Double sum = null;
        Integer count = null;

        s = s.replace("\\,", ",");
        String[] values = s.substring(1, s.length() - 1).split(",");
        for (String v : values) {
            var pair = v.split(":");
            String type = pair[0];
            String number = pair[1];
            switch (type) {
                case "min", "\"min\"":
                    min = Double.parseDouble(number);
                    break;
                case "max", "\"max\"":
                    max = Double.parseDouble(number);
                    break;
                case "sum", "\"sum\"":
                    sum = Double.parseDouble(number);
                    break;
                case "value_count", "\"value_count\"":
                    count = Integer.parseInt(number);
                    break;
                default:
                    throw new IllegalArgumentException(
                        "Received a metric that wasn't min, max, sum, or value_count: " + type + " with value: " + number
                    );
            }
        }
        return new AggregateMetricDoubleBlockBuilder.AggregateMetricDoubleLiteral(min, max, sum, count);
    }

    /**
     * The cast that reads {@code keyword}, a value without a declared type, as {@code type}. Returns {@code null} when no such cast
     * exists (e.g., {@code text}, {@code aggregate_metric_double}); a keyword target needs no cast, so the returned function is a
     * no-op there.
     */
    public static @Nullable AbstractConvertFunction castFromKeyword(DataType type, Expression keyword, Configuration configuration) {
        // ToDenseVector reads hexadecimal strings, but an unmapped dense_vector arrives from _source as an array of numbers
        // (#152184), so the implicit cast would yield garbage. Same carve-out as ResolveTwoLeggedPunksInEsRelation.
        if (type == DENSE_VECTOR) {
            return null;
        }
        var convertFactory = converterFunctionFactory(type);
        if (convertFactory == null) {
            return null;
        }
        AbstractConvertFunction convert = convertFactory.apply(keyword.source(), keyword, configuration);
        return convert.supportedTypes().contains(KEYWORD) ? convert : null;
    }

    public static TriFunction<Source, Expression, Configuration, AbstractConvertFunction> converterFunctionFactory(DataType toType) {
        var converter = TYPE_TO_CONVERTER_FUNCTION.get(toType);
        if (converter != null) {
            return (source, expression, configuration) -> converter.apply(source, expression);
        }
        return TYPE_AND_CONFIG_TO_CONVERTER_FUNCTION.get(toType);
    }
}
