/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.type;

import org.elasticsearch.common.Numbers;
import org.elasticsearch.common.time.DateUtils;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.capabilities.ConfigurationAware;
import org.elasticsearch.xpack.esql.core.InvalidArgumentException;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.plan.QuerySettings;
import org.elasticsearch.xpack.esql.session.Configuration;

import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.temporal.ChronoField;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.elasticsearch.xpack.esql.ConfigurationTestUtils.randomConfiguration;
import static org.elasticsearch.xpack.esql.ConfigurationTestUtils.randomConfigurationBuilder;
import static org.elasticsearch.xpack.esql.core.type.DataType.AGGREGATE_METRIC_DOUBLE;
import static org.elasticsearch.xpack.esql.core.type.DataType.BOOLEAN;
import static org.elasticsearch.xpack.esql.core.type.DataType.BYTE;
import static org.elasticsearch.xpack.esql.core.type.DataType.CARTESIAN_POINT;
import static org.elasticsearch.xpack.esql.core.type.DataType.CARTESIAN_SHAPE;
import static org.elasticsearch.xpack.esql.core.type.DataType.COUNTER_DOUBLE;
import static org.elasticsearch.xpack.esql.core.type.DataType.COUNTER_INTEGER;
import static org.elasticsearch.xpack.esql.core.type.DataType.COUNTER_LONG;
import static org.elasticsearch.xpack.esql.core.type.DataType.DATETIME;
import static org.elasticsearch.xpack.esql.core.type.DataType.DATE_NANOS;
import static org.elasticsearch.xpack.esql.core.type.DataType.DENSE_VECTOR;
import static org.elasticsearch.xpack.esql.core.type.DataType.DOC_DATA_TYPE;
import static org.elasticsearch.xpack.esql.core.type.DataType.DOUBLE;
import static org.elasticsearch.xpack.esql.core.type.DataType.FLOAT;
import static org.elasticsearch.xpack.esql.core.type.DataType.GEO_POINT;
import static org.elasticsearch.xpack.esql.core.type.DataType.GEO_SHAPE;
import static org.elasticsearch.xpack.esql.core.type.DataType.HALF_FLOAT;
import static org.elasticsearch.xpack.esql.core.type.DataType.INTEGER;
import static org.elasticsearch.xpack.esql.core.type.DataType.IP;
import static org.elasticsearch.xpack.esql.core.type.DataType.KEYWORD;
import static org.elasticsearch.xpack.esql.core.type.DataType.LONG;
import static org.elasticsearch.xpack.esql.core.type.DataType.NULL;
import static org.elasticsearch.xpack.esql.core.type.DataType.OBJECT;
import static org.elasticsearch.xpack.esql.core.type.DataType.SCALED_FLOAT;
import static org.elasticsearch.xpack.esql.core.type.DataType.SHORT;
import static org.elasticsearch.xpack.esql.core.type.DataType.SOURCE;
import static org.elasticsearch.xpack.esql.core.type.DataType.TSID_DATA_TYPE;
import static org.elasticsearch.xpack.esql.core.type.DataType.UNSIGNED_LONG;
import static org.elasticsearch.xpack.esql.core.type.DataType.UNSUPPORTED;
import static org.elasticsearch.xpack.esql.core.type.DataType.VERSION;
import static org.elasticsearch.xpack.esql.core.type.DataType.isDateTime;
import static org.elasticsearch.xpack.esql.core.type.DataType.isDateTimeOrNanosOrTemporal;
import static org.elasticsearch.xpack.esql.core.type.DataType.isString;
import static org.elasticsearch.xpack.esql.core.type.DataType.suggestedCast;
import static org.elasticsearch.xpack.esql.expression.function.FieldAttributeTestUtils.createFieldAttribute;
import static org.elasticsearch.xpack.esql.expression.function.TestCaseSupplier.TEST_SOURCE;
import static org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter.chronoToLong;
import static org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter.chronoToLongNanos;
import static org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter.commonType;
import static org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter.parseDateRange;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.instanceOf;

public class EsqlDataTypeConverterTests extends ESTestCase {

    public void testStringToUnsignedLongRejectsOversizedString() {
        String oversized = "9".repeat(Numbers.MAX_NUMERIC_STRING_LENGTH + 1);
        expectThrows(InvalidArgumentException.class, () -> EsqlDataTypeConverter.stringToUnsignedLong(oversized));
    }

    public void testNanoTimeToString() {
        long expected = randomNonNegativeLong();
        long actual = EsqlDataTypeConverter.dateNanosToLong(EsqlDataTypeConverter.nanoTimeToString(expected));
        assertEquals(expected, actual);
    }

    public void testStringToDatetimeUtc() {
        Configuration utcConfig = randomConfigurationBuilder().setting(QuerySettings.TIME_ZONE, ZoneOffset.UTC).build();
        assertEquals(
            Instant.parse("2023-01-01T00:00:00.000Z").toEpochMilli(),
            EsqlDataTypeConverter.convert("2023-01-01T00:00:00.000", DATETIME, utcConfig)
        );
        assertEquals(
            Instant.parse("2023-01-01T00:00:00.000Z").toEpochMilli(),
            EsqlDataTypeConverter.convert("2023-01-01", DATETIME, utcConfig)
        );
    }

    public void testStringToDatetimeCetCest() {
        Configuration cetCestConfig = randomConfigurationBuilder().setting(QuerySettings.TIME_ZONE, ZoneId.of("Europe/Rome")).build();
        assertEquals(
            Instant.parse("2023-01-01T00:00:00.000Z").toEpochMilli(),
            EsqlDataTypeConverter.convert("2023-01-01T01:00:00.000", DATETIME, cetCestConfig)
        );
        assertEquals(
            Instant.parse("2023-05-01T22:00:00.000Z").toEpochMilli(),
            EsqlDataTypeConverter.convert("2023-05-02", DATETIME, cetCestConfig)
        );
    }

    public void testStringToDateNanosUtc() {
        Configuration utcConfig = randomConfigurationBuilder().setting(QuerySettings.TIME_ZONE, ZoneOffset.UTC).build();
        assertEquals(
            DateUtils.toLong(Instant.parse("2023-01-01T00:00:00.000Z")),
            EsqlDataTypeConverter.convert("2023-01-01T00:00:00.000000000", DATE_NANOS, utcConfig)
        );
        assertEquals(
            DateUtils.toLong(Instant.parse("2023-01-01T00:00:00.000Z")),
            EsqlDataTypeConverter.convert("2023-01-01", DATE_NANOS, utcConfig)
        );
    }

    public void testStringToDateNanosCetCest() {
        Configuration cetCestConfig = randomConfigurationBuilder().setting(QuerySettings.TIME_ZONE, ZoneId.of("Europe/Rome")).build();
        assertEquals(
            DateUtils.toLong(Instant.parse("2023-01-01T00:00:00.000Z")),
            EsqlDataTypeConverter.convert("2023-01-01T01:00:00.000000000", DATE_NANOS, cetCestConfig)
        );
        assertEquals(
            DateUtils.toLong(Instant.parse("2023-05-01T22:00:00.000Z")),
            EsqlDataTypeConverter.convert("2023-05-02", DATE_NANOS, cetCestConfig)
        );
    }

    public void testParseDateRangeRejectsFromAfterTo() {
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> parseDateRange("2024-12-31T00:00:00.000Z..2024-01-01T00:00:00.000Z", ZoneOffset.UTC)
        );
        assertThat(e.getMessage(), containsString("'from'"));
        assertThat(e.getMessage(), containsString("must be less than 'to'"));
    }

    public void testCommonTypeNull() {
        for (DataType dataType : DataType.values()) {
            assertEqualsCommonType(dataType, NULL, dataType);
        }
    }

    public void testCommonTypeStrings() {
        for (DataType dataType1 : DataType.stringTypes()) {
            for (DataType dataType2 : DataType.values()) {
                if (dataType2 == NULL) {
                    assertEqualsCommonType(dataType1, NULL, dataType1);
                } else if ((isString(dataType1) && isString(dataType2))) {
                    if (dataType1 == dataType2) {
                        assertEqualsCommonType(dataType1, dataType2, dataType1);
                    } else {
                        assertEqualsCommonType(dataType1, dataType2, KEYWORD);
                    }
                } else {
                    assertNullCommonType(dataType1, dataType2);
                }
            }
        }
    }

    public void testCommonTypeDateTimeIntervals() {
        List<DataType> DATE_TIME_INTERVALS = Arrays.stream(DataType.values()).filter(DataType::isDateTimeOrNanosOrTemporal).toList();
        for (DataType dataType1 : DATE_TIME_INTERVALS) {
            for (DataType dataType2 : DataType.values()) {
                if (dataType2 == NULL) {
                    assertEqualsCommonType(dataType1, NULL, dataType1);
                } else if (isDateTimeOrNanosOrTemporal(dataType2)) {
                    if ((dataType1 == DATE_NANOS && dataType2 == DATETIME) || (dataType1 == DATETIME && dataType2 == DATE_NANOS)) {
                        assertNullCommonType(dataType1, dataType2);
                    } else if (isDateTime(dataType1) || isDateTime(dataType2)) {
                        assertEqualsCommonType(dataType1, dataType2, DATETIME);
                    } else if (dataType1 == DATE_NANOS || dataType2 == DATE_NANOS) {
                        assertEqualsCommonType(dataType1, dataType2, DATE_NANOS);
                    } else if (dataType1 == dataType2) {
                        assertEqualsCommonType(dataType1, dataType2, dataType1);
                    } else {
                        assertNullCommonType(dataType1, dataType2);
                    }
                } else {
                    assertNullCommonType(dataType1, dataType2);
                }
            }
        }
    }

    public void testCommonTypeNumeric() {
        // whole numbers
        commonNumericType(BYTE, List.of(NULL, BYTE));
        commonNumericType(SHORT, List.of(NULL, BYTE, SHORT));
        commonNumericType(INTEGER, List.of(NULL, BYTE, SHORT, INTEGER));
        commonNumericType(LONG, List.of(NULL, BYTE, SHORT, INTEGER, LONG));
        commonNumericType(UNSIGNED_LONG, List.of(NULL, BYTE, SHORT, INTEGER, LONG, UNSIGNED_LONG));
        // floats
        commonNumericType(HALF_FLOAT, List.of(NULL, BYTE, SHORT, INTEGER, LONG, UNSIGNED_LONG, HALF_FLOAT, FLOAT));
        commonNumericType(FLOAT, List.of(NULL, BYTE, SHORT, INTEGER, LONG, UNSIGNED_LONG, FLOAT, HALF_FLOAT));
        commonNumericType(DOUBLE, List.of(NULL, BYTE, SHORT, INTEGER, LONG, UNSIGNED_LONG, HALF_FLOAT, FLOAT, DOUBLE, SCALED_FLOAT));
        commonNumericType(SCALED_FLOAT, List.of(NULL, BYTE, SHORT, INTEGER, LONG, UNSIGNED_LONG, HALF_FLOAT, FLOAT, SCALED_FLOAT, DOUBLE));
        // dense vectors
        commonNumericType(DENSE_VECTOR, List.of(NULL, BYTE, SHORT, INTEGER, LONG, UNSIGNED_LONG, HALF_FLOAT, FLOAT, DOUBLE, SCALED_FLOAT));
    }

    /**
     * The first argument and the second argument(s) have the first argument as a common type.
     */
    private static void commonNumericType(DataType numericType, List<DataType> lowerTypes) {
        List<DataType> NUMERICS = Arrays.stream(DataType.values()).filter(DataType::isNumeric).toList();
        List<DataType> DOUBLES = Arrays.stream(DataType.values()).filter(DataType::isRationalNumber).toList();
        for (DataType dataType : DataType.values()) {
            if (dataType == DENSE_VECTOR) {
                // special case for dense_vector since it's neither NUMERICS or DOUBLES
                assertEquals(DENSE_VECTOR, commonType(dataType, numericType));
            } else if (DOUBLES.containsAll(List.of(numericType, dataType)) && (dataType.estimatedSize() == numericType.estimatedSize())) {
                assertEquals(numericType, commonType(dataType, numericType));
            } else if (lowerTypes.contains(dataType)) {
                assertEqualsCommonType(numericType, dataType, numericType);
            } else if (NUMERICS.contains(dataType)) {
                assertEqualsCommonType(numericType, dataType, dataType);
            } else {
                assertNullCommonType(numericType, dataType);
            }
        }
    }

    public void testCommonTypeMiscellaneous() {
        List<DataType> MISCELLANEOUS = List.of(
            COUNTER_INTEGER,
            COUNTER_LONG,
            COUNTER_DOUBLE,
            UNSUPPORTED,
            OBJECT,
            SOURCE,
            DOC_DATA_TYPE,
            TSID_DATA_TYPE,
            IP,
            VERSION,
            GEO_POINT,
            GEO_SHAPE,
            CARTESIAN_POINT,
            CARTESIAN_SHAPE,
            BOOLEAN
        );
        for (DataType dataType1 : MISCELLANEOUS) {
            for (DataType dataType2 : DataType.values()) {
                if (dataType2 == NULL || dataType1 == dataType2) {
                    assertEqualsCommonType(dataType1, dataType2, dataType1);
                } else {
                    assertNullCommonType(dataType1, dataType2);
                }
            }
        }
    }

    public void testConfigurationConvertersAreConfigurationAware() {
        var configuration = randomConfiguration();
        var field = createFieldAttribute(0, false);

        for (var converterFactory : EsqlDataTypeConverter.TYPE_AND_CONFIG_TO_CONVERTER_FUNCTION.values()) {
            var converter = converterFactory.apply(TEST_SOURCE, field, configuration);
            assertThat(converter, instanceOf(ConfigurationAware.class));
            var configurationAware = (ConfigurationAware) converter;
            assertSame(configuration, configurationAware.configuration());
        }
    }

    private static void assertEqualsCommonType(DataType dataType1, DataType dataType2, DataType commonType) {
        assertEquals("Expected " + commonType + " for " + dataType1 + " and " + dataType2, commonType, commonType(dataType1, dataType2));
        assertEquals("Expected " + commonType + " for " + dataType1 + " and " + dataType2, commonType, commonType(dataType2, dataType1));
    }

    private static void assertNullCommonType(DataType dataType1, DataType dataType2) {
        assertNull("Expected null for " + dataType1 + " and " + dataType2, commonType(dataType1, dataType2));
        assertNull("Expected null for " + dataType1 + " and " + dataType2, commonType(dataType2, dataType1));
    }

    /** The fixed offset fast path of {@code chronoToLong} gives what {@code java.time} gives, for every field and offset. */
    public void testChronoToLongFixedOffsetMatchesJavaTime() {
        final long[] edges = {
            0,
            1,
            -1,
            999,
            1000,
            -999,
            -1000,
            -1001,
            86_399_999,
            86_400_000,
            -86_400_001,
            Long.MAX_VALUE,
            Long.MIN_VALUE,
            Long.MAX_VALUE - 1,
            Long.MIN_VALUE + 1 };
        for (int i = 0; i < 200; i++) {
            final ZoneOffset zone = i == 0 ? ZoneOffset.UTC : ZoneOffset.ofTotalSeconds(randomIntBetween(-18 * 3600, 18 * 3600));
            for (ChronoField field : ChronoField.values()) {
                for (long millis : edges) {
                    assertChronoToLong(millis, field, zone);
                }
                assertChronoToLong(randomLong(), field, zone);
                assertChronoToLong(randomLongBetween(-4_000_000_000_000L, 4_000_000_000_000L), field, zone);
            }
        }
    }

    public void testChronoToLongNanosFixedOffsetMatchesJavaTime() {
        final long[] edges = { 0, 1, 999, 999_999, 999_999_999, 1_000_000_000, 86_399_999_999_999L, Long.MAX_VALUE, Long.MAX_VALUE - 1 };
        for (int i = 0; i < 200; i++) {
            final ZoneOffset zone = i == 0 ? ZoneOffset.UTC : ZoneOffset.ofTotalSeconds(randomIntBetween(-18 * 3600, 18 * 3600));
            for (ChronoField field : ChronoField.values()) {
                for (long nanos : edges) {
                    assertChronoToLongNanos(nanos, field, zone);
                }
                assertChronoToLongNanos(randomNonNegativeLong(), field, zone);
            }
        }
    }

    public void testChronoToLongNanosRejectsNegativeForFixedOffset() {
        final IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> EsqlDataTypeConverter.chronoToLongNanos(-1L, ChronoField.MINUTE_OF_HOUR, ZoneOffset.UTC)
        );
        assertThat(e.getMessage(), containsString("are before the epoch in 1970"));
    }

    /** A region zone has no fixed offset, so it must keep going through {@code java.time}. */
    public void testChronoToLongRegionZoneMatchesJavaTime() {
        for (String id : new String[] { "Europe/Paris", "America/New_York", "Asia/Kolkata", "Australia/Lord_Howe" }) {
            final ZoneId zone = ZoneId.of(id);
            for (ChronoField field : ChronoField.values()) {
                for (int i = 0; i < 20; i++) {
                    assertChronoToLong(randomLongBetween(-4_000_000_000_000L, 4_000_000_000_000L), field, zone);
                }
            }
        }
    }

    private static void assertChronoToLong(long millis, ChronoField field, ZoneId zone) {
        final long expected = Instant.ofEpochMilli(millis).atZone(zone).getLong(field);
        assertEquals("millis [" + millis + "] field [" + field + "] zone [" + zone + "]", expected, chronoToLong(millis, field, zone));
    }

    private static void assertChronoToLongNanos(long nanos, ChronoField field, ZoneId zone) {
        final long expected = DateUtils.toInstant(nanos).atZone(zone).getLong(field);
        assertEquals("nanos [" + nanos + "] field [" + field + "] zone [" + zone + "]", expected, chronoToLongNanos(nanos, field, zone));
    }

    public void testSuggestedCast() {
        // date
        {
            Set<DataType> typesToTest = new HashSet<>(Set.of(DATETIME, DATE_NANOS));
            assertEquals(DATE_NANOS, DataType.suggestedCast(typesToTest));

            DataType randomType = randomValueOtherThan(UNSUPPORTED, () -> randomFrom(DataType.values()));
            typesToTest.add(randomType);
            DataType suggested = DataType.suggestedCast(typesToTest);
            if (randomType != DATETIME && randomType != DATE_NANOS) {
                assertEquals(KEYWORD, suggested);
            } else {
                assertEquals(DATE_NANOS, suggested);
            }
        }

        // aggregate metric double
        {
            List<DataType> NUMERICS = new ArrayList<>(Arrays.stream(DataType.values()).filter(DataType::isNumeric).toList());
            Collections.shuffle(NUMERICS, random());
            Set<DataType> subset = new HashSet<>(NUMERICS.subList(0, random().nextInt(NUMERICS.size())));
            subset.add(AGGREGATE_METRIC_DOUBLE);
            assertEquals(AGGREGATE_METRIC_DOUBLE, suggestedCast(subset));
        }

        // numeric
        {
            assertEquals(LONG, DataType.suggestedCast(Set.of(BYTE, INTEGER, LONG)));
        }

        // unsupported tests
        {
            assertNull(DataType.suggestedCast(Set.of()));
            Set<DataType> typesWithUnsupported = new HashSet<>();
            typesWithUnsupported.add(UNSUPPORTED);
            typesWithUnsupported.add(DataType.values()[random().nextInt(DataType.values().length)]);
            assertNull(DataType.suggestedCast(typesWithUnsupported));
        }
    }
}
