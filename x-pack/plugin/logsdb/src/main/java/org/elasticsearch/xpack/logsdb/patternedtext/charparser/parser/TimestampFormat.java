/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.logsdb.patternedtext.charparser.parser;

import org.elasticsearch.xpack.logsdb.patternedtext.charparser.common.TimestampComponentType;

import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Locale;

public final class TimestampFormat {

    // Default year for yearless timestamp formats (BSD/RFC-3164 syslog: "MMM dd HH:mm:ss"). Chosen as a leap
    // year so that Feb 29 is a valid calendar date; the true year is not present in the log line. This only
    // affects the computed value, never the %T template, and is deterministic (no clock read) to keep parsing pure.
    private static final int DEFAULT_YEAR_WHEN_ABSENT = 2000;

    private final String javaTimeFormat;
    private final DateTimeFormatter dateTimeFormatter;

    /**
     * Indicates the order of timestamp components in the format for the eventual calculation of the timestamp.
     * This array's length equals to the number of {@link TimestampComponentType} instances. The value in index i in this array represents
     * the index of the timestamp component in the input array that corresponds to the i-th component in this timestamp format.
     * Whenever the timestamp format does not include a specific component, the corresponding index in this array will be -1.
     * For example, if the format is "yyyy-MM-dd HH:mm:ss TZh:TZm", then the order array might look like this:
     * [0, 1, 2, 3, -1, 4, 5, -1, -1, -1, 6, 7, -1] and the input array for the timestamp 2025-12-31 15:30:45 +02:00 will be:
     * [2025, 12, 31, 15, 0, 30, 45, 0, 0, 0, 2, 0, 0] (see {@link TimestampComponentType} for the meaning of each index).
     */
    private final int[] timestampComponentsOrder;

    private final int yearIndex;
    private final int twoDigitYearIndex;
    private final int compactDateIndex;
    private final int compactTimeIndex;
    private final int compactDateYyyymmddIndex;
    private final int epochSecondsIndex;
    private final int monthIndex;
    private final int dayIndex;
    private final int hourIndex;
    private final int amPmIndex;
    private final int minuteIndex;
    private final int secondIndex;
    private final int millisecondIndex;
    private final int microsecondIndex;
    private final int nanosecondIndex;
    private final int timezoneOffsetHoursIndex;
    private final int timezoneOffsetMinutesIndex;
    private final int timezoneOffsetHoursAndMinutesIndex;

    public TimestampFormat(String javaTimeFormat, int[] timestampComponentsOrder) {
        this(javaTimeFormat, timestampComponentsOrder, false);
    }

    /**
     * @param timeOnly whether this is the format of a time of day without a date (see {@link #toMillisOfDay}); such a format needs
     *                 no month or day component
     */
    public TimestampFormat(String javaTimeFormat, int[] timestampComponentsOrder, boolean timeOnly) {
        this.javaTimeFormat = javaTimeFormat;
        boolean amPm = false;

        this.timestampComponentsOrder = timestampComponentsOrder;
        this.yearIndex = timestampComponentsOrder[TimestampComponentType.YEAR_CODE];
        this.twoDigitYearIndex = timestampComponentsOrder[TimestampComponentType.TWO_DIGIT_YEAR_CODE];
        this.compactDateIndex = timestampComponentsOrder[TimestampComponentType.COMPACT_DATE_YYMMDD_CODE];
        this.compactTimeIndex = timestampComponentsOrder[TimestampComponentType.COMPACT_TIME_HHMMSS_CODE];
        this.compactDateYyyymmddIndex = timestampComponentsOrder[TimestampComponentType.COMPACT_DATE_YYYYMMDD_CODE];
        this.epochSecondsIndex = timestampComponentsOrder[TimestampComponentType.EPOCH_SECONDS_CODE];
        this.monthIndex = timestampComponentsOrder[TimestampComponentType.MONTH_CODE];
        if (timeOnly == false && monthIndex < 0 && compactDateIndex < 0 && compactDateYyyymmddIndex < 0 && epochSecondsIndex < 0) {
            throw new IllegalArgumentException("Timestamp format must include a month component");
        }
        this.dayIndex = timestampComponentsOrder[TimestampComponentType.DAY_CODE];
        if (timeOnly == false && dayIndex < 0 && compactDateIndex < 0 && compactDateYyyymmddIndex < 0 && epochSecondsIndex < 0) {
            throw new IllegalArgumentException("Timestamp format must include a day component");
        }
        this.hourIndex = timestampComponentsOrder[TimestampComponentType.HOUR_CODE];
        if (hourIndex < 0 && compactTimeIndex < 0 && epochSecondsIndex < 0) {
            throw new IllegalArgumentException("Timestamp format must include an hour component");
        }
        this.amPmIndex = timestampComponentsOrder[TimestampComponentType.AM_PM_CODE];
        if (amPmIndex >= 0) {
            amPm = true;
        }
        this.minuteIndex = timestampComponentsOrder[TimestampComponentType.MINUTE_CODE];
        if (minuteIndex < 0 && compactTimeIndex < 0 && epochSecondsIndex < 0) {
            throw new IllegalArgumentException("Timestamp format must include a minute component");
        }
        this.secondIndex = timestampComponentsOrder[TimestampComponentType.SECOND_CODE];
        if (secondIndex < 0 && compactTimeIndex < 0 && epochSecondsIndex < 0) {
            throw new IllegalArgumentException("Timestamp format must include a second component");
        }
        this.millisecondIndex = timestampComponentsOrder[TimestampComponentType.MILLISECOND_CODE];
        this.microsecondIndex = timestampComponentsOrder[TimestampComponentType.MICROSECOND_CODE];
        this.nanosecondIndex = timestampComponentsOrder[TimestampComponentType.NANOSECOND_CODE];
        this.timezoneOffsetHoursIndex = timestampComponentsOrder[TimestampComponentType.TIMEZONE_OFFSET_HOURS_CODE];
        this.timezoneOffsetMinutesIndex = timestampComponentsOrder[TimestampComponentType.TIMEZONE_OFFSET_MINUTES_CODE];
        this.timezoneOffsetHoursAndMinutesIndex = timestampComponentsOrder[TimestampComponentType.TIMEZONE_OFFSET_HOURS_AND_MINUTES_CODE];

        this.dateTimeFormatter = amPm
            ? DateTimeFormatter.ofPattern(javaTimeFormat, Locale.US)
            : DateTimeFormatter.ofPattern(javaTimeFormat, Locale.ROOT);
    }

    public String getJavaTimeFormat() {
        return javaTimeFormat;
    }

    public int[] getTimestampComponentsOrder() {
        return timestampComponentsOrder;
    }

    /**
     * Computes the millisecond of the day of a time-only format (hour, minute, second and an optional fraction), reading the
     * components from {@code parsedComponents} starting at {@code firstComponentIndex}: a time token can follow other buffered
     * tokens, so unlike a timestamp token its components do not necessarily start at index 0. Sub-millisecond digits are truncated.
     *
     * @throws DateTimeException if a component is out of range
     */
    public int toMillisOfDay(long[] parsedComponents, int firstComponentIndex) {
        long hour = parsedComponents[firstComponentIndex + hourIndex];
        long minute = parsedComponents[firstComponentIndex + minuteIndex];
        long second = parsedComponents[firstComponentIndex + secondIndex];
        long millis;
        if (millisecondIndex >= 0) {
            millis = parsedComponents[firstComponentIndex + millisecondIndex];
        } else if (microsecondIndex >= 0) {
            millis = parsedComponents[firstComponentIndex + microsecondIndex] / 1000;
        } else if (nanosecondIndex >= 0) {
            millis = parsedComponents[firstComponentIndex + nanosecondIndex] / 1_000_000;
        } else {
            millis = 0;
        }
        if (hour < 0 || hour > 23 || minute < 0 || minute > 59 || second < 0 || second > 59 || millis < 0 || millis > 999) {
            throw new DateTimeException("Invalid time of day: " + hour + ":" + minute + ":" + second + "." + millis);
        }
        return (int) (((hour * 60 + minute) * 60 + second) * 1000 + millis);
    }

    public long toTimestamp(long[] parsedTimestampComponents) {
        if (epochSecondsIndex >= 0) {
            // seconds-since-epoch already IS the instant: milliseconds = seconds * 1000, no calendar arithmetic.
            // Any accompanying date (e.g. BGL/Thunderbird's trailing "YYYY.MM.DD") is deliberately ignored here.
            return parsedTimestampComponents[epochSecondsIndex] * 1000L;
        }
        // Calendar components are small by construction, so narrowing the (now long) values is safe.
        int year, month, day, hour, minute, second, nanos, timezoneOffset;
        if (compactDateIndex >= 0) {
            // compact date yymmdd in a single value: rightmost two digits = day, then month, then 2-digit year (20yy)
            int compactDate = (int) parsedTimestampComponents[compactDateIndex];
            day = compactDate % 100;
            compactDate /= 100;
            month = compactDate % 100;
            compactDate /= 100;
            year = 2000 + compactDate % 100;
        } else if (compactDateYyyymmddIndex >= 0) {
            // compact date yyyymmdd in a single value (e.g. HealthApp): day, then month, then the full 4-digit year
            int compactDate = (int) parsedTimestampComponents[compactDateYyyymmddIndex];
            day = compactDate % 100;
            compactDate /= 100;
            month = compactDate % 100;
            compactDate /= 100;
            year = compactDate;
        } else {
            year = yearIndex >= 0 ? (int) parsedTimestampComponents[yearIndex]
                : twoDigitYearIndex >= 0 ? 2000 + (int) parsedTimestampComponents[twoDigitYearIndex]
                : DEFAULT_YEAR_WHEN_ABSENT;
            month = (int) parsedTimestampComponents[monthIndex];
            day = (int) parsedTimestampComponents[dayIndex];
        }
        if (compactTimeIndex >= 0) {
            // compact time HHMMSS in a single value: rightmost two digits = second, then minute, then hour
            int compactTime = (int) parsedTimestampComponents[compactTimeIndex];
            second = compactTime % 100;
            compactTime /= 100;
            minute = compactTime % 100;
            compactTime /= 100;
            hour = compactTime % 100;
        } else {
            // date-only timestamps have no time components: default hour/minute/second to 0 (midnight)
            hour = hourIndex >= 0 ? (int) parsedTimestampComponents[hourIndex] : 0;
            // Handle AM/PM if present
            if (amPmIndex >= 0) {
                int amPmCode = (int) parsedTimestampComponents[amPmIndex];
                if (amPmCode == TimestampComponentType.AM_CODE && hour == 12) {
                    hour = 0; // 12 AM is midnight
                } else if (amPmCode == TimestampComponentType.PM_CODE && hour < 12) {
                    hour += 12; // Convert PM hour to 24-hour format
                }
            }
            minute = minuteIndex >= 0 ? (int) parsedTimestampComponents[minuteIndex] : 0;
            second = secondIndex >= 0 ? (int) parsedTimestampComponents[secondIndex] : 0;
        }
        if (millisecondIndex >= 0) {
            nanos = (int) parsedTimestampComponents[millisecondIndex] * 1_000_000;
        } else if (microsecondIndex >= 0) {
            nanos = (int) parsedTimestampComponents[microsecondIndex] * 1000;
        } else if (nanosecondIndex >= 0) {
            nanos = (int) parsedTimestampComponents[nanosecondIndex];
        } else {
            nanos = 0;
        }
        LocalDateTime localDateTime = LocalDateTime.of(year, month, day, hour, minute, second, nanos);
        // todo - properly compute timezone offset
        // timezoneOffset = parsedTimestampComponents[timestampComponentsOrder[TimestampComponentType.TIMEZONE_OFFSET_HOURS_CODE]];
        timezoneOffset = 0;
        // todo - probably better to use java.time.OffsetDateTime.of(int, int, int, int, int, int, int, java.time.ZoneOffset)
        // no need to cache the ZoneOffset, as it is already cached in ZoneOffset class
        // todo - is it possible to compute the timestamp without any allocation?
        return localDateTime.toInstant(java.time.ZoneOffset.ofTotalSeconds(timezoneOffset)).toEpochMilli();
    }

    public long parseTimestamp(String timestampString) {
        return parseTimestamp(dateTimeFormatter, timestampString);
    }

    public static long parseTimestamp(DateTimeFormatter dateTimeFormatter, String timestampString) {
        return dateTimeFormatter.parse(timestampString, LocalDateTime::from)
            // todo - handle timezone offset
            .toInstant(java.time.ZoneOffset.ofTotalSeconds(0))
            .toEpochMilli();
    }

    public String representAsString(long timestamp) {
        return representAsString(dateTimeFormatter, timestamp);
    }

    public static String representAsString(DateTimeFormatter dateTimeFormatter, long timestamp) {
        return Instant.ofEpochMilli(timestamp)
            // todo - handle timezone offset
            .atZone(java.time.ZoneOffset.ofTotalSeconds(0))
            .format(dateTimeFormatter);
    }
}
