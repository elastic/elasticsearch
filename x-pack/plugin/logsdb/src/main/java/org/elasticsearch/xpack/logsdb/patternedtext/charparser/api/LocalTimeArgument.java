/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.logsdb.patternedtext.charparser.api;

import org.elasticsearch.common.util.ByteUtils;
import org.elasticsearch.xpack.logsdb.patternedtext.charparser.common.EncodingType;

import java.util.Base64;

/**
 * A time of day without a date (e.g. {@code 17:41:44,747}), extracted from a text message.
 * <p>
 * The value is the millisecond of the day; sub-millisecond digits are truncated. It also holds the format of the time as a string.
 * A time that is part of a full date-time is a {@link Timestamp} instead.
 */
public final class LocalTimeArgument implements Argument<Integer> {
    private final int startPosition;
    private final int length;
    private final int millisOfDay;
    private final String format;

    private final byte[] millisBytes = new byte[4];
    private final Base64.Encoder encoder = Base64.getEncoder().withoutPadding();

    public LocalTimeArgument(int startPosition, int length, int millisOfDay, String format) {
        this.startPosition = startPosition;
        this.length = length;
        this.millisOfDay = millisOfDay;
        this.format = format;
    }

    public int getMillisOfDay() {
        return millisOfDay;
    }

    public String getFormat() {
        return format;
    }

    /**
     * NOTE: this method is boxing the int value into an Integer object.
     * @return the millisecond of the day as an Integer object
     */
    @Override
    public Integer value() {
        return millisOfDay;
    }

    @Override
    public EncodingType type() {
        return EncodingType.LOCAL_TIME;
    }

    @Override
    public int startPosition() {
        return startPosition;
    }

    @Override
    public int length() {
        return length;
    }

    @Override
    public String encode() {
        ByteUtils.writeIntLE(millisOfDay, millisBytes, 0);
        return encoder.encodeToString(millisBytes);
    }

    @Override
    public String toString() {
        return "LocalTime{" + "millisOfDay=" + millisOfDay + ", format='" + format + '\'' + '}';
    }
}
