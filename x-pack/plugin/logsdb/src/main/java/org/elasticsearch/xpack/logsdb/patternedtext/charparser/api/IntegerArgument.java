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
 * Represents an integer argument extracted from a text message.
 */
public final class IntegerArgument implements Argument<Long> {
    private final int startPosition;
    private final int length;
    private final long value;
    private final Sign sign;

    // for encoding
    private final byte[] integerBytes = new byte[8];
    private final Base64.Encoder encoder = Base64.getEncoder().withoutPadding();

    public IntegerArgument(int startPosition, int length, long value) {
        this(startPosition, length, value, null);
    }

    public IntegerArgument(int startPosition, int length, long value, Sign sign) {
        this.startPosition = startPosition;
        this.length = length;
        this.value = value;
        this.sign = sign;
    }

    /**
     * NOTE: this method is boxing the long value into a Long object.
     * @return the value as a Long object
     */
    @Override
    public Long value() {
        return value;
    }

    @Override
    public EncodingType type() {
        return EncodingType.INTEGER;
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
        ByteUtils.writeLongLE(value, integerBytes, 0);
        return encoder.encodeToString(integerBytes);
    }

    public Sign sign() {
        return sign;
    }
}
