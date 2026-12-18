/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.logsdb.patternedtext.charparser.api;

import org.elasticsearch.common.util.ByteUtils;
import org.elasticsearch.xpack.logsdb.patternedtext.charparser.common.EncodingType;

import java.util.UUID;

/**
 * Represents a UUID argument extracted from a text message.
 * <p>
 * The value is a byte array of the 16 bytes of the UUID.
 */
public final class UUIDArgument extends ByteEncodedArgument {

    public UUIDArgument(String s, int startPosition, int length) {
        super(startPosition, length, 16);
        if (length == 36) {
            // UUID in standard format (e.g., "123e4567-e89b-12d3-a456-426614174000")
            UUID uuid = UUID.fromString(s.substring(startPosition, startPosition + length));
            ByteUtils.writeLongLE(uuid.getMostSignificantBits(), encodedBytes, 0);
            ByteUtils.writeLongLE(uuid.getLeastSignificantBits(), encodedBytes, 8);
        } else if (length == 32) {
            // UUID in compact format (e.g., "123e4567e89b12d3a456426614174000"): the same 128 bits without the dashes
            ByteUtils.writeLongLE(Long.parseUnsignedLong(s, startPosition, startPosition + 16, 16), encodedBytes, 0);
            ByteUtils.writeLongLE(Long.parseUnsignedLong(s, startPosition + 16, startPosition + 32, 16), encodedBytes, 8);
        } else {
            throw new IllegalArgumentException("A UUID must be 36 characters (standard) or 32 characters (compact), got " + length);
        }
    }

    @Override
    public EncodingType type() {
        return EncodingType.UUID;
    }
}
