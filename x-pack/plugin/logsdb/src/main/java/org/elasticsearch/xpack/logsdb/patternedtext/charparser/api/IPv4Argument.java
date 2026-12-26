/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.logsdb.patternedtext.charparser.api;

import org.elasticsearch.xpack.logsdb.patternedtext.charparser.common.EncodingType;

/**
 * Represents an IPv4 address argument extracted from a text message.
 * <p>
 * The value is a byte array of the four octets of the IPv4 address.
 */
public final class IPv4Argument extends ByteEncodedArgument {

    /**
     * @param octets          a buffer of parsed values holding the four octets in consecutive slots
     * @param firstOctetIndex the slot of the first octet; the address may sit anywhere in the buffer
     */
    public IPv4Argument(int startPosition, int length, long[] octets, int firstOctetIndex) {
        super(startPosition, length, 4);
        for (int i = 0; i < 4; i++) {
            long octet = octets[firstOctetIndex + i];
            if (octet < 0 || octet > 255) {
                throw new IllegalArgumentException("Each octet of an IPv4 address must be between 0 and 255.");
            }
            encodedBytes[i] = (byte) octet;
        }
    }

    @Override
    public EncodingType type() {
        return EncodingType.IPV4;
    }
}
