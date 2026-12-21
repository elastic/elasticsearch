/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.common.blobstore;

import org.elasticsearch.common.Strings;
import org.elasticsearch.test.ESTestCase;

import java.util.function.BiConsumer;

import static org.elasticsearch.common.blobstore.Headers.getResponseLengthFromContentRange;

public class HeadersTests extends ESTestCase {
    public void testGetResponseLengthFromContentRange() {
        int start = between(0, 100);
        int length = between(1, 100);
        // Content-Range is inclusive on both sides.
        int end = start + length - 1;

        assertEquals(length, getResponseLengthFromContentRange("bytes " + start + "-" + end + "/*", start, end));
        assertEquals(length, getResponseLengthFromContentRange("bytes " + start + "-" + end + "/*", -1, -1));
        assertEquals(length, getResponseLengthFromContentRange("bytes " + start + "-" + end + "/*", -1, end));
        assertEquals(length, getResponseLengthFromContentRange("bytes " + start + "-" + end + "/*", start, -1));

        final var validLength = between(1, length);
        assertEquals(validLength, getResponseLengthFromContentRange("bytes " + start + "-" + (start + validLength - 1) + "/*", start, end));

        final BiConsumer<String, String> failureMessageAsserter = (contentRangeHeader, expectedMessage) -> assertEquals(
            expectedMessage,
            expectThrows(IllegalArgumentException.class, () -> getResponseLengthFromContentRange(contentRangeHeader, start, end))
                .getMessage()
        );

        failureMessageAsserter.accept("invalid", "unexpected Content-range header [invalid], should have started with [bytes ]");
        failureMessageAsserter.accept("bytes invalid", "could not parse Content-range header [bytes invalid], missing hyphen");
        failureMessageAsserter.accept("bytes 0-1", "could not parse Content-range header [bytes 0-1], missing slash");

        final var badStartPos = randomValueOtherThan(start, () -> between(0, 100));
        final var badStartHeader = Strings.format("bytes %d-%d/*", badStartPos, between(badStartPos, 200));
        failureMessageAsserter.accept(
            badStartHeader,
            "unexpected Content-range header [" + badStartHeader + "], should have started at " + start
        );

        final var badEndPos = between(start + length + 1, 201);
        final var badEndHeader = Strings.format("bytes %d-%d/*", start, badEndPos);
        failureMessageAsserter.accept(
            badEndHeader,
            "unexpected Content-range header [" + badEndHeader + "], should have ended no later than " + (start + length - 1)
        );
    }
}
