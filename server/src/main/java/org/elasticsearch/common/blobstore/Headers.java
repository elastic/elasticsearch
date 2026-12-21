/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.common.blobstore;

public final class Headers {
    /// Calculates the size of an HTTP response using the content range header.
    /// Content range values are validated to match `expectedStart` and/or `expectedEnd`
    /// if corresponding parameters have positive values.
    /// Use negative values to skip the validation.
    /// Does not accept `null` values.
    public static long getResponseLengthFromContentRange(String contentRangeHeader, long expectedStart, long expectedEnd) {
        if (contentRangeHeader == null) {
            throw new IllegalArgumentException("Content-Range header value is null");
        }
        if (contentRangeHeader.startsWith("bytes ") == false) {
            throw new IllegalArgumentException(
                "unexpected Content-range header [" + contentRangeHeader + "], should have started with [bytes ]"
            );
        }
        final var hyphenPos = contentRangeHeader.indexOf('-');
        if (hyphenPos == -1) {
            throw new IllegalArgumentException("could not parse Content-range header [" + contentRangeHeader + "], missing hyphen");
        }
        final var slashPos = contentRangeHeader.indexOf('/');
        if (slashPos == -1) {
            throw new IllegalArgumentException("could not parse Content-range header [" + contentRangeHeader + "], missing slash");
        }

        final var rangeStart = Long.parseLong(contentRangeHeader, "bytes ".length(), hyphenPos, 10);
        final var rangeEnd = Long.parseLong(contentRangeHeader, hyphenPos + 1, slashPos, 10);
        if (rangeEnd < rangeStart) {
            throw new IllegalArgumentException("invalid Content-range header [" + contentRangeHeader + "]");
        }
        if (expectedStart >= 0 && rangeStart != expectedStart) {
            throw new IllegalArgumentException(
                "unexpected Content-range header [" + contentRangeHeader + "], should have started at " + expectedStart
            );
        }
        if (expectedEnd >= 0 && rangeEnd > expectedEnd) {
            throw new IllegalArgumentException(
                "unexpected Content-range header [" + contentRangeHeader + "], should have ended no later than " + expectedEnd
            );
        }
        return rangeEnd - rangeStart + 1L;
    }
}
