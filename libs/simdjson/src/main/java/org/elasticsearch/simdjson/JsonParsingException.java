/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.simdjson;

/**
 * A document that could not be parsed, with the {@link Reason} why, so that a caller can tell a document no JSON parser
 * accepts from one a more lenient parser might.
 */
public class JsonParsingException extends RuntimeException {

    public enum Reason {
        /** The document is not valid JSON. */
        MALFORMED,
        /** The document may contain a comment where JSON allows none. */
        COMMENT,
        /** The document starts with a UTF-8 byte order mark. */
        BYTE_ORDER_MARK,
        /** Objects and arrays are nested deeper than the parser allows. */
        MAX_DEPTH_EXCEEDED,
        /** The document handler could not take a value of the document. */
        HANDLER_DECLINED
    }

    private final Reason reason;

    public JsonParsingException(String message) {
        this(Reason.MALFORMED, message);
    }

    public JsonParsingException(String message, Throwable throwable) {
        super(message, throwable);
        this.reason = Reason.MALFORMED;
    }

    public JsonParsingException(Reason reason, String message) {
        super(message);
        this.reason = reason;
    }

    public Reason reason() {
        return reason;
    }
}
