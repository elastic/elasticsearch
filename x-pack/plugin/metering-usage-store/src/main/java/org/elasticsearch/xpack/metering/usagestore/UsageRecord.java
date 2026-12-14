/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.metering.usagestore;

import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.util.UnicodeUtil;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.core.Nullable;

import java.time.Instant;
import java.util.Objects;

/**
 * How much ({@code quantity}) of what ({@code type}) was used when. The {@code id} makes a resend idempotent.
 * Records of internal callers are trusted, except for {@link #violation()}.
 */
public record UsageRecord(String type, String id, Instant usageTimestamp, long quantity) {

    /** The longest document id, in UTF-8 bytes, including the type prefix of {@link #documentId()}. */
    public static final int MAX_DOCUMENT_ID_BYTES = IndexRequest.MAX_DOCUMENT_ID_LENGTH_IN_BYTES;

    /** The longest type, in UTF-8 bytes: a keyword term over Lucene's limit fails the document. */
    public static final int MAX_TYPE_BYTES = IndexWriter.MAX_TERM_LENGTH;

    /** What makes a record unindexable. */
    public enum Violation {
        EMPTY_ID("id must not be empty"),
        ID_TOO_LONG("id must not exceed " + MAX_DOCUMENT_ID_BYTES + " bytes including its type prefix"),
        TYPE_TOO_LONG("type must not exceed " + MAX_TYPE_BYTES + " bytes");

        private final String description;

        Violation(String description) {
            this.description = description;
        }

        public String description() {
            return description;
        }
    }

    public UsageRecord {
        Objects.requireNonNull(type, "type");
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(usageTimestamp, "usageTimestamp");
    }

    /**
     * The id, prefixed with {@code <type>:} unless it already is. The prefix only gives each type its own deduplication namespace.
     */
    public String documentId() {
        return hasTypePrefix() ? id : type + ":" + id;
    }

    /**
     * @return the first reason the record can't be indexed, or {@code null} if it can
     */
    @Nullable
    public Violation violation() {
        if (id.isEmpty()) {
            return Violation.EMPTY_ID;
        }
        if (exceedsUtf8Bytes(type, MAX_TYPE_BYTES)) {
            return Violation.TYPE_TOO_LONG;
        }
        if (hasTypePrefix() ? exceedsUtf8Bytes(id, MAX_DOCUMENT_ID_BYTES) : exceedsUtf8Bytes(type, id, MAX_DOCUMENT_ID_BYTES - 1)) {
            return Violation.ID_TOO_LONG;
        }
        return null;
    }

    private boolean hasTypePrefix() {
        return id.length() > type.length() && id.startsWith(type) && id.charAt(type.length()) == ':';
    }

    /** A char takes 1 to 3 UTF-8 bytes, so the exact length is only measured close to the limit, without encoding. */
    private static boolean exceedsUtf8Bytes(String value, int maxBytes) {
        int chars = value.length();
        return chars > maxBytes / 3 && (chars > maxBytes || utf8Length(value) > maxBytes);
    }

    private static boolean exceedsUtf8Bytes(String first, String second, int maxBytes) {
        int chars = first.length() + second.length();
        return chars > maxBytes / 3 && (chars > maxBytes || utf8Length(first) + utf8Length(second) > maxBytes);
    }

    /** As Lucene encodes it: a lone surrogate counts 3 bytes, more than {@code DocWriteRequest#validateDocIdLength} counts. */
    private static int utf8Length(String value) {
        return UnicodeUtil.calcUTF16toUTF8Length(value, 0, value.length());
    }
}
