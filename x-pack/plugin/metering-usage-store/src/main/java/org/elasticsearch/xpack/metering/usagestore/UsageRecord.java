/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.metering.usagestore;

import org.apache.lucene.index.IndexWriter;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.core.Nullable;

import java.time.Instant;
import java.util.Objects;

/**
 * How much ({@code quantity}) of what ({@code type}) was used when. The {@code id} makes a resend idempotent.
 * Records of internal callers are trusted, except for {@link #violation()}.
 */
public record UsageRecord(String type, String id, Instant usageTimestamp, long quantity) {

    /** The longest document id, including the type prefix of {@link #documentId()}. Ids are ASCII: one byte per char. */
    public static final int MAX_DOCUMENT_ID_LENGTH = IndexRequest.MAX_DOCUMENT_ID_LENGTH_IN_BYTES;

    /** The longest type: a keyword term over Lucene's limit fails the document. Types are ASCII: one byte per char. */
    public static final int MAX_TYPE_LENGTH = IndexWriter.MAX_TERM_LENGTH;

    /** What makes a record unindexable. */
    public enum Violation {
        EMPTY_ID("id must not be empty"),
        ID_TOO_LONG("id must not exceed " + MAX_DOCUMENT_ID_LENGTH + " characters including its type prefix"),
        TYPE_TOO_LONG("type must not exceed " + MAX_TYPE_LENGTH + " characters"),
        INVALID_ID("id must only contain printable ASCII characters"),
        INVALID_TYPE("type must only contain printable ASCII characters other than [:]");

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
     * The id, prefixed with {@code <type>:} unless it already is. Records are deduplicated per type: the prefix is enforced on
     * every id. A producer that is inconsistent about its ids, such as {@code abc} and {@code <type>:abc} for different records,
     * gets them deduplicated; keeping ids unique is the producer's obligation.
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
        if (type.length() > MAX_TYPE_LENGTH) {
            return Violation.TYPE_TOO_LONG;
        }
        if ((hasTypePrefix() ? id.length() : type.length() + 1 + id.length()) > MAX_DOCUMENT_ID_LENGTH) {
            return Violation.ID_TOO_LONG;
        }
        if (isPrintableAscii(id) == false) {
            return Violation.INVALID_ID;
        }
        // a type without ':' makes the prefix of every document id its type, so types never share ids
        if (isPrintableAscii(type) == false || type.indexOf(':') >= 0) {
            return Violation.INVALID_TYPE;
        }
        return null;
    }

    /** Rules out control characters, and any id that Lucene would encode the same as another (lone surrogates as U+FFFD). */
    private static boolean isPrintableAscii(String value) {
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (c < 0x20 || c > 0x7E) {
                return false;
            }
        }
        return true;
    }

    private boolean hasTypePrefix() {
        return id.length() > type.length() && id.startsWith(type) && id.charAt(type.length()) == ':';
    }
}
