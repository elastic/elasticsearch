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
 * Usage record for persistence.
 *
 *
 * @param type usage type
 * @param id deduplication id; prefixed with usage type by the REST usage api; otherwise the obligation of the producer to isolate / namespace
 * @param usageTimestamp usage timestamp
 * @param quantity metered quantity
 */
public record UsageRecord(String type, String id, Instant usageTimestamp, long quantity) {

    /** The longest id. Ids are ASCII: one byte per char. */
    public static final int MAX_ID_LENGTH = IndexRequest.MAX_DOCUMENT_ID_LENGTH_IN_BYTES;

    /** The longest type: a keyword term over Lucene's limit fails the document. Types are ASCII: one byte per char. */
    public static final int MAX_TYPE_LENGTH = IndexWriter.MAX_TERM_LENGTH;

    /** What makes a record unindexable. */
    public enum Violation {
        EMPTY_ID("id must not be empty"),
        ID_TOO_LONG("id must not exceed " + MAX_ID_LENGTH + " characters"),
        TYPE_TOO_LONG("type must not exceed " + MAX_TYPE_LENGTH + " characters");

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

    @Nullable
    public Violation violation() {
        assert isAscii(type, true) : "type must be printable ASCII";
        assert isAscii(id, false) : "id must be ASCII";
        if (id.isEmpty()) {
            return Violation.EMPTY_ID;
        }
        if (type.length() > MAX_TYPE_LENGTH) {
            return Violation.TYPE_TOO_LONG;
        }
        if (id.length() > MAX_ID_LENGTH) {
            return Violation.ID_TOO_LONG;
        }
        return null;
    }

    /**
     * @param printableOnly {@code 0x20} to {@code 0x7E} only if true, otherwise any ASCII including control characters
     */
    static boolean isAscii(String value, boolean printableOnly) {
        return value.chars().allMatch(c -> printableOnly ? c >= 0x20 && c <= 0x7E : c <= 0x7F);
    }
}
