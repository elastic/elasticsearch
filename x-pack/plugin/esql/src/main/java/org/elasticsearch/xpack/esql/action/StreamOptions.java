/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor;

import java.util.List;
import java.util.Locale;

/**
 * How a {@code POST /_query/stream} response is bounded and stored: the body fields {@code store}, {@code max_rows}
 * and {@code max_bytes}. A limit of {@code -1} means no limit.
 *
 * @param store    where the response is kept; only {@link Store#NONE} is supported for now
 * @param maxRows  end the response after this many rows, or {@code -1}
 * @param maxBytes end the response after about this many bytes, checked between rows, or {@code -1}
 */
record StreamOptions(Store store, long maxRows, long maxBytes) {

    /** The values of the {@code store} body field. */
    enum Store {
        /** No pages stored. */
        NONE,
        /** Only pages that are not consumed immediately are stored. */
        OVERFLOW,
        /** All pages are stored. */
        ALL;

        private static final List<Store> STORE_MODES = EsqlStreamResultsIndexDescriptor.FEATURE_FLAG.isEnabled()
            ? List.of(values())
            : List.of(NONE);

        static Store fromString(String value) {
            for (Store store : STORE_MODES) {
                if (store.toString().equals(value)) {
                    return store;
                }
            }
            throw new IllegalArgumentException("[store] must be one of " + STORE_MODES + ", got [" + value + "]");
        }

        @Override
        public String toString() {
            return name().toLowerCase(Locale.ROOT);
        }
    }

    static final long NO_LIMIT = -1;

    /** No limits: the whole result is sent. */
    static final StreamOptions NONE = new StreamOptions(Store.NONE, NO_LIMIT, NO_LIMIT);

    boolean hasRowLimit() {
        return maxRows != NO_LIMIT;
    }

    boolean hasByteLimit() {
        return maxBytes != NO_LIMIT;
    }

    /**
     * Whether a response that has written {@code rows} rows and {@code bytes} bytes so far must end now. The first row
     * of a response is always written, whatever {@code max_bytes} is, so a response with a byte limit always makes progress.
     */
    boolean reached(long rows, long bytes) {
        if (rowLimitReached(rows)) {
            return true;
        }
        return hasByteLimit() && rows > 0 && bytes >= maxBytes;
    }

    /**
     * Whether {@code rows} rows fill {@code max_rows}. When {@link #reached} is true, this tells which limit it was: the row
     * limit if this is true, otherwise the byte limit. If both are reached, it is the row limit.
     */
    boolean rowLimitReached(long rows) {
        return hasRowLimit() && rows >= maxRows;
    }

    /** Collects the raw body values while parsing, then validates them together in {@link #build()}. */
    static final class Builder {
        // null means the field was not in the body; this keeps a user-supplied -1 distinguishable from "unset"
        private Store store;
        private Long maxRows;
        private Long maxBytes;

        void store(Store store) {
            this.store = store;
        }

        void maxRows(long maxRows) {
            this.maxRows = maxRows;
        }

        void maxBytes(long maxBytes) {
            this.maxBytes = maxBytes;
        }

        StreamOptions build() {
            Store parsedStore = store == null ? Store.NONE : store;
            if (maxRows != null && maxRows < 0) {
                throw new IllegalArgumentException("[max_rows] must be greater than or equal to 0, got [" + maxRows + "]");
            }
            if (maxBytes != null && maxBytes <= 0) {
                throw new IllegalArgumentException("[max_bytes] must be greater than 0, got [" + maxBytes + "]");
            }
            if (parsedStore == Store.NONE && maxRows == null && maxBytes == null) {
                return NONE;
            }
            return new StreamOptions(parsedStore, maxRows == null ? NO_LIMIT : maxRows, maxBytes == null ? NO_LIMIT : maxBytes);
        }
    }
}
