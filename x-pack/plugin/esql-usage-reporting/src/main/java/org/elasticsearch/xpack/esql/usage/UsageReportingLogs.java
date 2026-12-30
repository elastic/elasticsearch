/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.usage;

import java.time.Instant;
import java.util.List;

/**
 * The format of the log lines that alerts are built on. A rule matches these lines, and a change to their text breaks a rule: the
 * tests assert the exact text.
 * A line is {@code usage-reporting <event>:} followed by {@code name="value"} fields, always the same fields in the same order
 * for an event. Values never contain a double quote or a line break, and never a query or data of the customer: only ids, types,
 * numbers and the error text of the Usage API. The line is plain text on purpose: logs are often shipped as a logger and a
 * message only, so a rule matches the logger and this text, never a structured field.
 * <p>
 * Events and their levels, and what each supports (see the README):
 * <ul>
 * <li>{@link #RECORDS_DROPPED} and {@link #USAGE_LOST}, ERROR: usage that will never be reported, one line per event with a count;</li>
 * <li>{@link #REFUSAL_STARTED}, {@link #BATCH_HELD}, {@link #REPORTING_FAILING}, WARN, each once per change, and their INFO ends
 * {@link #REFUSAL_CLEARED}, {@link #BATCH_HELD_CLEARED}, {@link #REPORTING_RECOVERED};</li>
 * <li>{@link #CYCLE_ERROR}, WARN, and {@link #SCHEDULE_FAILED}, {@link #IDENTITY_INCOMPLETE}, {@link #INACTIVE}, ERROR;</li>
 * <li>{@link #SINK_SELECTED}, INFO, once at startup; {@link #NO_SINK}, WARN;</li>
 * <li>{@link #SUMMARY}, INFO, once an hour: its absence is the sign of a node that does not report.</li>
 * </ul>
 */
final class UsageReportingLogs {

    static final String PREFIX = "usage-reporting ";

    static final String RECORDS_DROPPED = "records-dropped";
    static final String USAGE_LOST = "usage-lost";
    static final String REFUSAL_STARTED = "refusal-started";
    static final String REFUSAL_CLEARED = "refusal-cleared";
    static final String BATCH_HELD = "batch-held";
    static final String BATCH_HELD_CLEARED = "batch-held-cleared";
    static final String REPORTING_FAILING = "reporting-failing";
    static final String REPORTING_RECOVERED = "reporting-recovered";
    static final String CYCLE_ERROR = "cycle-error";
    static final String SCHEDULE_FAILED = "schedule-failed";
    static final String IDENTITY_INCOMPLETE = "identity-incomplete";
    static final String INACTIVE = "inactive";
    static final String SINK_SELECTED = "sink-selected";
    static final String NO_SINK = "no-sink";
    static final String SUMMARY = "summary";

    /** A value is cut here: the text of an exception or of an answer is not bounded. */
    static final int MAX_VALUE_CHARS = 2000;
    /** How many ids a line names; the count says how many there were. */
    static final int MAX_IDS = 10;
    /** Whole cycles that fail in a row before {@link #REPORTING_FAILING} is logged. */
    static final int FAILING_CYCLES = 3;

    private UsageReportingLogs() {}

    /** {@code usage-reporting <event>: name="value" name="value"...}; {@code fields} alternate names and values. */
    static String line(String event, Object... fields) {
        assert fields.length % 2 == 0 : "fields are pairs of a name and a value";
        StringBuilder line = new StringBuilder(PREFIX).append(event).append(':');
        for (int i = 0; i < fields.length; i += 2) {
            line.append(' ').append(fields[i]).append("=\"").append(clean(valueOf(fields[i + 1]))).append('"');
        }
        return line.toString();
    }

    /**
     * The line of a loss: {@code deployment}, {@code type}, {@code reason}, how many {@code records}, their {@code quantity_ms}, the
     * {@code window} they cover and their {@code ids}, then a {@code detail}. Many records that are lost together make one line.
     */
    static String loss(
        String event,
        String deployment,
        String type,
        String reason,
        long records,
        long quantityMillis,
        String window,
        List<String> ids,
        String detail
    ) {
        return line(
            event,
            "deployment",
            deployment,
            "type",
            type,
            "reason",
            reason,
            "records",
            records,
            "quantity_ms",
            quantityMillis,
            "window",
            window,
            "ids",
            ids(ids),
            "detail",
            detail
        );
    }

    /** {@code start/end} in ISO-8601, or {@code n/a} when the loss has no window of its own. */
    static String window(Instant start, Instant end) {
        return start + "/" + end;
    }

    static final String NO_WINDOW = "n/a";

    /**
     * The window the records cover: from the earliest start to the latest end, or {@link #NO_WINDOW} for no record. The timestamp of a
     * record is the end of its window, so the start is one report period before it (the real window of a short or late drain differs,
     * see {@code period_start} in the metadata of the record).
     */
    static String windowOf(List<UsageRecord> records) {
        Instant start = null;
        Instant end = null;
        for (UsageRecord record : records) {
            Instant recordStart = record.usageTimestamp().minusSeconds(record.periodSeconds());
            start = start == null || recordStart.isBefore(start) ? recordStart : start;
            end = end == null || record.usageTimestamp().isAfter(end) ? record.usageTimestamp() : end;
        }
        return start == null ? NO_WINDOW : window(start, end);
    }

    /** The first {@link #MAX_IDS} ids, and how many more there were. */
    static String ids(List<String> ids) {
        if (ids.isEmpty()) {
            return "none";
        }
        String shown = String.join(",", ids.subList(0, Math.min(MAX_IDS, ids.size())));
        return ids.size() > MAX_IDS ? shown + ",+" + (ids.size() - MAX_IDS) + " more" : shown;
    }

    /** A value that is not known is {@code unknown}, so that a field is never empty or {@code null}. */
    private static String valueOf(Object value) {
        String text = String.valueOf(value);
        return value == null || text.isBlank() ? "unknown" : text;
    }

    /** A value must not break the format: no double quote (it becomes a single quote), no line break. */
    private static String clean(String value) {
        StringBuilder clean = new StringBuilder(Math.min(value.length(), MAX_VALUE_CHARS));
        // No quote, no line break or other control character, and nothing that looks like the start of another line.
        for (int i = 0; i < Math.min(value.length(), MAX_VALUE_CHARS); i++) {
            char c = value.charAt(i);
            clean.append(c == '"' ? '\'' : Character.isISOControl(c) || c == '\u2028' || c == '\u2029' ? ' ' : c);
        }
        String text = clean.toString().replace(PREFIX, "usage-reporting_");
        return value.length() > MAX_VALUE_CHARS ? text + "..." : text;
    }
}
