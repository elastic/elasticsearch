/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.expression.Attribute;

import java.util.List;
import java.util.function.Consumer;

/**
 * Context for a single {@link RangeAwareFormatReader#readRange} call. Bundles the per-split
 * parameters and carries an opaque file-level context for cross-split state (e.g. cached
 * parsed footer metadata).
 */
public final class RangeReadContext {
    private final List<String> projectedColumns;
    private final int batchSize;
    private final long rangeStart;
    private final long rangeEnd;
    private final List<Attribute> resolvedAttributes;
    private final ErrorPolicy errorPolicy;
    /** See {@link #informationalWarningSink()}. */
    @Nullable
    private final Consumer<String> informationalWarningSink;
    /**
     * Remaining row budget for this split ({@link FormatReader#NO_LIMIT} when unbounded).
     * Threaded from the producer so range-aware readers can clip prefetch the same way
     * whole-file {@link FormatReadContext#rowLimit()} already does.
     */
    private final int rowLimit;
    /**
     * Per-read error budget shared between the columnar reader and {@code SchemaAdaptingIterator}.
     * {@code null} when the split's error policy is not {@code SKIP_ROW}.
     */
    @Nullable
    private final SharedErrorBudget sharedErrorBudget;
    /**
     * Per-operator counter struct. {@code null} when the caller does not participate in
     * instrumentation (tests, benchmarks, planning-time reads).
     */
    @Nullable
    private final FormatReadCounters readCounters;
    /** Inclusive row index inside the one row group this byte range selects, or {@code -1} for the whole group. */
    private final long rowWindowStart;
    /** Exclusive row index inside that group, or {@code -1} for the whole group. */
    private final long rowWindowEnd;
    /**
     * Opaque file-level context, single-writer/single-reader, carried by the owning producer across successive readRange calls.
     */
    @Nullable
    private Object fileContext;

    public RangeReadContext(
        List<String> projectedColumns,
        int batchSize,
        long rangeStart,
        long rangeEnd,
        List<Attribute> resolvedAttributes,
        ErrorPolicy errorPolicy
    ) {
        this(projectedColumns, batchSize, rangeStart, rangeEnd, resolvedAttributes, errorPolicy, null);
    }

    /**
     * As the above, plus {@code informationalWarningSink} — see {@link #informationalWarningSink()}.
     * Kept as a separate constructor so the many existing callers (tests, benchmarks) that don't
     * care about relaying warnings off this thread are unaffected.
     */
    public RangeReadContext(
        List<String> projectedColumns,
        int batchSize,
        long rangeStart,
        long rangeEnd,
        List<Attribute> resolvedAttributes,
        ErrorPolicy errorPolicy,
        @Nullable Consumer<String> informationalWarningSink
    ) {
        this(
            projectedColumns,
            batchSize,
            rangeStart,
            rangeEnd,
            resolvedAttributes,
            errorPolicy,
            informationalWarningSink,
            FormatReader.NO_LIMIT
        );
    }

    /**
     * As the above, plus {@code rowLimit} — remaining rows this split may emit.
     * {@link FormatReader#NO_LIMIT} keeps the historical unbounded behavior.
     */
    public RangeReadContext(
        List<String> projectedColumns,
        int batchSize,
        long rangeStart,
        long rangeEnd,
        List<Attribute> resolvedAttributes,
        ErrorPolicy errorPolicy,
        @Nullable Consumer<String> informationalWarningSink,
        int rowLimit
    ) {
        this(projectedColumns, batchSize, rangeStart, rangeEnd, resolvedAttributes, errorPolicy, informationalWarningSink, rowLimit, null);
    }

    /**
     * As the above, plus {@code sharedErrorBudget} — per-read budget shared with the adapter.
     * {@code null} when the error policy is not {@code SKIP_ROW}.
     */
    public RangeReadContext(
        List<String> projectedColumns,
        int batchSize,
        long rangeStart,
        long rangeEnd,
        List<Attribute> resolvedAttributes,
        ErrorPolicy errorPolicy,
        @Nullable Consumer<String> informationalWarningSink,
        int rowLimit,
        @Nullable SharedErrorBudget sharedErrorBudget
    ) {
        this(
            projectedColumns,
            batchSize,
            rangeStart,
            rangeEnd,
            resolvedAttributes,
            errorPolicy,
            informationalWarningSink,
            rowLimit,
            sharedErrorBudget,
            null
        );
    }

    /**
     * As the above, plus {@code readCounters} — per-operator counter struct.
     * {@code null} when the caller does not participate in instrumentation.
     */
    public RangeReadContext(
        List<String> projectedColumns,
        int batchSize,
        long rangeStart,
        long rangeEnd,
        List<Attribute> resolvedAttributes,
        ErrorPolicy errorPolicy,
        @Nullable Consumer<String> informationalWarningSink,
        int rowLimit,
        @Nullable SharedErrorBudget sharedErrorBudget,
        @Nullable FormatReadCounters readCounters
    ) {
        this(
            projectedColumns,
            batchSize,
            rangeStart,
            rangeEnd,
            resolvedAttributes,
            errorPolicy,
            informationalWarningSink,
            rowLimit,
            sharedErrorBudget,
            readCounters,
            -1,
            -1
        );
    }

    /**
     * As the above, plus a row window {@code [rowWindowStart, rowWindowEnd)} inside the one row group the byte
     * range selects. Both {@code -1}, or an empty window, means the whole group.
     */
    public RangeReadContext(
        List<String> projectedColumns,
        int batchSize,
        long rangeStart,
        long rangeEnd,
        List<Attribute> resolvedAttributes,
        ErrorPolicy errorPolicy,
        @Nullable Consumer<String> informationalWarningSink,
        int rowLimit,
        @Nullable SharedErrorBudget sharedErrorBudget,
        @Nullable FormatReadCounters readCounters,
        long rowWindowStart,
        long rowWindowEnd
    ) {
        this.projectedColumns = projectedColumns;
        this.batchSize = batchSize;
        this.rangeStart = rangeStart;
        this.rangeEnd = rangeEnd;
        this.resolvedAttributes = resolvedAttributes;
        this.errorPolicy = errorPolicy;
        this.informationalWarningSink = informationalWarningSink;
        this.rowLimit = rowLimit;
        this.sharedErrorBudget = sharedErrorBudget;
        this.readCounters = readCounters;
        if (rowWindowStart < 0 || rowWindowEnd <= rowWindowStart) {
            this.rowWindowStart = -1;
            this.rowWindowEnd = -1;
        } else {
            this.rowWindowStart = rowWindowStart;
            this.rowWindowEnd = rowWindowEnd;
        }
    }

    /** A copy that reads {@code [startInclusive, endExclusive)} of the single row group in this byte range. */
    public RangeReadContext withRowWindow(long startInclusive, long endExclusive) {
        RangeReadContext copy = new RangeReadContext(
            projectedColumns,
            batchSize,
            rangeStart,
            rangeEnd,
            resolvedAttributes,
            errorPolicy,
            informationalWarningSink,
            rowLimit,
            sharedErrorBudget,
            readCounters,
            startInclusive,
            endExclusive
        );
        copy.fileContext = fileContext;
        return copy;
    }

    public List<String> projectedColumns() {
        return projectedColumns;
    }

    public int batchSize() {
        return batchSize;
    }

    public long rangeStart() {
        return rangeStart;
    }

    public long rangeEnd() {
        return rangeEnd;
    }

    public List<Attribute> resolvedAttributes() {
        return resolvedAttributes;
    }

    public ErrorPolicy errorPolicy() {
        return errorPolicy;
    }

    /**
     * Optional relay for client-visible lenient-policy warnings (see {@code SkipWarnings}) raised
     * while reading this range. {@code null} disables sink-only informational warnings;
     * {@code SkipWarnings}-based paths use their legacy direct
     * {@link org.elasticsearch.common.logging.HeaderWarning} fallback on the invoking thread. This is
     * retained for standalone tests and benchmarks. Driver-associated production reads must provide an explicit
     * structured or buffered sink; merely running on the driver thread does not make direct headers part
     * of ES|QL's structured warning transport. See {@link FormatReadContext#informationalWarningSink()}
     * for the non-range-read counterpart.
     */
    @Nullable
    public Consumer<String> informationalWarningSink() {
        return informationalWarningSink;
    }

    public int rowLimit() {
        return rowLimit;
    }

    /** Inclusive row index of the window inside the selected row group, or {@code -1} when the split is the whole group. */
    public long rowWindowStart() {
        return rowWindowStart;
    }

    /** Exclusive row index of the window, or {@code -1} when the split is the whole group. */
    public long rowWindowEnd() {
        return rowWindowEnd;
    }

    @Nullable
    public SharedErrorBudget sharedErrorBudget() {
        return sharedErrorBudget;
    }

    /**
     * Per-operator counter struct for format-specific instrumentation, or {@code null} when the
     * caller does not participate in instrumentation (tests, benchmarks, planning-time reads).
     */
    @Nullable
    public FormatReadCounters readCounters() {
        return readCounters;
    }

    @Nullable
    public Object fileContext() {
        return fileContext;
    }

    public void setFileContext(@Nullable Object fileContext) {
        this.fileContext = fileContext;
    }
}
