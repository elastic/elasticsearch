/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.telemetry;

import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.expression.UnresolvedNamePattern;
import org.elasticsearch.xpack.esql.plan.logical.FillNull;

import java.util.EnumSet;
import java.util.Set;

/**
 * Finer-grained FILLNULL usage, surfaced by the usage API under the {@code fillnull.} prefix next to the coarse
 * {@code features.fillnull} counter that only records whether a query used the command at all. These counters answer how
 * FILLNULL is used in practice - which target form, which kind of fill value, and how often the
 * {@code esql.query.max_fillnull_fields} cap rejects a query - to inform the GA defaults and limits.
 * <p>
 * The target form must be read from the <b>pre-analysis</b> plan: analysis resolves both a name and a pattern to plain
 * attributes, so by the time {@link FillNull} is verified an {@code ON a*} is no longer distinguishable from {@code ON a}.
 */
public enum FillNullMetric {
    /** {@code ON *} was present, sweeping up every user column. */
    TARGET_ALL_COLUMNS("target.all_columns"),
    /** The target list named a wildcard pattern, such as {@code ON a*}. */
    TARGET_PATTERN("target.pattern"),
    /** The target list named columns explicitly, such as {@code ON a, b}. */
    TARGET_NAMES("target.names"),
    /** {@code DEFAULT}: fill with a type-appropriate default, represented as a null fill value. */
    VALUE_DEFAULT("value.default"),
    /** An explicit {@code NULL}: leave nulls unchanged. */
    VALUE_NULL("value.null"),
    /** A literal fill value, such as {@code FILLNULL 0}. */
    VALUE_LITERAL("value.literal"),
    /** A query the {@code esql.query.max_fillnull_fields} cap rejected because it would fill too many columns. */
    REJECTED("rejected");

    private final String label;

    FillNullMetric(String label) {
        this.label = label;
    }

    /** The suffix this metric occupies under the {@code fillnull.} prefix, e.g. {@code target.all_columns}. */
    public String label() {
        return label;
    }

    /**
     * The target-form and fill-value buckets a single {@link FillNull} command falls into, read from its pre-analysis node.
     * A command can fall into several target buckets at once, e.g. {@code ON *, a*, b} yields all three. Always contributes
     * exactly one value bucket. {@link #REJECTED} is never returned here: it is counted at the cap check, on queries that
     * fail verification rather than record usage.
     */
    public static Set<FillNullMetric> usageOf(FillNull fillNull) {
        Set<FillNullMetric> metrics = EnumSet.noneOf(FillNullMetric.class);
        if (fillNull.allColumns()) {
            metrics.add(TARGET_ALL_COLUMNS);
        }
        for (NamedExpression target : fillNull.targetFields()) {
            metrics.add(target instanceof UnresolvedNamePattern ? TARGET_PATTERN : TARGET_NAMES);
        }
        metrics.add(valueBucket(fillNull));
        return metrics;
    }

    private static FillNullMetric valueBucket(FillNull fillNull) {
        if (fillNull.fillValue() == null) {
            return VALUE_DEFAULT;
        }
        return fillNull.isExplicitNullFill() ? VALUE_NULL : VALUE_LITERAL;
    }
}
