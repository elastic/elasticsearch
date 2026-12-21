/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.logical;

import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.plan.logical.FillNull;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.rule.Rule;
import org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter;

import java.util.ArrayList;
import java.util.List;
import java.util.StringJoiner;

import static org.elasticsearch.common.logging.HeaderWarning.addWarning;

/**
 * Reports, as a response-header warning, every targeted column that {@code FILLNULL} left unchanged.
 * <p>
 * {@code FILLNULL} never fails over a column it cannot fill - not for a type mismatch, a value out of range for the
 * column, a string that will not parse into a boolean / date / ip / version, a {@code null}-typed column, nor a type that has no
 * default under {@code DEFAULT}. The outcome no longer depends on how the column was selected: naming a column, matching
 * it with a pattern and sweeping it up with {@code *} all leave it unchanged and warn. The column keeps whatever it had,
 * null or not.
 * <p>
 * A bounded summary rather than one warning per column: it lists at most {@link #MAX_FIELDS_IN_WARNING} names and then
 * reports how many of how many are shown. {@code DEFAULT} can emit two such summaries, because a column no default fills
 * but an explicit value could, and a column no value can fill, need different advice; every other form emits one.
 * <p>
 * The one silent form is an explicit {@code NULL} value, which means "do not fill": nothing is unexpectedly left
 * unchanged, so there is nothing to report.
 * <p>
 * This runs before {@link SubstituteFillNull} in {@code LogicalPlanOptimizer.substitutions()} because that
 * substitution rewrites the {@link FillNull} node away.
 */
public final class WarnUnfillableFillNull extends Rule<LogicalPlan, LogicalPlan> {

    public static final int MAX_FIELDS_IN_WARNING = 10;

    @Override
    public LogicalPlan apply(LogicalPlan plan) {
        plan.forEachDown(FillNull.class, WarnUnfillableFillNull::warn);
        return plan;
    }

    private static void warn(FillNull fillNull) {
        // An explicit NULL is a deliberate no-op, so nothing was unexpectedly left unchanged.
        if (fillNull.isExplicitNullFill()) {
            return;
        }
        Source source = fillNull.source();
        int line = source.source().getLineNumber();
        int column = source.source().getColumnNumber();

        // A multi-valued value (only reachable through a list-valued ?param) fills nothing at all. Reported on its own:
        // listing every targeted column would bury the actual problem, which is the value rather than the columns.
        List<?> multiValued = fillNull.multiValuedFill();
        if (multiValued != null) {
            addWarning(
                "Line {}:{}: [FILLNULL] fill value must be a single value, found [{}] values; no columns were filled",
                line,
                column,
                multiValued.size()
            );
            return;
        }

        List<Attribute> unfillable = fillNull.unfillableTargets();
        if (unfillable.isEmpty()) {
            return;
        }
        if (fillNull.fillValue() == null) {
            // DEFAULT. A type with no default splits in two: datetime, date_nanos, ip and version take an explicit value even
            // though they have no default, so the advice to pass one fits them. The rest - unsupported and null-typed columns,
            // spatial types, ranges, histograms, counters and aggregate_metric_double - no value can fill, so that advice would
            // mislead. Reported in two warnings so each column is paired with advice that applies to it.
            List<Attribute> acceptsValue = new ArrayList<>();
            List<Attribute> fillableByNoValue = new ArrayList<>();
            for (Attribute attr : unfillable) {
                if (EsqlDataTypeConverter.isStringImplicitlyCastableTo(attr.dataType())) {
                    acceptsValue.add(attr);
                } else {
                    fillableByNoValue.add(attr);
                }
            }
            if (acceptsValue.isEmpty() == false) {
                addWarning(
                    "Line {}:{}: [FILLNULL] the following fields have no default fill value for their type and were left "
                        + "unchanged: [{}]; provide an explicit value{}",
                    line,
                    column,
                    names(acceptsValue),
                    suffix(acceptsValue)
                );
            }
            if (fillableByNoValue.isEmpty() == false) {
                addWarning(
                    "Line {}:{}: [FILLNULL] the following fields cannot be filled with any value and were left unchanged: [{}]{}",
                    line,
                    column,
                    names(fillableByNoValue),
                    suffix(fillableByNoValue)
                );
            }
        } else {
            addWarning(
                "Line {}:{}: [FILLNULL] the fill value could not be applied to the following fields, which were left "
                    + "unchanged: [{}]{}",
                line,
                column,
                names(unfillable),
                suffix(unfillable)
            );
        }
    }

    /** The first {@link #MAX_FIELDS_IN_WARNING} column names, comma-separated. */
    private static String names(List<Attribute> fields) {
        int shown = Math.min(fields.size(), MAX_FIELDS_IN_WARNING);
        StringJoiner names = new StringJoiner(", ");
        for (int i = 0; i < shown; i++) {
            names.add(fields.get(i).name());
        }
        return names.toString();
    }

    /** The "only the first N of M fields are shown" note when the list was truncated, otherwise empty. */
    private static String suffix(List<Attribute> fields) {
        return fields.size() > MAX_FIELDS_IN_WARNING
            ? "; only the first " + MAX_FIELDS_IN_WARNING + " of " + fields.size() + " fields are shown"
            : "";
    }
}
