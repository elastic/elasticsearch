/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.logical;

import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.UnsupportedAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.plan.logical.FillNull;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.rule.Rule;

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
 * A {@code *} also sweeps up {@link UnsupportedAttribute} columns, which no value can fill. They are reported as columns the fill
 * value could not be applied to, unless they are {@link UnsupportedAttribute#isAlwaysNull() always null}; see
 * {@link FillNull#unfillableTargets}.
 * <p>
 * A <em>single</em> summary warning listing the columns, whatever the target form, so the response headers stay bounded and the
 * shape is predictable. The one exception is {@code DEFAULT}: its advice to provide an explicit value does not hold for an
 * unsupported column, so those columns are listed in a second warning. Each lists at most {@link #MAX_FIELDS_IN_WARNING} names and
 * then reports how many of how many are shown.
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
        List<Attribute> withoutDefault = new ArrayList<>();
        List<Attribute> notApplied = new ArrayList<>();
        for (Attribute attr : unfillable) {
            // DEFAULT: a type without a default calls for an explicit value, which does not help an unsupported column.
            if (fillNull.fillValue() == null && attr instanceof UnsupportedAttribute == false) {
                withoutDefault.add(attr);
            } else {
                notApplied.add(attr);
            }
        }
        if (withoutDefault.isEmpty() == false) {
            addWarning(
                "Line {}:{}: [FILLNULL] the following fields have no default fill value for their type and were left "
                    + "unchanged: [{}]; provide an explicit value{}",
                line,
                column,
                names(withoutDefault),
                shownSuffix(withoutDefault)
            );
        }
        if (notApplied.isEmpty() == false) {
            addWarning(
                "Line {}:{}: [FILLNULL] the fill value could not be applied to the following fields, which were left "
                    + "unchanged: [{}]{}",
                line,
                column,
                names(notApplied),
                shownSuffix(notApplied)
            );
        }
    }

    private static String names(List<? extends Attribute> columns) {
        StringJoiner names = new StringJoiner(", ");
        for (int i = 0; i < Math.min(columns.size(), MAX_FIELDS_IN_WARNING); i++) {
            names.add(columns.get(i).name());
        }
        return names.toString();
    }

    private static String shownSuffix(List<? extends Attribute> columns) {
        return columns.size() > MAX_FIELDS_IN_WARNING
            ? "; only the first " + MAX_FIELDS_IN_WARNING + " of " + columns.size() + " fields are shown"
            : "";
    }
}
