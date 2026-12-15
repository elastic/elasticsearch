/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.logical;

import org.elasticsearch.xpack.esql.approximation.ApproximationPlan;
import org.elasticsearch.xpack.esql.approximation.ApproximationSettings;
import org.elasticsearch.xpack.esql.approximation.ApproximationVerifier;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.optimizer.LogicalOptimizerContext;
import org.elasticsearch.xpack.esql.plan.QuerySettings;
import org.elasticsearch.xpack.esql.plan.logical.Into;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.rule.ParameterizedRule;

/**
 * If query approximation is enabled, this rule substitutes the original plan
 * with an approximation plan.
 */
public final class SubstituteApproximationPlan extends ParameterizedRule<LogicalPlan, LogicalPlan, LogicalOptimizerContext> {

    @Override
    public LogicalPlan apply(LogicalPlan logicalPlan, LogicalOptimizerContext context) {
        if (ApproximationSettings.isOn(QuerySettings.APPROXIMATION.get(context.configuration().resolvedSettings())) == false) {
            // Approximation is not enabled
            return logicalPlan;
        } else {
            LogicalPlan approximated = ApproximationVerifier.approximated(logicalPlan);
            ApproximationVerifier.QueryProperties queryProperties = ApproximationVerifier.verifyPlan(
                approximated,
                context.minimumVersion()
            );
            if (queryProperties == null) {
                // Plan is not suitable for approximation
                return logicalPlan;
            }
            // Returns an approximation plan with placeholders for the sample probabilities.
            // This placeholder will be replaced after executing the corresponding subplans.
            LogicalPlan approximationPlan = ApproximationPlan.get(
                approximated,
                queryProperties,
                QuerySettings.APPROXIMATION.get(context.configuration().resolvedSettings())
            );
            if (logicalPlan instanceof Into into && approximated != logicalPlan) {
                // INTO writes the columns of the query, which its destination was checked against, and not the confidence intervals
                // that approximation adds to them.
                return into.replaceChild(new Project(Source.EMPTY, approximationPlan, approximated.output()));
            }
            return approximationPlan;
        }
    }
}
