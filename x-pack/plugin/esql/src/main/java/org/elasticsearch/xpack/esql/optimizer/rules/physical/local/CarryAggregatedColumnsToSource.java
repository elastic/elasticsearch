/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.physical.local;

import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.optimizer.LocalPhysicalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.PhysicalOptimizerRules;
import org.elasticsearch.xpack.esql.plan.physical.AggregateExec;
import org.elasticsearch.xpack.esql.plan.physical.EsQueryExec;
import org.elasticsearch.xpack.esql.plan.physical.FieldExtractExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.TimeSeriesAggregateExec;

import java.util.ArrayList;
import java.util.List;

/**
 * An aggregation that reads fields extracted from a source evaluating a residual filter, and groups only by attributes, has the
 * source load those fields itself, for the docs that pass, and emit them, so the aggregation sits directly on the source. This
 * changes nothing about what is read; it moves the read into the batch the source already works on, which lets the source feed the
 * aggregation without emitting rows. It applies only when the source can load every extracted field the way an extraction would;
 * otherwise the extraction stays. A source evaluates a residual filter only when the {@code source_pass} pragma is on, so no further
 * check is needed.
 */
public final class CarryAggregatedColumnsToSource extends PhysicalOptimizerRules.ParameterizedOptimizerRule<
    AggregateExec,
    LocalPhysicalOptimizerContext> {
    @Override
    protected PhysicalPlan rule(AggregateExec aggregate, LocalPhysicalOptimizerContext context) {
        if (aggregate instanceof TimeSeriesAggregateExec
            || aggregate.getMode().isInputPartial()
            || aggregate.groupings().stream().allMatch(Attribute.class::isInstance) == false) {
            return aggregate;
        }
        if (aggregate.child() instanceof FieldExtractExec extract
            && extract.child() instanceof EsQueryExec source
            && source.residualFilter() != null
            && canCarryAll(extract)) {
            List<FieldAttribute> carried = new ArrayList<>(source.carriedColumns());
            for (Attribute attribute : extract.attributesToExtract()) {
                carried.add((FieldAttribute) attribute);
            }
            return aggregate.replaceChild(source.withCarriedColumns(carried));
        }
        return aggregate;
    }

    private static boolean canCarryAll(FieldExtractExec extract) {
        for (Attribute attribute : extract.attributesToExtract()) {
            if (attribute instanceof FieldAttribute field
                && PushResidualToSourcePass.loadable(field)
                && extract.fieldExtractPreference(attribute) == MappedFieldType.FieldExtractPreference.NONE) {
                continue;
            }
            return false;
        }
        return true;
    }
}
