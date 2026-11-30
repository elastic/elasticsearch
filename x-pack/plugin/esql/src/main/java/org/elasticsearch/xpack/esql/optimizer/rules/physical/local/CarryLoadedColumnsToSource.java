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
import org.elasticsearch.xpack.esql.plan.physical.EsQueryExec;
import org.elasticsearch.xpack.esql.plan.physical.FieldExtractExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;

import java.util.List;

/**
 * A source that runs a pass has already loaded the fields its residual filter and its computed columns read, for the docs that
 * pass. Where the plan then extracts one of those fields for its output, the source emits the column it loaded and the extraction no
 * longer loads it again. Only the fields that the extraction would load the way the pass did move, and an extraction left with nothing
 * to load goes away.
 */
public final class CarryLoadedColumnsToSource extends PhysicalOptimizerRules.ParameterizedOptimizerRule<
    FieldExtractExec,
    LocalPhysicalOptimizerContext> {
    @Override
    protected PhysicalPlan rule(FieldExtractExec extract, LocalPhysicalOptimizerContext context) {
        if (extract.child() instanceof EsQueryExec source && source.runsPass()) {
            List<FieldAttribute> carried = extract.attributesToExtract()
                .stream()
                .filter(attribute -> carries(extract, source, attribute))
                .map(FieldAttribute.class::cast)
                .toList();
            if (carried.isEmpty() == false) {
                EsQueryExec withColumns = source.withCarriedColumns(carried);
                List<Attribute> remaining = extract.attributesToExtract().stream().filter(a -> carried.contains(a) == false).toList();
                if (remaining.isEmpty()) {
                    return withColumns;
                }
                return ((FieldExtractExec) extract.replaceChild(withColumns)).withAttributesToExtract(remaining);
            }
        }
        return extract;
    }

    private static boolean readByAComputedColumn(EsQueryExec source, Attribute attribute) {
        return source.computedColumns().stream().anyMatch(computed -> computed.child().references().contains(attribute));
    }

    private static boolean carries(FieldExtractExec extract, EsQueryExec source, Attribute attribute) {
        return attribute instanceof FieldAttribute
            && ((source.residualFilter() != null && source.residualFilter().references().contains(attribute))
                || readByAComputedColumn(source, attribute))
            && extract.fieldExtractPreference(attribute) == MappedFieldType.FieldExtractPreference.NONE;
    }
}
