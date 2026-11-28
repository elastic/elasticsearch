/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.logical;

import org.elasticsearch.compute.data.BlockUtils;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeMap;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.expression.MultivalueLiteralWithNulls;
import org.elasticsearch.xpack.esql.optimizer.LogicalOptimizerContext;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.Row;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalSupplier;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;

import java.util.ArrayList;
import java.util.List;

public final class ReplaceRowAsLocalRelation extends OptimizerRules.ParameterizedOptimizerRule<Row, LogicalOptimizerContext> {
    public ReplaceRowAsLocalRelation() {
        super(OptimizerRules.TransformDirection.DOWN);
    }

    @Override
    protected LogicalPlan rule(Row row, LogicalOptimizerContext context) {
        var fields = row.fields();

        // fold all fields (including shadowed ones) keyed by attribute identity (NameId).
        // ReferenceAttributes are resolved against already-folded values instead of calling fold() directly.
        // A field holding a multivalue literal with null elements cannot be folded, since a Java list never carries a null
        // element. It, and every field after it, are evaluated instead, by an EVAL over the folded ones: EVAL keeps ROW's
        // left-to-right semantics. Every other ROW folds exactly as before.
        AttributeMap.Builder<Object> builder = AttributeMap.builder(fields.size());
        AttributeMap<Object> folded = builder.build();
        int firstEvaluated = fields.size();
        for (int i = 0; i < fields.size(); i++) {
            Alias f = fields.get(i);
            Expression child = f.child();
            if (child.anyMatch(MultivalueLiteralWithNulls.class::isInstance)) {
                firstEvaluated = i;
                break;
            }
            if (child instanceof ReferenceAttribute ref) {
                builder.put(f.toAttribute(), folded.get(ref));
            } else {
                builder.put(f.toAttribute(), child.fold(context.foldCtx()));
            }
        }
        if (firstEvaluated < fields.size()) {
            // With nothing to fold, the relation is still one row, for the EVAL to fill.
            LogicalPlan relation = firstEvaluated == 0
                ? new LocalRelation(row.source(), List.of(), LocalSupplier.of(new Page(1)))
                : rule(new Row(row.source(), fields.subList(0, firstEvaluated)), context);
            // Eval's output merges the relation's with its own fields, last name wins, exactly as Row's output does.
            return new Eval(row.source(), relation, fields.subList(firstEvaluated, fields.size()));
        }

        // collect values aligned with deduplicated output
        var output = row.output();
        List<Object> values = new ArrayList<>(output.size());
        for (Attribute attr : output) {
            values.add(folded.get(attr));
        }

        var blocks = BlockUtils.fromListRow(PlannerUtils.NON_BREAKING_BLOCK_FACTORY, values);
        return new LocalRelation(row.source(), output, LocalSupplier.of(blocks.length == 0 ? new Page(0) : new Page(blocks)));
    }
}
