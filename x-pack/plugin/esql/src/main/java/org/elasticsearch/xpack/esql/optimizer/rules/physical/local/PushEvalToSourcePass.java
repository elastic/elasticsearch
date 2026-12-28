/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.physical.local;

import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.expression.function.blockloader.BlockLoaderExpression;
import org.elasticsearch.xpack.esql.expression.function.fulltext.FullTextFunction;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.optimizer.LocalPhysicalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.PhysicalOptimizerRules;
import org.elasticsearch.xpack.esql.plan.physical.EsQueryExec;
import org.elasticsearch.xpack.esql.plan.physical.EvalExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;

import java.util.ArrayList;
import java.util.List;

/**
 * Moves an {@code EVAL} that sits directly on a source into it, which then runs a pass: it computes the aliases for the docs its
 * query matches and its residual filter, if it has one, keeps, from the columns it has loaded for them, and emits them after the
 * carried columns. The {@code EVAL} stops being a separate operator and the fields only it reads are read by the source, once,
 * instead of being extracted after it.
 * <p>
 * The contract is narrow. The {@code EVAL} must be directly above the source, the source must be one that can run a pass (see
 * {@link PushResidualToSourcePass#canRunPass}), and every alias must read only plain fields the source can load. An alias that
 * reads another alias, a metadata field or a field the source cannot load keeps the whole {@code EVAL} in the plan, as does an
 * expression that field extraction would turn into a block loader function. This rule runs before a limit is pushed into the
 * source, and a source that can run a pass holds no limit or sort, so the columns are computed for every doc the source emits. An
 * {@code EVAL} reaches this rule only when a {@code STATS} or a {@code TOP N} follows it: otherwise the optimizer places it above
 * the {@code LIMIT}, on the coordinator.
 */
public final class PushEvalToSourcePass extends PhysicalOptimizerRules.ParameterizedOptimizerRule<EvalExec, LocalPhysicalOptimizerContext> {
    @Override
    protected PhysicalPlan rule(EvalExec eval, LocalPhysicalOptimizerContext context) {
        if (context.configuration().pragmas().sourcePass() == false) {
            return eval;
        }
        if (eval.child() instanceof EsQueryExec source && canTake(source, eval)) {
            List<Alias> computed = new ArrayList<>(source.computedColumns());
            computed.addAll(eval.fields());
            return source.withComputedColumns(computed);
        }
        return eval;
    }

    private static boolean canTake(EsQueryExec source, EvalExec eval) {
        if (PushResidualToSourcePass.canRunPass(source) == false) {
            return false;
        }
        for (Alias alias : eval.fields()) {
            if (canCompute(alias) == false) {
                return false;
            }
        }
        return true;
    }

    private static boolean canCompute(Alias alias) {
        Expression expression = alias.child();
        if (expression.anyMatch(e -> e instanceof FullTextFunction || e instanceof NestedPredicate || e instanceof BlockLoaderExpression)) {
            return false;
        }
        ElementType type = PlannerUtils.toElementType(alias.dataType());
        if (type == ElementType.NULL || type == ElementType.DOC || type == ElementType.COMPOSITE || type == ElementType.UNKNOWN) {
            return false;
        }
        for (Attribute attribute : expression.references()) {
            if (attribute instanceof FieldAttribute field) {
                if (PushResidualToSourcePass.loadable(field) == false) {
                    return false;
                }
            } else {
                return false;
            }
        }
        return true;
    }
}
