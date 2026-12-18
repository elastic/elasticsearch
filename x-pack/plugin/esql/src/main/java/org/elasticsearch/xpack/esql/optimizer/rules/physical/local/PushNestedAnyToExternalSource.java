/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.physical.local;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.datasources.PhysicalNames;
import org.elasticsearch.xpack.esql.datasources.spi.ErrorPolicy;
import org.elasticsearch.xpack.esql.datasources.spi.FilterPushdownSupport;
import org.elasticsearch.xpack.esql.datasources.spi.FilterPushdownSupport.Pushability;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.NestedFilter;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.DatasetNestedPredicate;
import org.elasticsearch.xpack.esql.expression.predicate.Predicates;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Not;
import org.elasticsearch.xpack.esql.optimizer.LocalPhysicalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.PhysicalOptimizerRules;
import org.elasticsearch.xpack.esql.plan.physical.ExternalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.FilterExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;

import java.util.ArrayList;
import java.util.List;

import static org.elasticsearch.xpack.esql.expression.predicate.Predicates.splitAnd;

/**
 * Moves a dataset's {@code NESTED_ANY} from the filter above its scan into the scan, where a reader drops the file rows it
 * rejects:
 * <pre>
 * FilterExec[NESTED_ANY(items, ...) AND id &gt; 3]         FilterExec[id &gt; 3]
 * \_ExternalSourceExec[id, total]                 -&gt;     \_ExternalSourceExec[id, total][nested=items]
 * </pre>
 * Only a predicate the reader takes exactly moves, which the format answers through {@link FilterPushdownSupport#canPush}. Nothing
 * above the scan evaluates a moved predicate, and an index's evaluator reads child documents that a file does not have. A
 * predicate that does not move stays where it is, and the plan verifier fails the plan.
 * <p>
 * This runs after every other rule of the local physical optimizer, so each of them sees an ordinary filter over the scan. The
 * limit, top-n and statistics rules decline a scan that a filter sits above, and none needs to know about the predicate.
 */
public class PushNestedAnyToExternalSource extends PhysicalOptimizerRules.ParameterizedOptimizerRule<
    FilterExec,
    LocalPhysicalOptimizerContext> {

    @Override
    protected PhysicalPlan rule(FilterExec filter, LocalPhysicalOptimizerContext ctx) {
        return filter.child() instanceof ExternalSourceExec scan ? move(filter, scan, ctx) : filter;
    }

    private static PhysicalPlan move(FilterExec filter, ExternalSourceExec scan, LocalPhysicalOptimizerContext ctx) {
        FormatReader reader = PushFiltersToSource.resolveFormatReader(scan.sourceType(), ctx);
        FilterPushdownSupport support = reader == null ? null : reader.filterPushdownSupport();
        if (support == null || dropsRowsOnCoercionFailure(reader, scan)) {
            return filter;
        }
        List<NestedFilter> nested = new ArrayList<>(scan.nestedFilters());
        List<Expression> kept = new ArrayList<>();
        for (Expression conjunct : splitAnd(filter.condition())) {
            NestedFilter moved = takenBy(scan, support, conjunct);
            if (moved == null) {
                kept.add(conjunct);
            } else {
                nested.add(moved);
            }
        }
        if (nested.size() == scan.nestedFilters().size()) {
            return filter;
        }
        ExternalSourceExec moving = scan.withNestedFilters(nested);
        return kept.isEmpty() ? moving : new FilterExec(filter.source(), moving, Predicates.combineAnd(kept));
    }

    /**
     * A reader that cannot honour {@code skip_row} on its filtered decode path would keep a row that a coercion failure drops.
     * {@link PushFiltersToSource} withholds a pushdown for the same reason.
     */
    private static boolean dropsRowsOnCoercionFailure(FormatReader reader, ExternalSourceExec scan) {
        return reader.dropsRowsUnderPushedFilter() == false
            && scan.declaredReadSpec().dropsRowsOnCoercionFailure(ErrorPolicy.forReader(scan.config(), reader));
    }

    /**
     * A filter on the scan drops file rows. A list that sits in an expanded column, or below it, belongs to each expanded row
     * instead, and nothing above the scan would apply the predicate there.
     */
    private static boolean isOverAFileList(ExternalSourceExec scan, DatasetNestedPredicate predicate) {
        String nameInFile = PhysicalNames.translate(predicate.path(), scan.declaredReadSpec().renames());
        return scan.isBelowExpandedColumns(predicate.path()) == false
            && scan.expandedColumns().stream().noneMatch(column -> column.name().equals(nameInFile));
    }

    @Nullable
    private static NestedFilter takenBy(ExternalSourceExec scan, FilterPushdownSupport support, Expression conjunct) {
        boolean negated = conjunct instanceof Not;
        Expression inner = negated ? ((Not) conjunct).field() : conjunct;
        if (inner instanceof DatasetNestedPredicate predicate
            && isOverAFileList(scan, predicate)
            && support.canPush(conjunct) == Pushability.YES) {
            return NestedFilter.of(predicate, negated);
        }
        return null;
    }
}
