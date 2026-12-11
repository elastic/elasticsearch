/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.physical;

import org.elasticsearch.compute.data.DocVector;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.EsqlIllegalArgumentException;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.aggregate.PackDimsAgg;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;

import java.util.HashSet;
import java.util.List;
import java.util.Set;

public interface EstimatesRowSize {
    static PhysicalPlan estimateRowSize(int extraRowSize, PhysicalPlan plan) {
        EstimatesRowSize.State state = new EstimatesRowSize.State();
        state.maxEstimatedRowSize = state.estimatedRowSize = extraRowSize;
        state.plan = plan;
        return plan.transformDown(exec -> {
            if (exec instanceof EstimatesRowSize r) {
                return r.estimateRowSize(state);
            }
            return exec;
        });
    }

    /**
     * Estimate the number of bytes that'll be loaded per position before
     * the stream of pages is consumed.
     */
    PhysicalPlan estimateRowSize(State state);

    final class State {
        /**
         * Estimated size of rows added by later operations.
         */
        private int estimatedRowSize;

        /**
         * Max value that {@link #estimatedRowSize} has had since the last
         * call to {@link #consumeAllFields}.
         */
        private int maxEstimatedRowSize;

        /**
         * Distinct {@code _doc} source attributes whose {@link DocVector} will sort and cache
         * document ids for downstream extractions. Each distinct {@code _doc} retained on a page
         * incurs its own {@link DocVector#SHARD_SEGMENT_DOC_MAP_PER_ROW_OVERHEAD}.
         */
        private final Set<NameId> sortedDocSources = new HashSet<>();

        /**
         * Fallback flag when an operation requests sorted doc ids without a specific source attribute.
         */
        private boolean needsSortedDocIds;

        private PhysicalPlan plan;

        private int size(Expression expr, boolean countTextFieldAsKeyword) {
            if (plan != null && expr.dataType() == DataType.SOURCE && Alias.unwrap(expr) instanceof NamedExpression named) {
                for (PackDimsExec packDims : plan.collect(PackDimsExec.class)) {
                    if (packDims.packed().id().equals(named.id())) {
                        return packDims.estimateRowSize();
                    }
                }
                // a key packed by an aggregate (PACKDIMSAGG) and read downstream, e.g. grouped by again: size it by what it packs,
                // not as a whole _source
                for (AggregateExec aggregate : plan.collect(AggregateExec.class)) {
                    for (NamedExpression output : aggregate.aggregates()) {
                        if (output instanceof Alias alias
                            && alias.id().equals(named.id())
                            && alias.child() instanceof PackDimsAgg packDims) {
                            return packDims.estimateRowSize();
                        }
                    }
                }
            }
            if (Alias.unwrap(expr) instanceof PackDimsAgg packDims) {
                return packDims.estimateRowSize();
            } else {
                DataType dataType = expr.dataType();
                if (countTextFieldAsKeyword && dataType == DataType.TEXT) {
                    dataType = DataType.KEYWORD;
                }
                return EstimatesRowSize.estimateSize(dataType);
            }
        }

        /**
         * Model an operator that has a fixed overhead.
         */
        public void add(boolean needsSortedDocIds, int bytes) {
            estimatedRowSize += bytes;
            maxEstimatedRowSize = Math.max(estimatedRowSize, maxEstimatedRowSize);
            this.needsSortedDocIds |= needsSortedDocIds;
        }

        /**
         * Model an operator that adds fields.
         */
        public void add(boolean needsSortedDocIds, List<? extends Expression> expressions) {
            for (Expression e : expressions) {
                estimatedRowSize += size(e, false);
            }
            maxEstimatedRowSize = Math.max(estimatedRowSize, maxEstimatedRowSize);
            this.needsSortedDocIds |= needsSortedDocIds;
        }

        /**
         * Model an operator that adds fields extracted from {@code sortedDocSource}.
         */
        public void add(@Nullable Attribute sortedDocSource, List<? extends Expression> expressions) {
            add(sortedDocSource == null, expressions);
            if (sortedDocSource != null) {
                sortedDocSources.add(sortedDocSource.id());
            }
        }

        /**
         * Similar to {@link #add(boolean, List)} but count text fields as keyword field.
         * This allows pipeline with Enrich, LookupJoin to avoiding generate many smaller pages,
         * which have significant overhead per page.
         */
        public void add(boolean needsSortedDocIds, List<? extends Expression> expressions, boolean countTextFieldAsKeyword) {
            for (var expr : expressions) {
                estimatedRowSize += size(expr, countTextFieldAsKeyword);
            }
            maxEstimatedRowSize = Math.max(estimatedRowSize, maxEstimatedRowSize);
            this.needsSortedDocIds |= needsSortedDocIds;
        }

        /**
         * Model an operator that consumes all fields.
         * @return the number of bytes added to pages emitted by the operator
         *         being modeled
         */
        public int consumeAllFields(boolean producesUnsortedDocIds) {
            int size = maxEstimatedRowSize;
            if (producesUnsortedDocIds) {
                int sortedDocCount = sortedDocSources.isEmpty() ? (needsSortedDocIds ? 1 : 0) : sortedDocSources.size();
                size += sortedDocCount * DocVector.SHARD_SEGMENT_DOC_MAP_PER_ROW_OVERHEAD;
            }
            estimatedRowSize = maxEstimatedRowSize = 0;
            needsSortedDocIds = false;
            sortedDocSources.clear();
            return size;
        }

        @Override
        public String toString() {
            return "State{"
                + "estimatedRowSize="
                + estimatedRowSize
                + ", maxEstimatedRowSize="
                + maxEstimatedRowSize
                + ", needsSortedDocIds="
                + needsSortedDocIds
                + '}';
        }
    }

    static int estimateSize(DataType dataType) {
        ElementType elementType = PlannerUtils.toElementType(dataType);
        if (elementType == ElementType.UNKNOWN) {
            throw new EsqlIllegalArgumentException("[unknown] can't be the result of field extraction");
        }
        return dataType.estimatedSize();
    }
}
