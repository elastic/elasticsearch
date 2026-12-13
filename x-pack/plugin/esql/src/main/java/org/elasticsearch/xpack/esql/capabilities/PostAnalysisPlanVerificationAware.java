/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.capabilities;

import org.elasticsearch.index.analysis.AnalysisRegistry;
import org.elasticsearch.xpack.esql.common.Failures;
import org.elasticsearch.xpack.esql.expression.function.grouping.GroupingFunction;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;

import java.util.function.BiConsumer;
import java.util.function.Consumer;

/**
 * Interface implemented by expressions or plans that require validation after query plan analysis,
 * when the indices and references have been resolved, but before the plan is transformed further by optimizations.
 * The interface is similar to {@link PostAnalysisVerificationAware}, but focused on the tree structure, oftentimes covering semantic
 * checks. Generally, whenever one needs to check the plan structure leading to a certain node, which is the node of interest, this node's
 * class needs to implement this interface. Otherwise it may implement {@link PostAnalysisVerificationAware}, as more convenient.
 */
public interface PostAnalysisPlanVerificationAware {

    /**
     * Allows the implementer to return a consumer that will perform self-validation in the context of the tree structure the implementer
     * is part of. This usually involves checking the type and configuration of the children or that of the parent.
     * <p>
     * It is often more useful to perform the checks as extended as it makes sense, over stopping at the first failure. This will allow the
     * author to progress faster to a correct query.
     * </p>
     * <p>
     *     Example: a {@link GroupingFunction} instance, which models a function to group documents to aggregate over, can only be used in
     *     the context of the STATS command, modeled by the {@link Aggregate} class. This is how this verification is performed:
     *     <pre>
     *     {@code
     *      @Override
     *      public BiConsumer<LogicalPlan, Failures> postAnalysisPlanVerification() {
     *          return (p, failures) -> {
     *              if (p instanceof Aggregate == false) {
     *                  p.forEachExpression(
     *                      GroupingFunction.class,
     *                      gf -> failures.add(fail(gf, "cannot use grouping function [{}] outside of a STATS command", gf.sourceText()))
     *                  );
     *              }
     *          };
     *      }
     *     }
     *     </pre>
     *
     * @return a consumer that will receive a tree to check and an accumulator of failures found during inspection.
     */
    BiConsumer<LogicalPlan, Failures> postAnalysisPlanVerification();

    /**
     * Overload that also exposes the node-level {@link AnalysisRegistry}, for implementers that need to validate
     * references to named analyzers (or any other registry-backed resource) at verification time. By default it
     * just delegates to {@link #postAnalysisPlanVerification()}; implementers that need the registry override this
     * method instead. Note that post-optimization re-verification has no registry available, so registry-backed
     * checks must not be the only barrier against invalid plans reaching execution.
     */
    default BiConsumer<LogicalPlan, Failures> postAnalysisPlanVerification(AnalysisRegistry analysisRegistry) {
        return postAnalysisPlanVerification();
    }

    /**
     * Overload that also exposes the request {@link QueryPragmas} and cluster {@link EsqlFlags}, for implementers that need request or
     * cluster-level limits at verification time. By default it delegates to {@link #postAnalysisPlanVerification(AnalysisRegistry)},
     * implementers that need the pragmas or cluster settings override this method instead.
     */
    default BiConsumer<LogicalPlan, Failures> postAnalysisPlanVerification(
        AnalysisRegistry analysisRegistry,
        QueryPragmas pragmas,
        EsqlFlags flags
    ) {
        return postAnalysisPlanVerification(analysisRegistry);
    }

    /**
     * Overload that also receives {@code warnings}, which are returned to the user with the response of a query that passes
     * verification. By default it delegates to {@link #postAnalysisPlanVerification(AnalysisRegistry, QueryPragmas, EsqlFlags)};
     * implementers that warn about a plan that is valid override this method instead.
     */
    default BiConsumer<LogicalPlan, Failures> postAnalysisPlanVerification(
        AnalysisRegistry analysisRegistry,
        QueryPragmas pragmas,
        EsqlFlags flags,
        Consumer<String> warnings
    ) {
        return postAnalysisPlanVerification(analysisRegistry, pragmas, flags);
    }
}
