/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.inference.rerank;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.inference.metadata.EndpointMetadata.RerankScoring;
import org.elasticsearch.xpack.core.inference.action.BaseInferenceActionRequest;
import org.elasticsearch.xpack.core.inference.action.InferenceAction;
import org.elasticsearch.xpack.core.inference.action.RerankAction;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.inference.InferenceOperator;
import org.elasticsearch.xpack.esql.inference.InferenceService;

import java.util.List;

/**
 * {@link RerankOperator} is an {@link InferenceOperator} that computes relevance scores for rows using a reranking model.
 * It evaluates a row encoder expression for each input row, batches them together, and sends them to the reranking service
 * with a query text to obtain relevance scores using {@link RerankAction.Request}.
 * <p>
 * Dispatch routes to {@link InferenceService#executeRerankInference} via an overridden
 * {@code dispatchInferenceRequest}.
 * </p>
 * <p>
 * Batches are formed within each input page and sent concurrently, so scores from different batches are only comparable
 * for pointwise rerankers. {@link Factory} therefore uses {@link SingleRequestRerankOperator} instead for endpoints that
 * need every document in one request (see {@link #requiresSingleRequest}).
 * </p>
 */
public class RerankOperator extends InferenceOperator {

    public static final int DEFAULT_BATCH_SIZE = 10;

    /**
     * Whether an endpoint must get every document in one request for its scores to be comparable with each other.
     * <ul>
     *   <li>A {@link RerankScoring#POINTWISE} reranker scores each document on its own, so the documents can be split
     *   across requests.</li>
     *   <li>A {@link RerankScoring#LISTWISE} reranker scores each document relative to the others in the same request, so
     *   these rerankers must get all documents in a single request.</li>
     *   <li>{@link RerankScoring#UNKNOWN} is a scoring this node doesn't know about. It's treated like listwise, in the
     *   interest of correctness.</li>
     *   <li>{@code null} means the endpoint doesn't say how it scores. These endpoints get batched requests since that
     *   used to be the behavior for all endpoints.</li>
     * </ul>
     */
    static boolean requiresSingleRequest(@Nullable RerankScoring scoring) {
        return switch (scoring) {
            case LISTWISE, UNKNOWN -> true;
            case POINTWISE -> false;
            case null -> false;
        };
    }

    private final String queryText;

    private final int scoreChannel;

    /**
     * Constructs a new {@code RerankOperator}.
     *
     * @param driverContext    The driver context.
     * @param inferenceService The inference service to use for executing inference requests.
     * @param inferenceId      The ID of the reranking model to invoke.
     * @param queryText        The query text to use for reranking.
     * @param inputEvaluators  Evaluator for computing reranked texts from input rows.
     * @param scoreChannel     The output channel where the relevance scores will be written.
     * @param batchSize        \The number of rows to include in each inference request batch.
     * @param timeout          Timeout for each inference request.
     */
    RerankOperator(
        DriverContext driverContext,
        InferenceService inferenceService,
        String inferenceId,
        String queryText,
        ExpressionEvaluator[] inputEvaluators,
        int scoreChannel,
        int batchSize,
        TimeValue timeout
    ) {
        super(
            driverContext,
            inferenceService,
            new RerankRequestIterator.Factory(inferenceId, queryText, inputEvaluators, batchSize, timeout),
            new RerankOutputBuilder(driverContext.blockFactory(), scoreChannel),
            Source.EMPTY,
            false
        );
        this.queryText = queryText;
        this.scoreChannel = scoreChannel;
    }

    @Override
    protected void dispatchInferenceRequest(
        InferenceService inferenceService,
        BaseInferenceActionRequest request,
        ActionListener<InferenceAction.Response> listener
    ) {
        inferenceService.executeRerankInference((RerankAction.Request) request, listener);
    }

    public String toString() {
        return "RerankOperator[inference_id=[" + inferenceId() + "], query=[" + queryText + "], score_channel=[" + scoreChannel + "]]";
    }

    /**
     * Factory for the {@code RERANK} operator. Creates a {@link SingleRequestRerankOperator} for endpoints that need every
     * document in one request (see {@link #requiresSingleRequest}), and a batched {@link RerankOperator} for every other
     * endpoint.
     *
     * @param batchSize The number of documents per request for the batched operator. Ignored for the single-request one.
     * @param scoring   How the endpoint's reranker scores documents, or {@code null} when the endpoint doesn't say.
     */
    public record Factory(
        InferenceService inferenceService,
        String inferenceId,
        String queryText,
        List<ExpressionEvaluator.Factory> inputEvaluatorFactories,
        int scoreChannel,
        int batchSize,
        TimeValue timeout,
        @Nullable RerankScoring scoring
    ) implements OperatorFactory {

        @Override
        public String describe() {
            return "RerankOperator[inference_id=[" + inferenceId + "], query=[" + queryText + "], score_channel=[" + scoreChannel + "]]";
        }

        @Override
        public Operator get(DriverContext driverContext) {
            if (requiresSingleRequest(scoring)) {
                return new SingleRequestRerankOperator(
                    driverContext,
                    inferenceService,
                    inferenceId,
                    queryText,
                    inputEvaluators(driverContext),
                    scoreChannel,
                    timeout
                );
            }
            return new RerankOperator(
                driverContext,
                inferenceService,
                inferenceId,
                queryText,
                inputEvaluators(driverContext),
                scoreChannel,
                batchSize,
                timeout
            );
        }

        protected ExpressionEvaluator[] inputEvaluators(DriverContext driverContext) {
            return inputEvaluatorFactories.stream()
                .map(evaluatorFactory -> evaluatorFactory.get(driverContext))
                .toArray(ExpressionEvaluator[]::new);
        }
    }
}
