/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.inference.decision;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.inference.DecisionQuestions;
import org.elasticsearch.xpack.core.inference.action.BaseInferenceActionRequest;
import org.elasticsearch.xpack.core.inference.action.DecisionAction;
import org.elasticsearch.xpack.core.inference.action.InferenceAction;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.inference.InferenceOperator;
import org.elasticsearch.xpack.esql.inference.InferenceService;
import org.elasticsearch.xpack.esql.plan.logical.inference.Decision;

import java.time.ZoneId;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** Appends the answers of one decision request per row. */
public class DecisionOperator extends InferenceOperator {
    /** Each row is its own request, so this matches the inference plugin's default connections per host. */
    static final int MAX_OUTSTANDING_REQUESTS = 20;

    DecisionOperator(
        DriverContext driverContext,
        InferenceService inferenceService,
        DecisionRequestIterator.Factory requestsFactory,
        List<Decision.OutputColumn> columns,
        Source source,
        boolean tolerateFailures
    ) {
        super(
            driverContext,
            inferenceService,
            requestsFactory,
            new DecisionOutputBuilder(driverContext.blockFactory(), columns),
            source,
            tolerateFailures,
            DEFAULT_MAX_OUTSTANDING_PAGES,
            MAX_OUTSTANDING_REQUESTS
        );
    }

    @Override
    protected void dispatchInferenceRequest(
        InferenceService inferenceService,
        BaseInferenceActionRequest request,
        ActionListener<InferenceAction.Response> listener
    ) {
        inferenceService.executeDecisionInference((DecisionAction.Request) request, listener);
    }

    @Override
    public String toString() {
        return "DecisionOperator[inference_id=[" + inferenceId() + "]]";
    }

    public record Factory(
        InferenceService inferenceService,
        String inferenceId,
        List<String> inputNames,
        List<DataType> inputTypes,
        List<ExpressionEvaluator.Factory> inputEvaluatorFactories,
        DecisionQuestions questions,
        List<Decision.OutputColumn> columns,
        TimeValue timeout,
        ZoneId zoneId,
        Source source,
        boolean tolerateFailures
    ) implements OperatorFactory {

        @Override
        public String describe() {
            return "DecisionOperator[inference_id=[" + inferenceId + "]]";
        }

        @Override
        public Operator get(DriverContext driverContext) {
            Map<String, Object> taskSettings = DecisionRequestIterator.taskSettings(questions);
            List<ExpressionEvaluator> evaluators = new ArrayList<>(inputEvaluatorFactories.size());
            boolean success = false;
            try {
                for (ExpressionEvaluator.Factory factory : inputEvaluatorFactories) {
                    evaluators.add(factory.get(driverContext));
                }
                Operator operator = new DecisionOperator(
                    driverContext,
                    inferenceService,
                    new DecisionRequestIterator.Factory(inferenceId, taskSettings, timeout, inputNames, inputTypes, evaluators, zoneId),
                    columns,
                    source,
                    tolerateFailures
                );
                success = true;
                return operator;
            } finally {
                if (success == false) {
                    Releasables.closeExpectNoException(evaluators);
                }
            }
        }
    }
}
