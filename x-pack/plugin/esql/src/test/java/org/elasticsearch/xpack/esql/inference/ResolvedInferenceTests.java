/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.inference;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.inference.SimilarityMeasure;
import org.elasticsearch.inference.TaskType;
import org.elasticsearch.inference.metadata.EndpointMetadata.RerankScoring;
import org.elasticsearch.test.AbstractWireTestCase;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;

public class ResolvedInferenceTests extends AbstractWireTestCase<ResolvedInference> {

    @Override
    protected ResolvedInference createTestInstance() {
        return new ResolvedInference(
            randomIdentifier(),
            randomTaskType(),
            randomBoolean() ? null : randomFrom(SimilarityMeasure.values()),
            randomRerankScoring()
        );
    }

    @Override
    protected ResolvedInference mutateInstance(ResolvedInference instance) throws IOException {
        String inferenceId = instance.inferenceId();
        TaskType taskType = instance.taskType();
        SimilarityMeasure similarity = instance.similarity();
        RerankScoring rerankScoring = instance.rerankScoring();

        switch (between(0, 3)) {
            case 0 -> inferenceId = randomValueOtherThan(inferenceId, ESTestCase::randomIdentifier);
            case 1 -> taskType = randomValueOtherThan(taskType, this::randomTaskType);
            case 2 -> similarity = randomValueOtherThan(similarity, () -> randomFrom(SimilarityMeasure.values()));
            case 3 -> rerankScoring = randomValueOtherThan(rerankScoring, ResolvedInferenceTests::randomRerankScoring);
            default -> throw new AssertionError("unexpected mutation");
        }
        return new ResolvedInference(inferenceId, taskType, similarity, rerankScoring);
    }

    private static RerankScoring randomRerankScoring() {
        return randomBoolean() ? null : randomFrom(RerankScoring.values());
    }

    @Override
    protected ResolvedInference copyInstance(ResolvedInference instance, TransportVersion version) throws IOException {
        return copyInstance(instance, getNamedWriteableRegistry(), (out, v) -> v.writeTo(out), in -> new ResolvedInference(in), version);
    }

    private TaskType randomTaskType() {
        return randomFrom(TaskType.values());
    }
}
