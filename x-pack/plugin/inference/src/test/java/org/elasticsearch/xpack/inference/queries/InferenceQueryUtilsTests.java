/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.queries;

import org.elasticsearch.inference.InferenceResults;
import org.elasticsearch.inference.InferenceServiceResults;
import org.elasticsearch.inference.SimilarityMeasure;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.core.inference.results.EmbeddingByteResults;
import org.elasticsearch.xpack.core.inference.results.EmbeddingFloatResults;
import org.elasticsearch.xpack.core.inference.results.GenericDenseEmbeddingBitResults;
import org.elasticsearch.xpack.core.inference.results.GenericDenseEmbeddingByteResults;
import org.elasticsearch.xpack.core.inference.results.GenericDenseEmbeddingFloatResults;
import org.elasticsearch.xpack.core.ml.inference.results.ErrorInferenceResults;
import org.elasticsearch.xpack.core.ml.inference.results.MlDenseEmbeddingResults;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.function.Function;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;

public class InferenceQueryUtilsTests extends ESTestCase {

    private static final double DELTA = 1e-6;

    public void testEmptyResults_ReturnsError() {
        String inferenceId = randomAlphaOfLength(8);

        InferenceResults result = InferenceQueryUtils.combineQueryEmbeddings(floatResults(), randomSimilarity(), inferenceId);

        Exception error = getError(result);
        assertThat(error, instanceOf(IllegalArgumentException.class));
        assertThat(error.getMessage(), equalTo("No query inference results retrieved for inference ID [" + inferenceId + "]"));
    }

    public void testSingleResult_ReturnedUnchanged() {
        // Deliberately not unit length: a single embedding must not be modified, even for dot_product
        InferenceResults result = InferenceQueryUtils.combineQueryEmbeddings(
            floatResults(new float[] { 3.0f, 4.0f }),
            randomSimilarity(),
            randomAlphaOfLength(8)
        );

        assertThat(result, instanceOf(MlDenseEmbeddingResults.class));
        assertArrayEquals(new double[] { 3.0, 4.0 }, ((MlDenseEmbeddingResults) result).getInference(), DELTA);
    }

    public void testMultipleFloatResults_AreAveraged() {
        SimilarityMeasure similarity = randomSimilarity(Set.of(SimilarityMeasure.DOT_PRODUCT));
        String inferenceId = randomAlphaOfLength(8);

        BiConsumer<float[][], double[]> assertCombined = (inputs, expected) -> {
            InferenceResults result = InferenceQueryUtils.combineQueryEmbeddings(floatResults(inputs), similarity, inferenceId);

            assertThat(result, instanceOf(MlDenseEmbeddingResults.class));
            assertArrayEquals(expected, ((MlDenseEmbeddingResults) result).getInference(), DELTA);
        };

        assertCombined.accept(new float[][] { { 1.0f, 0.0f }, { 0.0f, 1.0f } }, new double[] { 0.5, 0.5 });
        // Three embeddings pin the weighting of the running merge
        assertCombined.accept(new float[][] { { 3.0f, 0.0f }, { 0.0f, 3.0f }, { 3.0f, 3.0f } }, new double[] { 2.0, 2.0 });
    }

    public void testMultipleFloatResults_DotProduct_AreNormalized() {
        String inferenceId = randomAlphaOfLength(8);

        BiConsumer<float[][], double[]> assertCombined = (inputs, expected) -> {
            float[][] originalInputs = Arrays.stream(inputs).map(float[]::clone).toArray(float[][]::new);

            InferenceResults result = InferenceQueryUtils.combineQueryEmbeddings(
                floatResults(inputs),
                SimilarityMeasure.DOT_PRODUCT,
                inferenceId
            );

            assertThat(result, instanceOf(MlDenseEmbeddingResults.class));
            assertArrayEquals(expected, ((MlDenseEmbeddingResults) result).getInference(), DELTA);

            // The normalization happens in place on the merged embedding, so the inputs must be left untouched
            for (int i = 0; i < inputs.length; i++) {
                assertArrayEquals(originalInputs[i], inputs[i], 0.0f);
            }
        };

        double unitComponent = 1.0 / Math.sqrt(2.0);
        assertCombined.accept(new float[][] { { 1.0f, 0.0f }, { 0.0f, 1.0f } }, new double[] { unitComponent, unitComponent });
    }

    public void testMultipleNonFloatResults_ReturnsError() {
        String inferenceId = randomAlphaOfLength(8);
        List<EmbeddingByteResults.Embedding> embeddings = List.of(
            new EmbeddingByteResults.Embedding(new byte[] { 1, 2 }),
            new EmbeddingByteResults.Embedding(new byte[] { 3, 4 })
        );

        BiConsumer<InferenceServiceResults, String> assertError = (results, expectedType) -> {
            InferenceResults result = InferenceQueryUtils.combineQueryEmbeddings(results, randomSimilarity(), inferenceId);

            Exception error = getError(result);
            assertThat(error, instanceOf(IllegalArgumentException.class));
            assertThat(
                error.getMessage(),
                equalTo(
                    "2 embeddings of type ["
                        + expectedType
                        + "] were returned for a single query input by inference ID ["
                        + inferenceId
                        + "]. Combining multiple embeddings is only supported for dense float embeddings."
                )
            );
        };

        assertError.accept(new GenericDenseEmbeddingByteResults(embeddings), GenericDenseEmbeddingByteResults.NAME);
        assertError.accept(new GenericDenseEmbeddingBitResults(embeddings), GenericDenseEmbeddingBitResults.NAME);
    }

    public void testZeroMagnitudeMean() {
        String inferenceId = randomAlphaOfLength(8);
        Function<SimilarityMeasure, InferenceResults> combineToZero = similarity -> InferenceQueryUtils.combineQueryEmbeddings(
            floatResults(new float[] { 1.0f, 0.0f }, new float[] { -1.0f, 0.0f }),
            similarity,
            inferenceId
        );

        // l2_norm fields accept a zero query vector
        InferenceResults l2NormResult = combineToZero.apply(SimilarityMeasure.L2_NORM);
        assertThat(l2NormResult, instanceOf(MlDenseEmbeddingResults.class));
        assertArrayEquals(new double[] { 0.0, 0.0 }, ((MlDenseEmbeddingResults) l2NormResult).getInference(), DELTA);

        Exception error = getError(combineToZero.apply(randomSimilarity(Set.of(SimilarityMeasure.L2_NORM))));
        assertThat(error, instanceOf(IllegalArgumentException.class));
        assertThat(
            error.getMessage(),
            equalTo(
                "The 2 embeddings returned by inference ID ["
                    + inferenceId
                    + "] for a single query input cancel out to a zero vector and cannot be combined into a query vector"
            )
        );
    }

    public void testDifferingDimensions_ReturnsError() {
        String inferenceId = randomAlphaOfLength(8);

        InferenceResults result = InferenceQueryUtils.combineQueryEmbeddings(
            floatResults(new float[] { 1.0f, 0.0f }, new float[] { 1.0f, 0.0f, 0.0f }),
            randomSimilarity(),
            inferenceId
        );

        Exception error = getError(result);
        assertThat(error, instanceOf(IllegalStateException.class));
        assertThat(
            error.getMessage(),
            equalTo("Embeddings returned by inference ID [" + inferenceId + "] have differing dimensions [2] and [3]")
        );
    }

    private static GenericDenseEmbeddingFloatResults floatResults(float[]... embeddings) {
        return new GenericDenseEmbeddingFloatResults(Arrays.stream(embeddings).map(EmbeddingFloatResults.Embedding::new).toList());
    }

    private static SimilarityMeasure randomSimilarity() {
        return randomSimilarity(Set.of());
    }

    private static SimilarityMeasure randomSimilarity(Set<SimilarityMeasure> excludedSimilarities) {
        List<SimilarityMeasure> similarities = new ArrayList<>(Arrays.asList(SimilarityMeasure.values()));
        similarities.removeAll(excludedSimilarities);
        similarities.add(null);
        return randomFrom(similarities);
    }

    private static Exception getError(InferenceResults result) {
        assertThat(result, instanceOf(ErrorInferenceResults.class));
        return ((ErrorInferenceResults) result).getException();
    }
}
