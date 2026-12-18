/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.vector;

import org.apache.lucene.util.VectorUtil;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.index.mapper.blockloader.BlockLoaderFunctionConfig;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.function.scalar.BinaryScalarFunction;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.expression.function.Example;
import org.elasticsearch.xpack.esql.expression.function.FunctionAppliesTo;
import org.elasticsearch.xpack.esql.expression.function.FunctionAppliesToLifecycle;
import org.elasticsearch.xpack.esql.expression.function.FunctionDefinition;
import org.elasticsearch.xpack.esql.expression.function.FunctionInfo;
import org.elasticsearch.xpack.esql.expression.function.Param;

import java.io.IOException;

public class Hamming extends VectorSimilarityFunction {

    public static final NamedWriteableRegistry.Entry ENTRY = new NamedWriteableRegistry.Entry(Expression.class, "Hamming", Hamming::new);
    public static final FunctionDefinition DEFINITION = FunctionDefinition.def(Hamming.class).binary(Hamming::new).name("v_hamming");
    public static final DenseVectorFieldMapper.SimilarityFunction SIMILARITY_FUNCTION = new DenseVectorFieldMapper.SimilarityFunction() {
        @Override
        public float calculateSimilarity(byte[] leftVector, byte[] rightVector) {
            return Hamming.calculateSimilarity(leftVector, rightVector);
        }

        @Override
        public float calculateSimilarity(float[] leftVector, float[] rightVector) {
            throw new IllegalArgumentException("Hamming distance is not supported for float vectors");
        }

        @Override
        public BlockLoaderFunctionConfig.Function function() {
            return BlockLoaderFunctionConfig.Function.V_HAMMING;
        }

        @Override
        public String toString() {
            return "V_HAMMING";
        }
    };
    public static final DenseVectorFieldMapper.SimilarityFunction EVALUATOR_SIMILARITY_FUNCTION =
        new DenseVectorFieldMapper.SimilarityFunction() {
            @Override
            public float calculateSimilarity(byte[] leftVector, byte[] rightVector) {
                return Hamming.calculateSimilarity(leftVector, rightVector);
            }

            @Override
            public float calculateSimilarity(float[] leftVector, float[] rightVector) {
                return Hamming.calculateSimilarity(toBytes(leftVector), toBytes(rightVector));
            }

            @Override
            public BlockLoaderFunctionConfig.Function function() {
                return BlockLoaderFunctionConfig.Function.V_HAMMING;
            }
        };

    @FunctionInfo(
        returnType = "double",
        briefSummary = "Calculates the Hamming distance between two dense vectors.",
        description = "Calculates the Hamming distance between two dense vectors. "
            + "Vector elements must be integers in the signed byte range `[-128, 127]`.",
        examples = { @Example(file = "vector-hamming", tag = "vector-hamming") },
        appliesTo = {
            @FunctionAppliesTo(lifeCycle = FunctionAppliesToLifecycle.PREVIEW, version = "9.3.0"),
            @FunctionAppliesTo(lifeCycle = FunctionAppliesToLifecycle.GA, version = "9.4.0") },
        depthOffset = 1  // So this appears as a subsection of vector similarity functions
    )
    public Hamming(
        Source source,
        @Param(
            name = "left",
            type = { "dense_vector" },
            description = "First dense_vector to use to calculate the Hamming distance"
        ) Expression left,
        @Param(
            name = "right",
            type = { "dense_vector" },
            description = "Second dense_vector to use to calculate the Hamming distance"
        ) Expression right
    ) {
        super(source, left, right);
    }

    private Hamming(StreamInput in) throws IOException {
        super(in);
    }

    @Override
    protected boolean supportsFloatVectorPushdown() {
        return false;
    }

    @Override
    public DenseVectorFieldMapper.SimilarityFunction getSimilarityFunction() {
        return SIMILARITY_FUNCTION;
    }

    public DenseVectorFieldMapper.SimilarityFunction getEvaluatorSimilarityFunction() {
        return EVALUATOR_SIMILARITY_FUNCTION;
    }

    @Override
    protected BinaryScalarFunction replaceChildren(Expression newLeft, Expression newRight) {
        return new Hamming(source(), newLeft, newRight);
    }

    @Override
    protected NodeInfo<? extends Expression> info() {
        return NodeInfo.create(this, Hamming::new, left(), right());
    }

    @Override
    public String getWriteableName() {
        return ENTRY.name;
    }

    /**
     * Validates the vector against the mapper's signed byte bounds before narrowing to {@code byte[]}.
     */
    private static byte[] toBytes(float[] vector) {
        DenseVectorFieldMapper.BYTE_ELEMENT.checkVectorBounds(vector);
        byte[] bytes = new byte[vector.length];
        for (int i = 0; i < vector.length; i++) {
            bytes[i] = (byte) vector[i];
        }
        return bytes;
    }

    public static float calculateSimilarity(byte[] leftScratch, byte[] rightScratch) {
        if (leftScratch.length != rightScratch.length) {
            throw new IllegalArgumentException("vector dimensions differ:" + leftScratch.length + "!=" + rightScratch.length);
        }
        return VectorUtil.xorBitCount(leftScratch, rightScratch);
    }
}
