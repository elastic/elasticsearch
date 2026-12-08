/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.simdvec;

import org.apache.lucene.codecs.hnsw.FlatVectorsScorer;
import org.apache.lucene.index.ByteVectorValues;
import org.apache.lucene.index.FloatVectorValues;
import org.apache.lucene.index.VectorSimilarityFunction;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.util.hnsw.RandomVectorScorer;
import org.apache.lucene.util.hnsw.RandomVectorScorerSupplier;
import org.apache.lucene.util.quantization.LegacyQuantizedByteVectorValues;
import org.apache.lucene.util.quantization.QuantizedByteVectorValues;
import org.elasticsearch.simdvec.internal.ESDefaultFlatVectorScorer;
import org.elasticsearch.simdvec.internal.vectorization.AshFastScanScorer;
import org.elasticsearch.simdvec.internal.vectorization.AshInt4RowScorer;
import org.elasticsearch.simdvec.internal.vectorization.BBQDotProduct;
import org.elasticsearch.simdvec.internal.vectorization.DefaultES93BinaryQuantizedVectorScorer;
import org.elasticsearch.simdvec.internal.vectorization.ESNextAshBBQVectorsScorer;

import java.util.Optional;

final class DefaultVectorScorerFactory implements VectorScorerFactory {

    @Override
    public boolean usesNative() {
        return false;
    }

    @Override
    public ES91OSQVectorsScorer newES91OSQVectorsScorer(IndexInput input, int dimension, int bulkSize) {
        return new ES91OSQVectorsScorer(input, dimension, bulkSize);
    }

    @Override
    public ES940OSQVectorsScorer newES940OSQVectorsScorer(
        IndexInput input,
        byte queryBits,
        byte indexBits,
        int dimension,
        int dataLength,
        int bulkSize,
        ES940OSQVectorsScorer.BitEncoding bitEncoding
    ) {
        return new ES940OSQVectorsScorer(input, new BBQEncoding(indexBits, queryBits), dimension, dataLength, bulkSize, bitEncoding);
    }

    @Override
    public ES92Int7VectorsScorer newES92Int7VectorsScorer(IndexInput input, int dimension, int bulkSize) {
        return new ES92Int7VectorsScorer(input, dimension, bulkSize);
    }

    @Override
    public AshScorer<float[]> newESNextAshFloatVectorsScorer(IndexInput input, int nDims, int bitsPerDim) {
        return ESNextAshVectorsScorer.createFloat(input, nDims, bitsPerDim);
    }

    @Override
    public AshScorer<ScoringQuery> newESNextAshIntegerVectorsScorer(IndexInput input, int nDims, int bitsPerDim, int queryBitsPerDim) {
        return new ESNextAshBBQVectorsScorer(BBQDotProduct.create(input, nDims, new BBQEncoding(bitsPerDim, queryBitsPerDim)));
    }

    @Override
    public AshBlockScorer newAshFastScanScorer(IndexInput input, int nDims, int bitsPerDim) {
        return new AshFastScanScorer(input, nDims, bitsPerDim);
    }

    @Override
    public AshBlockScorer newAshInt4RowScorer(IndexInput input, int nDims) {
        return new AshInt4RowScorer(input, nDims);
    }

    @Override
    public ES93BinaryQuantizedVectorScorer newES93BinaryQuantizedVectorScorer(IndexInput input, int dimension, int vectorLengthInBytes) {
        return new DefaultES93BinaryQuantizedVectorScorer(input, dimension, vectorLengthInBytes);
    }

    @Override
    public FlatVectorsScorer newFlatVectorsScorer() {
        return new ESDefaultFlatVectorScorer();
    }

    @Override
    public OptimizedScalarQuantization newOptimizedScalarQuantization() {
        return new OptimizedScalarQuantization();
    }

    @Override
    public AshSphericalScalarQuantizer newAshSphericalScalarQuantizer(int bitsPerDim) {
        return new AshSphericalScalarQuantizer(bitsPerDim);
    }

    @Override
    public Optional<RandomVectorScorerSupplier> getFloat32VectorScorerSupplier(
        VectorSimilarityType similarityType,
        IndexInput input,
        FloatVectorValues values
    ) {
        return Optional.empty();
    }

    @Override
    public Optional<RandomVectorScorerSupplier> getBFloat16VectorScorerSupplier(
        VectorSimilarityType similarityType,
        IndexInput input,
        FloatVectorValues values
    ) {
        return Optional.empty();
    }

    @Override
    public Optional<RandomVectorScorerSupplier> getInt8VectorScorerSupplier(
        VectorSimilarityType similarityType,
        IndexInput input,
        ByteVectorValues values
    ) {
        return Optional.empty();
    }

    @Override
    public Optional<RandomVectorScorer> getFloat32VectorScorer(
        VectorSimilarityFunction sim,
        FloatVectorValues values,
        float[] queryVector
    ) {
        return Optional.empty();
    }

    @Override
    public Optional<RandomVectorScorer> getBFloat16VectorScorer(
        VectorSimilarityFunction sim,
        FloatVectorValues values,
        float[] queryVector
    ) {
        return Optional.empty();
    }

    @Override
    public Optional<RandomVectorScorer> getInt8VectorScorer(VectorSimilarityFunction sim, ByteVectorValues values, byte[] queryVector) {
        return Optional.empty();
    }

    @Override
    public Optional<RandomVectorScorerSupplier> getInt7SQVectorScorerSupplier(
        VectorSimilarityType similarityType,
        IndexInput input,
        LegacyQuantizedByteVectorValues values,
        float scoreCorrectionConstant
    ) {
        return Optional.empty();
    }

    @Override
    public Optional<RandomVectorScorer> getInt7SQVectorScorer(
        VectorSimilarityFunction sim,
        LegacyQuantizedByteVectorValues values,
        float[] queryVector
    ) {
        return Optional.empty();
    }

    @Override
    public Optional<RandomVectorScorerSupplier> getInt7uOSQVectorScorerSupplier(
        VectorSimilarityType similarityType,
        IndexInput input,
        QuantizedByteVectorValues values
    ) {
        return Optional.empty();
    }

    @Override
    public Optional<RandomVectorScorer> getInt7uOSQVectorScorer(
        VectorSimilarityFunction sim,
        QuantizedByteVectorValues values,
        byte[] quantizedQuery,
        float lowerInterval,
        float upperInterval,
        float additionalCorrection,
        int quantizedComponentSum
    ) {
        return Optional.empty();
    }

    @Override
    public Optional<RandomVectorScorerSupplier> getInt4VectorScorerSupplier(
        VectorSimilarityType similarityType,
        IndexInput input,
        QuantizedByteVectorValues values
    ) {
        return Optional.empty();
    }

    @Override
    public Optional<RandomVectorScorer> getInt4VectorScorer(
        VectorSimilarityFunction sim,
        QuantizedByteVectorValues values,
        byte[] unpackedQuery,
        float lowerInterval,
        float upperInterval,
        float additionalCorrection,
        int quantizedComponentSum
    ) {
        return Optional.empty();
    }

    @Override
    public String toString() {
        return "DefaultVectorScorerFactory";
    }
}
