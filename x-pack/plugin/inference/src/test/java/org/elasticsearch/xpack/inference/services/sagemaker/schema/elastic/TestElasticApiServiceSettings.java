/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.services.sagemaker.schema.elastic;

import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper;
import org.elasticsearch.inference.SimilarityMeasure;

/**
 * Test bridge for tests outside this package: {@link ElasticTextEmbeddingPayload.ApiServiceSettings}
 * is a package-private record, so cross-package tests build one through here instead of production
 * code carrying test-only constructors.
 */
public class TestElasticApiServiceSettings {

    private TestElasticApiServiceSettings() {}

    public static ElasticTextEmbeddingPayload.ApiServiceSettings apiServiceSettings(
        Integer dimensions,
        Boolean dimensionsSetByUser,
        SimilarityMeasure similarity,
        DenseVectorFieldMapper.ElementType elementType
    ) {
        return new ElasticTextEmbeddingPayload.ApiServiceSettings(dimensions, dimensionsSetByUser, similarity, elementType);
    }
}
