/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.common.chunks;

import org.apache.lucene.index.IndexReader;
import org.apache.lucene.search.MatchNoDocsQuery;
import org.apache.lucene.search.Query;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper.DenseVectorFieldType;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper.ElementType;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper.VectorIndexType;
import org.elasticsearch.index.mapper.vectors.SparseVectorFieldMapper.SparseVectorFieldType;
import org.elasticsearch.inference.InferenceResults;
import org.elasticsearch.search.vectors.DenseVectorQuery;
import org.elasticsearch.search.vectors.VectorData;
import org.elasticsearch.xpack.inference.mapper.SemanticFieldMapper.SemanticFieldType;

import java.io.IOException;

/**
 * Builds the Lucene query that scores the chunks of a {@code semantic_text} field against a query embedding, for callers that only
 * have an index reader, such as block loaders.
 * <p>
 * The queries are the ones {@link SemanticTextChunkUtils#extractQueries} extracts from a rewritten semantic {@code match} query, so
 * scores match the DSL {@code semantic} highlighter's. Nothing here calls {@code rewrite} or {@code toQuery}, which a block loader
 * must not do.
 */
public final class ChunkScoringQueries {

    private ChunkScoringQueries() {}

    /**
     * Callers must treat a {@code null} result as "no chunk scores" and stop, rather than substituting a query that matches nothing.
     * Chunks are found by a nested filter with the scoring query as an optional clause, so a query that matches nothing would still
     * return every chunk, all with score zero. {@code null} is returned exactly where the DSL highlighter extracts no scoring query and
     * so returns no snippets:
     * <ul>
     *   <li>the field has no model settings, or no embeddings were ever indexed for it;</li>
     *   <li>a sparse field has chunk offsets but no sparse tokens in the shard, so pruning has nothing to keep;</li>
     *   <li>the field is a flat {@code byte} or {@code bit} {@code dense_vector}: the DSL scores those with a
     *       {@link DenseVectorQuery.Bytes}, which the highlighter cannot extract;</li>
     *   <li>the field is a {@code byte} {@code dense_vector} with a {@code bbq_disk} index (snapshot builds only): the DSL runs an
     *       IVF byte query, which the highlighter cannot extract either.</li>
     * </ul>
     *
     * @param fieldType the {@code semantic_text} field whose chunks are scored
     * @param results the query's inference results for the field's search inference endpoint
     * @param topLevelReader the shard's top-level reader, used for term statistics when sparse tokens are pruned
     * @return a query that scores each chunk's embedding, or {@code null} if there is none
     * @throws IllegalArgumentException if the results do not fit the field's model settings
     */
    @Nullable
    public static Query build(SemanticFieldType fieldType, InferenceResults results, IndexReader topLevelReader) throws IOException {
        var modelSettings = fieldType.getModelSettings();
        if (modelSettings == null) {
            return null;
        }
        Query query = switch (modelSettings.taskType()) {
            case SPARSE_EMBEDDING -> {
                var embeddingsType = (SparseVectorFieldType) fieldType.getEmbeddingsField().fieldType();
                yield embeddingsType.finalizeSparseVectorQuery(
                    topLevelReader,
                    embeddingsType.name(),
                    fieldType.sparseQueryTokens(results),
                    null,
                    null
                );
            }
            case TEXT_EMBEDDING, EMBEDDING -> {
                var embeddingsType = (DenseVectorFieldType) fieldType.getEmbeddingsField().fieldType();
                float[] queryVector = fieldType.denseQueryVector(results);
                // Validate the vector even when the highlighter cannot extract its scoring query.
                Query exactQuery = embeddingsType.createIndexedExactKnnQuery(VectorData.fromFloats(queryVector), null, null);
                yield hasNoExtractableDslQuery(embeddingsType) ? null : exactQuery;
            }
            default -> throw new IllegalStateException(
                "Field ["
                    + fieldType.name()
                    + "] is configured to use an inference endpoint with an unsupported task type ["
                    + modelSettings.taskType()
                    + "]"
            );
        };
        return query instanceof MatchNoDocsQuery ? null : query;
    }

    /**
     * The dense fields whose DSL query the highlighter's {@code DenseVectorQueryExtractor} does not recognize: flat {@code byte} and
     * {@code bit} fields ({@link DenseVectorQuery.Bytes}) and {@code byte} fields with a {@code bbq_disk} index
     * ({@code IVFKnnByteVectorQuery}).
     */
    private static boolean hasNoExtractableDslQuery(DenseVectorFieldType fieldType) {
        var elementType = fieldType.getElementType();
        var indexOptions = fieldType.getIndexOptions();
        if (indexOptions == null) {
            return false;
        }
        boolean isFlatBytesOrBits = (elementType == ElementType.BYTE || elementType == ElementType.BIT) && indexOptions.isFlat();
        boolean isByteDiskBBQ = elementType == ElementType.BYTE && indexOptions.getType() == VectorIndexType.BBQ_DISK;
        return isFlatBytesOrBits || isByteDiskBBQ;
    }
}
