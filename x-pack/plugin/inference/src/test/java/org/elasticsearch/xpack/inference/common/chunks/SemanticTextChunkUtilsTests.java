/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.common.chunks;

import com.carrotsearch.randomizedtesting.annotations.ParametersFactory;

import org.apache.lucene.search.Query;
import org.elasticsearch.inference.InferenceResults;
import org.elasticsearch.xpack.inference.common.chunks.SemanticTextChunkUtils.OffsetAndScore;
import org.elasticsearch.xpack.inference.mapper.SemanticFieldMapper.SemanticFieldType;

import java.io.IOException;
import java.util.List;

import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;

/**
 * Checks that the {@code extractOffsetAndScores} overload that takes the parent bit set and index version, which block loaders call,
 * returns exactly what the overload that takes a search execution context returns, as the DSL highlighter and the chunk scorer use it.
 */
public class SemanticTextChunkUtilsTests extends ChunkScoringTestCase {
    private static final int NUM_DOCS = 2;

    private final boolean useLegacyFormat;

    public SemanticTextChunkUtilsTests(boolean useLegacyFormat) {
        this.useLegacyFormat = useLegacyFormat;
    }

    @ParametersFactory
    public static Iterable<Object[]> parameters() {
        return List.of(new Object[] { true }, new Object[] { false });
    }

    public void testDenseVector() throws IOException {
        assertOverloadsAgree(SEMANTIC_FIELD_E5, denseFixtureResults());
    }

    public void testDenseVectorWithDiskBBQ() throws IOException {
        assertOverloadsAgree(SEMANTIC_FIELD_E5_DISK_BBQ, denseFixtureResults());
    }

    public void testSparseVector() throws IOException {
        assertOverloadsAgree(SEMANTIC_FIELD_ELSER, sparseFixtureResults());
    }

    private void assertOverloadsAgree(String fieldName, InferenceResults results) throws IOException {
        var mapperService = createDefaultMapperService(useLegacyFormat);
        SemanticFieldType fieldType = semanticFieldType(mapperService, fieldName);
        withIndexedDocs(mapperService, readSampleDoc(useLegacyFormat), NUM_DOCS, indexed -> {
            List<Query> leafQueries = dslLeafQueries(indexed.context(), fieldType, results);
            assertThat(leafQueries, not(empty()));
            for (ParentDoc parent : indexed.parents()) {
                var leafReader = parent.leaf().reader();
                List<OffsetAndScore> existing = SemanticTextChunkUtils.extractOffsetAndScores(
                    indexed.context(),
                    leafReader,
                    fieldType,
                    parent.localDocId(),
                    leafQueries
                );
                List<OffsetAndScore> overload = SemanticTextChunkUtils.extractOffsetAndScores(
                    indexed.context().bitsetFilter(fieldType.getChunksField().parentTypeFilter()).getBitSet(parent.leaf()),
                    indexed.context().indexVersionCreated(),
                    leafReader,
                    fieldType,
                    parent.localDocId(),
                    leafQueries
                );
                assertThat("the sample document's chunks are scored", existing, not(empty()));
                assertThat(overload, equalTo(existing));
            }
        });
    }
}
