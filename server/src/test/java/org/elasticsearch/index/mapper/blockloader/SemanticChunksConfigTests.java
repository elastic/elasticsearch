/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper.blockloader;

import org.elasticsearch.index.mapper.blockloader.BlockLoaderFunctionConfig.SemanticChunks;
import org.elasticsearch.index.mapper.blockloader.BlockLoaderFunctionConfig.SemanticChunks.HighlightTags;
import org.elasticsearch.index.query.MatchAllQueryBuilder;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.test.ESTestCase;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.sameInstance;

/**
 * The query builder of {@link SemanticChunks} is compared by identity, everything else by value.
 */
public class SemanticChunksConfigTests extends ESTestCase {
    private static final HighlightTags TAGS = new HighlightTags("<em>", "</em>", false);

    private static SemanticChunks config(QueryBuilder builder) {
        return new SemanticChunks(3, true, null, "query", builder, null);
    }

    private static SemanticChunks tagged(HighlightTags tags) {
        return new SemanticChunks(3, true, tags, "query", null, null);
    }

    public void testNullBuildersEqualByValue() {
        assertThat(config(null), equalTo(config(null)));
        assertThat(config(null).hashCode(), equalTo(config(null).hashCode()));
        assertThat(config(null), not(equalTo(new SemanticChunks(4, true, null, "query", null, null))));
        assertThat(config(null), not(equalTo(new SemanticChunks(3, true, null, "other", null, null))));
        assertThat(config(null), not(equalTo(new SemanticChunks(3, true, null, "query", null, "remote"))));
    }

    public void testTagsEqualByValue() {
        assertThat(tagged(TAGS), equalTo(tagged(new HighlightTags("<em>", "</em>", false))));
        assertThat(tagged(TAGS).hashCode(), equalTo(tagged(new HighlightTags("<em>", "</em>", false)).hashCode()));
        assertThat(tagged(TAGS), not(equalTo(tagged(null))));
        assertThat(tagged(TAGS), not(equalTo(tagged(new HighlightTags("<b>", "</em>", false)))));
        assertThat(tagged(TAGS), not(equalTo(tagged(new HighlightTags("<em>", "</b>", false)))));
        assertThat(tagged(TAGS), not(equalTo(tagged(new HighlightTags("<em>", "</em>", true)))));
    }

    public void testToStringShowsTheTags() {
        String described = tagged(new HighlightTags("<mark>", "</mark>", true)).toString();
        assertThat(described, containsString("tags=HighlightTags[preTag=<mark>, postTag=</mark>, html=true]"));
        assertThat(tagged(null).toString(), containsString("tags=null"));
    }

    public void testTagsAreRequired() {
        expectThrows(NullPointerException.class, () -> new HighlightTags(null, "</em>", false));
        expectThrows(NullPointerException.class, () -> new HighlightTags("<em>", null, false));
    }

    public void testNumChunksMustBePositive() {
        Exception zero = expectThrows(IllegalArgumentException.class, () -> new SemanticChunks(0, true, null, "query", null, null));
        assertThat(zero.getMessage(), equalTo("numChunks must be positive, got [0]"));
        Exception negative = expectThrows(IllegalArgumentException.class, () -> new SemanticChunks(-2, true, null, "query", null, null));
        assertThat(negative.getMessage(), equalTo("numChunks must be positive, got [-2]"));
    }

    /** A copy read after the builder is resolved has no query text, so only a config with neither is rejected. */
    public void testQueryTextOrBuilderIsRequired() {
        Exception e = expectThrows(IllegalArgumentException.class, () -> new SemanticChunks(3, true, null, null, null, null));
        assertThat(e.getMessage(), equalTo("either the query text or its resolved builder is required"));

        QueryBuilder builder = new MatchAllQueryBuilder();
        SemanticChunks resolved = new SemanticChunks(3, true, null, null, builder, null);
        SemanticChunks sameBuilder = new SemanticChunks(3, true, null, null, builder, null);
        assertThat(resolved, equalTo(sameBuilder));
        assertThat(resolved.hashCode(), equalTo(sameBuilder.hashCode()));
    }

    public void testSameBuilderInstanceEqual() {
        QueryBuilder builder = new MatchAllQueryBuilder();
        assertThat(config(builder), equalTo(config(builder)));
        assertThat(config(builder).hashCode(), equalTo(config(builder).hashCode()));
    }

    public void testEqualButDifferentBuilderInstanceNotEqual() {
        QueryBuilder one = new MatchAllQueryBuilder();
        QueryBuilder two = new MatchAllQueryBuilder();
        assertThat(one, equalTo(two));
        assertThat(config(one), not(equalTo(config(two))));
        assertThat(config(one), not(equalTo(config(null))));
    }

    public void testWithClusterAliasKeepsBuilderInstanceAndTags() {
        QueryBuilder builder = new MatchAllQueryBuilder();
        SemanticChunks withAlias = config(builder).withClusterAlias("remote");
        assertThat(withAlias.queryBuilder(), sameInstance(builder));
        assertThat(withAlias.clusterAlias(), equalTo("remote"));
        assertThat(withAlias, not(equalTo(config(builder))));
        assertThat(tagged(TAGS).withClusterAlias("remote").tags(), sameInstance(TAGS));
    }
}
