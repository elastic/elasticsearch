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
import org.elasticsearch.index.query.MatchAllQueryBuilder;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.test.ESTestCase;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.sameInstance;

/**
 * The query builder of {@link SemanticChunks} is compared by identity, everything else by value.
 */
public class SemanticChunksConfigTests extends ESTestCase {
    private static SemanticChunks config(QueryBuilder builder) {
        return new SemanticChunks("field", 3, true, 10, "query", builder, null);
    }

    public void testNullBuildersEqualByValue() {
        assertThat(config(null), equalTo(config(null)));
        assertThat(config(null).hashCode(), equalTo(config(null).hashCode()));
        assertThat(config(null), not(equalTo(new SemanticChunks("field", 4, true, 10, "query", null, null))));
        assertThat(config(null), not(equalTo(new SemanticChunks("field", 3, true, 10, "other", null, null))));
        assertThat(config(null), not(equalTo(new SemanticChunks("field", 3, true, 10, "query", null, "remote"))));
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

    public void testWithClusterAliasKeepsBuilderInstance() {
        QueryBuilder builder = new MatchAllQueryBuilder();
        SemanticChunks withAlias = config(builder).withClusterAlias("remote");
        assertThat(withAlias.queryBuilder(), sameInstance(builder));
        assertThat(withAlias.clusterAlias(), equalTo("remote"));
        assertThat(withAlias, not(equalTo(config(builder))));
    }
}
