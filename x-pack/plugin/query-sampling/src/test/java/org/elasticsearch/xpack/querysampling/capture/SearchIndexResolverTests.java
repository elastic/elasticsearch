/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.querysampling.capture;

import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.cluster.metadata.AliasMetadata;
import org.elasticsearch.cluster.metadata.DataStreamTestHelper;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.indices.TestIndexNameExpressionResolver;
import org.elasticsearch.test.ESTestCase;

import java.util.List;

import static org.hamcrest.Matchers.equalTo;

/**
 * Against a real resolver and real metadata: an alias that narrows the documents, with a filter or a search routing, must be told
 * from one that does not, as the concrete names are the same for both.
 */
public class SearchIndexResolverTests extends ESTestCase {

    private final SearchIndexResolver resolver = new SearchIndexResolver(TestIndexNameExpressionResolver.newInstance(), this::project);

    private ProjectMetadata project() {
        return ProjectMetadata.builder(randomProjectIdOrDefault())
            .put(
                IndexMetadata.builder("products")
                    .settings(indexSettings(IndexVersion.current(), 1, 0))
                    .putAlias(AliasMetadata.builder("all-products"))
                    .putAlias(AliasMetadata.builder("cheap-products").filter("{\"range\":{\"price\":{\"lt\":10}}}"))
                    .putAlias(AliasMetadata.builder("products-of-a").routing("a"))
                    .putAlias(AliasMetadata.builder("products-of-a-search").searchRouting("a"))
            )
            .put(IndexMetadata.builder("reviews").settings(indexSettings(IndexVersion.current(), 1, 0)))
            .build();
    }

    public void testIndicesAndAliasesThatDoNotNarrowAreNotConstrained() {
        for (String expression : new String[] { "products", "all-products", "all-*", "reviews*" }) {
            ResolvedIndices resolved = resolver.apply(new SearchRequest(expression));
            assertThat(expression, resolved.concrete().length, equalTo(1));
            assertThat(expression, resolved.constrained(), equalTo(false));
        }
        ResolvedIndices both = resolver.apply(new SearchRequest("products", "reviews"));
        assertThat(both.concrete().length, equalTo(2));
        assertThat(both.constrained(), equalTo(false));
    }

    public void testAFilteredAliasIsConstrainedAndTheNamesAreThoseOfItsIndex() {
        ResolvedIndices resolved = resolver.apply(new SearchRequest("cheap-products"));
        assertArrayEquals(new String[] { "products" }, resolved.concrete());
        assertThat("it searches other documents than the index does", resolved.constrained(), equalTo(true));
    }

    public void testAnAliasWithASearchRoutingIsConstrained() {
        assertThat(resolver.apply(new SearchRequest("products-of-a-search")).constrained(), equalTo(true));
        // the routing of the alias is for indexing and searching, unless a search routing is given
        assertThat(resolver.apply(new SearchRequest("products-of-a")).constrained(), equalTo(true));
    }

    public void testAWildcardThatMatchesAConstrainedAliasIsConstrained() {
        assertThat(resolver.apply(new SearchRequest("cheap-*")).constrained(), equalTo(true));
    }

    public void testAWildcardThatMatchesTheIndexAndItsNarrowingAliasesIsReportedAsConstrainedToBeSafe() {
        // the server searches the whole index, as the index is among the matches; reporting it as constrained only skips it
        assertThat(resolver.apply(new SearchRequest("pro*")).constrained(), equalTo(true));
    }

    public void testARequestForTheIndexAndItsFilteredAliasIsReportedAsConstrainedToBeSafe() {
        // the server searches the whole index here, as the plain reference to it wins; reporting it as constrained only skips it
        assertThat(resolver.apply(new SearchRequest("products", "cheap-products")).constrained(), equalTo(true));
    }

    public void testAFilteredAliasOfADataStreamIsConstrained() {
        String dataStream = "logs";
        IndexMetadata backing = DataStreamTestHelper.createFirstBackingIndex(dataStream).build();
        ProjectMetadata.Builder builder = ProjectMetadata.builder(randomProjectIdOrDefault()).put(backing, false);
        builder.put(DataStreamTestHelper.newInstance(dataStream, List.of(backing.getIndex())));
        builder.put("plain-logs", dataStream, null, null);
        builder.put("filtered-logs", dataStream, null, "{\"term\":{\"level\":\"error\"}}");
        ProjectMetadata project = builder.build();
        SearchIndexResolver dataStreamResolver = new SearchIndexResolver(TestIndexNameExpressionResolver.newInstance(), () -> project);

        assertThat(dataStreamResolver.apply(new SearchRequest("logs")).constrained(), equalTo(false));
        assertThat(dataStreamResolver.apply(new SearchRequest("plain-logs")).constrained(), equalTo(false));
        assertThat(dataStreamResolver.apply(new SearchRequest("filtered-logs")).constrained(), equalTo(true));
    }
}
