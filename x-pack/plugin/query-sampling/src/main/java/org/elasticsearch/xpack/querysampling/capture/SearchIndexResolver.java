/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.querysampling.capture;

import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.cluster.metadata.AliasMetadata;
import org.elasticsearch.cluster.metadata.DataStreamAlias;
import org.elasticsearch.cluster.metadata.IndexAbstraction;
import org.elasticsearch.cluster.metadata.IndexNameExpressionResolver;
import org.elasticsearch.cluster.metadata.IndexNameExpressionResolver.ResolvedExpression;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.index.Index;

import java.util.Set;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Resolves the indices the way the search itself does, and finds out whether an alias narrows what it searches.
 * Searches against filtered index aliases are resolved as {@code constrained} as they cannot be replayed
 */
public final class SearchIndexResolver implements Function<SearchRequest, ResolvedIndices> {

    private final IndexNameExpressionResolver resolver;
    private final Supplier<ProjectMetadata> project;

    public SearchIndexResolver(IndexNameExpressionResolver resolver, Supplier<ProjectMetadata> project) {
        this.resolver = resolver;
        this.project = project;
    }

    @Override
    public ResolvedIndices apply(SearchRequest request) {
        // One pass over the aliases among the resolved expressions. It is conservative: a request that names an index and also a filtered
        // alias of it, or a wildcard that matches both, searches the whole index, as the server sees it, but is reported as constrained,
        // so it is not captured.
        ProjectMetadata metadata = project.get();
        String[] concrete = resolver.concreteIndexNames(metadata, request);
        Set<ResolvedExpression> expressions = resolver.resolveExpressions(
            metadata,
            request.indicesOptions(),
            false,
            false,
            request.indices()
        );
        return new ResolvedIndices(concrete, anyAliasNarrows(metadata, expressions));
    }

    private static boolean anyAliasNarrows(ProjectMetadata metadata, Set<ResolvedExpression> expressions) {
        for (ResolvedExpression expression : expressions) {
            IndexAbstraction abstraction = metadata.getIndicesLookup().get(expression.resource());
            if (abstraction == null || abstraction.getType() != IndexAbstraction.Type.ALIAS) {
                continue;
            }
            String alias = abstraction.getName();
            DataStreamAlias dataStreamAlias = metadata.dataStreamAliases().get(alias);
            if (dataStreamAlias != null && dataStreamAlias.filteringRequired()) {
                return true;
            }
            for (Index index : abstraction.getIndices()) {
                AliasMetadata aliasMetadata = metadata.index(index).getAliases().get(alias);
                if (aliasMetadata != null
                    && (aliasMetadata.filteringRequired() || aliasMetadata.searchRoutingValues().isEmpty() == false)) {
                    return true;
                }
            }
        }
        return false;
    }
}
