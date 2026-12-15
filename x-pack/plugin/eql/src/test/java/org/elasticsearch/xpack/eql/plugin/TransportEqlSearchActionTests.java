/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.eql.plugin;

import org.elasticsearch.action.search.SearchContextId;
import org.elasticsearch.cluster.metadata.AliasMetadata;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.IndexNameExpressionResolver;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.indices.TestIndexNameExpressionResolver;
import org.elasticsearch.search.SearchModule;
import org.elasticsearch.search.internal.AliasFilter;
import org.elasticsearch.test.ESTestCase;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.index.query.QueryBuilders.termQuery;
import static org.elasticsearch.xpack.eql.EqlTestUtils.pitId;
import static org.hamcrest.Matchers.equalTo;

public class TransportEqlSearchActionTests extends ESTestCase {

    private static final NamedWriteableRegistry REGISTRY = new NamedWriteableRegistry(
        new SearchModule(Settings.EMPTY, List.of()).getNamedWriteables()
    );

    private final IndexNameExpressionResolver resolver = TestIndexNameExpressionResolver.newInstance();
    private final ProjectMetadata project = ProjectMetadata.builder(randomProjectIdOrDefault())
        .put(
            IndexMetadata.builder("filtered")
                .settings(indexSettings(IndexVersion.current(), randomUUID(), 1, 0))
                .putAlias(AliasMetadata.builder("filtered_k0").filter("{\"term\":{\"key\":\"k0\"}}"))
        )
        .put(
            IndexMetadata.builder("plain")
                .settings(indexSettings(IndexVersion.current(), randomUUID(), 2, 0))
                .putAlias(AliasMetadata.builder("plain_routed").searchRouting("1"))
        )
        .build();
    private final Index filtered = project.index("filtered").getIndex();
    private final Index plain = project.index("plain").getIndex();

    public void testAPointInTimeOpenedWithoutTheAliasCannotServeAPatternFilteredByIt() {
        SearchContextId pit = pointInTime(Map.of());
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> check(pit, "filtered_k0"));
        assertThat(
            e.getMessage(),
            equalTo("the external point in time filters index [filtered] by aliases [] but the pattern filters it by aliases [filtered_k0]")
        );
        check(pit, "filtered");
        check(pit, "filtered", "filtered_k0");
    }

    public void testAPointInTimeOpenedWithTheAliasCannotServeAPatternThatIsNotFilteredByIt() {
        SearchContextId pit = pointInTime(Map.of(filtered.getUUID(), AliasFilter.of(termQuery("key", "k0"), "filtered_k0")));
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> check(pit, "filtered"));
        assertThat(
            e.getMessage(),
            equalTo("the external point in time filters index [filtered] by aliases [filtered_k0] but the pattern filters it by aliases []")
        );
        check(pit, "filtered_k0");
    }

    public void testOnlyTheIndicesThePatternSearchesAreChecked() {
        SearchContextId pit = pointInTime(Map.of(filtered.getUUID(), AliasFilter.of(termQuery("key", "k0"), "filtered_k0")));
        TransportEqlSearchAction.checkAliasFilters(pit, Set.of("plain"), new String[] { "plain" }, project, resolver);
    }

    public void testAPatternThatRoutesItsSearchIsRejected() {
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> TransportEqlSearchAction.checkSearchRouting(new String[] { "plain_routed" }, project, resolver)
        );
        assertThat(
            e.getMessage(),
            equalTo("the pattern routes its search on [plain], which a search on an external point in time cannot honour")
        );
        TransportEqlSearchAction.checkSearchRouting(new String[] { "plain", "filtered_k0" }, project, resolver);
    }

    private SearchContextId pointInTime(Map<String, AliasFilter> aliasFilters) {
        Map<ShardId, String> nodeByShard = Map.of(new ShardId(filtered, 0), "node_0", new ShardId(plain, 0), "node_0");
        return SearchContextId.decode(REGISTRY, pitId(nodeByShard, aliasFilters));
    }

    private void check(SearchContextId pit, String... expressions) {
        TransportEqlSearchAction.checkAliasFilters(pit, Set.of("filtered"), expressions, project, resolver);
    }
}
