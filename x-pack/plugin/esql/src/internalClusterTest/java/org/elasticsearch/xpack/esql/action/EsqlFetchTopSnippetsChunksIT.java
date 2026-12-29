/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.action.bulk.BulkRequestBuilder;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.inference.TaskType;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.action.EsqlFetchPhaseTestCase.Run;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.TopSnippets;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.elasticsearch.xpack.esql.plugin.InferenceCommandIntegTestCase;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.elasticsearch.xpack.inference.FakeMlPlugin;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.equalTo;

/**
 * {@code TOP_SNIPPETS} returning the chunks of a {@code semantic_text} field after a {@code TopN}. With the fetch phase, only
 * the nodes that hold the rows that survive the cut score their chunks, instead of every data node for its own candidates.
 */
public class EsqlFetchTopSnippetsChunksIT extends InferenceCommandIntegTestCase {

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        // registers the inference results that the chunk column's query builder carries to the other nodes
        return CollectionUtils.appendToCopy(super.nodePlugins(), FakeMlPlugin.class);
    }

    /**
     * Each document has four values, one chunk each, and the query keeps the best two. The query runs through a node that
     * holds no shards, so the fetch scores the chunks on the nodes that own the winners, with the query sent across. With
     * {@code highlight} the tags travel in the column's config, so the fetch request carries them and the fetched chunks come
     * back wrapped, as the eager ones do.
     */
    public void testScoresTheChunksOfTheWinnersOnly() throws IOException {
        assumeTrue("semantic chunks are snapshot-only", TopSnippets.TYPE_OPTION_ENABLED);
        String coordinator = createDocs();

        String query = """
            FROM docs
            | SORT n DESC
            | LIMIT 3
            | EVAL chunks = TOP_SNIPPETS(body, "dragons", {"type": "semantic", "num_snippets": 2})
            | KEEP n, chunks
            """;
        Run eager = runQuery(coordinator, query, false);
        Run fetched = runQuery(coordinator, query, true);

        List<List<Object>> expected = new ArrayList<>();
        for (int n = 19; n > 16; n--) {
            expected.add(List.of((long) n, bestTwo(values(n))));
        }
        assertThat(eager.rows(), equalTo(expected));
        assertThat(fetched.rows(), equalTo(expected));
        EsqlFetchPhaseTestCase.assertNotFetched(eager);
        EsqlFetchPhaseTestCase.assertFetched(fetched, 3);
        EsqlFetchPhaseTestCase.assertFetchedOnly(fetched, "body");

        String highlighted = query.replace(
            "\"num_snippets\": 2",
            "\"num_snippets\": 2, \"highlight\": true, \"pre_tag\": \"<b>\", \"post_tag\": \"</b>\""
        );
        Run highlightedEager = runQuery(coordinator, highlighted, false);
        Run highlightedFetched = runQuery(coordinator, highlighted, true);

        List<List<Object>> wrapped = new ArrayList<>();
        for (int n = 19; n > 16; n--) {
            wrapped.add(List.of((long) n, bestTwo(values(n)).stream().map(chunk -> "<b>" + chunk + "</b>").toList()));
        }
        assertThat(highlightedEager.rows(), equalTo(wrapped));
        assertThat(highlightedFetched.rows(), equalTo(wrapped));
        EsqlFetchPhaseTestCase.assertNotFetched(highlightedEager);
        EsqlFetchPhaseTestCase.assertFetched(highlightedFetched, 3);
        EsqlFetchPhaseTestCase.assertFetchedOnly(highlightedFetched, "body");
    }

    /**
     * The hybrid search shape: two branches that keep five rows each, {@code FUSE}, and the chunks of the three winners. With the
     * fetch phase only the nodes that own the winners score their chunks, once per document, and no branch scores any. Without it
     * each branch scores the chunks of its own rows after its cut. {@code AUTO} plans the fetch: the branches keep more than twice
     * the rows of the cut. All three return the same rows. RRF ranks 19, which both branches rank first, then 17, which both find,
     * then 18. The winners are among the documents whose chunk scores {@link #values} keeps apart.
     */
    public void testScoresTheChunksOfTheFusedWinnersOnly() throws IOException {
        assumeTrue("semantic chunks are snapshot-only", TopSnippets.TYPE_OPTION_ENABLED);
        String coordinator = createDocs();
        String query = """
            FROM docs METADATA _id, _index, _score
            | FORK (WHERE n >= 17 | SORT n DESC | LIMIT 5) (WHERE n % 2 == 1 | SORT n DESC | LIMIT 5)
            | FUSE
            | SORT _score DESC, n DESC
            | LIMIT 3
            | EVAL chunks = TOP_SNIPPETS(body, "dragons", {"type": "semantic", "num_snippets": 2})
            | KEEP n, chunks
            """;
        Run eager = runQuery(coordinator, query, false);
        Run fetched = runQuery(coordinator, query, true);
        Run auto = runQuery(coordinator, query, null);

        List<List<Object>> expected = new ArrayList<>();
        for (int n : List.of(19, 17, 18)) {
            expected.add(List.of((long) n, bestTwo(values(n))));
        }
        assertThat(eager.rows(), equalTo(expected));
        assertThat(fetched.rows(), equalTo(expected));
        assertThat(auto.rows(), equalTo(expected));
        EsqlFetchPhaseTestCase.assertNotFetched(eager);
        EsqlFetchPhaseTestCase.assertLoadedOnlyBeforeTheCut(eager, "body");
        if (EsqlFlags.QUERY_SNAPSHOT_FEATURE_FLAG.isEnabled()) {
            for (Run run : List.of(fetched, auto)) {
                EsqlFetchPhaseTestCase.assertFetched(run, 3);
                EsqlFetchPhaseTestCase.assertFetchedOnly(run, "body");
            }
        }

        // Branches of one row each keep fewer than twice the rows of the cut, so AUTO scores the chunks in the branches.
        String oneRowEach = query.replace("LIMIT 5", "LIMIT 1");
        Run small = runQuery(coordinator, oneRowEach, null);
        assertThat(small.rows(), equalTo(List.of(List.of(19L, bestTwo(values(19))))));
        EsqlFetchPhaseTestCase.assertNotFetched(small);
        assertThat(runQuery(coordinator, oneRowEach, false).rows(), equalTo(small.rows()));
    }

    /**
     * {@code docs}: 20 documents with a long {@code n} and a {@code semantic_text} {@code body}, over four shards.
     *
     * @return a node that holds no shards, which the queries run through so that the nodes that own the rows score their chunks
     */
    private String createDocs() throws IOException {
        createTestInferenceEndpoint("sparse", TaskType.SPARSE_EMBEDDING, "test_service");
        assertAcked(
            indicesAdmin().prepareCreate("docs")
                .setSettings(indexSettings(4, 0))
                .setMapping("n", "type=long", "body", "type=semantic_text,inference_id=sparse")
        );
        BulkRequestBuilder bulk = client().prepareBulk();
        for (int i = 0; i < 20; i++) {
            bulk.add(prepareIndex("docs").setSource("n", i, "body", values(i)));
        }
        bulk.setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE).get();
        return internalCluster().startCoordinatingOnlyNode(Settings.EMPTY);
    }

    /** For documents 17 to 19, these verbs keep the scores of the best three values at least 4% apart. */
    private static List<String> values(int n) {
        return List.of("dragon " + n + " sleeps", "dragon " + n + " dreams", "dragon " + n + " burns", "dragon " + n + " waits");
    }

    /**
     * The {@code test_service} weighs every token of a text by the hash of the text, the same for the query, so the
     * chunks rank by that hash. Lucene keeps feature weights to about 0.4%, well inside the gaps of {@link #values}.
     */
    private static List<String> bestTwo(List<String> values) {
        return values.stream()
            .sorted(Comparator.comparingLong((String value) -> Math.abs((long) value.hashCode())).reversed())
            .limit(2)
            .toList();
    }

    /**
     * @param fetchPhase the {@code fetch_phase} pragma, {@code null} to follow the cluster setting
     */
    private Run runQuery(String node, String query, @Nullable Boolean fetchPhase) {
        Settings.Builder pragmas = Settings.builder()
            .put(QueryPragmas.TASK_CONCURRENCY.getKey(), 1)
            .put(QueryPragmas.DATA_PARTITIONING.getKey(), "shard");
        if (fetchPhase != null) {
            pragmas.put(QueryPragmas.FETCH_PHASE.getKey(), fetchPhase);
        }
        EsqlQueryRequest request = syncEsqlQueryRequest(query).acceptedPragmaRisks(true)
            .pragmas(new QueryPragmas(pragmas.build()))
            .profile(true);
        try (EsqlQueryResponse response = client(node).execute(EsqlQueryAction.INSTANCE, request).actionGet(1, TimeUnit.MINUTES)) {
            return new Run(
                response.columns().stream().map(ColumnInfoImpl::name).toList(),
                EsqlTestUtils.getValuesList(response),
                response.profile().drivers()
            );
        }
    }
}
