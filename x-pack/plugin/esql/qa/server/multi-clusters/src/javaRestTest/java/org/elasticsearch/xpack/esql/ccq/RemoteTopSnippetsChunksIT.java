/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.ccq;

import com.carrotsearch.randomizedtesting.annotations.ThreadLeakFilters;

import org.apache.http.HttpHost;
import org.elasticsearch.Version;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesFeatures;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.client.RestClient;
import org.elasticsearch.client.WarningsHandler;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.test.TestClustersThreadFilter;
import org.elasticsearch.test.cluster.ElasticsearchCluster;
import org.elasticsearch.test.http.MockRequest;
import org.elasticsearch.test.http.MockResponse;
import org.elasticsearch.test.http.MockWebServer;
import org.elasticsearch.test.rest.ESRestTestCase;
import org.elasticsearch.test.rest.ObjectPath;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.qa.rest.RestEsqlTestCase;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.rules.RuleChain;
import org.junit.rules.TestRule;

import java.io.IOException;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.matchesPattern;
import static org.hamcrest.Matchers.not;

/**
 * {@code TOP_SNIPPETS} chunk mode over a remote cluster. Each cluster embeds the query with its own inference endpoint. A remote
 * that is too old to read the chunk column makes {@code type: auto} fall back to lexical snippets with a warning and
 * {@code type: semantic} fail with an error, in both cases before any data node runs.
 * <p>
 * That diagnostic needs the coordinator to see a {@code semantic_text} field on the remote, and a field-caps response only says so
 * from 9.5.0 on ({@code field_caps.inference_field}); 9.3 and 9.4 advertise the same ES|QL capabilities but report the field as
 * {@code text}. The version tests therefore skip unless every remote node has that feature. A remote without it is checked by
 * {@code testRemoteThatReportsSemanticTextAsText*} instead: the field is plain text there, so there is no version reason to give.
 * <p>
 * Both clusters use built-in {@code openai} endpoints with the same id, each pointing at its own {@link MockWebServer}, so a
 * request that reaches the wrong server is visible. This runs on remotes of any version because it needs no test plugin. The mock
 * embeds a text as {@code [1 + occurrences of "dragon", 1 + occurrences of "knight"]}, so the best chunk for "dragons" is the one
 * about dragons and no two chunks of a document tie.
 * <p>
 * Chunk mode is snapshot-only, so every test skips unless the coordinating cluster advertises
 * {@code fn_top_snippets_semantic_chunks}: that covers release builds and {@code #oldToNew}. The base {@code javaRestTest} task is
 * disabled by the bwc-test plugin, so the current-to-current case runs under {@code topSnippetsChunksCurrentToCurrent} and the
 * old-remote case under {@code #newToOld}. {@code skip_unavailable} is fixed when a cluster starts, so
 * {@link RemoteTopSnippetsChunksSkipUnavailableIT} runs the same tests with it set to {@code false}.
 * <p>
 * No loader warning is asserted here: field-level security needs security, which these clusters don't have, and a current index
 * can't use the legacy {@code semantic_text} format. {@code RemoteClusterSecurityTopSnippetsChunksIT} asserts the location of a
 * warning raised on a remote data node, and {@code TopSnippetsChunksUpgradeIT} that of the legacy-format warning.
 */
@ThreadLeakFilters(filters = TestClustersThreadFilter.class)
public class RemoteTopSnippetsChunksIT extends ESRestTestCase {
    private static final String CHUNKS_CAPABILITY = "fn_top_snippets_semantic_chunks";
    private static final String TOP_SNIPPETS_CAPABILITY = "top_snippets_function";
    private static final String SEMANTIC_TEXT_CAPABILITY = EsqlCapabilities.Cap.SEMANTIC_TEXT_FIELD_CAPS.capabilityName();
    private static final String ENDPOINT = "mock-embeddings";
    private static final String GONE_ENDPOINT = "mock-gone";
    private static final String LOCAL_INDEX = "docs-local";
    private static final String REMOTE_INDEX = "docs-remote";
    private static final String NO_ENDPOINT_INDEX = "docs-no-endpoint";
    private static final String REMOTE_PREFIX = Clusters.REMOTE_CLUSTER_NAME + ":";
    private static final String VERSION_REASON = "at least one queried node or cluster runs a version that cannot return them";
    private static final String NOT_SEMANTIC_REASON = "it is not a semantic_text field";
    private static final String NOT_SEMANTIC_ERROR =
        "[TOP_SNIPPETS] with \"type\": \"semantic\" cannot return the stored chunks of [body]: " + NOT_SEMANTIC_REASON + ".";
    private static final String MIXED_MAPPING_REASON = "it is not a semantic_text field in every queried index. "
        + "Query only the semantic_text indices";
    private static final String MIXED_MAPPING_ERROR =
        "[TOP_SNIPPETS] with \"type\": \"semantic\" cannot return the stored chunks of [body]: " + MIXED_MAPPING_REASON + ".";
    private static final String MIXED_MAPPING_WARNING = "Line \\d+:\\d+: \\[TOP_SNIPPETS\\] returns lexical snippets instead of the stored "
        + "chunks of \\[body\\]: "
        + MIXED_MAPPING_REASON
        + "\\.";
    /** Marks {@code semantic_text} as an inference field in field-caps responses, which only 9.5.0 and later nodes do. */
    private static final String INFERENCE_FIELD_CAPS = FieldCapabilitiesFeatures.FIELD_CAPS_INFERENCE_FIELD.id();
    private static final String VERSION_ERROR = "[TOP_SNIPPETS] with \"type\": \"semantic\" cannot return the stored chunks of [body]: "
        + VERSION_REASON
        + ".";
    private static final String FALLBACK_WARNING = "Line \\d+:\\d+: \\[TOP_SNIPPETS\\] returns lexical snippets instead of the stored "
        + "chunks of \\[body\\]: "
        + VERSION_REASON
        + "\\.";

    /**
     * A document and the chunk of its body that {@code TOP_SNIPPETS(body, "dragons", {"type": "semantic", "num_snippets": 1})} returns,
     * without its leading space. Bodies are chunked by ten words with one word of overlap, so every body of nineteen words has two
     * chunks: one about dragons and one about knights. No two documents, in either cluster, share a chunk, so a chunk that ends up
     * on the wrong row or comes from the wrong cluster is visible. Group {@code b} is the one the {@code IN} subquery rejects.
     */
    private record Doc(String id, String group, String body, String bestChunk) {}

    private static final List<Doc> LOCAL_DOCS = List.of(
        new Doc(
            "local-1",
            "a",
            "dragons breathe fire over the ancient mountain caves tonight and "
                + "knights sleep soundly inside their castle walls until morning",
            "dragons breathe fire over the ancient mountain caves tonight and"
        ),
        new Doc(
            "local-2",
            "a",
            "knights sleep soundly inside their castle walls until morning today "
                + "dragons breathe fire in the old mountain caves tonight tomorrow",
            "today dragons breathe fire in the old mountain caves tonight"
        ),
        new Doc(
            "local-3",
            "b",
            "dragons nest beside the quiet lake all winter long and knights rest within their stone towers until spring arrives",
            "dragons nest beside the quiet lake all winter long and"
        )
    );
    private static final List<Doc> REMOTE_DOCS = List.of(
        new Doc(
            "remote-1",
            "a",
            "dragons guard golden hoards beneath the frozen northern peaks and "
                + "knights sleep soundly inside their castle walls until morning",
            "dragons guard golden hoards beneath the frozen northern peaks and"
        ),
        new Doc(
            "remote-2",
            "a",
            "knights ride bravely through the misty valley before sunrise and "
                + "dragons circle high above the burning village tonight tomorrow",
            "and dragons circle high above the burning village tonight tomorrow"
        ),
        new Doc(
            "remote-3",
            "b",
            "dragons soar over the silver river every single morning and knights polish their armor inside the castle courtyard noon",
            "dragons soar over the silver river every single morning and"
        )
    );
    /** What an older remote gets: the default chunking, and one document the lexical call matches and one it doesn't. */
    private static final List<Doc> OLD_REMOTE_DOCS = List.of(
        new Doc("remote-1", "a", "dragons breathe fire", null),
        new Doc("remote-2", "a", "knights sleep in castles", null)
    );
    private static final String SEMANTIC_ONE = "{\"type\": \"semantic\", \"num_snippets\": 1}";
    /** More than any query needs, so an extra request is counted rather than failing for lack of a response. */
    private static final int QUEUED_RESPONSES = 10;

    private static MockWebServer localServer;
    private static MockWebServer remoteServer;

    static ElasticsearchCluster remoteCluster = Clusters.remoteCluster();
    static ElasticsearchCluster localCluster = Clusters.localCluster(remoteCluster);

    @ClassRule
    public static TestRule clusterRule = RuleChain.outerRule(remoteCluster).around(localCluster);

    @BeforeClass
    public static void startServers() throws IOException {
        localServer = new MockWebServer();
        localServer.start();
        remoteServer = new MockWebServer();
        remoteServer.start();
    }

    @AfterClass
    public static void stopServers() {
        localServer.close();
        remoteServer.close();
    }

    @Override
    protected String getTestRestCluster() {
        return localCluster.getHttpAddresses();
    }

    @Before
    public void assumeTheCoordinatorHasChunkMode() {
        assumeTrue(
            "the coordinating cluster has TOP_SNIPPETS chunk mode",
            RestEsqlTestCase.hasCapabilities(adminClient(), List.of(CHUNKS_CAPABILITY, SEMANTIC_TEXT_CAPABILITY))
        );
    }

    @After
    public void deleteIndicesAndEndpoints() throws IOException {
        deleteIndices(adminClient(), LOCAL_INDEX);
        try (RestClient remote = remoteClusterClient()) {
            deleteIndices(remote, REMOTE_INDEX + "," + NO_ENDPOINT_INDEX);
            deleteEndpoint(adminClient(), ENDPOINT);
            deleteEndpoint(remote, ENDPOINT);
            deleteEndpoint(remote, GONE_ENDPOINT);
        }
        localServer.clearResponses();
        remoteServer.clearResponses();
    }

    public void testEachClusterEmbedsTheQueryWithItsOwnEndpoint() throws IOException {
        assumeBothClustersAreCurrent();
        createLocalIndex();
        createRemoteIndex();
        clearRequests();
        enqueueEmbeddings(localServer);
        enqueueEmbeddings(remoteServer);

        Rows rows = runEsql(chunksQuery(LOCAL_INDEX + "," + REMOTE_PREFIX + REMOTE_INDEX, SEMANTIC_ONE));

        assertThat(rows.titles(), equalTo(allTitles()));
        assertEveryDocumentReturnsItsBestChunk(rows, allDocs());
        assertThat("no fallback", rows.warnings(), not(hasItem(containsString("returns lexical snippets"))));
        assertThat("requests to the local endpoint", localServer.requests(), hasSize(1));
        assertThat("requests to the remote endpoint", remoteServer.requests(), hasSize(1));
        assertThat(localServer.requests().getFirst().getBody(), containsString("dragons"));
        assertThat(remoteServer.requests().getFirst().getBody(), containsString("dragons"));
    }

    /** {@code auto} is the default, so a call without {@code type} returns the same chunks as {@code type: semantic}. */
    public void testAutoReturnsTheChunksOfBothClusters() throws IOException {
        assumeBothClustersAreCurrent();
        createLocalIndex();
        createRemoteIndex();
        String indices = LOCAL_INDEX + "," + REMOTE_PREFIX + REMOTE_INDEX;

        enqueueEmbeddings(localServer);
        enqueueEmbeddings(remoteServer);
        Rows semantic = runEsql(chunksQuery(indices, SEMANTIC_ONE));
        enqueueEmbeddings(localServer);
        enqueueEmbeddings(remoteServer);
        Rows explicitAuto = runEsql(chunksQuery(indices, "{\"type\": \"auto\", \"num_snippets\": 1}"));
        enqueueEmbeddings(localServer);
        enqueueEmbeddings(remoteServer);
        Rows defaultType = runEsql(chunksQuery(indices, "{\"num_snippets\": 1}"));

        assertEveryDocumentReturnsItsBestChunk(semantic, allDocs());
        assertThat(explicitAuto.values(), equalTo(semantic.values()));
        assertThat(defaultType.values(), equalTo(semantic.values()));
        assertThat("no fallback", defaultType.warnings(), not(hasItem(containsString("returns lexical snippets"))));
    }

    public void testChunksOfAnIndexOnlyOnTheRemoteCluster() throws IOException {
        assumeBothClustersAreCurrent();
        createRemoteIndex();
        clearRequests();
        enqueueEmbeddings(remoteServer);

        Rows rows = runEsql(chunksQuery(REMOTE_PREFIX + REMOTE_INDEX, SEMANTIC_ONE));

        assertThat(rows.titles(), equalTo(titles(REMOTE_DOCS)));
        assertEveryDocumentReturnsItsBestChunk(rows, REMOTE_DOCS);
        assertThat("requests to the remote endpoint", remoteServer.requests(), hasSize(1));
        assertThat("the local cluster embeds nothing for an index it doesn't search", localServer.requests(), hasSize(0));
    }

    /**
     * The chunks from a remote data node equal what the {@code semantic} highlighter returns on the remote cluster itself, fragment for
     * fragment and in the same order, for both {@code order} values.
     */
    public void testRemoteChunksEqualTheDslHighlighterOfTheRemoteCluster() throws IOException {
        assumeBothClustersAreCurrent();
        createRemoteIndex();

        try (RestClient remote = remoteClusterClient()) {
            for (String order : List.of("score", "none")) {
                enqueueEmbeddings(remoteServer);
                Rows rows = runEsql(
                    chunksQuery(REMOTE_PREFIX + REMOTE_INDEX, "{\"type\": \"semantic\", \"num_snippets\": 2, \"order\": \"" + order + "\"}")
                );
                Map<String, List<String>> esql = new LinkedHashMap<>();
                for (List<?> row : rows.values()) {
                    esql.put((String) row.get(0), toStrings(row.get(1)));
                }

                enqueueEmbeddings(remoteServer);
                Map<String, List<String>> dsl = dslFragments(remote, order);

                assertThat("order [" + order + "]", esql, equalTo(dsl));
                assertThat("a document has two chunks, so the comparison is not empty", esql.get("remote-1"), hasSize(2));
            }
        }
    }

    /**
     * Documents of the same group keep their own chunks through {@code INLINE STATS ... BY}, which joins the aggregate back onto
     * every row, on both clusters. Group {@code a} has two documents in each cluster and group {@code b} one, so a join that mixes up
     * the groups or duplicates a row shows in the counts. The assertions are by document id and cover every row.
     */
    public void testGroupedInlineStatsKeepsTheChunksOfEachDocument() throws IOException {
        assumeBothClustersAreCurrent();
        assumeTrue(
            "INLINE STATS over a remote cluster",
            RestEsqlTestCase.hasCapabilities(adminClient(), List.of(EsqlCapabilities.Cap.INLINE_STATS_SUPPORTS_REMOTE.capabilityName()))
        );
        createLocalIndex();
        createRemoteIndex();
        enqueueEmbeddings(localServer);
        enqueueEmbeddings(remoteServer);

        Rows rows = runEsql(
            "FROM "
                + LOCAL_INDEX
                + ","
                + REMOTE_PREFIX
                + REMOTE_INDEX
                + " METADATA _id | INLINE STATS n = COUNT(*) BY grp | EVAL chunks = TOP_SNIPPETS(body, \"dragons\", "
                + SEMANTIC_ONE
                + ") | KEEP _id, n, chunks | SORT _id | LIMIT 10"
        );

        Map<String, Object> groupSizes = new LinkedHashMap<>();
        rows.values().forEach(row -> groupSizes.put((String) row.get(0), row.get(1)));
        Map<String, Object> expectedSizes = new LinkedHashMap<>();
        allDocs().forEach(doc -> expectedSizes.put(doc.id(), doc.group().equals("a") ? 4 : 2));
        assertThat(groupSizes, equalTo(expectedSizes));
        assertEveryDocumentReturnsItsBestChunk(rows, allDocs());
    }

    /**
     * The same through a semi join: the {@code IN} subquery lets group {@code a} through and rejects the {@code b} document of each
     * cluster, and the chunks stay with their documents. Without the semi join the {@code b} documents would be returned.
     */
    public void testInSubqueryKeepsTheChunksOfEachDocument() throws IOException {
        assumeBothClustersAreCurrent();
        assumeTrue(
            "IN subqueries",
            RestEsqlTestCase.hasCapabilities(adminClient(), List.of(EsqlCapabilities.Cap.WHERE_IN_SUBQUERY_WITHOUT_VIEW.capabilityName()))
        );
        createLocalIndex();
        createRemoteIndex();
        enqueueEmbeddings(localServer);
        enqueueEmbeddings(remoteServer);
        String indices = LOCAL_INDEX + "," + REMOTE_PREFIX + REMOTE_INDEX;

        Rows rows = runEsql(
            "FROM "
                + indices
                + " METADATA _id | WHERE grp IN (FROM "
                + indices
                + " | WHERE grp == \"a\" | KEEP grp) | EVAL chunks = TOP_SNIPPETS(body, \"dragons\", "
                + SEMANTIC_ONE
                + ") | KEEP _id, chunks | SORT _id | LIMIT 10"
        );

        List<Doc> groupA = allDocs().stream().filter(doc -> doc.group().equals("a")).toList();
        assertEveryDocumentReturnsItsBestChunk(rows, groupA);
    }

    /**
     * {@code highlight} wraps each chunk in the tags. The tags travel in the chunk column's config, so each cluster's data nodes
     * wrap the chunks as they load the column, the remote one with the tags it read from the plan it received. The filter reads the
     * wrapped chunks before the cut. Every document keeps its own best chunk, whole and wrapped, with the space a chunk starts with
     * outside the tags, so a row the filter dropped, a chunk left bare or a chunk wrapped twice shows.
     */
    public void testHighlightBeforeTheCutWrapsTheChunksOfBothClusters() throws IOException {
        assumeBothClustersAreCurrent();
        createLocalIndex();
        createRemoteIndex();
        enqueueEmbeddings(localServer);
        enqueueEmbeddings(remoteServer);

        Rows rows = runEsql(
            "FROM "
                + LOCAL_INDEX
                + ","
                + REMOTE_PREFIX
                + REMOTE_INDEX
                + " | EVAL chunks = TOP_SNIPPETS(body, \"dragons\", {\"type\": \"semantic\", \"num_snippets\": 1, \"highlight\": true})"
                + " | WHERE chunks LIKE \"*<em>*</em>*\""
                + " | KEEP title, chunks | SORT title | LIMIT 10"
        );

        assertThat(rows.titles(), equalTo(allTitles()));
        for (List<?> row : rows.values()) {
            Doc doc = allDocs().stream().filter(d -> d.id().equals(row.get(0))).findFirst().orElseThrow();
            assertThat("chunk of " + doc.id(), String.valueOf(row.getLast()).strip(), equalTo("<em>" + doc.bestChunk() + "</em>"));
        }
        assertThat("no fallback", rows.warnings(), not(hasItem(containsString("returns lexical snippets"))));
    }

    /**
     * The hybrid search shape over both clusters: two branches, {@code FUSE} by the document, and the chunks of every document.
     * {@code local-1} and {@code remote-1} are in both branches, the others in one. Every document keeps its own best chunk, and
     * each cluster embeds the query once for every chunk column. {@code auto} doesn't fetch across clusters, so each branch scores
     * the chunks of its own rows on the cluster that holds them and {@code FUSE} keeps one copy per document. The
     * {@code fetch_phase} pragma fetches the chunks of the winners instead, under one column whose query each cluster embeds
     * for its own indices.
     */
    public void testFuseKeepsTheChunksOfEachDocumentOfBothClusters() throws IOException {
        assumeBothClustersAreCurrent();
        assumeTrue(
            "FORK and FUSE over remote indices, and TOP_SNIPPETS chunks after them",
            RestEsqlTestCase.hasCapabilities(
                adminClient(),
                List.of(
                    EsqlCapabilities.Cap.ENABLE_FORK_FOR_REMOTE_INDICES_V2.capabilityName(),
                    EsqlCapabilities.Cap.FORK_V9.capabilityName(),
                    EsqlCapabilities.Cap.FUSE_V6.capabilityName(),
                    "fn_top_snippets_semantic_chunks_after_fork"
                )
            )
        );
        createLocalIndex();
        createRemoteIndex();
        String query = "FROM "
            + LOCAL_INDEX
            + ","
            + REMOTE_PREFIX
            + REMOTE_INDEX
            + " METADATA _id, _index, _score"
            + " | FORK (WHERE grp == \"a\" | SORT title | LIMIT 10) (WHERE grp == \"b\" OR title LIKE \"*-1\" | SORT title | LIMIT 10)"
            + " | FUSE"
            + " | SORT title"
            + " | LIMIT 10"
            + " | EVAL chunks = TOP_SNIPPETS(body, \"dragons\", {\"num_snippets\": 1})"
            + " | KEEP title, chunks";

        for (Boolean fetchPhase : Arrays.asList(null, true)) {
            clearRequests();
            enqueueEmbeddings(localServer);
            enqueueEmbeddings(remoteServer);

            Rows rows = runEsql(query, fetchPhase);

            String pragma = "fetch_phase [" + fetchPhase + "]: ";
            assertThat(pragma, rows.titles(), equalTo(allTitles()));
            assertEveryDocumentReturnsItsBestChunk(rows, allDocs());
            assertThat(pragma + "no fallback", rows.warnings(), not(hasItem(containsString("returns lexical snippets"))));
            assertThat(pragma + "requests to the local endpoint", localServer.requests(), hasSize(1));
            assertThat(pragma + "requests to the remote endpoint", remoteServer.requests(), hasSize(1));
        }
    }

    /**
     * The remote has the index but not the endpoint, so it can't embed the query. {@code skip_unavailable} only skips a remote that
     * can't be reached, so the query fails whatever the setting, which both variants of this class check.
     */
    public void testRemoteWithoutTheEndpointFailsTheQuery() throws IOException {
        assumeBothClustersAreCurrent();
        createLocalIndex();
        createRemoteIndexWithoutItsEndpoint();
        enqueueEmbeddings(localServer);

        ResponseException e = expectThrows(
            ResponseException.class,
            () -> runEsql(chunksQuery(LOCAL_INDEX + "," + REMOTE_PREFIX + NO_ENDPOINT_INDEX, SEMANTIC_ONE))
        );

        assertThat(e.getMessage(), containsString("Inference endpoint not found [" + GONE_ENDPOINT + "]"));
    }

    /**
     * What an old peer returns for a lexical call, as far as it can be run here: a matching document returns its whole text, which
     * these bodies are shorter than a snippet, and a document the call doesn't match keeps its row with {@code null}. The old-remote
     * tests below assert the same cells, so this pins what they expect on the current version.
     */
    public void testLexicalReturnsTheTextOfMatchingDocumentsAndNullForTheRest() throws IOException {
        assumeBothClustersAreCurrent();
        createLocalIndex();
        createRemoteIndex();
        String indices = LOCAL_INDEX + "," + REMOTE_PREFIX + REMOTE_INDEX;
        String lexical = "{\"type\": \"lexical\", \"num_snippets\": 1}";

        Rows matching = runEsql(chunksQuery(indices, lexical));
        assertThat(matching.titles(), equalTo(allTitles()));
        allDocs().forEach(doc -> assertLexicalCells("matching", matching, doc.id(), doc.body()));

        Rows missing = runEsql(chunksQuery(indices, "wizards", lexical));
        assertThat(missing.titles(), equalTo(allTitles()));
        allDocs().forEach(doc -> assertLexicalCells("not matching", missing, doc.id(), null));
    }

    /**
     * The old remote can't read the chunk column, so under {@code auto} the coordinator answers with lexical snippets and a warning,
     * for the local index too, instead of failing on the remote data node. Whatever {@code skip_unavailable} says, nothing is
     * skipped: the remote is reachable.
     * <p>
     * The rows are the ones {@code type: lexical} returns. Every local document matches "dragons", so it returns its whole body. The
     * remote's matching document does too, and the one that doesn't match keeps its row with {@code null}. That the cells are
     * not all {@code null} is what shows the old remote read the {@code semantic_text} value at all.
     */
    public void testOldRemoteFallsBackToLexicalUnderAuto() throws IOException {
        assumeTheRemoteIdentifiesSemanticText();
        createLocalIndex();
        createOldRemoteIndex();
        String indices = LOCAL_INDEX + "," + REMOTE_PREFIX + REMOTE_INDEX;
        Rows lexical = runEsql(chunksQuery(indices, "{\"type\": \"lexical\", \"num_snippets\": 1}"));
        assertThat(lexical.warnings(), not(hasItem(containsString("returns lexical snippets"))));

        for (String options : List.of("{\"type\": \"auto\", \"num_snippets\": 1}", "{\"num_snippets\": 1}")) {
            Rows rows = runEsql(chunksQuery(indices, options));

            assertThat(options, rows.titles(), equalTo(List.of("local-1", "local-2", "local-3", "remote-1", "remote-2")));
            assertThat(options, rows.values(), equalTo(lexical.values()));
            assertLexicalCells(options, rows, "local-1", LOCAL_DOCS.get(0).body());
            assertLexicalCells(options, rows, "local-2", LOCAL_DOCS.get(1).body());
            assertLexicalCells(options, rows, "local-3", LOCAL_DOCS.get(2).body());
            assertLexicalCells(options, rows, "remote-1", "dragons breathe fire");
            assertLexicalCells(options, rows, "remote-2", null);
            assertThat(options, rows.warnings(), hasItem(matchesPattern(FALLBACK_WARNING)));
        }
    }

    /**
     * {@code highlight} does not ask for lexical snippets, so with an old remote it falls back under {@code auto} like any other
     * call: with the version warning, and the term tags of lexical snippets, in the same cells {@code type: lexical} returns. A
     * remote that reports {@code semantic_text} runs 9.5.0 or later, so it has {@code highlight} too.
     */
    public void testHighlightOnAnOldRemoteFallsBackToTermTagsUnderAuto() throws IOException {
        assumeTheRemoteIdentifiesSemanticText();
        createLocalIndex();
        createOldRemoteIndex();
        String indices = LOCAL_INDEX + "," + REMOTE_PREFIX + REMOTE_INDEX;
        Rows lexical = runEsql(chunksQuery(indices, "{\"type\": \"lexical\", \"num_snippets\": 1, \"highlight\": true}"));
        assertThat(lexical.warnings(), not(hasItem(containsString("returns lexical snippets"))));

        for (String options : List.of(
            "{\"type\": \"auto\", \"num_snippets\": 1, \"highlight\": true}",
            "{\"num_snippets\": 1, \"highlight\": true}"
        )) {
            Rows rows = runEsql(chunksQuery(indices, options));

            assertThat(options, rows.titles(), equalTo(List.of("local-1", "local-2", "local-3", "remote-1", "remote-2")));
            assertThat(options, rows.values(), equalTo(lexical.values()));
            for (Doc doc : LOCAL_DOCS) {
                assertLexicalCells(options, rows, doc.id(), doc.body().replace("dragons", "<em>dragons</em>"));
            }
            assertLexicalCells(options, rows, "remote-1", "<em>dragons</em> breathe fire");
            assertLexicalCells(options, rows, "remote-2", null);
            assertThat(options, rows.warnings(), hasItem(matchesPattern(FALLBACK_WARNING)));
        }
    }

    /** Under {@code semantic} the same query fails during analysis with the reason, before any request reaches the remote. */
    public void testOldRemoteGivesTheErrorUnderSemantic() throws IOException {
        assumeTheRemoteIdentifiesSemanticText();
        createOldRemoteIndex();

        ResponseException e = expectThrows(ResponseException.class, () -> runEsql(chunksQuery(REMOTE_PREFIX + REMOTE_INDEX, SEMANTIC_ONE)));

        assertThat(e.getResponse().getStatusLine().getStatusCode(), equalTo(400));
        assertThat(errorReason(e), containsString(VERSION_ERROR));
    }

    /**
     * {@code lexical} never needs the new version, so it neither warns nor fails, and the {@code type} option, which the old remote
     * doesn't know, is not sent. The matching document returns its text and the other one {@code null}.
     */
    public void testOldRemoteIsUnaffectedByTypeLexical() throws IOException {
        assumeTheRemoteIdentifiesSemanticText();
        createOldRemoteIndex();

        Rows rows = runEsql(chunksQuery(REMOTE_PREFIX + REMOTE_INDEX, "{\"type\": \"lexical\", \"num_snippets\": 1}"));

        assertThat(rows.titles(), equalTo(List.of("remote-1", "remote-2")));
        assertLexicalCells("lexical", rows, "remote-1", "dragons breathe fire");
        assertLexicalCells("lexical", rows, "remote-2", null);
        assertThat(rows.warnings(), not(hasItem(containsString("returns lexical snippets"))));
    }

    /**
     * A remote before 9.5.0 reports {@code semantic_text} as plain {@code text}, without the inference marker, so the coordinator
     * never sees a {@code semantic_text} field there and never reaches the version check. On its own it is a text field: {@code auto}
     * returns lexical rows without a warning, and {@code semantic} fails because the field isn't {@code semantic_text}.
     */
    public void testRemoteThatReportsSemanticTextAsTextIsNotSemantic() throws IOException {
        assumeTheRemoteReportsSemanticTextAsText();
        createOldRemoteIndex();

        Rows rows = runEsql(chunksQuery(REMOTE_PREFIX + REMOTE_INDEX, "{\"type\": \"auto\", \"num_snippets\": 1}"));
        assertThat(rows.titles(), equalTo(List.of("remote-1", "remote-2")));
        assertThat(rows.warnings(), not(hasItem(containsString("returns lexical snippets"))));

        ResponseException e = expectThrows(ResponseException.class, () -> runEsql(chunksQuery(REMOTE_PREFIX + REMOTE_INDEX, SEMANTIC_ONE)));
        assertThat(e.getResponse().getStatusLine().getStatusCode(), equalTo(400));
        assertThat(errorReason(e), containsString(NOT_SEMANTIC_ERROR));
    }

    /**
     * Next to the current local index that remote makes the field a {@code semantic_text} field in one index and a text field in
     * the other, which is the reason the call gives, not the version.
     */
    public void testRemoteThatReportsSemanticTextAsTextMakesTheMappingMixed() throws IOException {
        assumeTheRemoteReportsSemanticTextAsText();
        createLocalIndex();
        createOldRemoteIndex();
        String indices = LOCAL_INDEX + "," + REMOTE_PREFIX + REMOTE_INDEX;

        Rows rows = runEsql(chunksQuery(indices, "{\"type\": \"auto\", \"num_snippets\": 1}"));
        assertThat(rows.titles(), equalTo(List.of("local-1", "local-2", "local-3", "remote-1", "remote-2")));
        assertThat(rows.warnings(), hasItem(matchesPattern(MIXED_MAPPING_WARNING)));

        ResponseException e = expectThrows(ResponseException.class, () -> runEsql(chunksQuery(indices, SEMANTIC_ONE)));
        assertThat(e.getResponse().getStatusLine().getStatusCode(), equalTo(400));
        assertThat(errorReason(e), containsString(MIXED_MAPPING_ERROR));
    }

    private static String chunksQuery(String indices, String options) {
        return chunksQuery(indices, "dragons", options);
    }

    private static String chunksQuery(String indices, String queryText, String options) {
        return "FROM "
            + indices
            + " | EVAL chunks = TOP_SNIPPETS(body, \""
            + queryText
            + "\", "
            + options
            + ") | KEEP title, chunks | SORT title | LIMIT 10";
    }

    private static void assumeBothClustersAreCurrent() {
        assumeTrue("both clusters run the current version", bothClustersAreCurrent());
    }

    private static boolean bothClustersAreCurrent() {
        return Clusters.localClusterVersion().equals(Version.CURRENT) && Clusters.remoteClusterVersion().equals(Version.CURRENT);
    }

    /** An old remote only gets the lexical fallback if it can run {@code TOP_SNIPPETS} and report {@code semantic_text} at all. */
    private void assumeTheRemoteIsOldButHasTopSnippets() throws IOException {
        assumeTrue("the remote cluster is older than the current version", Clusters.remoteClusterVersion().before(Version.CURRENT));
        try (RestClient remote = remoteClusterClient()) {
            assumeTrue(
                "the remote cluster has TOP_SNIPPETS and semantic_text field caps",
                RestEsqlTestCase.hasCapabilities(remote, List.of(TOP_SNIPPETS_CAPABILITY, SEMANTIC_TEXT_CAPABILITY))
            );
        }
    }

    /**
     * The version diagnostic needs the coordinator to see a {@code semantic_text} field on the remote. Both ES|QL capabilities exist
     * from 9.3 on, but a field-caps response only carries the inference marker, {@code field_caps.inference_field}, from 9.5.0.
     */
    private void assumeTheRemoteIdentifiesSemanticText() throws IOException {
        assumeTheRemoteIsOldButHasTopSnippets();
        try (RestClient remote = remoteClusterClient()) {
            assumeTrue(
                "every remote node marks semantic_text as an inference field (9.5.0 or later)",
                everyNodeMarksInferenceFields(remote)
            );
        }
    }

    /** The counterpart: a remote that has {@code TOP_SNIPPETS} but reports {@code semantic_text} as {@code text}. */
    private void assumeTheRemoteReportsSemanticTextAsText() throws IOException {
        assumeTheRemoteIsOldButHasTopSnippets();
        try (RestClient remote = remoteClusterClient()) {
            assumeFalse("no remote node marks semantic_text as an inference field (before 9.5.0)", anyNodeMarksInferenceFields(remote));
        }
    }

    private static boolean everyNodeMarksInferenceFields(RestClient client) throws IOException {
        Map<String, Set<String>> features = getClusterStateFeatures(client);
        return features.isEmpty() == false
            && features.values().stream().allMatch(nodeFeatures -> nodeFeatures.contains(INFERENCE_FIELD_CAPS));
    }

    private static boolean anyNodeMarksInferenceFields(RestClient client) throws IOException {
        return getClusterStateFeatures(client).values().stream().anyMatch(nodeFeatures -> nodeFeatures.contains(INFERENCE_FIELD_CAPS));
    }

    private static List<Doc> allDocs() {
        return Stream.concat(LOCAL_DOCS.stream(), REMOTE_DOCS.stream()).toList();
    }

    private static List<Object> titles(List<Doc> docs) {
        return docs.stream().<Object>map(Doc::id).toList();
    }

    private static List<Object> allTitles() {
        return titles(allDocs());
    }

    /**
     * Returns exactly the documents given, each once, and each with its own best chunk: no row is missing, extra or repeated, and no
     * chunk sits on another document's row. The id is the first column and the chunks the last.
     */
    private static void assertEveryDocumentReturnsItsBestChunk(Rows rows, List<Doc> docs) {
        List<Object> ids = rows.values().stream().<Object>map(row -> row.get(0)).toList();
        assertThat("one row per document", ids, containsInAnyOrder(titles(docs).toArray()));
        for (List<?> row : rows.values()) {
            Doc doc = docs.stream().filter(d -> d.id().equals(row.get(0))).findFirst().orElseThrow();
            assertThat("chunk of " + doc.id(), String.valueOf(row.getLast()).strip(), equalTo(doc.bestChunk()));
        }
    }

    /** The lexical cell of a document: its whole text when the call matches it, {@code null} when it doesn't. */
    private static void assertLexicalCells(String message, Rows rows, String id, String expected) {
        List<?> row = rows.values().stream().filter(r -> id.equals(r.get(0))).findFirst().orElseThrow();
        Object cell = row.getLast();
        assertThat(message + ": snippet of " + id, cell == null ? null : String.valueOf(cell).strip(), equalTo(expected));
    }

    private Rows runEsql(String query) throws IOException {
        return runEsql(query, null);
    }

    /** Runs {@code query} with the {@code fetch_phase} pragma, or without it if {@code fetchPhase} is {@code null}. */
    private Rows runEsql(String query, @Nullable Boolean fetchPhase) throws IOException {
        Request request = new Request("POST", "/_query");
        XContentBuilder body = JsonXContent.contentBuilder().startObject().field("query", query);
        if (fetchPhase != null) {
            body.field("accept_pragma_risks", true).startObject("pragma").field("fetch_phase", fetchPhase).endObject();
        }
        request.setJsonEntity(Strings.toString(body.endObject()));
        request.setOptions(RequestOptions.DEFAULT.toBuilder().setWarningsHandler(WarningsHandler.PERMISSIVE));
        Response response = client().performRequest(request);
        List<List<?>> values = ((List<?>) entityAsMap(response).get("values")).stream().<List<?>>map(row -> (List<?>) row).toList();
        return new Rows(values, response.getWarnings());
    }

    private record Rows(List<List<?>> values, List<String> warnings) {
        List<Object> titles() {
            return values.stream().<Object>map(row -> row.get(0)).toList();
        }
    }

    private static String errorReason(ResponseException e) throws IOException {
        return ObjectPath.createFromResponse(e.getResponse()).evaluate("error.reason");
    }

    private static List<String> toStrings(Object cell) {
        return cell instanceof List<?> many ? many.stream().map(String.class::cast).toList() : List.of((String) cell);
    }

    /** The fragments of the {@code semantic} highlighter on the remote cluster, by document title. */
    private static Map<String, List<String>> dslFragments(RestClient remote, String order) throws IOException {
        Request request = new Request("POST", "/" + REMOTE_INDEX + "/_search");
        request.setJsonEntity(Strings.format("""
            {
              "size": 10,
              "_source": ["title"],
              "query": {"semantic": {"field": "body", "query": "dragons"}},
              "highlight": {"fields": {"body": {"type": "semantic", "number_of_fragments": 2, "order": "%s"}}}
            }
            """, order));
        ObjectPath response = ObjectPath.createFromResponse(remote.performRequest(request));
        Map<String, List<String>> fragmentsByTitle = new LinkedHashMap<>();
        for (Object hit : response.<List<?>>evaluate("hits.hits")) {
            Map<?, ?> hitMap = (Map<?, ?>) hit;
            String title = (String) ((Map<?, ?>) hitMap.get("_source")).get("title");
            fragmentsByTitle.put(title, toStrings(((Map<?, ?>) hitMap.get("highlight")).get("body")));
        }
        return fragmentsByTitle;
    }

    private void createRemoteIndex() throws IOException {
        try (RestClient remote = remoteClusterClient()) {
            createIndex(remote, remoteServer, ENDPOINT, REMOTE_INDEX, REMOTE_DOCS, true);
        }
    }

    /** For an older remote, which gets the default chunking and short documents. */
    private void createOldRemoteIndex() throws IOException {
        try (RestClient remote = remoteClusterClient()) {
            createIndex(remote, remoteServer, ENDPOINT, REMOTE_INDEX, OLD_REMOTE_DOCS, false);
        }
        clearRequests();
    }

    private static void clearRequests() {
        localServer.clearRequests();
        remoteServer.clearRequests();
    }

    private void createLocalIndex() throws IOException {
        createIndex(adminClient(), localServer, ENDPOINT, LOCAL_INDEX, LOCAL_DOCS, true);
    }

    /** Indexes documents through an endpoint, then deletes the endpoint. */
    private void createRemoteIndexWithoutItsEndpoint() throws IOException {
        try (RestClient remote = remoteClusterClient()) {
            createIndex(remote, remoteServer, GONE_ENDPOINT, NO_ENDPOINT_INDEX, REMOTE_DOCS, true);
            Request delete = new Request("DELETE", "/_inference/" + GONE_ENDPOINT);
            delete.addParameter("force", "true");
            assertOK(remote.performRequest(delete));
        }
    }

    /**
     * Creates the endpoint and an index of the documents. An older cluster may not know {@code chunking_settings}, so it only gets
     * them if {@code chunking}.
     */
    private static void createIndex(
        RestClient client,
        MockWebServer server,
        String endpoint,
        String index,
        List<Doc> docs,
        boolean chunking
    ) throws IOException {
        enqueueEmbeddings(server);
        Request create = new Request("PUT", "/_inference/text_embedding/" + endpoint);
        create.setJsonEntity(Strings.format("""
            {
              "service": "openai",
              "service_settings": {
                "api_key": "test-key",
                "url": "http://%s",
                "model_id": "text-embedding-ada-002",
                "similarity": "cosine"
              }
            }
            """, server.getHttpAddress()));
        assertOK(client.performRequest(create));

        Request mapping = new Request("PUT", "/" + index);
        mapping.setJsonEntity(Strings.format("""
            {
              "mappings": {
                "properties": {
                  "title": {"type": "keyword"},
                  "grp": {"type": "keyword"},
                  "body": {
                    "type": "semantic_text",
                    "inference_id": "%s"%s
                  }
                }
              }
            }
            """, endpoint, chunking ? ", \"chunking_settings\": {\"strategy\": \"word\", \"max_chunk_size\": 10, \"overlap\": 1}" : ""));
        assertOK(client.performRequest(mapping));

        for (Doc doc : docs) {
            Request request = new Request("PUT", "/" + index + "/_doc/" + doc.id());
            request.addParameter("refresh", "true");
            request.setJsonEntity(
                Strings.format("{\"title\": \"%s\", \"grp\": \"%s\", \"body\": \"%s\"}", doc.id(), doc.group(), doc.body())
            );
            assertOK(client.performRequest(request));
        }
    }

    private static void deleteIndices(RestClient client, String indices) throws IOException {
        Request delete = new Request("DELETE", "/" + indices);
        delete.addParameter("ignore_unavailable", "true");
        client.performRequest(delete);
    }

    private static void deleteEndpoint(RestClient client, String endpoint) throws IOException {
        Request delete = new Request("DELETE", "/_inference/text_embedding/" + endpoint);
        delete.addParameter("ignore", "404");
        client.performRequest(delete);
    }

    private RestClient remoteClusterClient() throws IOException {
        HttpHost[] hosts = parseClusterHosts(remoteCluster.getHttpAddresses()).toArray(HttpHost[]::new);
        return buildClient(restAdminSettings(), hosts);
    }

    private static void enqueueEmbeddings(MockWebServer server) {
        server.clearResponses();
        IntStream.range(0, QUEUED_RESPONSES)
            .forEach(i -> server.enqueue(new MockResponse().setResponseCode(200).setBody(RemoteTopSnippetsChunksIT::embeddingsFor)));
    }

    /** An OpenAI embeddings response with one embedding per input, {@code [1 + dragons, 1 + knights]} as the class Javadoc says. */
    private static String embeddingsFor(MockRequest request) {
        Map<String, Object> body = XContentHelper.convertToMap(JsonXContent.jsonXContent, request.getBody(), false);
        List<?> inputs = body.get("input") instanceof List<?> list ? list : List.of(body.get("input"));
        String data = String.join(
            ",",
            IntStream.range(0, inputs.size())
                .mapToObj(
                    i -> Strings.format(
                        "{\"object\": \"embedding\", \"index\": %d, \"embedding\": [%d.0, %d.0]}",
                        i,
                        1 + occurrences(String.valueOf(inputs.get(i)), "dragon"),
                        1 + occurrences(String.valueOf(inputs.get(i)), "knight")
                    )
                )
                .toList()
        );
        return Strings.format("""
            {"object": "list", "data": [%s], "model": "text-embedding-ada-002", "usage": {"prompt_tokens": 8, "total_tokens": 8}}
            """, data);
    }

    private static int occurrences(String text, String word) {
        return text.split(word, -1).length - 1;
    }
}
