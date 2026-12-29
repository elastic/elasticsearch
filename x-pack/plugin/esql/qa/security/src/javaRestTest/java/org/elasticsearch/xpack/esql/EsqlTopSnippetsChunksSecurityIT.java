/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql;

import org.elasticsearch.client.Request;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.WarningsHandler;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.settings.SecureString;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.test.cluster.ElasticsearchCluster;
import org.elasticsearch.test.cluster.local.distribution.DistributionType;
import org.elasticsearch.test.cluster.util.resource.Resource;
import org.elasticsearch.test.rest.ESRestTestCase;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.junit.After;
import org.junit.Before;
import org.junit.ClassRule;

import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.qa.rest.RestEsqlTestCase.hasCapabilities;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;

/**
 * Checks that {@code TOP_SNIPPETS(field, query, {"type": "semantic"})} respects field-level and document-level security on a cluster
 * with security enabled.
 * The index is the {@code semantic_chunks} dataset: {@code body} is a sparse {@code semantic_text} field and {@code summary} is a
 * {@code text} field copied into it, so most documents have one chunk that is read from {@code summary}. The roles are in
 * {@code semantic-chunks-roles.yml}. Expected chunks are what an admin gets for the same query.
 * <p>
 * Chunk mode is snapshot-only, so every test skips unless the cluster advertises {@code fn_top_snippets_semantic_chunks}; a release
 * build skips them all.
 * <p>
 * This is not a subclass of {@link EsqlSecurityIT}, because every subclass reruns the whole of that suite.
 */
public class EsqlTopSnippetsChunksSecurityIT extends ESRestTestCase {
    private static final String PASSWORD = "x-pack-test-password";
    private static final String INDEX = "semantic_chunks";
    private static final List<String> INFERENCE_ENDPOINTS = List.of("test_sparse_inference", "test_dense_inference");
    private static final String QUERY_TEXT = "dragons breathe fire";
    /** More chunks than any document has, so every chunk is returned. */
    private static final int ALL_CHUNKS = 100;
    /** What the loader says when the chunks themselves are hidden. It names the access that would return them. */
    private static final String NULL_CHUNKS =
        "Chunk loading returns null for [body]: the user is not allowed to read its chunks; reading them needs access to [body.*]";
    /** The line of the call in {@link #fusedChunks}. */
    private static final int FUSED_CALL_LINE = 6;

    @ClassRule
    public static ElasticsearchCluster cluster = ElasticsearchCluster.local()
        .distribution(DistributionType.DEFAULT)
        .setting("xpack.license.self_generated.type", "trial")
        .setting("xpack.security.enabled", "true")
        .plugin("inference-service-test")
        .rolesFile(Resource.fromClasspath("semantic-chunks-roles.yml"))
        .user("test-admin", PASSWORD, "test-admin", true)
        .user("chunks_body_only", PASSWORD, "chunks_body_only", false)
        .user("chunks_body_all", PASSWORD, "chunks_body_all", false)
        .user("chunks_no_summary", PASSWORD, "chunks_no_summary", false)
        .user("chunks_dls", PASSWORD, "chunks_dls", false)
        .build();

    @Override
    protected String getTestRestCluster() {
        return cluster.getHttpAddresses();
    }

    @Override
    protected Settings restClientSettings() {
        String token = basicAuthHeaderValue("test-admin", new SecureString(PASSWORD.toCharArray()));
        return Settings.builder().put(ThreadContext.PREFIX + ".Authorization", token).build();
    }

    @Before
    public void loadDataset() throws IOException {
        assumeTrue(
            "TOP_SNIPPETS semantic chunks and semantic_text field caps are not available",
            hasCapabilities(
                adminClient(),
                List.of("fn_top_snippets_semantic_chunks", EsqlCapabilities.Cap.SEMANTIC_TEXT_FIELD_CAPS.capabilityName())
            )
        );
        CsvTestsDataLoader.createInferenceEndpoints(adminClient(), INFERENCE_ENDPOINTS);
        CsvTestsDataLoader.loadDatasetsIntoEs(adminClient(), List.of(INDEX));
    }

    /**
     * The endpoints can only be deleted once the index that uses them is gone, which the base class does too late. A 404 means that
     * {@link #loadDataset} was skipped before it created the index.
     */
    @After
    public void deleteDatasetAndEndpoints() throws IOException {
        Request deleteIndex = new Request("DELETE", "/" + INDEX);
        deleteIndex.addParameter("ignore", "404");
        adminClient().performRequest(deleteIndex);
        for (String endpoint : INFERENCE_ENDPOINTS) {
            CsvTestsDataLoader.deleteInferenceEndpoint(adminClient(), endpoint);
        }
    }

    public void testBodyOnlyGivesNullAndOneWarning() throws IOException {
        Chunks admin = topChunks(null, 3);
        Chunks chunks = topChunks("chunks_body_only", 3);

        assertThat(admin.byTitle().values(), hasItem(hasSize(3)));
        assertThat(chunks.byTitle().keySet(), equalTo(admin.byTitle().keySet()));
        chunks.byTitle().forEach((title, value) -> assertThat("chunks of [" + title + "]", value, nullValue()));
        assertThat(chunks.warnings(), contains(nullChunksWarning(3)));
    }

    public void testBodyAndItsSubfieldsGiveTheChunksOfAnAdmin() throws IOException {
        Chunks admin = topChunks(null, 3);
        Chunks chunks = topChunks("chunks_body_all", 3);

        assertThat(admin.byTitle().values(), hasItem(hasSize(3)));
        assertThat(chunks.byTitle(), equalTo(admin.byTitle()));
        assertThat(chunks.warnings(), empty());
        assertThat(admin.warnings(), empty());
    }

    /**
     * A hidden {@code copy_to} source gives no chunks and no text, and the best of the other chunks take its place in the top k.
     * The warning is expected only when the walk meets the hidden chunk, which happens when it ranks within the top k.
     */
    public void testHiddenCopyToSourceIsSkippedAndTheTopKIsFilled() throws IOException {
        Map<String, String> summaries = summaries();
        Map<String, List<String>> ranked = topChunks(null, ALL_CHUNKS).byTitle();
        int filledRows = 0;
        for (int numChunks : List.of(1, 2, 3, 5, ALL_CHUNKS)) {
            Chunks chunks = topChunks("chunks_no_summary", numChunks);
            boolean skippedAny = false;
            for (Map.Entry<String, List<String>> entry : ranked.entrySet()) {
                String title = entry.getKey();
                List<String> all = entry.getValue() == null ? List.of() : entry.getValue();
                String summary = summaries.get(title);
                int summaryPosition = summary == null ? -1 : all.stream().map(String::trim).toList().indexOf(summary);
                if (summary != null) {
                    assertThat("the admin ranks the summary of [" + title + "]", summaryPosition, greaterThan(-1));
                }

                List<String> others = all.stream().filter(chunk -> chunk.trim().equals(summary) == false).toList();
                List<String> expected = others.isEmpty() ? null : others.subList(0, Math.min(numChunks, others.size()));
                List<String> actual = chunks.byTitle().get(title);
                assertThat("chunks of [" + title + "] for num_chunks " + numChunks, actual, equalTo(expected));
                if (summary != null) {
                    assertThat("a document with a summary also has other chunks, [" + title + "] does not", actual, notNullValue());
                    actual.forEach(chunk -> assertThat(chunk, not(containsString(summary))));
                }
                if (summaryPosition > -1 && summaryPosition < numChunks) {
                    skippedAny = true;
                    if (all.size() > numChunks) {
                        assertThat(actual, hasSize(numChunks));
                        filledRows++;
                    }
                }
            }
            assertThat(
                "warnings for num_chunks " + numChunks,
                chunks.warnings(),
                skippedAny ? contains(skippedChunksWarning(numChunks)) : empty()
            );
        }
        assertThat("some top k was filled with chunks that rank below the hidden one", filledRows, greaterThan(0));
    }

    public void testDocumentLevelSecurityReturnsOnlyAllowedDocuments() throws IOException {
        Chunks admin = topChunks(null, 3);
        Chunks chunks = topChunks("chunks_dls", 3);

        Map<String, List<String>> expected = new LinkedHashMap<>(admin.byTitle());
        expected.keySet().retainAll(List.of("Dragons of the northern ridge", "Sourdough for beginners"));
        assertThat(expected.keySet(), hasSize(2));
        assertThat(admin.byTitle().keySet(), hasSize(greaterThan(2)));
        assertThat(chunks.byTitle(), equalTo(expected));
        assertThat(chunks.warnings(), empty());
    }

    /**
     * After {@code FORK} and {@code FUSE} the chunks are hidden just the same, whether each branch loads a chunk column of its own
     * ({@code fetch_phase} off) or the fetch phase loads one for the winners (on): every row is {@code null}, with one warning. A
     * user who may read the chunks gets those of an admin. The branches overlap, so some documents come from both.
     */
    public void testHiddenChunksAfterFuseGiveNullAndOneWarning() throws IOException {
        assumeTrue(
            "TOP_SNIPPETS chunks after FORK and FUSE",
            hasCapabilities(
                adminClient(),
                List.of(
                    "fn_top_snippets_semantic_chunks_after_fork",
                    EsqlCapabilities.Cap.FORK_V9.capabilityName(),
                    EsqlCapabilities.Cap.FUSE_V6.capabilityName()
                )
            )
        );
        for (boolean fetchPhase : List.of(false, true)) {
            String pragma = "fetch_phase [" + fetchPhase + "]";
            Chunks admin = fusedChunks(null, fetchPhase);
            Chunks hidden = fusedChunks("chunks_body_only", fetchPhase);
            Chunks visible = fusedChunks("chunks_body_all", fetchPhase);

            assertThat(pragma, admin.byTitle().keySet(), hasSize(8));
            assertThat(pragma, admin.byTitle().values(), hasItem(hasSize(3)));
            assertThat(pragma, admin.warnings(), empty());
            assertThat(pragma, hidden.byTitle().keySet(), equalTo(admin.byTitle().keySet()));
            hidden.byTitle().forEach((title, value) -> assertThat(pragma + ": chunks of [" + title + "]", value, nullValue()));
            assertThat(pragma, hidden.warnings(), contains(warning(FUSED_CALL_LINE, 3, NULL_CHUNKS)));
            assertThat(pragma, visible.byTitle(), equalTo(admin.byTitle()));
            assertThat(pragma, visible.warnings(), empty());
        }
    }

    /**
     * Every document, from two overlapping branches merged by {@code FUSE}, with its best three chunks, as {@code user} or as the
     * admin if {@code user} is {@code null}. The call is on line {@link #FUSED_CALL_LINE}.
     */
    private Chunks fusedChunks(@Nullable String user, boolean fetchPhase) throws IOException {
        return chunks(run(user, Strings.format("""
            FROM %s METADATA _id, _index, _score
            | FORK (WHERE title < "N" | SORT title | LIMIT 100) (WHERE title >= "D" | SORT title | LIMIT 100)
            | FUSE
            | SORT title
            | LIMIT 100
            | EVAL chunks = TOP_SNIPPETS(body, "%s", {"type": "semantic", "num_snippets": 3})
            | KEEP title, chunks
            """, INDEX, QUERY_TEXT), fetchPhase));
    }

    /** Chunks by title, {@code null} for a document without chunks, and the warnings of the response. */
    private record Chunks(Map<String, List<String>> byTitle, List<String> warnings) {}

    /** The warning when the text of a source is hidden, so its chunks are skipped and the others fill the top k. */
    private static String skippedChunksWarning(int numChunks) {
        return warning(numChunks, "Chunk loading skipped chunks of [body] that the user is not allowed to read");
    }

    /** The warning when the chunks themselves are hidden, so every row is null. It names the access that would return them. */
    private static String nullChunksWarning(int numChunks) {
        return warning(2, numChunks, NULL_CHUNKS);
    }

    /** The location and text of the call in {@link #topChunks}, with quotes escaped as in a warning header, then the loader's message. */
    private static String warning(int numChunks, String message) {
        return warning(2, numChunks, message);
    }

    /** {@link #warning(int, String)} for a call at column 17 of line {@code line}. */
    private static String warning(int line, int numChunks, String message) {
        return Strings.format(
            "Line %d:17 [TOP_SNIPPETS(body, \\\"%s\\\", {\\\"type\\\": \\\"semantic\\\", \\\"num_snippets\\\": %d})]: %s",
            line,
            QUERY_TEXT,
            numChunks,
            message
        );
    }

    /** Runs the query as {@code user}, or as the admin the client is authenticated as if {@code user} is {@code null}. */
    private Chunks topChunks(@Nullable String user, int numChunks) throws IOException {
        return chunks(run(user, Strings.format("""
            FROM %s
            | EVAL chunks = TOP_SNIPPETS(body, "%s", {"type": "semantic", "num_snippets": %d})
            | KEEP title, chunks
            | SORT title
            | LIMIT 100
            """, INDEX, QUERY_TEXT, numChunks)));
    }

    /** The chunks of a response whose columns are the title and the chunks. */
    private static Chunks chunks(Response response) throws IOException {
        Map<String, List<String>> byTitle = new LinkedHashMap<>();
        for (List<?> row : rows(response)) {
            byTitle.put((String) row.get(0), switch (row.get(1)) {
                case null -> null;
                case String single -> List.of(single);
                case List<?> many -> many.stream().map(String.class::cast).toList();
                default -> throw new AssertionError("unexpected chunks value [" + row.get(1) + "]");
            });
        }
        return new Chunks(byTitle, response.getWarnings());
    }

    /** The {@code summary} of every document that has one, by title. */
    private Map<String, String> summaries() throws IOException {
        Map<String, String> summaries = new LinkedHashMap<>();
        for (List<?> row : rows(run(null, "FROM " + INDEX + " | KEEP title, summary | LIMIT 100"))) {
            if (row.get(1) != null) {
                summaries.put((String) row.get(0), (String) row.get(1));
            }
        }
        return summaries;
    }

    private static List<List<?>> rows(Response response) throws IOException {
        return ((List<?>) entityAsMap(response).get("values")).stream().<List<?>>map(row -> (List<?>) row).toList();
    }

    private Response run(@Nullable String user, String query) throws IOException {
        return run(user, query, null);
    }

    /** Runs {@code query} with the {@code fetch_phase} pragma, or without it if {@code fetchPhase} is {@code null}. */
    private Response run(@Nullable String user, String query, @Nullable Boolean fetchPhase) throws IOException {
        Request request = new Request("POST", "/_query");
        XContentBuilder body = JsonXContent.contentBuilder().startObject().field("query", query);
        if (fetchPhase != null) {
            body.field("accept_pragma_risks", true).startObject("pragma").field("fetch_phase", fetchPhase).endObject();
        }
        request.setJsonEntity(Strings.toString(body.endObject()));
        RequestOptions.Builder options = RequestOptions.DEFAULT.toBuilder().setWarningsHandler(WarningsHandler.PERMISSIVE);
        if (user != null) {
            options.addHeader("es-security-runas-user", user);
        }
        request.setOptions(options);
        return client().performRequest(request);
    }
}
