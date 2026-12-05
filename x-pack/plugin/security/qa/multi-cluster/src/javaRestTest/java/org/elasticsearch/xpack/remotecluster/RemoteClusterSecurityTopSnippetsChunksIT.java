/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.remotecluster;

import org.elasticsearch.client.Request;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.WarningsHandler;
import org.elasticsearch.core.Strings;
import org.elasticsearch.test.cluster.ElasticsearchCluster;
import org.elasticsearch.test.cluster.util.resource.Resource;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.junit.After;
import org.junit.Before;
import org.junit.ClassRule;
import org.junit.rules.RuleChain;
import org.junit.rules.TestRule;

import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.not;

/**
 * Checks that the field-level-security warning of {@code TOP_SNIPPETS} in chunk mode keeps the location of the call when the data
 * node that raised it is in a remote cluster. The chunk loader registers the warning on the remote data node, and the location in
 * front of it only survives if the plan carries the call's source over the wire. Here the remote cluster is reached with a
 * cross-cluster API key, and a user whose remote role does not grant the {@code copy_to} source {@code summary} reads the same
 * index. Chunk mode is snapshot-only, so the test skips unless the query cluster advertises
 * {@code fn_top_snippets_semantic_chunks}.
 */
public class RemoteClusterSecurityTopSnippetsChunksIT extends AbstractRemoteClusterSecurityTestCase {

    private static final AtomicReference<Map<String, Object>> API_KEY_MAP_REF = new AtomicReference<>();

    private static final String INDEX = "semantic_chunks";
    private static final String INFERENCE_ID = "top-snippets-sparse";
    private static final String ALL_FIELDS_USER = "chunks_all_fields";
    private static final String NO_SUMMARY_USER = "chunks_no_summary";
    private static final String QUERY_TEXT = "dragons breathe fire";
    private static final int ALL_CHUNKS = 100;

    private static final String DRAGONS = "The dragons of the northern ridge nested in caves that no shepherd had ever dared to enter, "
        + "and each spring they returned from the southern marshes to circle the peaks in slow spirals "
        + "before settling on the warm rocks near the old watchtower.";
    private static final String SOURDOUGH =
        "Making sourdough bread starts with a living culture of flour and water that you feed every day, "
            + "and within a week the mixture begins to bubble and smell pleasantly sour, "
            + "which tells you that the wild yeast and bacteria have taken hold of the dough.";
    private static final Map<String, String> SUMMARIES = Map.of(
        "Dragons of the ridge",
        "A short field guide to the dragons.",
        "Sourdough for beginners",
        "How to bake a crusty loaf."
    );

    static {
        fulfillingCluster = ElasticsearchCluster.local()
            .name("fulfilling-cluster")
            .apply(commonClusterConfig)
            .setting("remote_cluster_server.enabled", "true")
            .setting("remote_cluster.port", "0")
            .setting("xpack.security.remote_cluster_server.ssl.enabled", "true")
            .setting("xpack.security.remote_cluster_server.ssl.key", "remote-cluster.key")
            .setting("xpack.security.remote_cluster_server.ssl.certificate", "remote-cluster.crt")
            .keystore("xpack.security.remote_cluster_server.ssl.secure_key_passphrase", "remote-cluster-password")
            .module("x-pack-esql")
            .module("x-pack-ilm")
            .module("x-pack-ml")
            .module("x-pack-inference")
            .plugin("inference-service-test")
            .build();

        queryCluster = ElasticsearchCluster.local()
            .name("query-cluster")
            .apply(commonClusterConfig)
            .setting("xpack.security.remote_cluster_client.ssl.enabled", "true")
            .setting("xpack.security.remote_cluster_client.ssl.certificate_authorities", "remote-cluster-ca.crt")
            .module("x-pack-esql")
            .module("x-pack-ilm")
            .module("x-pack-ml")
            .module("x-pack-inference")
            .plugin("inference-service-test")
            .keystore("cluster.remote." + REMOTE_CLUSTER_ALIAS + ".credentials", () -> {
                if (API_KEY_MAP_REF.get() == null) {
                    API_KEY_MAP_REF.set(createCrossClusterAccessApiKey("""
                        {
                          "search": [
                            {
                              "names": ["*"]
                            }
                          ]
                        }"""));
                }
                return (String) API_KEY_MAP_REF.get().get("encoded");
            })
            .rolesFile(Resource.fromClasspath("roles.yml"))
            .build();
    }

    @ClassRule
    public static TestRule clusterRule = RuleChain.outerRule(fulfillingCluster).around(queryCluster);

    @Before
    public void setUpRemoteIndexAndUsers() throws Exception {
        assumeTrue(
            "TOP_SNIPPETS semantic chunks and semantic_text field caps are not available",
            clusterHasCapability(
                adminClient(),
                "POST",
                "/_query",
                List.of(),
                List.of("fn_top_snippets_semantic_chunks", EsqlCapabilities.Cap.SEMANTIC_TEXT_FIELD_CAPS.capabilityName())
            ).orElse(false)
        );
        configureRemoteCluster();
        createSparseEndpointAndIndexOnFulfillingCluster();
        putUser(ALL_FIELDS_USER, """
            "field_security": { "grant": [ "title", "body", "body.*", "summary" ] }""");
        putUser(NO_SUMMARY_USER, """
            "field_security": { "grant": [ "title", "body", "body.*" ] }""");
    }

    @After
    public void deleteRemoteIndexAndEndpoint() throws IOException {
        Request deleteIndex = new Request("DELETE", "/" + INDEX);
        deleteIndex.addParameter("ignore", "404");
        performRequestAgainstFulfillingCluster(deleteIndex);
        Request deleteEndpoint = new Request("DELETE", "/_inference/" + INFERENCE_ID);
        deleteEndpoint.addParameter("ignore", "404");
        performRequestAgainstFulfillingCluster(deleteEndpoint);
    }

    public void testWarningFromRemoteDataNodeKeepsTheLocationOfTheCall() throws IOException {
        Chunks allFields = topChunks(ALL_FIELDS_USER);
        Chunks noSummary = topChunks(NO_SUMMARY_USER);

        assertThat(allFields.warnings(), empty());
        assertThat(allFields.byTitle().keySet(), equalTo(SUMMARIES.keySet()));
        SUMMARIES.forEach((title, summary) -> assertThat(allFields.byTitle().get(title), hasItem(summary)));

        assertThat(noSummary.byTitle().keySet(), equalTo(SUMMARIES.keySet()));
        allFields.byTitle().forEach((title, expected) -> {
            List<String> withoutSummary = expected.stream().filter(chunk -> chunk.equals(SUMMARIES.get(title)) == false).toList();
            assertThat("a document has chunks besides its summary, [" + title + "] does not", withoutSummary.size(), greaterThan(0));
            assertThat("chunks of [" + title + "]", noSummary.byTitle().get(title), equalTo(withoutSummary));
            noSummary.byTitle().get(title).forEach(chunk -> assertThat(chunk, not(containsString(SUMMARIES.get(title)))));
        });

        // The location is exact: the query is one line, and the column is that of the call in it, counted from one. A warning
        // header escapes the quotes of the call.
        int column = query().indexOf(call()) + 1;
        assertThat(
            noSummary.warnings(),
            contains(
                Strings.format(
                    "Line 1:%d [%s]: Chunk loading skipped chunks of [body] that the user is not allowed to read",
                    column,
                    call().replace("\"", "\\\"")
                )
            )
        );
    }

    private static String call() {
        return Strings.format("TOP_SNIPPETS(body, \"%s\", {\"type\": \"semantic\", \"num_snippets\": %d})", QUERY_TEXT, ALL_CHUNKS);
    }

    /** {@code LIMIT 100} is explicit because without it ES|QL adds a "No limit defined" warning, which would break the exact check. */
    private static String query() {
        return Strings.format(
            "FROM %s:%s | EVAL chunks = %s | KEEP title, chunks | SORT title | LIMIT 100",
            REMOTE_CLUSTER_ALIAS,
            INDEX,
            call()
        );
    }

    private record Chunks(Map<String, List<String>> byTitle, List<String> warnings) {}

    private Chunks topChunks(String user) throws IOException {
        Request request = new Request("POST", "/_query");
        request.setJsonEntity(Strings.format("{\"query\": \"%s\"}", query().replace("\"", "\\\"")));
        request.setOptions(
            RequestOptions.DEFAULT.toBuilder()
                .setWarningsHandler(WarningsHandler.PERMISSIVE)
                .addHeader("Authorization", basicAuthHeaderValue(user, PASS))
        );
        Response response = client().performRequest(request);
        Map<String, List<String>> byTitle = new LinkedHashMap<>();
        for (Object row : (List<?>) entityAsMap(response).get("values")) {
            List<?> columns = (List<?>) row;
            byTitle.put((String) columns.get(0), switch (columns.get(1)) {
                case String single -> List.of(single.strip());
                case List<?> many -> many.stream().map(chunk -> ((String) chunk).strip()).toList();
                case null -> throw new AssertionError("no chunks for [" + columns.get(0) + "]");
                default -> throw new AssertionError("unexpected chunks value [" + columns.get(1) + "]");
            });
        }
        return new Chunks(byTitle, response.getWarnings());
    }

    /**
     * The local {@code indices} entry is only there because ES|QL authorizes the query against the local cluster too, and a role
     * with {@code remote_indices} alone is refused with a 403.
     */
    private void putUser(String user, String fieldSecurity) throws IOException {
        Request putRole = new Request("PUT", "/_security/role/" + user);
        putRole.setJsonEntity(Strings.format("""
            {
              "indices": [
                {
                  "names": ["unused-local-index"],
                  "privileges": ["read"]
                }
              ],
              "remote_indices": [
                {
                  "names": ["%s"],
                  "privileges": ["read", "view_index_metadata"],
                  "clusters": ["*"],
                  %s
                }
              ]
            }""", INDEX, fieldSecurity));
        assertOK(adminClient().performRequest(putRole));

        Request putUser = new Request("PUT", "/_security/user/" + user);
        putUser.setJsonEntity(Strings.format("""
            {
              "password": "%s",
              "roles": ["%s"]
            }""", PASS, user));
        assertOK(adminClient().performRequest(putUser));
    }

    private void createSparseEndpointAndIndexOnFulfillingCluster() throws IOException {
        Request putEndpoint = new Request("PUT", "/_inference/sparse_embedding/" + INFERENCE_ID);
        putEndpoint.setJsonEntity("""
            {
              "service": "test_service",
              "service_settings": { "model": "my_model", "api_key": "abc64" }
            }""");
        assertOK(performRequestAgainstFulfillingCluster(putEndpoint));

        Request createIndex = new Request("PUT", "/" + INDEX);
        createIndex.setJsonEntity(Strings.format("""
            {
              "mappings": {
                "properties": {
                  "title": { "type": "keyword" },
                  "body": {
                    "type": "semantic_text",
                    "inference_id": "%s",
                    "chunking_settings": { "strategy": "word", "max_chunk_size": 20, "overlap": 1 }
                  },
                  "summary": { "type": "text", "copy_to": "body" }
                }
              }
            }""", INFERENCE_ID));
        assertOK(performRequestAgainstFulfillingCluster(createIndex));

        Request bulk = new Request("POST", "/_bulk");
        bulk.addParameter("refresh", "true");
        bulk.setJsonEntity(Strings.format("""
            { "index": { "_index": "%s" } }
            { "title": "Dragons of the ridge", "body": "%s", "summary": "%s" }
            { "index": { "_index": "%s" } }
            { "title": "Sourdough for beginners", "body": "%s", "summary": "%s" }
            """, INDEX, DRAGONS, SUMMARIES.get("Dragons of the ridge"), INDEX, SOURDOUGH, SUMMARIES.get("Sourdough for beginners")));
        assertOK(performRequestAgainstFulfillingCluster(bulk));
    }
}
