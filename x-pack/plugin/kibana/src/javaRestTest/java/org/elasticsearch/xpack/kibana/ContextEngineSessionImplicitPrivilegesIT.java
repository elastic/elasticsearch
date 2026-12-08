/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.kibana;

import org.elasticsearch.client.Request;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.test.cluster.ElasticsearchCluster;
import org.elasticsearch.test.cluster.local.distribution.DistributionType;
import org.elasticsearch.test.rest.ESRestTestCase;
import org.elasticsearch.test.rest.ObjectPath;
import org.junit.Before;
import org.junit.ClassRule;

import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;

/**
 * End-to-end coverage for {@code ContextEngineSessionImplicitPrivilegesProvider} against a real default-distribution
 * node, in the style of {@link ElasticAiIndexImplicitPrivilegesIT}.
 * <p>
 * Users hold only the Context Engine Kibana privilege in one space. The implicit grant lets each read the session
 * data streams without an explicit index privilege, and the templated DLS filter limits them to the documents that
 * carry their own profile uid in that space. The uid in the filter is looked up from the user's activated profile, so
 * the test activates each user's profile and stamps the real uid on the documents.
 */
public class ContextEngineSessionImplicitPrivilegesIT extends ESRestTestCase {

    private static final String ADMIN_USER = "test-admin";
    private static final String ADMIN_PASSWORD = "x-pack-test-password";

    private static final String ALICE = "alice";
    private static final String BOB = "bob";
    private static final String CAROL = "carol";
    private static final String MANAGER = "manager";
    private static final String MANAGE_ONLY = "manage-only";
    private static final String SPLIT_ROLES = "split-roles";
    private static final String USER_PASSWORD = "context-engine-password";
    private static final String READER_ROLE = "context_engine_marketing_reader";
    private static final String MANAGER_ROLE = "context_engine_marketing_manager";
    private static final String MANAGE_ONLY_ROLE = "context_engine_marketing_manage_only";

    private static final String KIBANA_APPLICATION = "kibana-.kibana";
    private static final String READ_PRIVILEGE = "feature_contextEngine.read";
    private static final String MANAGE_MEMORY_PRIVILEGE = "feature_contextEngine.manage_memory";
    private static final String SESSION_MEMORY = ".context-engine-session-memory";
    private static final String SESSION_EVENTS = ".context-engine-session-events";

    private static final List<String> ALICE_VISIBLE_IDS = List.of("alice-marketing-1", "alice-marketing-2");
    private static final List<String> BOB_VISIBLE_IDS = List.of("bob-marketing");
    private static final List<String> MANAGER_VISIBLE_IDS = List.of(
        "alice-marketing-1",
        "alice-marketing-2",
        "bob-marketing",
        "other-user-marketing"
    );

    @ClassRule
    public static ElasticsearchCluster cluster = ElasticsearchCluster.local()
        .distribution(DistributionType.DEFAULT)
        .name("kibana-context-engine-session-implicit-privileges-cluster")
        .nodes(2)
        .setting("xpack.security.enabled", "true")
        .setting("xpack.license.self_generated.type", "basic")
        .setting("xpack.ml.enabled", "false")
        .user(ADMIN_USER, ADMIN_PASSWORD)
        .build();

    @Override
    protected String getTestRestCluster() {
        return cluster.getHttpAddresses();
    }

    @Override
    protected Settings restClientSettings() {
        return Settings.builder().put(ThreadContext.PREFIX + ".Authorization", basicAuth(ADMIN_USER, ADMIN_PASSWORD)).build();
    }

    @Before
    public void setUpUsersAndDocs() throws Exception {
        putKibanaPrivileges();
        putRole(READER_ROLE, READ_PRIVILEGE);
        putRole(MANAGER_ROLE, READ_PRIVILEGE, MANAGE_MEMORY_PRIVILEGE);
        putRole(MANAGE_ONLY_ROLE, MANAGE_MEMORY_PRIVILEGE);
        putUser(ALICE, READER_ROLE);
        putUser(BOB, READER_ROLE);
        putUser(CAROL, READER_ROLE);
        putUser(MANAGER, MANAGER_ROLE);
        putUser(MANAGE_ONLY, MANAGE_ONLY_ROLE);
        putUser(SPLIT_ROLES, READER_ROLE, MANAGE_ONLY_ROLE);

        // The uid the DLS template matches on must be the one Elasticsearch actually assigns the profile.
        final String aliceUid = activateProfile(ALICE);
        final String bobUid = activateProfile(BOB);
        activateProfile(MANAGER);
        activateProfile(MANAGE_ONLY);
        activateProfile(SPLIT_ROLES);

        // The registry installs the templates asynchronously, and a write that beat them would create a regular index.
        for (String template : List.of("context-engine-session-memory", "context-engine-session-events")) {
            assertBusy(() -> {
                try {
                    assertOK(client().performRequest(new Request("GET", "/_index_template/" + template)));
                } catch (ResponseException e) {
                    fail(e.getMessage());
                }
            });
        }

        for (String dataStream : List.of(SESSION_MEMORY, SESSION_EVENTS)) {
            // Documents carry no content: the template maps a semantic_text sub-field on it, and populating one would
            // require an inference-capable license.
            indexDoc(dataStream, "alice-marketing-1", "marketing", aliceUid);
            indexDoc(dataStream, "alice-marketing-2", "marketing", aliceUid);
            indexDoc(dataStream, "bob-marketing", "marketing", bobUid);
            indexDoc(dataStream, "other-user-marketing", "marketing", "u_someone_else_0");
            // Alice's, but in a space none of the users hold the privilege in.
            indexDoc(dataStream, "alice-finance", "finance", aliceUid);
            assertOK(client().performRequest(new Request("POST", "/" + dataStream + "/_refresh")));
        }
    }

    public void testUsersOnlySeeTheirOwnDocumentsInTheirSpaces() throws Exception {
        assertImplicitGrantSurfaced();
        for (String dataStream : List.of(SESSION_MEMORY, SESSION_EVENTS)) {
            assertVisibleIds(dataStream, userOptions(ALICE), ALICE_VISIBLE_IDS);
            assertVisibleIds(dataStream, userOptions(BOB), BOB_VISIBLE_IDS);
        }
    }

    /** The uid comes from the user's activated profile, so a user who never activated one fails closed. */
    public void testUserWithoutActivatedProfileSeesNothing() throws Exception {
        for (String dataStream : List.of(SESSION_MEMORY, SESSION_EVENTS)) {
            assertVisibleIds(dataStream, userOptions(CAROL), List.of());
        }
    }

    /** An API key resolves to its owner's profile, so a caller using alice's key sees alice's documents. */
    public void testApiKeySeesItsOwnersDocuments() throws Exception {
        final Request createKey = new Request("POST", "/_security/api_key");
        createKey.setOptions(userOptions(ALICE));
        createKey.setJsonEntity("{ \"name\": \"alice-key\" }");
        final Response createKeyResponse = client().performRequest(createKey);
        assertOK(createKeyResponse);
        final String encoded = ObjectPath.createFromResponse(createKeyResponse).evaluate("encoded");

        assertVisibleIds(
            SESSION_MEMORY,
            RequestOptions.DEFAULT.toBuilder().addHeader("Authorization", "ApiKey " + encoded).build(),
            ALICE_VISIBLE_IDS
        );
    }

    /** {@code manage_memory} drops the user clause, but only in the spaces it is held in. */
    public void testManageMemorySeesEveryUsersDocumentsInItsSpaces() throws Exception {
        for (String dataStream : List.of(SESSION_MEMORY, SESSION_EVENTS)) {
            assertVisibleIds(dataStream, userOptions(MANAGER), MANAGER_VISIBLE_IDS);
        }
    }

    /** Kibana checks {@code read} before {@code manage_memory}, so holding only the latter grants no read at all. */
    public void testManageMemoryWithoutReadIsDenied() throws Exception {
        final Request search = new Request("GET", "/" + SESSION_MEMORY + "/_search");
        search.setOptions(userOptions(MANAGE_ONLY));
        final ResponseException e = expectThrows(ResponseException.class, () -> client().performRequest(search));
        assertThat(e.getResponse().getStatusLine().getStatusCode(), equalTo(403));
    }

    /** {@code read} and {@code manage_memory} held through different roles combine like one role holding both. */
    public void testReadAndManageMemoryFromDifferentRolesCombine() throws Exception {
        for (String dataStream : List.of(SESSION_MEMORY, SESSION_EVENTS)) {
            assertVisibleIds(dataStream, userOptions(SPLIT_ROLES), MANAGER_VISIBLE_IDS);
        }
    }

    /** The grant is read-only: a user cannot write (and so cannot forge a user_id) through it. */
    public void testImplicitGrantDoesNotAllowWrites() throws Exception {
        final Request write = new Request("POST", "/" + SESSION_MEMORY + "/_doc");
        write.setOptions(userOptions(ALICE));
        write.setJsonEntity(
            "{ \"@timestamp\": \"2026-12-08T00:00:00Z\", \"id\": \"forged\", \"space\": \"marketing\", \"user_id\": \"x\" }"
        );
        final ResponseException e = expectThrows(ResponseException.class, () -> client().performRequest(write));
        assertThat(e.getResponse().getStatusLine().getStatusCode(), equalTo(403));
    }

    private void putKibanaPrivileges() throws Exception {
        final Request request = new Request("PUT", "/_security/privilege");
        request.setJsonEntity(Strings.format("""
            {
              "%s": {
                "%s": { "actions": ["login:", "api:contextEngine:read"] },
                "%s": { "actions": ["api:contextEngine:manage_memory"] }
              }
            }
            """, KIBANA_APPLICATION, READ_PRIVILEGE, MANAGE_MEMORY_PRIVILEGE));
        assertOK(client().performRequest(request));
    }

    /** Grants the privileges in marketing only, with no explicit index privileges. The cluster privilege is for the API key test. */
    private void putRole(String role, String... privileges) throws Exception {
        final Request request = new Request("PUT", "/_security/role/" + role);
        request.setJsonEntity(Strings.format("""
            {
              "cluster": ["manage_own_api_key"],
              "applications": [
                {
                  "application": "%s",
                  "privileges": ["%s"],
                  "resources": ["space:marketing"]
                }
              ]
            }
            """, KIBANA_APPLICATION, String.join("\",\"", privileges)));
        assertOK(client().performRequest(request));
    }

    private void putUser(String username, String... roles) throws Exception {
        final Request request = new Request("PUT", "/_security/user/" + username);
        request.setJsonEntity(Strings.format("""
            {
              "password": "%s",
              "roles": ["%s"]
            }
            """, USER_PASSWORD, String.join("\",\"", roles)));
        assertOK(client().performRequest(request));
    }

    private String activateProfile(String username) throws Exception {
        final Request request = new Request("POST", "/_security/profile/_activate");
        request.setJsonEntity(Strings.format("""
            {
              "grant_type": "password",
              "username": "%s",
              "password": "%s"
            }
            """, username, USER_PASSWORD));
        final Response response = client().performRequest(request);
        assertOK(response);
        return ObjectPath.createFromResponse(response).evaluate("uid");
    }

    /** The first write creates the data stream from its built-in template, as Kibana's first write does. */
    private void indexDoc(String dataStream, String id, String space, String userId) throws Exception {
        final Request request = new Request("POST", "/" + dataStream + "/_doc");
        request.addParameter("require_data_stream", "true");
        request.setJsonEntity(Strings.format("""
            { "@timestamp": "2026-12-08T00:00:00Z", "id": "%s", "space": "%s", "session_id": "session-1", "user_id": "%s" }
            """, id, space, userId));
        assertOK(client().performRequest(request));
    }

    @SuppressWarnings("unchecked")
    private void assertImplicitGrantSurfaced() throws Exception {
        final Request request = new Request("GET", "/_security/role/" + READER_ROLE);
        request.addParameter("include_implicit", "true");
        final Response response = client().performRequest(request);
        assertOK(response);

        final Map<String, Object> role = (Map<String, Object>) entityAsMap(response).get(READER_ROLE);
        final List<Map<String, Object>> indices = (List<Map<String, Object>>) role.get("indices");

        final List<Map<String, Object>> implicitEntries = indices.stream()
            .filter(entry -> Boolean.TRUE.equals(entry.get("implicitly_granted")))
            .filter(entry -> ((List<String>) entry.get("names")).stream().anyMatch(n -> n.startsWith(".context-engine-session-")))
            .toList();
        assertThat("expected exactly one implicit session grant, got " + indices, implicitEntries, hasSize(1));

        final Map<String, Object> implicit = implicitEntries.get(0);
        assertThat((List<String>) implicit.get("names"), containsInAnyOrder(SESSION_MEMORY + "*", SESSION_EVENTS + "*"));
        assertThat((List<String>) implicit.get("privileges"), equalTo(List.of("read")));

        // The query is stored unrendered: the user is only known per request.
        final String query = (String) implicit.get("query");
        assertThat(query, containsString("\"template\""));
        assertThat(query, containsString("marketing"));
        assertThat(query, containsString("{{_user.profile_uid}}"));
    }

    /** Asserts the DLS-visible set through both query engines, so the two cannot drift apart. */
    private void assertVisibleIds(String dataStream, RequestOptions options, List<String> expectedIds) throws Exception {
        final Request searchRequest = new Request("GET", "/" + dataStream + "/_search");
        searchRequest.setOptions(options);
        final Response searchResponse = client().performRequest(searchRequest);
        assertOK(searchResponse);
        final List<Map<String, Map<String, Object>>> searchHits = ObjectPath.createFromResponse(searchResponse).evaluate("hits.hits");
        assertThat(
            "unexpected visible docs in " + dataStream + " via _search",
            searchHits.stream().map(hit -> (String) hit.get("_source").get("id")).sorted().toList(),
            equalTo(expectedIds)
        );

        final Request esqlRequest = new Request("POST", "/_query");
        esqlRequest.setOptions(options);
        esqlRequest.setJsonEntity(Strings.format("{ \"query\": \"FROM %s | KEEP id | SORT id | LIMIT 100\" }", dataStream));
        final Response esqlResponse = client().performRequest(esqlRequest);
        assertOK(esqlResponse);
        final List<List<Object>> esqlRows = ObjectPath.createFromResponse(esqlResponse).evaluate("values");
        assertThat(
            "unexpected visible docs in " + dataStream + " via ES|QL",
            esqlRows.stream().map(row -> (String) row.get(0)).toList(),
            equalTo(expectedIds)
        );
    }

    private static RequestOptions userOptions(String username) {
        return RequestOptions.DEFAULT.toBuilder().addHeader("Authorization", basicAuth(username, USER_PASSWORD)).build();
    }

    private static String basicAuth(String username, String password) {
        final String token = username + ":" + password;
        return "Basic " + Base64.getEncoder().encodeToString(token.getBytes(StandardCharsets.UTF_8));
    }
}
