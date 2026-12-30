/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.security.authz;

import org.elasticsearch.ElasticsearchParseException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.search.SearchRequestBuilder;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.script.mustache.MustachePlugin;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.test.SecurityIntegTestCase;
import org.elasticsearch.test.rest.ObjectPath;
import org.elasticsearch.xpack.core.security.SecurityExtension;
import org.elasticsearch.xpack.core.security.action.privilege.PutPrivilegesAction;
import org.elasticsearch.xpack.core.security.action.privilege.PutPrivilegesRequest;
import org.elasticsearch.xpack.core.security.action.role.PutRoleRequestBuilder;
import org.elasticsearch.xpack.core.security.action.user.PutUserRequestBuilder;
import org.elasticsearch.xpack.core.security.authc.Authentication;
import org.elasticsearch.xpack.core.security.authz.AuthorizationServiceField;
import org.elasticsearch.xpack.core.security.authz.RoleDescriptor;
import org.elasticsearch.xpack.core.security.authz.privilege.ApplicationPrivilegeDescriptor;
import org.elasticsearch.xpack.core.security.authz.privilege.ImplicitPrivilegesProvider;
import org.elasticsearch.xpack.core.security.authz.privilege.ResolvedApplicationPrivilege;
import org.elasticsearch.xpack.core.security.authz.support.DlsPrincipalResolver;
import org.elasticsearch.xpack.core.security.authz.support.ResolvedDlsPrincipal;
import org.elasticsearch.xpack.security.LocalStateSecurity;
import org.junit.Before;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import static java.util.Collections.emptyMap;
import static org.elasticsearch.action.support.WriteRequest.RefreshPolicy.IMMEDIATE;
import static org.elasticsearch.test.SecuritySettingsSourceField.TEST_PASSWORD_SECURE_STRING;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertHitCount;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertResponse;
import static org.elasticsearch.xcontent.XContentFactory.jsonBuilder;
import static org.elasticsearch.xpack.core.security.authc.support.UsernamePasswordToken.basicAuthHeaderValue;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;

/**
 * End-to-end tests for the DLS principal template variable: an implicitly granted DLS query limits each caller to the
 * documents of the principal that the installed {@link DlsPrincipalResolver} resolves for them.
 * <p>
 * The index has two shards on at least two data nodes, so searches cross nodes and the shards depend on the principal that
 * travels with the request.
 */
@ESIntegTestCase.ClusterScope(minNumDataNodes = 2)
public class DlsPrincipalIntegTests extends SecurityIntegTestCase {

    private static final String APPLICATION = "principal-app";
    private static final String APPLICATION_PRIVILEGE = "reader";
    private static final String APPLICATION_ACTION = "test:read";
    private static final String ROLE = "principal_reader";
    private static final String INDEX = "principal-docs";

    private static final String OWNER_1 = "owner1";
    private static final String OWNER_2 = "owner2";
    /** The resolver answers {@code {"known":false}} for this user. */
    private static final String STRANGER = "stranger";
    /** The resolver fails for this user. */
    private static final String BROKEN = "broken";

    private static final Set<String> OWNER_1_DOCS = Set.of("o1-1", "o1-2", "o1-3", "o1-4");
    private static final Set<String> OWNER_2_DOCS = Set.of("o2-1", "o2-2", "o2-3", "o2-4", "o2-5", "o2-6", "o2-7");

    /**
     * The template source that a consumer of the variable uses for its own-documents clause.
     */
    private static final String OWN_DOCUMENTS_CLAUSE = """
        {{#_kibana_principal.known}}{"bool":{"filter":[\
        {"term":{"principal_type":"{{_kibana_principal.type}}"}},\
        {"term":{"principal_id":"{{_kibana_principal.id}}"}}]}}{{/_kibana_principal.known}}\
        {{^_kibana_principal.known}}{"match_none":{}}{{/_kibana_principal.known}}""";

    @Override
    protected boolean addMockHttpTransport() {
        return false; // enable http, one test sends a request header through the REST API
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        final List<Class<? extends Plugin>> plugins = new ArrayList<>(super.nodePlugins());
        plugins.remove(LocalStateSecurity.class);
        plugins.add(LocalStateWithDlsPrincipal.class);
        plugins.add(MustachePlugin.class);
        return List.copyOf(plugins);
    }

    @Override
    protected Class<?> xpackPluginClass() {
        return LocalStateWithDlsPrincipal.class;
    }

    @Before
    public void setupUsersAndDocuments() {
        final var putPrivilegesRequest = new PutPrivilegesRequest();
        putPrivilegesRequest.setPrivileges(
            List.of(new ApplicationPrivilegeDescriptor(APPLICATION, APPLICATION_PRIVILEGE, Set.of(APPLICATION_ACTION), emptyMap()))
        );
        client().execute(PutPrivilegesAction.INSTANCE, putPrivilegesRequest).actionGet();

        // the role has no index privileges of its own, access to the index comes from the implicit grant only
        final var putRole = new PutRoleRequestBuilder(client()).name(ROLE);
        putRole.request()
            .addApplicationPrivileges(
                RoleDescriptor.ApplicationResourcePrivileges.builder()
                    .application(APPLICATION)
                    .privileges(APPLICATION_PRIVILEGE)
                    .resources("*")
                    .build()
            );
        putRole.get();
        for (String username : List.of(OWNER_1, OWNER_2, STRANGER, BROKEN)) {
            new PutUserRequestBuilder(client()).username(username)
                .password(TEST_PASSWORD_SECURE_STRING, getFastStoredHashAlgoForTests())
                .roles(ROLE)
                .get();
        }

        assertAcked(
            indicesAdmin().prepareCreate(INDEX)
                .setSettings(indexSettings(2, 0))
                .setMapping("principal_type", "type=keyword", "principal_id", "type=keyword")
        );
        OWNER_1_DOCS.forEach(id -> indexDocument(id, OWNER_1));
        OWNER_2_DOCS.forEach(id -> indexDocument(id, OWNER_2));
        // a document of another principal type with an owner's id is not that owner's document
        indexDocument("sa-1", "service_account", OWNER_1);
        ensureGreen(INDEX);
    }

    public void testEachOwnerSeesOnlyTheirOwnDocuments() {
        assertThat(searchIds(clientFor(OWNER_1).prepareSearch(INDEX)), equalTo(OWNER_1_DOCS));
        assertThat(searchIds(clientFor(OWNER_2).prepareSearch(INDEX)), equalTo(OWNER_2_DOCS));
    }

    public void testUserWithoutPrincipalSeesNothing() {
        assertHitCount(clientFor(STRANGER).prepareSearch(INDEX), 0);
    }

    public void testFailingResolverMeansNoDocumentsAndNoError() {
        assertHitCount(clientFor(BROKEN).prepareSearch(INDEX), 0);
    }

    public void testRoleDefinitionThatUsesTheVariableIsRejected() {
        final BytesReference query = new BytesArray(
            "{\"template\":{\"source\":\"{\\\"term\\\":{\\\"principal_id\\\":\\\"{{_kibana_principal.id}}\\\"}}\"}}"
        );
        final ElasticsearchParseException e = expectThrows(
            ElasticsearchParseException.class,
            () -> new PutRoleRequestBuilder(client()).name("uses_principal_variable")
                .addIndices(new String[] { INDEX }, new String[] { "read" }, null, null, query, false)
                .get()
        );
        assertThat(e.getDetailedMessage(), containsString("failed to parse field 'query' for indices [" + INDEX + "]"));
        assertThat(e.getDetailedMessage(), containsString("[_kibana_principal] is not supported in a role query"));
    }

    public void testRequestCacheIsKeyedOnThePrincipal() {
        final Client owner1 = clientFor(OWNER_1);
        final Client owner2 = clientFor(OWNER_2);

        assertHitCount(owner1.prepareSearch(INDEX).setRequestCache(true).setSize(0), OWNER_1_DOCS.size());
        // the same request from another owner must not be answered from the first owner's cache entries
        assertHitCount(owner2.prepareSearch(INDEX).setRequestCache(true).setSize(0), OWNER_2_DOCS.size());
        // and each owner keeps getting their own answer once it is cached
        assertHitCount(owner1.prepareSearch(INDEX).setRequestCache(true).setSize(0), OWNER_1_DOCS.size());
        assertHitCount(owner2.prepareSearch(INDEX).setRequestCache(true).setSize(0), OWNER_2_DOCS.size());

        final var requestCacheStats = indicesAdmin().prepareStats(INDEX).setRequestCache(true).get().getTotal().getRequestCache();
        assertThat("the repeated searches are answered from the request cache", requestCacheStats.getHitCount(), greaterThan(0L));
    }

    public void testRequestHeaderSentThroughRestIsIgnored() throws IOException {
        final String forgedPrincipal = new ResolvedDlsPrincipal(Map.of(ResolvedDlsPrincipal.KNOWN_KEY, true, "type", "user", "id", OWNER_1))
            .encode();

        // the REST path works for an owner
        assertThat(restSearchHitCount(OWNER_1, null), equalTo(OWNER_1_DOCS.size()));
        // a user without a principal does not become an owner by sending the header
        assertThat(restSearchHitCount(STRANGER, null), equalTo(0));
        assertThat(restSearchHitCount(STRANGER, forgedPrincipal), equalTo(0));
        // and an owner does not become another owner
        assertThat(restSearchHitCount(OWNER_2, forgedPrincipal), equalTo(OWNER_2_DOCS.size()));
    }

    public void testScrollReturnsOnlyOwnDocumentsOnEveryPage() {
        final Client owner2 = clientFor(OWNER_2);
        final Set<String> ids = new TreeSet<>();
        int pages = 0;
        SearchResponse response = owner2.prepareSearch(INDEX).setSize(2).setScroll(TimeValue.timeValueMinutes(1L)).get();
        String scrollId = response.getScrollId();
        try {
            while (response.getHits().getHits().length > 0) {
                pages++;
                for (SearchHit hit : response.getHits().getHits()) {
                    assertThat(hit.getSourceAsMap(), equalTo(Map.of("principal_type", "user", "principal_id", OWNER_2)));
                    ids.add(hit.getId());
                }
                response.decRef();
                response = owner2.prepareSearchScroll(scrollId).setScroll(TimeValue.timeValueMinutes(1L)).get();
                scrollId = response.getScrollId();
            }
        } finally {
            response.decRef();
            owner2.prepareClearScroll().addScrollId(scrollId).get();
        }
        assertThat(ids, equalTo(OWNER_2_DOCS));
        assertThat("the documents come in several pages", pages, greaterThan(1));
    }

    private void indexDocument(String id, String owner) {
        indexDocument(id, "user", owner);
    }

    private void indexDocument(String id, String principalType, String principalId) {
        prepareIndex(INDEX).setId(id)
            .setSource("principal_type", principalType, "principal_id", principalId)
            .setRefreshPolicy(IMMEDIATE)
            .get();
    }

    private static Set<String> searchIds(SearchRequestBuilder search) {
        final Set<String> ids = new TreeSet<>();
        assertResponse(search.setSize(100), response -> {
            for (SearchHit hit : response.getHits().getHits()) {
                ids.add(hit.getId());
            }
        });
        return ids;
    }

    private int restSearchHitCount(String username, String dlsPrincipalHeader) throws IOException {
        final Request request = new Request("POST", "/" + INDEX + "/_search");
        request.setJsonEntity("{\"size\":0,\"track_total_hits\":true}");
        final RequestOptions.Builder options = request.getOptions().toBuilder();
        options.addHeader("Authorization", basicAuthHeaderValue(username, TEST_PASSWORD_SECURE_STRING));
        if (dlsPrincipalHeader != null) {
            options.addHeader(AuthorizationServiceField.DLS_PRINCIPAL_KEY, dlsPrincipalHeader);
        }
        request.setOptions(options);
        final Response response = getRestClient().performRequest(request);
        return ObjectPath.createFromResponse(response).evaluate("hits.total.value");
    }

    private Client clientFor(String username) {
        return client().filterWithHeader(Map.of("Authorization", basicAuthHeaderValue(username, TEST_PASSWORD_SECURE_STRING)));
    }

    public static class LocalStateWithDlsPrincipal extends LocalStateSecurity {

        public LocalStateWithDlsPrincipal(Settings settings, Path configPath) throws Exception {
            super(settings, configPath);
        }

        @Override
        protected List<SecurityExtension> securityExtensions() {
            return List.of(new TestDlsPrincipalExtension());
        }
    }

    /**
     * A {@link SecurityExtension} that grants {@code read} on {@link #INDEX}, limited to the caller's own documents, to any
     * role that holds an application privilege with the {@link #APPLICATION_ACTION} action, and that resolves the principal
     * from the username.
     */
    static class TestDlsPrincipalExtension implements SecurityExtension {

        @Override
        public String extensionName() {
            return "test-dls-principal-extension";
        }

        @Override
        public List<ImplicitPrivilegesProvider> getImplicitPrivilegesProviders(SecurityComponents components) {
            return List.of(new OwnDocumentsPrivilegesProvider());
        }

        @Override
        public DlsPrincipalResolver getDlsPrincipalResolver(SecurityComponents components) {
            return new UsernameDlsPrincipalResolver();
        }
    }

    static class OwnDocumentsPrivilegesProvider implements ImplicitPrivilegesProvider {

        @Override
        public Collection<RoleDescriptor.IndicesPrivileges> getImplicitIndicesPrivileges(
            Collection<ResolvedApplicationPrivilege> applicationPrivileges
        ) {
            final boolean canRead = applicationPrivileges.stream()
                .anyMatch(
                    rap -> APPLICATION.equals(rap.privilege().getApplication()) && rap.privilege().predicate().test(APPLICATION_ACTION)
                );
            if (canRead == false) {
                return List.of();
            }
            return List.of(RoleDescriptor.IndicesPrivileges.builder().indices(INDEX).privileges("read").query(ownDocumentsQuery()).build());
        }

        private static BytesReference ownDocumentsQuery() {
            try {
                return BytesReference.bytes(
                    jsonBuilder().startObject().startObject("template").field("source", OWN_DOCUMENTS_CLAUSE).endObject().endObject()
                );
            } catch (IOException e) {
                throw new AssertionError(e);
            }
        }
    }

    /**
     * Resolves users whose name starts with {@code owner} to themselves, fails for {@link #BROKEN} and knows no principal for
     * anybody else.
     */
    static class UsernameDlsPrincipalResolver implements DlsPrincipalResolver {

        @Override
        public void resolve(Authentication authentication, ActionListener<Map<String, Object>> listener) {
            final String username = authentication.getEffectiveSubject().getUser().principal();
            if (username.startsWith("owner")) {
                listener.onResponse(Map.of(ResolvedDlsPrincipal.KNOWN_KEY, true, "type", "user", "id", username));
            } else if (BROKEN.equals(username)) {
                listener.onFailure(new IllegalStateException("simulated failure to resolve the principal of [" + username + "]"));
            } else {
                listener.onResponse(Map.of(ResolvedDlsPrincipal.KNOWN_KEY, false));
            }
        }
    }
}
