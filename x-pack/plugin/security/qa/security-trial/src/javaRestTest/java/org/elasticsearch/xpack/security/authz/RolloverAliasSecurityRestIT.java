/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.security.authz;

import org.elasticsearch.client.Request;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.common.settings.SecureString;
import org.elasticsearch.core.Strings;
import org.elasticsearch.xpack.security.SecurityOnTrialLicenseRestTestCase;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.hamcrest.Matchers.containsString;

/**
 * Verifies that the Rollover API authorizes the aliases and the explicit new index name carried in its request,
 * so that a caller scoped to their own namespace cannot attach an out-of-namespace alias or create an out-of-namespace
 * index by rolling over an alias they control.
 */
public class RolloverAliasSecurityRestIT extends SecurityOnTrialLicenseRestTestCase {

    private static final SecureString PASSWORD = new SecureString("rollover-test-password".toCharArray());

    public void testRolloverCannotAttachOutOfNamespaceAlias() throws IOException {
        createNamespaceScopedUser();
        createWriteAliasIndex("my-index-000001", "my-alias");
        // the alias of another user, which already points at their index
        createIndexWithAlias("other-index-000001", "other-alias");

        final Request injectAlias = rolloverRequest("my-alias", null, """
            {"aliases":{"other-alias":{"is_write_index":true}}}""");
        final ResponseException e = expectThrows(ResponseException.class, () -> performRequestAsUser("my_user", injectAlias));
        assertEquals(403, e.getResponse().getStatusLine().getStatusCode());
        assertThat(e.getMessage(), containsString("action [indices:admin/aliases] is unauthorized"));

        // the other alias still points only at the other index, and the denied rollover did not create an index
        assertAliasPointsOnlyAt("other-alias", "other-index-000001");
        expectThrows(ResponseException.class, () -> adminClient().performRequest(new Request("GET", "/my-index-000002")));

        // an in-namespace body alias still works
        final Request inNamespaceAlias = rolloverRequest("my-alias", null, """
            {"aliases":{"my-second-alias":{}}}""");
        assertOK(performRequestAsUser("my_user", inNamespaceAlias));
    }

    public void testRolloverCannotCreateOutOfNamespaceIndex() throws IOException {
        createNamespaceScopedUser();
        createWriteAliasIndex("my-index-000001", "my-alias");

        final Request outOfNamespaceIndex = rolloverRequest("my-alias", "other-index-000002", null);
        final ResponseException e = expectThrows(ResponseException.class, () -> performRequestAsUser("my_user", outOfNamespaceIndex));
        assertEquals(403, e.getResponse().getStatusLine().getStatusCode());
        assertThat(e.getMessage(), containsString("action [indices:admin/create] is unauthorized"));

        // an in-namespace explicit index name still works
        final Request inNamespaceIndex = rolloverRequest("my-alias", "my-index-000002", null);
        assertOK(performRequestAsUser("my_user", inNamespaceIndex));
    }

    public void testRolloverCannotAttachAliasWithMorePermissionsThanTheTarget() throws IOException {
        // the role can manage the rollover target but not read it, and read and manage view-* aliases
        upsertRole("""
            {"indices":[
              {"names":["my-*"],"privileges":["manage"]},
              {"names":["view-*"],"privileges":["read","manage"]}
            ]}""", "view_role");
        createUser("view_user", PASSWORD, List.of("view_role"));
        createWriteAliasIndex("my-index-000001", "my-alias");

        // the alias would give the user read access to the documents that are written through the rollover target, which the same
        // alias addition through _aliases refuses
        final Request attachAlias = rolloverRequest("my-alias", null, """
            {"aliases":{"view-x":{}}}""");
        final ResponseException e = expectThrows(ResponseException.class, () -> performRequestAsUser("view_user", attachAlias));
        assertEquals(403, e.getResponse().getStatusLine().getStatusCode());
        assertThat(e.getMessage(), containsString("Adding an alias is not allowed when the alias has more permissions"));
    }

    public void testRolloverCannotAttachAliasWhenTheTargetHasDls() throws IOException {
        // the role has document level security on my-*, but not on the view-* aliases
        upsertRole("""
            {"indices":[
              {"names":["my-*"],"privileges":["manage","read"],"query":"{\\"match_all\\": {}}"},
              {"names":["view-*"],"privileges":["manage","read"]}
            ]}""", "dls_role");
        createUser("dls_user", PASSWORD, List.of("dls_role"));
        createWriteAliasIndex("my-index-000001", "my-alias");

        // an alias without the restriction would expose the documents written through the rollover target unfiltered
        final Request attachAlias = rolloverRequest("my-alias", null, """
            {"aliases":{"view-x":{}}}""");
        final ResponseException e = expectThrows(ResponseException.class, () -> performRequestAsUser("dls_user", attachAlias));
        assertEquals(400, e.getResponse().getStatusLine().getStatusCode());
        assertThat(
            e.getMessage(),
            containsString("Alias requests are not allowed for users who have field or document level security enabled")
        );

        // a rollover without body aliases still works
        assertOK(performRequestAsUser("dls_user", rolloverRequest("my-alias", null, null)));
    }

    private void createNamespaceScopedUser() throws IOException {
        upsertRole("""
            {"indices":[{"names":["my-*"],"privileges":["manage"]}]}""", "my_role");
        createUser("my_user", PASSWORD, List.of("my_role"));
    }

    /**
     * Creates an index with an alias that has no explicit write index, like the alias of another user that points at their own index.
     */
    private void createIndexWithAlias(String index, String alias) throws IOException {
        final Request request = new Request("PUT", "/" + index);
        request.setJsonEntity(Strings.format("""
            {"aliases":{"%s":{}}}""", alias));
        assertOK(adminClient().performRequest(request));
    }

    private void assertAliasPointsOnlyAt(String alias, String index) throws IOException {
        final Map<String, Object> response = entityAsMap(adminClient().performRequest(new Request("GET", "/_alias/" + alias)));
        assertEquals(Set.of(index), response.keySet());
    }

    private void createWriteAliasIndex(String index, String alias) throws IOException {
        final Request request = new Request("PUT", "/" + index);
        request.setJsonEntity(Strings.format("""
            {"aliases":{"%s":{"is_write_index":true}}}""", alias));
        assertOK(adminClient().performRequest(request));
    }

    private static Request rolloverRequest(String rolloverTarget, String newIndexName, String body) {
        final String endpoint = "/" + rolloverTarget + "/_rollover" + (newIndexName == null ? "" : "/" + newIndexName);
        final Request request = new Request("POST", endpoint);
        if (body != null) {
            request.setJsonEntity(body);
        }
        return request;
    }

    private Response performRequestAsUser(String user, Request request) throws IOException {
        request.setOptions(RequestOptions.DEFAULT.toBuilder().addHeader("Authorization", basicAuthHeaderValue(user, PASSWORD)).build());
        return client().performRequest(request);
    }
}
