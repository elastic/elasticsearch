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
import static org.hamcrest.Matchers.equalTo;

/**
 * Verifies that the clone, shrink and split APIs authorize the aliases carried in their request body, so that a caller scoped to
 * their own namespace cannot attach an out-of-namespace alias, such as a restricted system name, to the index they create.
 */
public class ResizeAliasSecurityRestIT extends SecurityOnTrialLicenseRestTestCase {

    private static final SecureString PASSWORD = new SecureString("resize-test-password".toCharArray());

    public void testCloneCannotAttachOutOfNamespaceAlias() throws IOException {
        upsertRole("""
            {"indices":[{"names":["my-*"],"privileges":["manage","write"]}]}""", "my_role");
        createUser("my_user", PASSWORD, List.of("my_role"));
        createWriteBlockedSourceIndex();

        // the alias of another user, which already points at their index
        createIndexWithAlias("other-index-000001", "other-alias");

        final Request clone = cloneRequest("my-copy-denied", """
            {"aliases":{"other-alias":{"is_write_index":true}}}""");
        final ResponseException e = expectThrows(ResponseException.class, () -> performRequestAsUser("my_user", clone));
        assertEquals(403, e.getResponse().getStatusLine().getStatusCode());
        assertThat(e.getMessage(), containsString("action [indices:admin/aliases] is unauthorized"));
        // the other alias still points only at the other index, and the denied clone did not create the index
        assertAliasPointsOnlyAt("other-alias", "other-index-000001");
        expectThrows(ResponseException.class, () -> adminClient().performRequest(new Request("GET", "/my-copy-denied")));

        // an in-namespace body alias still works
        assertOK(performRequestAsUser("my_user", cloneRequest("my-copy", """
            {"aliases":{"my-alias":{}}}""")));
    }

    public void testCloneCannotAttachAliasWithMorePermissionsThanTheIndex() throws IOException {
        // the role can manage and write my-* but not read it, and read and manage view-* aliases
        upsertRole("""
            {"indices":[
              {"names":["my-*"],"privileges":["manage","write"]},
              {"names":["view-*"],"privileges":["read","manage"]}
            ]}""", "view_role");
        createUser("view_user", PASSWORD, List.of("view_role"));
        createWriteBlockedSourceIndex();

        // attaching the alias would let the user read the copied documents, which the same alias addition through _aliases refuses
        final ResponseException e = expectThrows(
            ResponseException.class,
            () -> performRequestAsUser("view_user", cloneRequest("my-copy", """
                {"aliases":{"view-x":{}}}"""))
        );
        assertEquals(403, e.getResponse().getStatusLine().getStatusCode());
        assertThat(e.getMessage(), containsString("Adding an alias is not allowed when the alias has more permissions"));
        // the denied clone must not have created the index
        expectThrows(ResponseException.class, () -> adminClient().performRequest(new Request("GET", "/my-copy")));
    }

    public void testCloneCannotAttachRestrictedAliasWithABroadRole() throws IOException {
        // the role pattern matches every name, but the role does not grant access to restricted (system) indices
        upsertRole("""
            {"indices":[{"names":["*"],"privileges":["manage","write"]}]}""", "wide_role");
        createUser("wide_user", PASSWORD, List.of("wide_role"));
        createWriteBlockedSourceIndex();

        // an ordinary alias name is allowed, which shows that the pattern matches the alias
        assertOK(performRequestAsUser("wide_user", cloneRequest("my-copy-visible", """
            {"aliases":{"visible-alias":{}}}""")));

        // a restricted name is denied although the role pattern matches it
        final Request clone = cloneRequest("my-copy-restricted", """
            {"aliases":{".security-99-alias":{}}}""");
        final ResponseException e = expectThrows(ResponseException.class, () -> performRequestAsUser("wide_user", clone));
        assertEquals(403, e.getResponse().getStatusLine().getStatusCode());
        assertThat(e.getMessage(), containsString("action [indices:admin/aliases] is unauthorized"));
        // the denied clone must not have created the index
        expectThrows(ResponseException.class, () -> adminClient().performRequest(new Request("GET", "/my-copy-restricted")));
    }

    public void testResizeCannotCreateIndexOutsideTheRolePattern() throws IOException {
        upsertRole("""
            {"indices":[{"names":["tenant-a-*"],"privileges":["manage","write"]}]}""", "tenant_a_role");
        createUser("tenant_a_user", PASSWORD, List.of("tenant_a_role"));
        assertOK(adminClient().performRequest(new Request("PUT", "/tenant-a-src")));
        final Request blockWrites = new Request("PUT", "/tenant-a-src/_settings");
        blockWrites.setJsonEntity("""
            {"index.blocks.write":true}""");
        assertOK(adminClient().performRequest(blockWrites));

        // another tenant's namespace, and an ordinary name that no pattern of the role covers
        for (String operation : List.of("_clone", "_shrink", "_split")) {
            final Request request = new Request("POST", "/tenant-a-src/" + operation + "/tenant-b-orders-" + operation.substring(1));
            request.setJsonEntity(operation.equals("_split") ? """
                {"settings":{"index.number_of_shards":2}}""" : "{}");
            final ResponseException e = expectThrows(ResponseException.class, () -> performRequestAsUser("tenant_a_user", request));
            assertEquals(operation, 403, e.getResponse().getStatusLine().getStatusCode());
            assertThat(operation, e.getMessage(), containsString("action [indices:admin/create] is unauthorized"));
            expectThrows(
                ResponseException.class,
                () -> adminClient().performRequest(new Request("GET", "/tenant-b-orders-" + operation.substring(1)))
            );
        }

        // a target inside the role's pattern still works
        assertOK(performRequestAsUser("tenant_a_user", new Request("POST", "/tenant-a-src/_clone/tenant-a-copy")));
    }

    public void testCloneCannotCreateRestrictedTargetName() throws IOException {
        upsertRole("""
            {"cluster":["monitor"],"indices":[{"names":["lab-*"],"privileges":["manage","write"]}]}""", "lab_writer");
        createUser("lab_user", PASSWORD, List.of("lab_writer"));
        assertOK(adminClient().performRequest(new Request("PUT", "/lab-src")));
        final Request blockWrites = new Request("PUT", "/lab-src/_settings");
        blockWrites.setJsonEntity("""
            {"index.blocks.write":true}""");
        assertOK(adminClient().performRequest(blockWrites));

        // the target is the restricted name itself, with no alias in the body
        final Request clone = new Request("POST", "/lab-src/_clone/.logstash");
        clone.setJsonEntity("{}");
        final ResponseException e = expectThrows(ResponseException.class, () -> performRequestAsUser("lab_user", clone));
        assertThat(e.getMessage(), e.getResponse().getStatusLine().getStatusCode(), equalTo(403));
        assertThat(e.getMessage(), containsString("action [indices:admin/create] is unauthorized"));
        // a target name inside the role's pattern is allowed
        assertOK(performRequestAsUser("lab_user", new Request("POST", "/lab-src/_clone/lab-ok")));
        expectThrows(ResponseException.class, () -> adminClient().performRequest(new Request("GET", "/.logstash")));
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

    private void createWriteBlockedSourceIndex() throws IOException {
        assertOK(adminClient().performRequest(new Request("PUT", "/my-source")));
        final Request blockWrites = new Request("PUT", "/my-source/_settings");
        blockWrites.setJsonEntity("""
            {"index.blocks.write":true}""");
        assertOK(adminClient().performRequest(blockWrites));
    }

    private static Request cloneRequest(String target, String body) {
        final Request request = new Request("POST", "/my-source/_clone/" + target);
        request.setJsonEntity(body);
        return request;
    }

    private Response performRequestAsUser(String user, Request request) throws IOException {
        request.setOptions(RequestOptions.DEFAULT.toBuilder().addHeader("Authorization", basicAuthHeaderValue(user, PASSWORD)).build());
        return client().performRequest(request);
    }
}
