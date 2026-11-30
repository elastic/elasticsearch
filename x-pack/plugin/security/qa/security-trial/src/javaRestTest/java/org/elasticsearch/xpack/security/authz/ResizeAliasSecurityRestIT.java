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

import static org.hamcrest.Matchers.containsString;

/**
 * Verifies that the clone, shrink and split APIs authorize the aliases carried in their request body, so that a caller scoped to
 * their own namespace cannot attach an out-of-namespace alias, such as a restricted system name, to the index they create.
 */
public class ResizeAliasSecurityRestIT extends SecurityOnTrialLicenseRestTestCase {

    private static final SecureString PASSWORD = new SecureString("resize-test-password".toCharArray());

    public void testCloneCannotAttachRestrictedOrOutOfNamespaceAlias() throws IOException {
        upsertRole("""
            {"indices":[{"names":["my-*"],"privileges":["manage","write"]}]}""", "my_role");
        createUser("my_user", PASSWORD, List.of("my_role"));
        assertOK(adminClient().performRequest(new Request("PUT", "/my-source")));
        final Request blockWrites = new Request("PUT", "/my-source/_settings");
        blockWrites.setJsonEntity("""
            {"index.blocks.write":true}""");
        assertOK(adminClient().performRequest(blockWrites));

        for (String alias : List.of("other-alias", "unrelated-alias")) {
            final Request clone = cloneRequest("my-copy-denied", Strings.format("""
                {"aliases":{"%s":{}}}""", alias));
            final ResponseException e = expectThrows(ResponseException.class, () -> performRequestAsUser("my_user", clone));
            assertEquals(403, e.getResponse().getStatusLine().getStatusCode());
            assertThat(e.getMessage(), containsString("action [indices:admin/aliases] is unauthorized"));
            // the denied clone must not have created the index
            expectThrows(ResponseException.class, () -> adminClient().performRequest(new Request("GET", "/my-copy-denied")));
        }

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
        assertOK(adminClient().performRequest(new Request("PUT", "/my-source")));
        final Request blockWrites = new Request("PUT", "/my-source/_settings");
        blockWrites.setJsonEntity("""
            {"index.blocks.write":true}""");
        assertOK(adminClient().performRequest(blockWrites));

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
