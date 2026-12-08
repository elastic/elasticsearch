/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.core.security.authc.Authentication;
import org.elasticsearch.xpack.core.security.authc.AuthenticationField;
import org.elasticsearch.xpack.core.security.authc.AuthenticationResult;
import org.elasticsearch.xpack.core.security.authc.CrossClusterAccessSubjectInfo;
import org.elasticsearch.xpack.core.security.authz.RoleDescriptorsIntersection;
import org.elasticsearch.xpack.core.security.user.User;

import java.util.Map;

import static org.hamcrest.Matchers.is;

/** The one decision a receiving node makes about who sent a plan with an external read: cross-cluster access or not. */
public class ExternalSourceAuthorizerTests extends ESTestCase {

    public void testIsCrossClusterAccess() throws Exception {
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        ExternalSourceAuthorizer authorizer = new ExternalSourceAuthorizer(threadContext);
        assertThat("no authentication, security off", authorizer.isCrossClusterAccess(), is(false));

        try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
            Authentication.newRealmAuthentication(new User("alice", "reader"), new Authentication.RealmRef("file", "file", "node"))
                .writeToContext(threadContext);
            assertThat(authorizer.isCrossClusterAccess(), is(false));
        }

        try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
            crossClusterAccessAuthentication().writeToContext(threadContext);
            assertThat(authorizer.isCrossClusterAccess(), is(true));
        }
    }

    /** What a fulfilling cluster sees for a request a querying cluster sent with a cross-cluster API key. */
    private static Authentication crossClusterAccessAuthentication() throws Exception {
        Map<String, Object> apiKeyMetadata = Map.of(
            AuthenticationField.API_KEY_ID_KEY,
            "key-id",
            AuthenticationField.API_KEY_NAME_KEY,
            "key-name",
            AuthenticationField.API_KEY_TYPE_KEY,
            "cross_cluster",
            AuthenticationField.API_KEY_ROLE_DESCRIPTORS_KEY,
            new BytesArray("{}"),
            AuthenticationField.API_KEY_LIMITED_ROLE_DESCRIPTORS_KEY,
            new BytesArray("{}")
        );
        Authentication apiKey = Authentication.newApiKeyAuthentication(
            AuthenticationResult.success(new User("api-key-user"), apiKeyMetadata),
            "node"
        );
        Authentication querying = Authentication.newRealmAuthentication(
            new User("alice", "reader"),
            new Authentication.RealmRef("file", "file", "querying-node")
        );
        return apiKey.toCrossClusterAccess(new CrossClusterAccessSubjectInfo(querying, RoleDescriptorsIntersection.EMPTY));
    }
}
