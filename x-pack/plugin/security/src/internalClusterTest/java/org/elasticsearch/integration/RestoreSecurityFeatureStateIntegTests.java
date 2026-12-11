/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.integration;

import org.elasticsearch.client.Request;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.test.SecuritySettingsSourceField;
import org.elasticsearch.xpack.core.security.action.role.DeleteRoleRequestBuilder;
import org.elasticsearch.xpack.core.security.action.role.GetRolesRequestBuilder;
import org.elasticsearch.xpack.core.security.authc.support.Hasher;
import org.elasticsearch.xpack.core.security.authc.support.UsernamePasswordToken;
import org.elasticsearch.xpack.security.authz.interceptor.RestoreSnapshotRequestInterceptor;
import org.junit.AfterClass;
import org.junit.BeforeClass;

import java.nio.file.Path;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;

public class RestoreSecurityFeatureStateIntegTests extends AbstractPrivilegeTestCase {

    private static final String FEATURE = "LocalStateSecurity";
    private static final String REPO = "repo";
    private static final String SNAPSHOT = "snap";

    private static final String ROLES = """
        manage_role:
          cluster: [ manage ]
          indices:
            - names: '*'
              privileges: [ all ]
        manage_security_role:
          cluster: [ manage, manage_security ]
          indices:
            - names: '*'
              privileges: [ all ]
        """;

    private static final String USERS_ROLES = """
        manage_role:manage_user
        manage_security_role:manage_security_user
        """;

    private static Path repositoryLocation;

    @BeforeClass
    public static void setupRepositoryPath() {
        repositoryLocation = createTempDir();
    }

    @AfterClass
    public static void cleanupRepositoryPath() {
        repositoryLocation = null;
    }

    @Override
    protected boolean addMockHttpTransport() {
        return false;
    }

    @Override
    protected Settings nodeSettings() {
        return Settings.builder()
            .put(super.nodeSettings())
            .put("path.repo", repositoryLocation)
            .put(RestoreSnapshotRequestInterceptor.REQUIRE_MANAGE_SECURITY_SETTING.getKey(), true)
            .build();
    }

    @Override
    protected String configRoles() {
        return super.configRoles() + "\n" + ROLES;
    }

    @Override
    protected String configUsers() {
        final Hasher hasher = getFastStoredHashAlgoForTests();
        final String hash = new String(hasher.hash(SecuritySettingsSourceField.TEST_PASSWORD_SECURE_STRING));
        return super.configUsers() + "manage_user:" + hash + "\n" + "manage_security_user:" + hash + "\n";
    }

    @Override
    protected String configUsersRoles() {
        return super.configUsersRoles() + USERS_ROLES;
    }

    public void testRestoringSecurityFeatureStateRequiresManageSecurity() throws Exception {
        assertAcked(
            clusterAdmin().preparePutRepository(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT, REPO)
                .setType("fs")
                .setSettings(Settings.builder().put("location", repositoryLocation))
        );
        assertAccessIsAllowed("manage_security_user", "PUT", "/_security/role/native_role?refresh=true", "{\"cluster\":[\"monitor\"]}");
        createIndex("test_index");
        clusterAdmin().prepareCreateSnapshot(TEST_REQUEST_TIMEOUT, REPO, SNAPSHOT)
            .setIndices("test_index")
            .setFeatureStates(FEATURE)
            .setWaitForCompletion(true)
            .get();
        new DeleteRoleRequestBuilder(client()).name("native_role").get();

        final String restore = "/_snapshot/" + REPO + "/" + SNAPSHOT + "/_restore?wait_for_completion=true";
        final String renameIndex = "\"indices\":\"test_index\",\"rename_pattern\":\"(.+)\",\"rename_replacement\":\"restored_$1\"";

        final Request denied = new Request("POST", restore);
        denied.setJsonEntity("{\"feature_states\":[\"" + FEATURE + "\"]," + renameIndex + "}");
        denied.setOptions(
            denied.getOptions()
                .toBuilder()
                .addHeader(
                    "Authorization",
                    UsernamePasswordToken.basicAuthHeaderValue("manage_user", SecuritySettingsSourceField.TEST_PASSWORD_SECURE_STRING)
                )
        );
        final ResponseException e = expectThrows(ResponseException.class, () -> getRestClient().performRequest(denied));
        assertThat(e.getResponse().getStatusLine().getStatusCode(), equalTo(403));
        assertThat(
            e.getMessage(),
            containsString(
                "user [manage_user] does not have the [manage_security] cluster privilege required to restore the security feature state"
            )
        );
        assertAccessIsDenied("manage_user", "POST", restore, "{\"include_global_state\":true," + renameIndex + "}");
        assertFalse(new GetRolesRequestBuilder(client()).names("native_role").get().hasRoles());

        assertAccessIsAllowed("manage_user", "POST", restore, "{\"feature_states\":[\"none\"]," + renameIndex.replace("$1", "a_$1") + "}");
        assertAccessIsAllowed("manage_user", "POST", restore, "{" + renameIndex.replace("$1", "b_$1") + "}");

        assertAccessIsAllowed(
            "manage_security_user",
            "POST",
            restore,
            "{\"feature_states\":[\"" + FEATURE + "\"]," + renameIndex.replace("$1", "c_$1") + "}"
        );
        assertTrue(new GetRolesRequestBuilder(client()).names("native_role").get().hasRoles());
    }
}
