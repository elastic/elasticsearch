/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.integration;

import org.elasticsearch.client.Request;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.WarningsHandler;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.test.SecuritySettingsSourceField;
import org.elasticsearch.xpack.core.security.authc.support.Hasher;
import org.elasticsearch.xpack.core.security.authc.support.UsernamePasswordToken;
import org.junit.AfterClass;
import org.junit.BeforeClass;

import java.nio.file.Path;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;

/**
 * With enforcement disabled (the default), restoring the security feature state without {@code manage_security} still works but returns
 * a deprecation warning.
 */
public class RestoreSecurityFeatureStateDeprecationIntegTests extends AbstractPrivilegeTestCase {

    private static final String FEATURE = "LocalStateSecurity";
    private static final String REPO = "repo";
    private static final String SNAPSHOT = "snap";
    private static final String WARNING = "Restoring the security feature state without the [manage_security] cluster privilege is "
        + "deprecated and will be rejected in a future version. Set "
        + "[xpack.security.authz.restore_security_feature_state.require_manage_security] to [true] to reject such requests now.";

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
        return Settings.builder().put(super.nodeSettings()).put("path.repo", repositoryLocation).build();
    }

    @Override
    protected String configRoles() {
        return super.configRoles() + """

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
    }

    @Override
    protected String configUsers() {
        final Hasher hasher = getFastStoredHashAlgoForTests();
        final String hash = new String(hasher.hash(SecuritySettingsSourceField.TEST_PASSWORD_SECURE_STRING));
        return super.configUsers() + "manage_user:" + hash + "\n" + "manage_security_user:" + hash + "\n";
    }

    @Override
    protected String configUsersRoles() {
        return super.configUsersRoles() + "manage_role:manage_user\n" + "manage_security_role:manage_security_user\n";
    }

    public void testRestoreWithoutManageSecurityIsDeprecated() throws Exception {
        assertAcked(
            clusterAdmin().preparePutRepository(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT, REPO)
                .setType("fs")
                .setSettings(Settings.builder().put("location", repositoryLocation))
        );
        createIndex("test_index");
        clusterAdmin().prepareCreateSnapshot(TEST_REQUEST_TIMEOUT, REPO, SNAPSHOT)
            .setIndices("test_index")
            .setFeatureStates(FEATURE)
            .setWaitForCompletion(true)
            .get();

        final String rename = "\"indices\":\"test_index\",\"rename_pattern\":\"(.+)\",\"rename_replacement\":";
        final String featureState = "{\"feature_states\":[\"" + FEATURE + "\"]," + rename;
        final Response withSecurityState = restore("manage_user", featureState + "\"a_$1\"}");
        assertThat(withSecurityState.getStatusLine().getStatusCode(), equalTo(200));
        assertThat(withSecurityState.getWarnings(), contains(WARNING));

        final Response withGlobalState = restore("manage_user", "{\"include_global_state\":true," + rename + "\"b_$1\"}");
        assertThat(withGlobalState.getStatusLine().getStatusCode(), equalTo(200));
        assertThat(withGlobalState.getWarnings(), contains(WARNING));

        final Response withoutSecurityState = restore("manage_user", "{\"feature_states\":[\"none\"]," + rename + "\"c_$1\"}");
        assertThat(withoutSecurityState.getStatusLine().getStatusCode(), equalTo(200));
        assertThat(withoutSecurityState.getWarnings(), empty());

        final Response withManageSecurity = restore("manage_security_user", featureState + "\"d_$1\"}");
        assertThat(withManageSecurity.getStatusLine().getStatusCode(), equalTo(200));
        assertThat(withManageSecurity.getWarnings(), empty());
    }

    private Response restore(String user, String body) throws Exception {
        final Request request = new Request("POST", "/_snapshot/" + REPO + "/" + SNAPSHOT + "/_restore");
        request.addParameter("wait_for_completion", "true");
        request.setJsonEntity(body);
        request.setOptions(
            RequestOptions.DEFAULT.toBuilder()
                .setWarningsHandler(WarningsHandler.PERMISSIVE)
                .addHeader(
                    "Authorization",
                    UsernamePasswordToken.basicAuthHeaderValue(user, SecuritySettingsSourceField.TEST_PASSWORD_SECURE_STRING)
                )
        );
        return getRestClient().performRequest(request);
    }
}
