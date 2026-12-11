/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.integration;

import org.elasticsearch.ElasticsearchSecurityException;
import org.elasticsearch.action.admin.cluster.snapshots.restore.RestoreSnapshotResponse;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.test.SecurityIntegTestCase;
import org.elasticsearch.test.SecuritySettingsSourceField;
import org.elasticsearch.xpack.core.security.action.role.DeleteRoleRequestBuilder;
import org.elasticsearch.xpack.core.security.action.role.GetRolesRequestBuilder;
import org.elasticsearch.xpack.core.security.action.role.PutRoleRequestBuilder;
import org.elasticsearch.xpack.core.security.authc.support.Hasher;
import org.elasticsearch.xpack.security.authz.interceptor.RestoreSnapshotRequestInterceptor;

import java.util.Map;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.core.security.authc.support.UsernamePasswordToken.basicAuthHeaderValue;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;

/**
 * Restores are executed on the master node. This sends them to a node that is not the master, so the check has to run with the
 * authentication of the original caller after the request has been forwarded.
 */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST, numDataNodes = 0)
public class RestoreSecurityFeatureStateMultiNodeIntegTests extends SecurityIntegTestCase {

    private static final String FEATURE = "LocalStateSecurity";
    private static final String REPO = "repo";
    private static final String SNAPSHOT = "snap";

    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        return Settings.builder()
            .put(super.nodeSettings(nodeOrdinal, otherSettings))
            .put(RestoreSnapshotRequestInterceptor.REQUIRE_MANAGE_SECURITY_SETTING.getKey(), true)
            .build();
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
        return super.configUsersRoles() + """
            manage_role:manage_user
            manage_security_role:manage_security_user
            """;
    }

    public void testCheckRunsAsCallerWhenRestoreIsForwardedToMaster() {
        final String masterNode = internalCluster().startMasterOnlyNode();
        final String coordinatingNode = internalCluster().startDataOnlyNode();
        assertThat(internalCluster().getMasterName(), not(equalTo(coordinatingNode)));
        assertThat(internalCluster().getMasterName(), equalTo(masterNode));

        assertAcked(
            clusterAdmin().preparePutRepository(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT, REPO)
                .setType("fs")
                .setSettings(Settings.builder().put("location", randomRepoPath()))
        );
        new PutRoleRequestBuilder(client()).name("native_role").cluster("monitor").get();
        createIndex("test_index");
        clusterAdmin().prepareCreateSnapshot(TEST_REQUEST_TIMEOUT, REPO, SNAPSHOT)
            .setIndices("test_index")
            .setFeatureStates(FEATURE)
            .setWaitForCompletion(true)
            .get();
        new DeleteRoleRequestBuilder(client()).name("native_role").get();

        final var denied = expectThrows(
            ElasticsearchSecurityException.class,
            () -> restoreFeatureState(clientAs(coordinatingNode, "manage_user"), "a_$1")
        );
        assertThat(denied.status(), equalTo(RestStatus.FORBIDDEN));
        assertThat(
            denied.getMessage(),
            containsString(
                "user [manage_user] does not have the [manage_security] cluster privilege required to restore the security feature state"
            )
        );
        assertFalse(new GetRolesRequestBuilder(client()).names("native_role").get().hasRoles());

        final RestoreSnapshotResponse allowed = restoreFeatureState(clientAs(coordinatingNode, "manage_security_user"), "b_$1");
        assertThat(allowed.getRestoreInfo().failedShards(), equalTo(0));
        assertTrue(new GetRolesRequestBuilder(client()).names("native_role").get().hasRoles());
    }

    private static RestoreSnapshotResponse restoreFeatureState(Client client, String renameReplacement) {
        return client.admin()
            .cluster()
            .prepareRestoreSnapshot(TEST_REQUEST_TIMEOUT, REPO, SNAPSHOT)
            .setFeatureStates(FEATURE)
            .setIndices("test_index")
            .setRenamePattern("(.+)")
            .setRenameReplacement(renameReplacement)
            .setWaitForCompletion(true)
            .get();
    }

    private static Client clientAs(String node, String user) {
        return client(node).filterWithHeader(
            Map.of("Authorization", basicAuthHeaderValue(user, SecuritySettingsSourceField.TEST_PASSWORD_SECURE_STRING))
        );
    }
}
