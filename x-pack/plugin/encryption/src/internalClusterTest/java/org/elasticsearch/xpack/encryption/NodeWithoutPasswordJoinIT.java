/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.encryption;

import org.elasticsearch.cluster.coordination.JoinHelper;
import org.elasticsearch.cluster.coordination.JoinValidationService;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.plugins.PluginsService;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.test.InternalTestCluster;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.test.NodeRoles;

import java.util.ArrayList;
import java.util.Collection;
import java.util.concurrent.TimeUnit;

import static org.hamcrest.Matchers.notNullValue;

/**
 * Once the cluster has a key, a data node without a password is refused, and joins once it has one. Passwords are added with a secure
 * settings reload rather than at startup, so that a restart drops them.
 */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST, numDataNodes = 0, autoManageMasterNodes = false)
public class NodeWithoutPasswordJoinIT extends ESIntegTestCase {

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        Collection<Class<? extends Plugin>> plugins = new ArrayList<>(super.nodePlugins());
        plugins.add(EncryptionPlugin.class);
        return plugins;
    }

    public void testNodeWithoutPasswordCannotJoinOnceKeyIsInstalled() throws Exception {
        internalCluster().setBootstrapMasterNodeIndex(0);
        // the joining node validates against a state the master cached before the key was installed, so only the master rejects it
        String master = internalCluster().startMasterOnlyNode(
            Settings.builder().put(JoinValidationService.JOIN_VALIDATION_CACHE_TIMEOUT_SETTING.getKey(), "1h").build()
        );
        // so that the master has recovered its state and caches the one it validates the first join against
        ensureStableCluster(1);
        String dataNode = internalCluster().startDataOnlyNode();
        ensureStableCluster(2);
        reload(master);

        try (MockLog mockLog = MockLog.capture(JoinHelper.class)) {
            mockLog.addExpectation(new EncryptionIntegTestUtils.JoinRejectedExpectation());
            internalCluster().restartNode(dataNode, new InternalTestCluster.RestartCallback() {
                @Override
                public Settings onNodeStopped(String nodeName) throws Exception {
                    // with the data node gone, only the master needs a password
                    assertBusy(() -> assertThat(key(master), notNullValue()), 30, TimeUnit.SECONDS);
                    return Settings.EMPTY;
                }

                @Override
                public boolean validateClusterForming() {
                    return false;
                }
            });
            mockLog.awaitAllExpectationsMatched();
        }
        assertEquals(1, internalCluster().clusterService(master).state().nodes().size());

        String coordinating = internalCluster().startNode(NodeRoles.noRoles());
        ensureStableCluster(2, master);
        // stopped because the test framework's teardown writes cluster state as if to disk on a random node
        internalCluster().stopNode(coordinating);

        // the node retries joining
        reload(dataNode);
        ensureStableCluster(2);
    }

    private static ProjectEncryptionKeyMetadata key(String node) {
        return internalCluster().clusterService(node).state().metadata().getSingleProjectCustom(ProjectEncryptionKeyMetadata.TYPE);
    }

    private static void reload(String node) {
        internalCluster().getInstance(PluginsService.class, node)
            .filterPlugins(EncryptionPlugin.class)
            .findFirst()
            .orElseThrow()
            .reload(EncryptionIntegTestUtils.passwordSettings("v1", "encryption-test-password"));
    }
}
