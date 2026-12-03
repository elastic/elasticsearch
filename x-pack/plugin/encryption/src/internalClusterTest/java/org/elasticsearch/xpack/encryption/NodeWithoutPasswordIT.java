/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.encryption;

import org.elasticsearch.common.settings.MockSecureSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.monitor.StatusInfo;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.plugins.PluginsService;
import org.elasticsearch.test.ESIntegTestCase;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.hamcrest.Matchers.containsString;

/**
 * A data node that can't persist the cluster's key leaves the cluster, and joins again once it has a password. Passwords are added with a
 * secure settings reload rather than at startup, so that the master can install a key while the data node has none.
 */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST, numDataNodes = 0, autoManageMasterNodes = false)
public class NodeWithoutPasswordIT extends ESIntegTestCase {

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        Collection<Class<? extends Plugin>> plugins = new ArrayList<>(super.nodePlugins());
        plugins.add(EncryptionPlugin.class);
        return plugins;
    }

    public void testNodeWithoutPasswordLeavesUntilItHasOne() throws Exception {
        internalCluster().setBootstrapMasterNodeIndex(0);
        String master = internalCluster().startMasterOnlyNode();
        String dataNode = internalCluster().startDataOnlyNode();
        ensureStableCluster(2);

        reload(master);
        assertBusy(() -> {
            assertEquals(1, internalCluster().clusterService(master).state().nodes().size());
            assertUnhealthy(dataNode);
        }, 30, TimeUnit.SECONDS);

        reload(dataNode);
        ensureStableCluster(2);
    }

    public void testMasterEligibleNodeWithoutPasswordLeavesUntilItHasOne() throws Exception {
        internalCluster().setBootstrapMasterNodeIndex(2);
        List<String> masters = internalCluster().startMasterOnlyNodes(3);
        ensureStableCluster(3);
        String elected = internalCluster().getMasterName();
        List<String> others = masters.stream().filter(node -> node.equals(elected) == false).toList();
        String withPassword = others.get(0);
        String withoutPassword = others.get(1);

        reload(withPassword);
        reload(elected);
        assertBusy(() -> {
            assertEquals(2, internalCluster().clusterService(elected).state().nodes().size());
            assertUnhealthy(withoutPassword);
        }, 30, TimeUnit.SECONDS);

        reload(withoutPassword);
        ensureStableCluster(3);
    }

    private static void assertUnhealthy(String node) {
        StatusInfo health = plugin(node).getNodeHealthService().orElseThrow().getHealth();
        assertEquals(StatusInfo.Status.UNHEALTHY, health.getStatus());
        assertThat(health.getInfo(), containsString(ProjectEncryptionKeyPasswordSettings.ACTIVE_PASSWORD_ID_KEY));
    }

    private static void reload(String node) {
        MockSecureSettings secure = new MockSecureSettings();
        secure.setString(ProjectEncryptionKeyPasswordSettings.ACTIVE_PASSWORD_ID_KEY, "v1");
        secure.setString(ProjectEncryptionKeyPasswordSettings.PASSWORD_PREFIX + "v1", "encryption-test-password");
        plugin(node).reload(Settings.builder().setSecureSettings(secure).build());
    }

    private static EncryptionPlugin plugin(String node) {
        return internalCluster().getInstance(PluginsService.class, node).filterPlugins(EncryptionPlugin.class).findFirst().orElseThrow();
    }
}
