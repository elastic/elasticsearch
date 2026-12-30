/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.encryption;

import org.elasticsearch.cluster.coordination.JoinValidationService;
import org.elasticsearch.common.settings.MockSecureSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.health.GetHealthAction;
import org.elasticsearch.health.HealthIndicatorResult;
import org.elasticsearch.health.HealthStatus;
import org.elasticsearch.monitor.StatusInfo;
import org.elasticsearch.node.Node;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.plugins.PluginsService;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.test.InternalTestCluster;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;

/**
 * A node that is admitted to a cluster with a key although it can't persist the key leaves the cluster, and joins again once it has a
 * password. The master validates the join against a state it cached before the key was installed, which is how such a node gets in.
 * Passwords are added with a secure settings reload rather than at startup, so that a restart drops them.
 */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST, numDataNodes = 0, autoManageMasterNodes = false)
public class NodeWithoutPasswordIT extends ESIntegTestCase {

    private static final Settings STALE_JOIN_VALIDATION = Settings.builder()
        .put(JoinValidationService.JOIN_VALIDATION_CACHE_TIMEOUT_SETTING.getKey(), "10m")
        .build();

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        Collection<Class<? extends Plugin>> plugins = new ArrayList<>(super.nodePlugins());
        plugins.add(EncryptionPlugin.class);
        return plugins;
    }

    public void testDataNodeAdmittedWithoutPasswordLeavesUntilItHasOne() throws Exception {
        internalCluster().setBootstrapMasterNodeIndex(0);
        String master = internalCluster().startMasterOnlyNode(STALE_JOIN_VALIDATION);
        // the master only caches the state it validates joins against once it is elected
        ensureStableCluster(1);
        String dataNode = internalCluster().startDataOnlyNode();
        ensureStableCluster(2);

        assertAdmittedWithoutPasswordLeavesUntilItHasOne(master, dataNode, List.of(master), 2);
    }

    public void testMasterEligibleNodeAdmittedWithoutPasswordLeavesUntilItHasOne() throws Exception {
        internalCluster().setBootstrapMasterNodeIndex(2);
        List<String> masters = internalCluster().startMasterOnlyNodes(3, STALE_JOIN_VALIDATION);
        // the master only caches the state it validates joins against once it is elected
        ensureStableCluster(3);
        // joins during the election aren't validated, so this one fills the master's cache with a state from before the key
        // the test teardown serializes every node's cluster state for disk
        reload(internalCluster().startCoordinatingOnlyNode(Settings.EMPTY));
        ensureStableCluster(4);
        String elected = internalCluster().getMasterName();
        String node = masters.stream().filter(name -> name.equals(elected) == false).findFirst().orElseThrow();
        List<String> others = masters.stream().filter(name -> name.equals(node) == false).toList();

        assertAdmittedWithoutPasswordLeavesUntilItHasOne(elected, node, others, 4);
    }

    /**
     * While only the elected master has a password, it doesn't create the key, so the other master-eligible nodes never fail to
     * persist it and stay healthy, and the cluster keeps its master. The key is created once they have a password too.
     */
    public void testMostMasterEligibleNodesWithoutPasswordKeepTheMasterUntilTheyHaveOne() throws Exception {
        internalCluster().setBootstrapMasterNodeIndex(2);
        List<String> masters = internalCluster().startMasterOnlyNodes(3);
        ensureStableCluster(3);
        String elected = internalCluster().getMasterName();

        reload(elected);
        assertBusy(() -> {
            HealthIndicatorResult health = encryptionHealth(elected);
            assertEquals(HealthStatus.YELLOW, health.status());
            assertEquals(ProjectEncryptionKeyHealthIndicatorService.YELLOW_WAITING_FOR_NODES, health.symptom());
        }, 30, TimeUnit.SECONDS);
        assertThat(key(elected), nullValue());
        ensureStableCluster(3);
        assertEquals(elected, internalCluster().getMasterName());
        masters.forEach(NodeWithoutPasswordIT::assertHealthy);

        masters.stream().filter(name -> name.equals(elected) == false).forEach(NodeWithoutPasswordIT::reload);
        assertBusy(() -> assertThat(key(elected), notNullValue()), 30, TimeUnit.SECONDS);
        ensureStableCluster(3);
        masters.forEach(NodeWithoutPasswordIT::assertHealthy);
    }

    private void assertAdmittedWithoutPasswordLeavesUntilItHasOne(
        String master,
        String node,
        List<String> nodesWithPassword,
        int clusterSize
    ) throws Exception {
        internalCluster().restartNode(node, new InternalTestCluster.RestartCallback() {
            @Override
            public Settings onNodeStopped(String nodeName) throws Exception {
                nodesWithPassword.forEach(NodeWithoutPasswordIT::reload);
                assertBusy(() -> assertThat(key(master), notNullValue()), 30, TimeUnit.SECONDS);
                // a master-eligible node that rejects every cluster state would otherwise wait this long to start
                return Settings.builder().put(Node.INITIAL_STATE_TIMEOUT_SETTING.getKey(), "0s").build();
            }

            @Override
            public boolean validateClusterForming() {
                return false;
            }
        });

        assertBusy(() -> {
            assertEquals(clusterSize - 1, internalCluster().clusterService(master).state().nodes().size());
            assertUnhealthy(node);
        }, 30, TimeUnit.SECONDS);

        reload(node);
        ensureStableCluster(clusterSize);
    }

    private static ProjectEncryptionKeyMetadata key(String node) {
        return internalCluster().clusterService(node).state().metadata().getSingleProjectCustom(ProjectEncryptionKeyMetadata.TYPE);
    }

    private static void assertUnhealthy(String node) {
        StatusInfo health = plugin(node).getNodeHealthService().orElseThrow().getHealth();
        assertEquals(StatusInfo.Status.UNHEALTHY, health.getStatus());
        assertThat(health.getInfo(), containsString(ProjectEncryptionKeyPasswordSettings.ACTIVE_PASSWORD_ID_KEY));
    }

    private static void assertHealthy(String node) {
        assertEquals(StatusInfo.Status.HEALTHY, plugin(node).getNodeHealthService().orElseThrow().getHealth().getStatus());
    }

    private static HealthIndicatorResult encryptionHealth(String node) {
        String name = ProjectEncryptionKeyHealthIndicatorService.NAME;
        return internalCluster().client(node)
            .execute(GetHealthAction.INSTANCE, new GetHealthAction.Request(name, true, 10))
            .actionGet()
            .findIndicator(name);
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
