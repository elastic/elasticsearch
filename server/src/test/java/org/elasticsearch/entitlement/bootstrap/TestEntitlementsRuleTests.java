/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License, v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.entitlement.bootstrap;

import org.elasticsearch.action.support.ActiveShardCount;
import org.elasticsearch.common.component.AbstractLifecycleComponent;
import org.elasticsearch.common.io.FileSystemUtils;
import org.elasticsearch.common.network.NetworkModule;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.entitlement.runtime.policy.PathLookup.BaseDir;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.node.MockNode;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.test.CloseableTestClusterWrapper;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.InternalTestCluster;
import org.elasticsearch.test.MockHttpTransport;
import org.elasticsearch.test.NodeConfigurationSource;
import org.elasticsearch.threadpool.ThreadPool;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Phaser;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

import static org.elasticsearch.discovery.DiscoveryModule.DISCOVERY_TYPE_SETTING;
import static org.elasticsearch.entitlement.runtime.policy.PathLookup.BaseDir.DATA;
import static org.elasticsearch.entitlement.runtime.policy.PathLookup.BaseDir.SHARED_REPO;
import static org.elasticsearch.entitlement.runtime.policy.PathLookup.BaseDir.TEMP;
import static org.elasticsearch.env.Environment.PATH_DATA_SETTING;
import static org.elasticsearch.env.Environment.PATH_HOME_SETTING;
import static org.elasticsearch.env.Environment.PATH_REPO_SETTING;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.hamcrest.Matchers.containsString;

/** Verifies the path grants used by real test nodes throughout shutdown and cleanup. */
public class TestEntitlementsRuleTests extends ESTestCase {
    public void testClosingHandleInvalidatesCachedPermissions() throws IOException {
        assumeTrue("requires test entitlements", TestEntitlementBootstrap.isEnabledForTests());
        // The server always has access to TEMP, so place these repositories outside it.
        Path tempDir = TestEntitlementBootstrap.testPathLookup().getBaseDirPaths(TEMP).findFirst().orElseThrow();
        Path repoRoot = Files.createTempDirectory(tempDir.getParent(), "entitlement-repo-");
        Path unique = repoRoot.resolve("unique");
        Path shared = repoRoot.resolve("shared");
        try {
            Files.createDirectory(unique);
            Files.createDirectory(shared);
            assertFalse(FileSystemUtils.exists(unique));
            assertFalse(FileSystemUtils.exists(shared));
            Settings.Builder settings = Settings.builder().put(PATH_HOME_SETTING.getKey(), createTempDir());
            try (var other = TEST_ENTITLEMENTS.addEntitledNodePaths(settings.put(PATH_REPO_SETTING.getKey(), shared).build(), null)) {
                settings.putList(PATH_REPO_SETTING.getKey(), unique.toString(), shared.toString());
                try (var handle = TEST_ENTITLEMENTS.addEntitledNodePaths(settings.build(), null)) {
                    assertTrue(FileSystemUtils.exists(unique));
                    assertTrue(FileSystemUtils.exists(shared));
                }
                assertFalse(FileSystemUtils.exists(unique));
                assertTrue(FileSystemUtils.exists(shared));
            }
            assertFalse(FileSystemUtils.exists(shared));
        } finally {
            IOUtils.close(() -> Files.deleteIfExists(unique), () -> Files.deleteIfExists(shared), () -> Files.delete(repoRoot));
        }
    }

    public void testClosingHandleAfterResetDoesNotRemoveNewGrant() throws IOException {
        assumeTrue("requires test entitlements", TestEntitlementBootstrap.isEnabledForTests());
        Path repo = createTempDir();
        Settings settings = Settings.builder()
            .put(PATH_HOME_SETTING.getKey(), createTempDir())
            .put(PATH_REPO_SETTING.getKey(), repo)
            .build();
        try (var stale = TEST_ENTITLEMENTS.addEntitledNodePaths(settings, null)) {
            assertTrue(hasGrant(SHARED_REPO, repo));
            TestEntitlementBootstrap.testPathLookup().reset();
            assertFalse(hasGrant(SHARED_REPO, repo));
            try (var current = TEST_ENTITLEMENTS.addEntitledNodePaths(settings, null)) {
                stale.close();
                assertTrue(hasGrant(SHARED_REPO, repo));
            }
            assertFalse(hasGrant(SHARED_REPO, repo));
        }
    }

    public void testSingleNodeRetainsGrantsUntilShutdownIsConfirmed() throws Exception {
        assumeTrue("requires test entitlements", TestEntitlementBootstrap.isEnabledForTests());
        Path unique = createTempDir();
        Path shared = createTempDir();
        Settings otherOwner = Settings.builder()
            .put(PATH_HOME_SETTING.getKey(), createTempDir())
            .put(PATH_REPO_SETTING.getKey(), shared)
            .build();
        Settings settings = Settings.builder()
            .put(PATH_HOME_SETTING.getKey(), createTempDir())
            .putList(PATH_REPO_SETTING.getKey(), unique.toString(), shared.toString())
            .put(NetworkModule.TRANSPORT_TYPE_KEY, getTestTransportType())
            .put(DISCOVERY_TYPE_SETTING.getKey(), "single-node")
            .build();

        try (
            var ignored = TEST_ENTITLEMENTS.addEntitledNodePaths(otherOwner, null);
            var node = new MockNode(
                settings,
                List.of(getTestTransportPlugin(), MockHttpTransport.TestPlugin.class),
                true,
                TEST_ENTITLEMENTS.addEntitledNodePaths(settings, null)
            )
        ) {
            node.start();
            var started = new CountDownLatch(1);
            // Keep the task alive even after awaitClose interrupts its executor.
            var finish = new Phaser(2);
            node.injector().getInstance(ThreadPool.class).generic().execute(() -> {
                started.countDown();
                finish.arriveAndAwaitAdvance();
            });
            try {
                safeAwait(started);
                node.close();
                assertFalse(node.awaitClose(0, TimeUnit.MILLISECONDS));
                assertTrue(hasGrant(SHARED_REPO, unique));
                assertTrue(hasGrant(SHARED_REPO, shared));
            } finally {
                finish.arriveAndDeregister();
                node.close();
                assertTrue(node.awaitClose(10, TimeUnit.SECONDS));
            }
            assertFalse(hasGrant(SHARED_REPO, unique));
            assertTrue(hasGrant(SHARED_REPO, shared));
        }
        assertFalse(hasGrant(SHARED_REPO, shared));
    }

    public void testClusterRetainsGrantsWhenRemovedNodeHasNotStopped() throws Exception {
        assumeTrue("requires test entitlements", TestEntitlementBootstrap.isEnabledForTests());
        Path repo = createTempDir();
        var cluster = newCluster();
        try (var ignored = new CloseableTestClusterWrapper(cluster)) {
            cluster.beforeTest(random());
            String published = cluster.startNode(nodeSettings());
            String detached = cluster.startDataOnlyNode(nodeSettings().put(PATH_REPO_SETTING.getKey(), repo).build());
            assertAcked(
                cluster.client()
                    .admin()
                    .indices()
                    .prepareCreate("test")
                    .setSettings(indexSettings(1, 1))
                    .setWaitForActiveShards(ActiveShardCount.ALL)
            );
            var publishedStore = cluster.getInstance(IndicesService.class, published).iterator().next().getShard(0).store();
            var detachedStore = cluster.getInstance(IndicesService.class, detached).iterator().next().getShard(0).store();
            publishedStore.incRef();
            detachedStore.incRef();
            try {
                String leak = "Something is leaking index readers or store references";
                assertThat(expectThrows(IllegalStateException.class, () -> cluster.stopNode(detached)).getMessage(), containsString(leak));
                assertEquals(1, cluster.size());
                var failure = expectThrows(IllegalStateException.class, cluster::close);
                assertThat(failure.getMessage(), containsString(leak));
                assertEquals("cluster close must attempt both shutdowns", 1, failure.getSuppressed().length);
                assertThat(failure.getSuppressed()[0].getMessage(), containsString(leak));
                assertTrue(hasGrant(SHARED_REPO, repo));
            } finally {
                IOUtils.close(publishedStore::decRef, detachedStore::decRef);
            }
            cluster.close();
            assertFalse(hasGrant(SHARED_REPO, repo));
        }
    }

    public void testClusterKeepsStoppedNodesDataGrantThroughWipe() throws Exception {
        assumeTrue("requires test entitlements", TestEntitlementBootstrap.isEnabledForTests());
        Path data = createTempDir();
        var cluster = newCluster();
        try (var ignored = new CloseableTestClusterWrapper(cluster)) {
            cluster.beforeTest(random());
            String node = cluster.startNode(nodeSettings().put(PATH_DATA_SETTING.getKey(), data));
            Path marker = Files.createDirectory(data.resolve("marker"));
            assertTrue(cluster.stopNode(node));
            assertTrue(hasGrant(DATA, data));
            cluster.wipePendingDataDirectories();
            assertFalse(Files.exists(marker));
            assertTrue(hasGrant(DATA, data));
        }
        assertFalse(hasGrant(DATA, data));
    }

    public void testClusterReleasesGrantsWhenPluginCloseFailsButNodeStops() throws Exception {
        assumeTrue("requires test entitlements", TestEntitlementBootstrap.isEnabledForTests());
        Path repo = createTempDir();
        var cluster = newCluster(List.of(FailOnClosePlugin.class));
        try (var ignored = new CloseableTestClusterWrapper(cluster)) {
            cluster.beforeTest(random());
            cluster.startNode(nodeSettings().put(PATH_REPO_SETTING.getKey(), repo));
            assertTrue(hasGrant(SHARED_REPO, repo));
            IOException failure = expectThrows(IOException.class, cluster::close);
            assertEquals("simulated plugin close failure", failure.getMessage());
            assertFalse(hasGrant(SHARED_REPO, repo));
        }
    }

    public void testSingleNodeReleasesGrantsWhenPluginCloseFailsButNodeStops() throws Exception {
        assumeTrue("requires test entitlements", TestEntitlementBootstrap.isEnabledForTests());
        Path repo = createTempDir();
        try (var node = newSingleNode(repo, FailOnClosePlugin.class)) {
            node.start();
            assertTrue(hasGrant(SHARED_REPO, repo));
            IOException failure = expectThrows(IOException.class, () -> node.closeAndAwait(() -> {}));
            assertEquals("simulated plugin close failure", failure.getMessage());
            assertFalse(hasGrant(SHARED_REPO, repo));
        }
    }

    public void testNodeRetainsGrantsAfterStopIsAborted() throws Exception {
        assumeTrue("requires test entitlements", TestEntitlementBootstrap.isEnabledForTests());
        Path repo = createTempDir();
        try (var node = newSingleNode(repo, FailOnStopPlugin.class)) {
            node.start();
            var failure = expectThrows(IllegalStateException.class, () -> node.closeAndAwait(() -> fail("shutdown was not confirmed")));
            assertEquals("simulated plugin stop failure", failure.getMessage());
            assertFalse(node.isClosed());
            var retry = expectThrows(IllegalStateException.class, () -> node.closeAndAwait(() -> fail("shutdown was not confirmed")));
            assertThat(retry.getMessage(), containsString("shutdown was aborted"));
            assertTrue(hasGrant(SHARED_REPO, repo));
        }
    }

    /** Simulates a plugin failure that Node.close reports after closing the other components. */
    public static class FailOnClosePlugin extends Plugin {
        @Override
        public void close() throws IOException {
            throw new IOException("simulated plugin close failure");
        }
    }

    /** Aborts the stop sequence before Node.close marks the node closed. */
    public static class FailOnStopPlugin extends Plugin {
        @Override
        public Collection<?> createComponents(PluginServices services) {
            return List.of(new AbstractLifecycleComponent() {
                @Override
                protected void doStart() {}

                @Override
                protected void doStop() {
                    throw new IllegalStateException("simulated plugin stop failure");
                }

                @Override
                protected void doClose() {}
            });
        }
    }

    private static MockNode newSingleNode(Path repo, Class<? extends Plugin> plugin) {
        Settings settings = nodeSettings().put(PATH_HOME_SETTING.getKey(), createTempDir())
            .put(PATH_REPO_SETTING.getKey(), repo)
            .put(DISCOVERY_TYPE_SETTING.getKey(), "single-node")
            .build();
        return new MockNode(
            settings,
            List.of(getTestTransportPlugin(), MockHttpTransport.TestPlugin.class, plugin),
            true,
            TEST_ENTITLEMENTS.addEntitledNodePaths(settings, null)
        );
    }

    private static Settings.Builder nodeSettings() {
        return Settings.builder().put(NetworkModule.TRANSPORT_TYPE_KEY, getTestTransportType());
    }

    private InternalTestCluster newCluster() {
        return newCluster(List.of());
    }

    private InternalTestCluster newCluster(List<Class<? extends Plugin>> extraPlugins) {
        List<Class<? extends Plugin>> plugins = new ArrayList<>(List.of(getTestTransportPlugin(), MockHttpTransport.TestPlugin.class));
        plugins.addAll(extraPlugins);
        return new InternalTestCluster(
            randomLong(),
            createTempDir(),
            false,
            true,
            0,
            0,
            "entitled-paths",
            NodeConfigurationSource.EMPTY,
            0,
            "test",
            plugins,
            Function.identity(),
            TEST_ENTITLEMENTS::addEntitledNodePaths
        );
    }

    private static boolean hasGrant(BaseDir baseDir, Path path) {
        String absolutePath = path.toAbsolutePath().normalize().toString();
        return TestEntitlementBootstrap.testPathLookup().getBaseDirPaths(baseDir).anyMatch(grant -> grant.toString().equals(absolutePath));
    }
}
