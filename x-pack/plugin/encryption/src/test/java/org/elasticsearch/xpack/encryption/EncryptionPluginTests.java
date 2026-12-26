/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.encryption;

import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.ClusterName;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodeRole;
import org.elasticsearch.cluster.node.DiscoveryNodeUtils;
import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.cluster.project.DefaultProjectResolver;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.features.FeatureService;
import org.elasticsearch.node.NodeRoleSettings;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xcontent.NamedXContentRegistry;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.encryption.ProjectEncryptionKeyMetadata.KeyEntry;
import org.junit.Before;

import java.io.IOException;
import java.util.Iterator;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

import static org.hamcrest.Matchers.containsString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * The joining node's own join validator, which keeps a node that can't persist the key out of a cluster that has one, and secure settings
 * reloads. The cluster service and plugin services are mocked, since only the cluster state they return matters here.
 */
public class EncryptionPluginTests extends ESTestCase {

    private final DiscoveryNode localNode = DiscoveryNodeUtils.create("local");
    private final DiscoveryNode otherNode = DiscoveryNodeUtils.create("other");
    private final AtomicReference<ClusterState> state = new AtomicReference<>();
    private EncryptionPlugin plugin;

    @Before
    public void createPlugin() {
        state.set(stateWith(null));
        plugin = new EncryptionPlugin(Settings.EMPTY);
        plugin.createComponents(pluginServices());
    }

    public void testNodeWithoutPasswordCannotJoinOnceKeyIsInstalled() {
        state.set(stateWith(key()));
        IllegalStateException e = expectThrows(IllegalStateException.class, () -> plugin.getJoinValidator().accept(localNode, state.get()));
        assertThat(e.getMessage(), containsString("this node cannot join the cluster: the cluster uses a cluster state encryption key"));

        plugin.reload(EncryptionIntegTestUtils.passwordSettings("v1", "test-password-fips"));
        plugin.getJoinValidator().accept(localNode, state.get());
    }

    public void testNodeWithoutPasswordJoinsWhileThereIsNoUsableKey() {
        plugin.getJoinValidator().accept(localNode, stateWith(null));
        plugin.getJoinValidator()
            .accept(localNode, stateWith(ProjectEncryptionKeyMetadata.degraded("k1", "v1", TestPekEncryption.NO_OP, "no")));
    }

    /** The master runs the join validators too, for the joining node, which its own settings say nothing about. */
    public void testJoinValidatorIgnoresOtherNodes() {
        plugin.getJoinValidator().accept(otherNode, stateWith(key()));
    }

    /**
     * Before the cluster has a key, a node can't reload its password away, since the master may install a key as soon as the node has
     * reported that it can persist it.
     */
    public void testPasswordCannotBeReloadedAwayBeforeKeyIsInstalled() {
        plugin.reload(EncryptionIntegTestUtils.passwordSettings("v1", "test-password-fips"));
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> plugin.reload(Settings.EMPTY));
        assertThat(e.getMessage(), containsString("keeping the previous settings"));

        // it still has the password, so it can join a cluster with a key
        plugin.getJoinValidator().accept(localNode, stateWith(key()));
    }

    /**
     * After a rotation to v2, the copy on disk stays wrapped with v1 until this node persists the key again, and it needs v1 to read it
     * after a restart. Dropping v1 too early would leave a master that restarts holding no key.
     */
    public void testPasswordTheKeyOnDiskIsWrappedWithCannotBeReloadedAway() throws IOException {
        Settings v1 = EncryptionIntegTestUtils.passwordSettings("v1", "test-password-fips");
        plugin.reload(v1);
        readKeyFromDisk(v1);

        Settings onlyV2 = EncryptionIntegTestUtils.passwordSettings("v2", "another-password-fips");
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> plugin.reload(onlyV2));
        assertThat(e.getMessage(), containsString("[" + ProjectEncryptionKeyPasswordSettings.PASSWORD_PREFIX + "v1]"));
    }

    /**
     * On stateless only the elected master writes the key, so a former master's copy goes stale once another master rewraps the stored
     * key. Only the elected master's copy is checked on reload.
     */
    public void testOnStatelessOnlyTheElectedMastersCopyIsCheckedOnReload() throws IOException {
        plugin = new EncryptionPlugin(
            Settings.builder()
                .put(DiscoveryNode.STATELESS_ENABLED_SETTING_NAME, true)
                .putList(NodeRoleSettings.NODE_ROLES_SETTING.getKey(), DiscoveryNodeRole.MASTER_ROLE.roleName())
                .build()
        );
        plugin.createComponents(pluginServices());
        Settings v1 = EncryptionIntegTestUtils.passwordSettings("v1", "test-password-fips");
        plugin.reload(v1);
        readKeyFromDisk(v1);
        Settings onlyV2 = EncryptionIntegTestUtils.passwordSettings("v2", "another-password-fips");

        state.set(
            ClusterState.builder(state.get()).nodes(DiscoveryNodes.builder(state.get().nodes()).masterNodeId(localNode.getId())).build()
        );
        expectThrows(IllegalArgumentException.class, () -> plugin.reload(onlyV2));

        state.set(stateWith(null));
        plugin.reload(onlyV2);
    }

    /** Parses a key wrapped with {@code passwords} through the plugin's registry, as at startup. */
    private void readKeyFromDisk(Settings passwords) throws IOException {
        ProjectEncryptionKeyMetadata key = key();
        ProjectEncryptionKeyMetadata wrapped = new ProjectEncryptionKeyMetadata(
            key.getKeys(),
            key.getActiveKeyId(),
            "v1",
            Map.of(),
            new PasswordPekEncryption(() -> passwords)
        );
        ToXContent.Params gateway = new ToXContent.MapParams(Map.of(Metadata.CONTEXT_MODE_PARAM, Metadata.CONTEXT_MODE_GATEWAY));
        XContentBuilder builder = JsonXContent.contentBuilder().startObject();
        for (Iterator<? extends ToXContent> chunks = wrapped.toXContentChunked(gateway); chunks.hasNext();) {
            chunks.next().toXContent(builder, gateway);
        }
        builder.endObject();
        XContentParserConfiguration config = XContentParserConfiguration.EMPTY.withRegistry(
            new NamedXContentRegistry(plugin.getNamedXContent())
        );
        try (XContentParser parser = createParser(config, JsonXContent.jsonXContent, BytesReference.bytes(builder))) {
            parser.nextToken();
            parser.namedObject(Metadata.ProjectCustom.class, ProjectEncryptionKeyMetadata.TYPE, null);
        }
    }

    /** A node that doesn't persist cluster state, such as a coordinating-only node, needs no password, so it can reload it away. */
    public void testPasswordCanBeReloadedAwayOnNodeThatDoesNotPersistClusterState() {
        plugin = new EncryptionPlugin(Settings.builder().putList(NodeRoleSettings.NODE_ROLES_SETTING.getKey()).build());
        plugin.createComponents(pluginServices());
        assertNull(plugin.getJoinValidator());

        plugin.reload(EncryptionIntegTestUtils.passwordSettings("v1", "test-password-fips"));
        plugin.reload(Settings.EMPTY);
    }

    /** On stateless with the password in cluster secrets, the reload is the cluster secrets being applied, which the node follows. */
    public void testPasswordCanBeReloadedAwayWhenPasswordsComeFromClusterSecrets() throws IOException {
        plugin = new EncryptionPlugin(
            Settings.builder()
                .put(DiscoveryNode.STATELESS_ENABLED_SETTING_NAME, true)
                .putList(NodeRoleSettings.NODE_ROLES_SETTING.getKey(), DiscoveryNodeRole.MASTER_ROLE.roleName())
                .build()
        );
        plugin.createComponents(pluginServices());
        plugin.reload(EncryptionIntegTestUtils.passwordSettings("v1", "test-password-fips"));
        expectThrows(IllegalArgumentException.class, () -> plugin.reload(Settings.EMPTY));

        state.set(
            EncryptionIntegTestUtils.withClusterSecrets(state.get(), ProjectEncryptionKeyPasswordSettings.ACTIVE_PASSWORD_ID_KEY, "v1")
        );
        plugin.reload(Settings.EMPTY);
    }

    private static ProjectEncryptionKeyMetadata key() {
        byte[] bytes = new byte[PasswordBasedEncryption.PEK_LENGTH_BYTES];
        random().nextBytes(bytes);
        return new ProjectEncryptionKeyMetadata(Map.of("k1", new KeyEntry(bytes, 0L)), "k1", "v1", Map.of(), TestPekEncryption.NO_OP);
    }

    private ClusterState stateWith(ProjectEncryptionKeyMetadata pek) {
        ProjectMetadata.Builder project = ProjectMetadata.builder(Metadata.DEFAULT_PROJECT_ID);
        if (pek != null) {
            project.putCustom(ProjectEncryptionKeyMetadata.TYPE, pek);
        }
        return ClusterState.builder(ClusterName.DEFAULT)
            .metadata(Metadata.builder().put(project.build()).build())
            .nodes(DiscoveryNodes.builder().add(localNode).add(otherNode).localNodeId(localNode.getId()).masterNodeId(otherNode.getId()))
            .build();
    }

    private Plugin.PluginServices pluginServices() {
        ClusterService clusterService = mock(ClusterService.class);
        when(clusterService.state()).thenAnswer(invocation -> state.get());
        when(clusterService.localNode()).thenReturn(localNode);
        when(clusterService.getSettings()).thenReturn(Settings.EMPTY);
        when(clusterService.getClusterSettings()).thenReturn(
            new ClusterSettings(Settings.EMPTY, Set.of(ProjectEncryptionKeyPasswordSettings.ENCRYPTION_REQUIRED))
        );
        ThreadPool threadPool = mock(ThreadPool.class);
        when(threadPool.generic()).thenReturn(EsExecutors.DIRECT_EXECUTOR_SERVICE);
        when(threadPool.getThreadContext()).thenReturn(new ThreadContext(Settings.EMPTY));

        Plugin.PluginServices services = mock(Plugin.PluginServices.class);
        when(services.clusterService()).thenReturn(clusterService);
        when(services.threadPool()).thenReturn(threadPool);
        when(services.projectResolver()).thenReturn(DefaultProjectResolver.INSTANCE);
        when(services.featureService()).thenReturn(mock(FeatureService.class));
        when(services.client()).thenReturn(mock(Client.class));
        return services;
    }
}
