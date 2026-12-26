/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.encryption;

import org.apache.logging.log4j.Level;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.FailedNodeException;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.AbstractNamedDiffable;
import org.elasticsearch.cluster.ClusterChangedEvent;
import org.elasticsearch.cluster.ClusterName;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.NamedDiff;
import org.elasticsearch.cluster.ProjectState;
import org.elasticsearch.cluster.SimpleBatchedExecutor;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodeUtils;
import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.cluster.project.DefaultProjectResolver;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.cluster.service.MasterServiceTaskQueue;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.settings.MockSecureSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.DeterministicTaskQueue;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.common.xcontent.ChunkedToXContentHelper;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.features.FeatureService;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xpack.encryption.ProjectEncryptionKeyMetadata.KeyEntry;
import org.elasticsearch.xpack.encryption.spi.EncryptedData;
import org.elasticsearch.xpack.encryption.spi.EncryptedDataHandler;
import org.elasticsearch.xpack.encryption.spi.EncryptionService;
import org.mockito.ArgumentCaptor;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;
import java.util.function.UnaryOperator;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isA;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class KeyRotationCoordinatorTests extends ESTestCase {

    private static final ClusterName CLUSTER_NAME = new ClusterName("test");
    private static final String PASSWORD_ID = "v1";
    // BC FIPS rejects PBKDF2 passwords shorter than 14 chars (112 bits); use a longer literal.
    private static final String PASSWORD_VALUE = "test-password-fips";

    private static final ProjectEncryptionKeyMetadata.PekEncryption NO_OP_ENCRYPTION = TestPekEncryption.NO_OP;

    private ProjectEncryptionKeyMetadata.PekEncryption pekEncryption = NO_OP_ENCRYPTION;

    private static byte[] randomKey() {
        byte[] keyBytes = new byte[PasswordBasedEncryption.PEK_LENGTH_BYTES];
        random().nextBytes(keyBytes);
        return keyBytes;
    }

    private static KeyEntry entry(long generatedAt) {
        return new KeyEntry(randomKey(), generatedAt);
    }

    private static Settings settingsWithActivePassword() {
        MockSecureSettings secure = new MockSecureSettings();
        secure.setString(ProjectEncryptionKeyPasswordSettings.ACTIVE_PASSWORD_ID_KEY, KeyRotationCoordinatorTests.PASSWORD_ID);
        secure.setString(ProjectEncryptionKeyPasswordSettings.PASSWORD_PREFIX + KeyRotationCoordinatorTests.PASSWORD_ID, PASSWORD_VALUE);
        return Settings.builder().setSecureSettings(secure).build();
    }

    private static DiscoveryNodes nodes(boolean isLocalMaster) {
        DiscoveryNode local = DiscoveryNodeUtils.builder("local").name("local").ephemeralId("local-ephemeral").build();
        DiscoveryNode other = DiscoveryNodeUtils.builder("other").name("other").ephemeralId("other-ephemeral").build();
        DiscoveryNodes.Builder builder = DiscoveryNodes.builder().add(local).add(other).localNodeId("local");
        builder.masterNodeId(isLocalMaster ? "local" : "other");
        return builder.build();
    }

    private static ClusterState clusterStateWith(ProjectEncryptionKeyMetadata pek, boolean isLocalMaster) {
        return clusterStateWith(pek, null, isLocalMaster);
    }

    private static ClusterState clusterStateWith(ProjectEncryptionKeyMetadata pek, Metadata.ProjectCustom extra, boolean isLocalMaster) {
        ProjectMetadata.Builder project = ProjectMetadata.builder(Metadata.DEFAULT_PROJECT_ID);
        if (pek != null) {
            project.putCustom(ProjectEncryptionKeyMetadata.TYPE, pek);
        }
        if (extra != null) {
            project.putCustom(extra.getWriteableName(), extra);
        }
        return ClusterState.builder(CLUSTER_NAME)
            .metadata(Metadata.builder().put(project.build()).build())
            .nodes(nodes(isLocalMaster))
            .build();
    }

    private KeyRotationCoordinator coordinator;
    private MasterServiceTaskQueue<KeyRotationCoordinator.KeyRotationTask> taskQueue;
    private AtomicReference<Settings> settingsRef;
    private ThreadPool threadPool;
    private ClusterService clusterService;
    private Client client;
    private Predicate<DiscoveryNode> canPersist = node -> true;
    private Predicate<DiscoveryNode> answers = node -> true;
    // while set, readiness checks are answered only when their entry in heldChecks is run
    private boolean holdChecks;
    private final List<Runnable> heldChecks = new ArrayList<>();
    private Settings nodeSettings = Settings.EMPTY;

    /** Answers the readiness check from {@link #canPersist} for the nodes that {@link #answers}, as the nodes would over transport. */
    @SuppressWarnings("unchecked")
    private Client stubClient() {
        Client client = mock(Client.class);
        doAnswer(invocation -> {
            ActionListener<Object> listener = invocation.getArgument(2);
            TransportNodesCanPersistKeyAction.Request request = invocation.getArgument(1);
            Runnable answer = () -> listener.onResponse(
                new TransportNodesCanPersistKeyAction.Response(
                    CLUSTER_NAME,
                    request.nodes()
                        .stream()
                        .filter(answers)
                        .map(n -> new TransportNodesCanPersistKeyAction.NodeResponse(n, canPersist.test(n)))
                        .toList(),
                    request.nodes()
                        .stream()
                        .filter(answers.negate())
                        .map(n -> new FailedNodeException(n.getId(), "timed out", null))
                        .toList()
                )
            );
            if (holdChecks) {
                heldChecks.add(answer);
            } else {
                answer.run();
            }
            return null;
        }).when(client).execute(any(), any(), any());
        return client;
    }

    @SuppressWarnings({ "unchecked", "rawtypes" })
    private void setup(
        ClusterState state,
        long now,
        TimeValue rotationInterval,
        TimeValue checkInterval,
        FeatureService featureService,
        List<EncryptedDataHandler<?>> handlers,
        Settings extraSettings
    ) {
        taskQueue = mock(MasterServiceTaskQueue.class);
        clusterService = mock(ClusterService.class);
        when(clusterService.state()).thenReturn(state);
        when(clusterService.getSettings()).thenReturn(nodeSettings);
        MasterServiceTaskQueue rawQueue = taskQueue;
        when(clusterService.createTaskQueue(anyString(), any(), any())).thenReturn(rawQueue);
        threadPool = mock(ThreadPool.class);
        when(threadPool.absoluteTimeInMillis()).thenReturn(now);
        when(threadPool.generic()).thenReturn(EsExecutors.DIRECT_EXECUTOR_SERVICE);
        when(threadPool.getThreadContext()).thenReturn(new ThreadContext(Settings.EMPTY));
        EncryptionService encryptionService = mock(EncryptionService.class);
        Settings combined = Settings.builder()
            .put(KeyRotationCoordinator.ROTATION_INTERVAL_SETTING.getKey(), rotationInterval)
            .put(KeyRotationCoordinator.CHECK_INTERVAL_SETTING.getKey(), checkInterval)
            .put(extraSettings)
            .build();
        settingsRef = new AtomicReference<>(combined);
        client = stubClient();
        coordinator = KeyRotationCoordinator.create(
            clusterService,
            threadPool,
            DefaultProjectResolver.INSTANCE,
            featureService,
            encryptionService,
            handlers,
            settingsRef::get,
            pekEncryption,
            client
        );
    }

    private void setup(
        ClusterState state,
        long now,
        TimeValue rotationInterval,
        TimeValue checkInterval,
        FeatureService featureService,
        List<EncryptedDataHandler<?>> handlers
    ) {
        setup(state, now, rotationInterval, checkInterval, featureService, handlers, settingsWithActivePassword());
    }

    private void setup(ClusterState state, long now, TimeValue rotationInterval, TimeValue checkInterval, FeatureService featureService) {
        setup(state, now, rotationInterval, checkInterval, featureService, List.of());
    }

    private void setup(ClusterState state, long now, TimeValue rotationInterval, TimeValue checkInterval) {
        setup(state, now, rotationInterval, checkInterval, mock(FeatureService.class));
    }

    private void setup(ClusterState state, long now, TimeValue rotationInterval, List<EncryptedDataHandler<?>> handlers) {
        setup(state, now, rotationInterval, TimeValue.timeValueMinutes(1), mock(FeatureService.class), handlers);
    }

    private void setup(ClusterState state, long now, TimeValue rotationInterval) {
        setup(state, now, rotationInterval, TimeValue.timeValueMinutes(1));
    }

    /** Serializes {@code metadata} as for this node's disk, which records it as this node's copy of the key. */
    private static void writeToDisk(ProjectEncryptionKeyMetadata metadata) {
        metadata.toXContentChunked(new ToXContent.MapParams(Map.of(Metadata.CONTEXT_MODE_PARAM, Metadata.CONTEXT_MODE_GATEWAY)));
    }

    /** A reset removes the key on every node, so this node no longer reports a copy of it on disk. */
    public void testResetForgetsThisNodesCopyOfTheKey() throws IOException {
        ProjectEncryptionKeyMetadata.GatewayKeys keys = new ProjectEncryptionKeyMetadata.GatewayKeys();
        pekEncryption = TestPekEncryption.onNode(NO_OP_ENCRYPTION, keys);
        ProjectEncryptionKeyMetadata existing = new ProjectEncryptionKeyMetadata(
            Map.of("k1", entry(0L)),
            "k1",
            PASSWORD_ID,
            Map.of(),
            pekEncryption
        );
        writeToDisk(existing);
        assertTrue(keys.holdsKeys());
        setup(clusterStateWith(existing, false), 0L, TimeValue.timeValueDays(30));

        coordinator.onClusterStateChanged(
            new ClusterChangedEvent("test", clusterStateWith(null, false), clusterStateWith(existing, false))
        );

        assertFalse(keys.holdsKeys());
    }

    public void testInstallSubmittedWhenMasterWithoutKeyAndFeatureAvailable() {
        FeatureService featureService = mock(FeatureService.class);
        when(featureService.clusterHasFeature(any(), any())).thenReturn(true);
        setup(clusterStateWith(null, true), 0L, TimeValue.timeValueDays(30), TimeValue.timeValueMinutes(1), featureService);

        ClusterState prev = clusterStateWith(null, true);
        ClusterState next = clusterStateWith(null, true);
        coordinator.onClusterStateChanged(new ClusterChangedEvent("test", next, prev));

        verify(taskQueue).submitTask(eq("install-project-encryption-key"), isA(KeyRotationCoordinator.InstallKeyTask.class), any());
    }

    /** The master installs the first key only once every node can persist it, and asks again until they can. */
    public void testInstallWaitsUntilEveryNodeCanPersistTheKey() {
        installWaitingForOther().run();

        assertEquals(Set.of("local-ephemeral", "other-ephemeral"), submittedInstall().readyNodeIds());
        assertEquals(Set.of(), coordinator.nodesThatCannotPersist());
    }

    /** On stateless with passwords from cluster secrets every node has the same password, so the master installs without asking. */
    public void testInstallWithoutAskingNodesWhenPasswordsComeFromClusterSecretsOnStateless() throws IOException {
        nodeSettings = Settings.builder().put(DiscoveryNode.STATELESS_ENABLED_SETTING_NAME, true).build();
        ClusterState state = EncryptionIntegTestUtils.withClusterSecrets(
            clusterStateWith(null, true),
            ProjectEncryptionKeyPasswordSettings.ACTIVE_PASSWORD_ID_KEY,
            "v1"
        );
        setup(state, 0L, TimeValue.timeValueDays(30), TimeValue.timeValueMinutes(1), featureAvailable());
        canPersist = node -> false;

        coordinator.onClusterStateChanged(new ClusterChangedEvent("test", state, state));

        assertNull(submittedInstall().readyNodeIds());
    }

    /** A node that is no longer the elected master reports no nodes, although its last check named some. */
    public void testNodesWithoutPasswordEmptyOnceNoLongerMaster() {
        installWaitingForOther();

        when(clusterService.state()).thenReturn(clusterStateWith(null, false));
        assertEquals(Set.of(), coordinator.nodesThatCannotPersist());
    }

    /** With passwords from cluster secrets the master still checks that it can use its own, such as one too short for FIPS. */
    public void testNoInstallWhenMasterCannotUsePasswordFromClusterSecrets() throws IOException {
        nodeSettings = Settings.builder().put(DiscoveryNode.STATELESS_ENABLED_SETTING_NAME, true).build();
        pekEncryption = TestPekEncryption.PASSWORD_TOO_SHORT;
        ClusterState state = EncryptionIntegTestUtils.withClusterSecrets(
            clusterStateWith(null, true),
            ProjectEncryptionKeyPasswordSettings.ACTIVE_PASSWORD_ID_KEY,
            "v1"
        );
        setup(state, 0L, TimeValue.timeValueDays(30), TimeValue.timeValueMinutes(1), featureAvailable());

        MockLog.assertThatLogger(
            () -> coordinator.onClusterStateChanged(new ClusterChangedEvent("test", state, state)),
            KeyRotationCoordinator.class,
            new MockLog.SeenEventExpectation(
                "gives the reason",
                KeyRotationCoordinator.class.getName(),
                Level.WARN,
                "project encryption key not installed yet: the elected master cannot persist it (password too short)"
            )
        );
        verify(taskQueue, never()).submitTask(anyString(), any(), any());
        assertEquals(Set.of("local"), coordinator.nodesThatCannotPersist());
    }

    /**
     * A master with an active password id but no password waits for itself like for any other node, so health reports it, until a
     * reload removes the active password id.
     */
    public void testInstallWaitsWhenMasterHasActivePasswordIdButNoPassword() {
        MockSecureSettings secure = new MockSecureSettings();
        secure.setString(ProjectEncryptionKeyPasswordSettings.ACTIVE_PASSWORD_ID_KEY, PASSWORD_ID);
        ClusterState state = clusterStateWith(null, true);
        setup(
            state,
            0L,
            TimeValue.timeValueDays(30),
            TimeValue.timeValueMinutes(1),
            featureAvailable(),
            List.of(),
            Settings.builder().setSecureSettings(secure).build()
        );
        canPersist = node -> node.getId().equals("local") == false;

        coordinator.onClusterStateChanged(new ClusterChangedEvent("test", state, state));

        verify(taskQueue, never()).submitTask(anyString(), any(), any());
        assertEquals(Set.of("local"), coordinator.nodesThatCannotPersist());

        settingsRef.set(Settings.EMPTY);
        coordinator.reload();

        assertEquals(Set.of(), coordinator.nodesThatCannotPersist());
    }

    /** A node that persists cluster state restarting, here with a password, ends the wait for the retry. */
    public void testInstallRetriedWhenANodeThatPersistsClusterStateRestarts() {
        Runnable scheduledRetry = installWaitingForOther();

        ClusterState state = clusterStateWith(null, true);
        DiscoveryNode otherRestarted = DiscoveryNodeUtils.builder("other").name("other").ephemeralId("other-restarted").build();
        ClusterState restarted = ClusterState.builder(state)
            .nodes(DiscoveryNodes.builder(state.nodes()).remove("other").add(otherRestarted))
            .build();
        when(clusterService.state()).thenReturn(restarted);
        coordinator.onClusterStateChanged(new ClusterChangedEvent("test", restarted, state));
        assertEquals("readiness of the restarted node", Set.of("local-ephemeral", "other-restarted"), submittedInstall().readyNodeIds());

        scheduledRetry.run();
        verify(taskQueue, times(1)).submitTask(anyString(), any(), any());
    }

    /** A secure settings reload on the master, as for a cluster-wide reload, ends the wait for the retry. */
    public void testInstallRetriedOnReload() {
        Runnable scheduledRetry = installWaitingForOther();

        coordinator.reload();
        assertEquals("installed by the reload", Set.of("local-ephemeral", "other-ephemeral"), submittedInstall().readyNodeIds());

        scheduledRetry.run();
        verify(taskQueue, times(1)).submitTask(
            eq("install-project-encryption-key"),
            isA(KeyRotationCoordinator.InstallKeyTask.class),
            any()
        );
    }

    /** A node that joins during a check that then succeeds is checked right away, since the install task drops the install for it. */
    public void testInstallRecheckedWhenANodeJoinsDuringASuccessfulCheck() {
        ClusterState state = clusterStateWith(null, true);
        setup(state, 0L, TimeValue.timeValueDays(30), TimeValue.timeValueMinutes(1), featureAvailable());
        holdChecks = true;
        coordinator.onClusterStateChanged(new ClusterChangedEvent("test", state, state));

        DiscoveryNode joined = DiscoveryNodeUtils.builder("joined").name("joined").ephemeralId("joined-ephemeral").build();
        ClusterState withJoined = ClusterState.builder(state).nodes(DiscoveryNodes.builder(state.nodes()).add(joined)).build();
        when(clusterService.state()).thenReturn(withJoined);
        coordinator.onClusterStateChanged(new ClusterChangedEvent("test", withJoined, state));
        assertEquals("one check at a time", 1, heldChecks.size());

        heldChecks.remove(0).run();
        assertEquals("checked again once the first check completed", 1, heldChecks.size());
        heldChecks.remove(0).run();
        ArgumentCaptor<KeyRotationCoordinator.KeyRotationTask> tasks = ArgumentCaptor.forClass(
            KeyRotationCoordinator.KeyRotationTask.class
        );
        verify(taskQueue, times(2)).submitTask(eq("install-project-encryption-key"), tasks.capture(), any());
        assertEquals(
            Set.of("local-ephemeral", "other-ephemeral", "joined-ephemeral"),
            ((KeyRotationCoordinator.InstallKeyTask) tasks.getValue()).readyNodeIds()
        );
    }

    /**
     * Joins, reloads and nodes getting their password, interleaved in random order with the forked work and the readiness checks. However
     * they interleave, one check runs at a time, and once every node has a password the key is installed for the nodes then in the cluster.
     */
    @SuppressWarnings({ "unchecked", "rawtypes" })
    public void testInstallsOnceEveryNodeIsReadyHoweverEventsInterleave() {
        DeterministicTaskQueue queue = new DeterministicTaskQueue();
        AtomicReference<ClusterState> current = new AtomicReference<>(clusterStateWith(null, true));
        Set<String> withPassword = new HashSet<>(Set.of("local"));
        AtomicInteger checksInFlight = new AtomicInteger();

        taskQueue = mock(MasterServiceTaskQueue.class);
        clusterService = mock(ClusterService.class);
        when(clusterService.state()).thenAnswer(invocation -> current.get());
        when(clusterService.getSettings()).thenReturn(Settings.EMPTY);
        MasterServiceTaskQueue rawQueue = taskQueue;
        when(clusterService.createTaskQueue(anyString(), any(), any())).thenReturn(rawQueue);
        client = mock(Client.class);
        doAnswer(invocation -> {
            TransportNodesCanPersistKeyAction.Request request = invocation.getArgument(1);
            ActionListener<TransportNodesCanPersistKeyAction.Response> listener = invocation.getArgument(2);
            assertEquals("one check at a time", 1, checksInFlight.incrementAndGet());
            queue.scheduleNow(() -> {
                checksInFlight.decrementAndGet();
                listener.onResponse(
                    new TransportNodesCanPersistKeyAction.Response(
                        CLUSTER_NAME,
                        request.nodes()
                            .stream()
                            .map(n -> new TransportNodesCanPersistKeyAction.NodeResponse(n, withPassword.contains(n.getId())))
                            .toList(),
                        List.of()
                    )
                );
            });
            return null;
        }).when(client).execute(any(), any(), any());
        coordinator = KeyRotationCoordinator.create(
            clusterService,
            queue.getThreadPool(),
            DefaultProjectResolver.INSTANCE,
            featureAvailable(),
            mock(EncryptionService.class),
            List.of(),
            KeyRotationCoordinatorTests::settingsWithActivePassword,
            NO_OP_ENCRYPTION,
            client
        );

        List<Runnable> events = new ArrayList<>();
        events.add(() -> coordinator.onClusterStateChanged(new ClusterChangedEvent("test", current.get(), current.get())));
        events.add(() -> {
            ClusterState previous = current.get();
            DiscoveryNode joined = DiscoveryNodeUtils.builder("joined").name("joined").ephemeralId("joined-ephemeral").build();
            current.set(ClusterState.builder(previous).nodes(DiscoveryNodes.builder(previous.nodes()).add(joined)).build());
            coordinator.onClusterStateChanged(new ClusterChangedEvent("test", current.get(), previous));
        });
        events.add(() -> withPassword.add("other"));
        events.add(() -> withPassword.add("joined"));
        for (int i = between(1, 3); i > 0; i--) {
            events.add(coordinator::reload);
        }
        Collections.shuffle(events, random());
        for (Runnable event : events) {
            event.run();
            while (queue.hasRunnableTasks() && randomBoolean()) {
                queue.runRandomTask();
            }
            if (queue.hasRunnableTasks() == false && queue.hasDeferredTasks() && randomBoolean()) {
                queue.advanceTime();
            }
        }
        queue.runAllTasksInTimeOrder();

        ArgumentCaptor<KeyRotationCoordinator.KeyRotationTask> tasks = ArgumentCaptor.forClass(
            KeyRotationCoordinator.KeyRotationTask.class
        );
        verify(taskQueue, atLeastOnce()).submitTask(eq("install-project-encryption-key"), tasks.capture(), any());
        assertEquals(
            Set.of("local-ephemeral", "other-ephemeral", "joined-ephemeral"),
            ((KeyRotationCoordinator.InstallKeyTask) tasks.getValue()).readyNodeIds()
        );
    }

    /** The nodes that can't persist the key are named again only when they change. */
    public void testWarnsAboutNodesThatCannotPersistOnlyWhenTheyChange() {
        ClusterState state = clusterStateWith(null, true);
        setup(state, 0L, TimeValue.timeValueDays(30), TimeValue.timeValueMinutes(1), featureAvailable());
        canPersist = node -> node.getId().equals("other") == false;
        coordinator.onClusterStateChanged(new ClusterChangedEvent("test", state, state));

        MockLog.assertThatLogger(
            () -> lastScheduledRetry().run(),
            KeyRotationCoordinator.class,
            new MockLog.UnseenEventExpectation("not repeated", KeyRotationCoordinator.class.getName(), Level.WARN, "*cannot persist it*")
        );
        canPersist = node -> false;
        MockLog.assertThatLogger(
            () -> lastScheduledRetry().run(),
            KeyRotationCoordinator.class,
            new MockLog.SeenEventExpectation(
                "names the changed nodes",
                KeyRotationCoordinator.class.getName(),
                Level.WARN,
                "project encryption key not installed yet: nodes [local, other] cannot persist it*"
            )
        );
    }

    /** A node that doesn't answer the readiness check blocks the install, and is named once. */
    public void testInstallWaitsForEveryNodeToAnswer() {
        ClusterState state = clusterStateWith(null, true);
        setup(state, 0L, TimeValue.timeValueDays(30), TimeValue.timeValueMinutes(1), featureAvailable());

        answers = node -> node.getId().equals("other") == false;
        MockLog.assertThatLogger(
            () -> coordinator.onClusterStateChanged(new ClusterChangedEvent("test", state, state)),
            KeyRotationCoordinator.class,
            new MockLog.SeenEventExpectation(
                "names the node",
                KeyRotationCoordinator.class.getName(),
                Level.WARN,
                "project encryption key not installed yet: nodes [other] did not report whether they can persist it*"
            )
        );
        assertEquals("only nodes that answered no are reported as without a password", Set.of(), coordinator.nodesThatCannotPersist());
        MockLog.assertThatLogger(
            () -> lastScheduledRetry().run(),
            KeyRotationCoordinator.class,
            new MockLog.UnseenEventExpectation("not repeated", KeyRotationCoordinator.class.getName(), Level.WARN, "*did not report*")
        );
        verify(taskQueue, never()).submitTask(anyString(), any(), any());

        answers = node -> true;
        lastScheduledRetry().run();
        verify(taskQueue).submitTask(eq("install-project-encryption-key"), isA(KeyRotationCoordinator.InstallKeyTask.class), any());
    }

    /**
     * While a node is on a version without the readiness check, no node is asked, since a node that receives an unknown action fails an
     * assertion. The master warns once and waits for the upgrade.
     */
    public void testInstallWaitsForNodesOnOlderVersionsWithoutAskingThem() {
        ClusterState state = clusterStateWith(null, true);
        FeatureService featureService = mock(FeatureService.class);
        when(featureService.clusterHasFeature(any(), eq(ProjectEncryptionKeyService.PROJECT_ENCRYPTION_KEY_FEATURE))).thenReturn(true);
        setup(state, 0L, TimeValue.timeValueDays(30), TimeValue.timeValueMinutes(1), featureService);

        MockLog.assertThatLogger(
            () -> coordinator.onClusterStateChanged(new ClusterChangedEvent("test", state, state)),
            KeyRotationCoordinator.class,
            new MockLog.SeenEventExpectation(
                "warns about the upgrade",
                KeyRotationCoordinator.class.getName(),
                Level.WARN,
                "project encryption key not installed yet: some nodes are on a version that can't report whether they can persist it*"
            )
        );
        MockLog.assertThatLogger(
            () -> lastScheduledRetry().run(),
            KeyRotationCoordinator.class,
            new MockLog.UnseenEventExpectation("not repeated", KeyRotationCoordinator.class.getName(), Level.WARN, "*on a version*")
        );
        verify(client, never()).execute(any(), any(), any());
        verify(taskQueue, never()).submitTask(anyString(), any(), any());
    }

    private Runnable lastScheduledRetry() {
        ArgumentCaptor<Runnable> retry = ArgumentCaptor.forClass(Runnable.class);
        verify(threadPool, atLeastOnce()).schedule(retry.capture(), eq(KeyRotationCoordinator.PERSIST_CHECK_INTERVAL), any());
        return retry.getValue();
    }

    /** Starts an install that waits for node "other", as {@link #waitingForOther}. */
    private Runnable installWaitingForOther() {
        ClusterState state = clusterStateWith(null, true);
        setup(state, 0L, TimeValue.timeValueDays(30), TimeValue.timeValueMinutes(1), featureAvailable());
        return waitingForOther(state, "installed");
    }

    /**
     * Applies {@code state} while node "other" cannot persist the key, so that nothing is submitted, then lets every node persist it.
     * Returns the retry scheduled after {@link KeyRotationCoordinator#PERSIST_CHECK_INTERVAL}.
     */
    private Runnable waitingForOther(ClusterState state, String operation) {
        canPersist = node -> node.getId().equals("other") == false;
        MockLog.assertThatLogger(
            () -> coordinator.onClusterStateChanged(new ClusterChangedEvent("test", state, state)),
            KeyRotationCoordinator.class,
            new MockLog.SeenEventExpectation(
                "names the node",
                KeyRotationCoordinator.class.getName(),
                Level.WARN,
                "project encryption key not " + operation + " yet: nodes [other] cannot persist it*"
            )
        );
        verify(taskQueue, never()).submitTask(anyString(), any(), any());
        assertEquals("reported by the health indicator", Set.of("other"), coordinator.nodesThatCannotPersist());
        ArgumentCaptor<Runnable> retry = ArgumentCaptor.forClass(Runnable.class);
        verify(threadPool).schedule(retry.capture(), eq(KeyRotationCoordinator.PERSIST_CHECK_INTERVAL), any());
        canPersist = node -> true;
        return retry.getValue();
    }

    private KeyRotationCoordinator.InstallKeyTask submittedInstall() {
        return submitted("install-project-encryption-key", KeyRotationCoordinator.InstallKeyTask.class);
    }

    private <T extends KeyRotationCoordinator.KeyRotationTask> T submitted(String source, Class<T> taskClass) {
        ArgumentCaptor<KeyRotationCoordinator.KeyRotationTask> task = ArgumentCaptor.forClass(KeyRotationCoordinator.KeyRotationTask.class);
        verify(taskQueue).submitTask(eq(source), task.capture(), any());
        return taskClass.cast(task.getValue());
    }

    private static FeatureService featureAvailable() {
        FeatureService featureService = mock(FeatureService.class);
        when(featureService.clusterHasFeature(any(), any())).thenReturn(true);
        return featureService;
    }

    /** An elected master without the key restores it from its own copy on disk once every node can persist it. */
    public void testElectedMasterWithoutKeyRestoresItFromItsOwnDisk() {
        byte[] keyBytes = randomKey();
        ClusterState state = masterWithoutKeyAndACopyOnDisk(keyBytes);

        waitingForOther(state, "restored").run();

        KeyRotationCoordinator.RestoreKeysTask task = submitted(
            "restore-project-encryption-keys",
            KeyRotationCoordinator.RestoreKeysTask.class
        );
        assertArrayEquals(keyBytes, task.keys().getKeys().get("k1").bytes());
        assertEquals(Set.of("local-ephemeral", "other-ephemeral"), task.readyNodeIds());
    }

    private ClusterState masterWithoutKeyAndACopyOnDisk(byte[] keyBytes) {
        ProjectEncryptionKeyMetadata.GatewayKeys keys = new ProjectEncryptionKeyMetadata.GatewayKeys();
        pekEncryption = TestPekEncryption.onNode(NO_OP_ENCRYPTION, keys);
        writeToDisk(new ProjectEncryptionKeyMetadata(Map.of("k1", new KeyEntry(keyBytes, 1L)), "k1", PASSWORD_ID, Map.of(), pekEncryption));
        ClusterState state = clusterStateWith(ProjectEncryptionKeyMetadata.degraded("k1", PASSWORD_ID, pekEncryption, "no key"), true);
        setup(state, 0L, TimeValue.timeValueDays(30), TimeValue.timeValueMinutes(1), featureAvailable());
        return state;
    }

    public void testElectedMasterWithoutACopyOnDiskWarns() {
        ClusterState state = clusterStateWith(ProjectEncryptionKeyMetadata.degraded("k1", PASSWORD_ID, NO_OP_ENCRYPTION, "no key"), true);
        setup(state, 0L, TimeValue.timeValueDays(30));

        MockLog.assertThatLogger(
            () -> coordinator.onClusterStateChanged(new ClusterChangedEvent("test", state, state)),
            KeyRotationCoordinator.class,
            new MockLog.SeenEventExpectation(
                "tells the operator how to recover",
                KeyRotationCoordinator.class.getName(),
                Level.WARN,
                "the elected master holds no project encryption key [k1] and cannot read it from its disk*"
            )
        );
        verify(taskQueue, never()).submitTask(anyString(), any(), any());
    }

    public void testElectedMasterThatCannotPersistTheKeyDoesNotRestoreIt() {
        ClusterState state = clusterStateWith(ProjectEncryptionKeyMetadata.degraded("k1", PASSWORD_ID, NO_OP_ENCRYPTION, "no key"), true);
        setup(state, 0L, TimeValue.timeValueDays(30), TimeValue.timeValueMinutes(1), mock(FeatureService.class), List.of(), Settings.EMPTY);

        MockLog.assertThatLogger(
            () -> coordinator.onClusterStateChanged(new ClusterChangedEvent("test", state, state)),
            KeyRotationCoordinator.class,
            new MockLog.SeenEventExpectation(
                "tells the operator to configure the password",
                KeyRotationCoordinator.class.getName(),
                Level.WARN,
                "the elected master holds no project encryption key [k1] and cannot persist it*"
            )
        );
        verify(taskQueue, never()).submitTask(anyString(), any(), any());
    }

    public void testInstallNotSubmittedWhenActivePasswordMissing() {
        FeatureService featureService = mock(FeatureService.class);
        when(featureService.clusterHasFeature(any(), any())).thenReturn(true);
        // Empty extra-settings: no active password id configured.
        setup(
            clusterStateWith(null, true),
            0L,
            TimeValue.timeValueDays(30),
            TimeValue.timeValueMinutes(1),
            featureService,
            List.of(),
            Settings.EMPTY
        );

        coordinator.onClusterStateChanged(new ClusterChangedEvent("test", clusterStateWith(null, true), clusterStateWith(null, true)));

        verify(taskQueue, never()).submitTask(anyString(), any(), any());
    }

    public void testInstallNotSubmittedWhenNotMaster() {
        FeatureService featureService = mock(FeatureService.class);
        when(featureService.clusterHasFeature(any(), any())).thenReturn(true);
        setup(clusterStateWith(null, false), 0L, TimeValue.timeValueDays(30), TimeValue.timeValueMinutes(1), featureService);

        coordinator.onClusterStateChanged(new ClusterChangedEvent("test", clusterStateWith(null, false), clusterStateWith(null, false)));

        verify(taskQueue, never()).submitTask(anyString(), any(), any());
    }

    public void testInstallNotSubmittedWhenFeatureMissing() {
        FeatureService featureService = mock(FeatureService.class);
        when(featureService.clusterHasFeature(any(), any())).thenReturn(false);
        setup(clusterStateWith(null, true), 0L, TimeValue.timeValueDays(30), TimeValue.timeValueMinutes(1), featureService);

        coordinator.onClusterStateChanged(new ClusterChangedEvent("test", clusterStateWith(null, true), clusterStateWith(null, true)));

        verify(taskQueue, never()).submitTask(anyString(), any(), any());
    }

    public void testInstallNotSubmittedWhenKeyAlreadyExists() {
        FeatureService featureService = mock(FeatureService.class);
        when(featureService.clusterHasFeature(any(), any())).thenReturn(true);
        ProjectEncryptionKeyMetadata existing = new ProjectEncryptionKeyMetadata(
            Map.of("k1", entry(0L)),
            "k1",
            PASSWORD_ID,
            Map.of(),
            NO_OP_ENCRYPTION
        );
        setup(clusterStateWith(existing, true), 0L, TimeValue.timeValueDays(30), TimeValue.timeValueMinutes(1), featureService);

        coordinator.onClusterStateChanged(new ClusterChangedEvent("test", clusterStateWith(existing, true), clusterStateWith(null, true)));

        verify(taskQueue, never()).submitTask(anyString(), any(), any());
    }

    public void testPasswordRotationSubmittedWhenActivePasswordIdDiffers() {
        FeatureService featureService = mock(FeatureService.class);
        when(featureService.clusterHasFeature(any(), any())).thenReturn(true);
        MockSecureSettings secure = new MockSecureSettings();
        secure.setString(ProjectEncryptionKeyPasswordSettings.ACTIVE_PASSWORD_ID_KEY, "v2");
        // not needed, e.g. cluster secrets may switch to the new password and drop the old one in one step
        if (randomBoolean()) {
            secure.setString(ProjectEncryptionKeyPasswordSettings.PASSWORD_PREFIX + PASSWORD_ID, PASSWORD_VALUE);
        }
        secure.setString(ProjectEncryptionKeyPasswordSettings.PASSWORD_PREFIX + "v2", "new-password-fips");

        ProjectEncryptionKeyMetadata existing = new ProjectEncryptionKeyMetadata(
            Map.of("k1", entry(0L)),
            "k1",
            PASSWORD_ID,
            Map.of(),
            NO_OP_ENCRYPTION
        );
        setup(
            clusterStateWith(existing, true),
            0L,
            TimeValue.timeValueDays(30),
            TimeValue.timeValueMinutes(1),
            featureService,
            List.of(),
            Settings.builder().setSecureSettings(secure).build()
        );

        coordinator.onClusterStateChanged(new ClusterChangedEvent("test", clusterStateWith(existing, true), clusterStateWith(null, true)));

        verify(taskQueue).submitTask(
            eq("update-project-encryption-key-password-id"),
            isA(KeyRotationCoordinator.UpdatePasswordIdTask.class),
            any()
        );
    }

    /**
     * The master never unwraps with the metadata's password id, so it follows the active password id even after the old password was
     * removed, such as in the same reload or before a failover to this node.
     */
    public void testPasswordRotationSubmittedWhenOldPasswordIsNotConfigured() {
        FeatureService featureService = mock(FeatureService.class);
        when(featureService.clusterHasFeature(any(), any())).thenReturn(true);
        MockSecureSettings secure = new MockSecureSettings();
        secure.setString(ProjectEncryptionKeyPasswordSettings.ACTIVE_PASSWORD_ID_KEY, "v2");
        secure.setString(ProjectEncryptionKeyPasswordSettings.PASSWORD_PREFIX + "v2", "new-password-fips");

        ProjectEncryptionKeyMetadata existing = new ProjectEncryptionKeyMetadata(
            Map.of("k1", entry(0L)),
            "k1",
            PASSWORD_ID,
            Map.of(),
            NO_OP_ENCRYPTION
        );
        setup(
            clusterStateWith(existing, true),
            0L,
            TimeValue.timeValueDays(30),
            TimeValue.timeValueMinutes(1),
            featureService,
            List.of(),
            Settings.builder().setSecureSettings(secure).build()
        );

        coordinator.onClusterStateChanged(new ClusterChangedEvent("test", clusterStateWith(existing, true), clusterStateWith(null, true)));

        ArgumentCaptor<KeyRotationCoordinator.KeyRotationTask> task = ArgumentCaptor.forClass(KeyRotationCoordinator.KeyRotationTask.class);
        verify(taskQueue).submitTask(eq("update-project-encryption-key-password-id"), task.capture(), any());
        assertEquals(new KeyRotationCoordinator.UpdatePasswordIdTask("v2", PASSWORD_ID), task.getValue());
    }

    /**
     * A master that couldn't unwrap the key, such as a stateless master whose cluster secrets no longer have the password the key was
     * persisted with, has no keys to carry into a password id update, so it doesn't submit one.
     */
    public void testPasswordRotationNotSubmittedWhenKeyIsDegraded() {
        FeatureService featureService = mock(FeatureService.class);
        when(featureService.clusterHasFeature(any(), any())).thenReturn(true);
        MockSecureSettings secure = new MockSecureSettings();
        secure.setString(ProjectEncryptionKeyPasswordSettings.ACTIVE_PASSWORD_ID_KEY, "v2");
        secure.setString(ProjectEncryptionKeyPasswordSettings.PASSWORD_PREFIX + "v2", "new-password-fips");

        ProjectEncryptionKeyMetadata degraded = ProjectEncryptionKeyMetadata.degraded("k1", PASSWORD_ID, NO_OP_ENCRYPTION, "cannot unwrap");
        setup(
            clusterStateWith(degraded, true),
            0L,
            TimeValue.timeValueDays(30),
            TimeValue.timeValueMinutes(1),
            featureService,
            List.of(),
            Settings.builder().setSecureSettings(secure).build()
        );

        coordinator.onClusterStateChanged(new ClusterChangedEvent("test", clusterStateWith(degraded, true), clusterStateWith(null, true)));

        verify(taskQueue, never()).submitTask(anyString(), any(), any());
    }

    public void testReloadImmediatelyTriggersInstallWhenActivePasswordActivated() {
        FeatureService featureService = mock(FeatureService.class);
        when(featureService.clusterHasFeature(any(), any())).thenReturn(true);
        // Construct with empty settings: no active password is configured, so the listener path cannot install yet.
        setup(
            clusterStateWith(null, true),
            0L,
            TimeValue.timeValueDays(30),
            TimeValue.timeValueMinutes(1),
            featureService,
            List.of(),
            Settings.EMPTY
        );

        settingsRef.set(settingsWithActivePassword());
        coordinator.reload();

        verify(taskQueue).submitTask(eq("install-project-encryption-key"), isA(KeyRotationCoordinator.InstallKeyTask.class), any());
    }

    public void testReloadImmediatelyTriggersPasswordRotationWhenActivePasswordIdChanges() {
        FeatureService featureService = mock(FeatureService.class);
        when(featureService.clusterHasFeature(any(), any())).thenReturn(true);

        ProjectEncryptionKeyMetadata existing = new ProjectEncryptionKeyMetadata(
            Map.of("k1", entry(0L)),
            "k1",
            PASSWORD_ID,
            Map.of(),
            NO_OP_ENCRYPTION
        );
        setup(clusterStateWith(existing, true), 0L, TimeValue.timeValueDays(30), TimeValue.timeValueMinutes(1), featureService);

        MockSecureSettings rotated = new MockSecureSettings();
        rotated.setString(ProjectEncryptionKeyPasswordSettings.ACTIVE_PASSWORD_ID_KEY, "v2");
        rotated.setString(ProjectEncryptionKeyPasswordSettings.PASSWORD_PREFIX + PASSWORD_ID, PASSWORD_VALUE);
        rotated.setString(ProjectEncryptionKeyPasswordSettings.PASSWORD_PREFIX + "v2", "new-password-fips");
        settingsRef.set(Settings.builder().setSecureSettings(rotated).build());
        coordinator.reload();

        verify(taskQueue).submitTask(
            eq("update-project-encryption-key-password-id"),
            isA(KeyRotationCoordinator.UpdatePasswordIdTask.class),
            any()
        );
    }

    public void testReloadTriggersRotationAfterOnClusterStateChangedFiredWithStaleSettings() {
        FeatureService featureService = mock(FeatureService.class);
        when(featureService.clusterHasFeature(any(), any())).thenReturn(true);

        ProjectEncryptionKeyMetadata existing = new ProjectEncryptionKeyMetadata(
            Map.of("k1", entry(0L)),
            "k1",
            PASSWORD_ID,
            Map.of(),
            NO_OP_ENCRYPTION
        );
        ClusterState state = clusterStateWith(existing, true);
        // Coordinator starts with v1 as active — matching the metadata, so no rotation yet.
        setup(state, 0L, TimeValue.timeValueDays(30), TimeValue.timeValueMinutes(1), featureService);

        // onClusterStateChanged fires first while the settings supplier still reflects the old active password (v1).
        coordinator.onClusterStateChanged(new ClusterChangedEvent("test", state, clusterStateWith(null, true)));
        verify(taskQueue, never()).submitTask(anyString(), any(), any());

        // reload() now delivers new settings (v2 active). It must immediately detect the mismatch and submit the rotation.
        MockSecureSettings rotated = new MockSecureSettings();
        rotated.setString(ProjectEncryptionKeyPasswordSettings.ACTIVE_PASSWORD_ID_KEY, "v2");
        rotated.setString(ProjectEncryptionKeyPasswordSettings.PASSWORD_PREFIX + PASSWORD_ID, PASSWORD_VALUE);
        rotated.setString(ProjectEncryptionKeyPasswordSettings.PASSWORD_PREFIX + "v2", "new-password-fips");
        settingsRef.set(Settings.builder().setSecureSettings(rotated).build());
        coordinator.reload();

        verify(taskQueue).submitTask(
            eq("update-project-encryption-key-password-id"),
            isA(KeyRotationCoordinator.UpdatePasswordIdTask.class),
            any()
        );
    }

    public void testTickIsNoopWhenRotationDisabled() {
        setup(clusterStateWith(null, true), 0L, TimeValue.ZERO);
        coordinator.tick();
        verify(taskQueue, never()).submitTask(anyString(), any(), any());
    }

    public void testTickIsNoopWhenNotMaster() {
        setup(clusterStateWith(null, false), 0L, TimeValue.timeValueDays(30));
        coordinator.tick();
        verify(taskQueue, never()).submitTask(anyString(), any(), any());
    }

    public void testTickIsNoopWhenNoMetadataAndFeatureUnavailable() {
        setup(clusterStateWith(null, true), 0L, TimeValue.timeValueDays(30));
        coordinator.tick();
        verify(taskQueue, never()).submitTask(anyString(), any(), any());
    }

    public void testTickIsNoopWhenNoMetadataAndActivePasswordMissing() {
        FeatureService featureService = mock(FeatureService.class);
        when(featureService.clusterHasFeature(any(), any())).thenReturn(true);
        // Empty extra-settings: feature is available but no active password is configured, so install must wait.
        setup(
            clusterStateWith(null, true),
            0L,
            TimeValue.timeValueDays(30),
            TimeValue.timeValueMinutes(1),
            featureService,
            List.of(),
            Settings.EMPTY
        );
        coordinator.tick();
        verify(taskQueue, never()).submitTask(anyString(), any(), any());
    }

    public void testTickBeginsRotationWhenActiveKeyIsOldEnough() {
        long generatedAt = 1_000_000_000L;
        long now = generatedAt + TimeValue.timeValueDays(30).millis() + 1;
        ProjectEncryptionKeyMetadata metadata = new ProjectEncryptionKeyMetadata(
            Map.of("k1", entry(generatedAt)),
            "k1",
            PASSWORD_ID,
            Map.of(),
            NO_OP_ENCRYPTION
        );
        setup(clusterStateWith(metadata, true), now, TimeValue.timeValueDays(30));

        coordinator.tick();

        verify(taskQueue).submitTask(
            eq("begin-project-encryption-key-rotation"),
            isA(KeyRotationCoordinator.BeginRotationTask.class),
            any()
        );
    }

    /** A rotation while the master holds no key would replace the keys the other nodes still hold with only the new one. */
    public void testTickDoesNotRotateWhileMasterHoldsNoKey() {
        long now = TimeValue.timeValueDays(30).millis() + 1;
        ProjectEncryptionKeyMetadata degraded = ProjectEncryptionKeyMetadata.degraded("k1", PASSWORD_ID, NO_OP_ENCRYPTION, "no key");
        setup(clusterStateWith(degraded, true), now, TimeValue.timeValueDays(30));

        coordinator.tick();

        verify(taskQueue, never()).submitTask(anyString(), any(), any());
    }

    public void testTickDefersKeyLifecycleWhenHandlerApplyTaskSubmitted() {
        long generatedAt = 1_000_000_000L;
        long now = generatedAt + TimeValue.timeValueDays(30).millis() + 1;
        ProjectEncryptionKeyMetadata metadata = new ProjectEncryptionKeyMetadata(
            Map.of("k1", entry(generatedAt)),
            "k1",
            PASSWORD_ID,
            Map.of(),
            NO_OP_ENCRYPTION
        );
        TestCustom seeded = TestCustom.encryptedUnder("old-key");
        AtomicInteger calls = new AtomicInteger();
        setup(clusterStateWith(metadata, seeded, true), now, TimeValue.timeValueDays(30), List.of(captureHandler(calls, "k1")));

        coordinator.tick();

        assertEquals(1, calls.get());
        verify(taskQueue).submitTask(eq("re-encrypt-test_kc_custom"), isA(KeyRotationCoordinator.ReEncryptApplyTask.class), any());
    }

    /**
     * A tick while an earlier begin-rotation is still queued submits another against the same active key, which the executor drops once
     * the first has rotated.
     */
    public void testTickBeginsRotationAgainstCurrentActiveKey() {
        long generatedAt = 1_000_000_000L;
        long now = generatedAt + TimeValue.timeValueDays(30).millis() + 1;
        ProjectEncryptionKeyMetadata metadata = new ProjectEncryptionKeyMetadata(
            Map.of("k1", entry(generatedAt)),
            "k1",
            PASSWORD_ID,
            Map.of(),
            NO_OP_ENCRYPTION
        );
        setup(clusterStateWith(metadata, true), now, TimeValue.timeValueDays(30));

        coordinator.tick();
        coordinator.tick();

        ArgumentCaptor<KeyRotationCoordinator.KeyRotationTask> tasks = ArgumentCaptor.forClass(
            KeyRotationCoordinator.KeyRotationTask.class
        );
        verify(taskQueue, times(2)).submitTask(eq("begin-project-encryption-key-rotation"), tasks.capture(), any());
        for (KeyRotationCoordinator.KeyRotationTask task : tasks.getAllValues()) {
            assertEquals("k1", ((KeyRotationCoordinator.BeginRotationTask) task).expectedActiveKeyId());
        }
    }

    public void testTickDoesNotBeginRotationWhenActiveKeyIsYoung() {
        long generatedAt = 1_000_000_000L;
        long now = generatedAt + 1;
        ProjectEncryptionKeyMetadata metadata = new ProjectEncryptionKeyMetadata(
            Map.of("k1", entry(generatedAt)),
            "k1",
            PASSWORD_ID,
            Map.of(),
            NO_OP_ENCRYPTION
        );
        setup(clusterStateWith(metadata, true), now, TimeValue.timeValueDays(30));

        coordinator.tick();

        verify(taskQueue, never()).submitTask(anyString(), any(), any());
    }

    public void testTickShortCircuitsHandlerAlreadyOnActiveKey() {
        long now = 100L;
        ProjectEncryptionKeyMetadata metadata = new ProjectEncryptionKeyMetadata(
            Map.of("k1", entry(50L)),
            "k1",
            PASSWORD_ID,
            Map.of(TestCustom.TYPE, "k1"),
            NO_OP_ENCRYPTION
        );
        TestCustom seeded = TestCustom.encryptedUnder("k1");
        AtomicInteger calls = new AtomicInteger();
        setup(clusterStateWith(metadata, seeded, true), now, TimeValue.timeValueDays(30), List.of(captureHandler(calls, "k2")));

        coordinator.tick();

        assertEquals("handler must not be invoked when already on active key", 0, calls.get());
        verify(taskQueue, never()).submitTask(anyString(), any(), any());
    }

    public void testTickSubmitsReEncryptApplyTaskWhenHandlerLagsActiveKey() {
        long now = 100L;
        ProjectEncryptionKeyMetadata metadata = new ProjectEncryptionKeyMetadata(
            Map.of("k1", entry(50L)),
            "k1",
            PASSWORD_ID,
            Map.of(),
            NO_OP_ENCRYPTION
        );
        TestCustom seeded = TestCustom.encryptedUnder("old-key");
        AtomicInteger calls = new AtomicInteger();
        setup(clusterStateWith(metadata, seeded, true), now, TimeValue.timeValueDays(30), List.of(captureHandler(calls, "k1")));

        coordinator.tick();

        assertEquals(1, calls.get());
        verify(taskQueue).submitTask(eq("re-encrypt-" + TestCustom.TYPE), isA(KeyRotationCoordinator.ReEncryptApplyTask.class), any());
    }

    public void testTickSubmitsApplyTaskWhenHandlerReturnsSameCustom() {
        long now = 100L;
        ProjectEncryptionKeyMetadata metadata = new ProjectEncryptionKeyMetadata(
            Map.of("k1", entry(50L)),
            "k1",
            PASSWORD_ID,
            Map.of(),
            NO_OP_ENCRYPTION
        );
        TestCustom seeded = TestCustom.encryptedUnder("k1");
        AtomicInteger calls = new AtomicInteger();
        EncryptedDataHandler<TestCustom> identityHandler = new EncryptedDataHandler<>() {
            @Override
            public String customName() {
                return TestCustom.TYPE;
            }

            @Override
            public TestCustom reEncrypt(TestCustom current, UnaryOperator<EncryptedData> rewrapper) {
                calls.incrementAndGet();
                return current;
            }
        };
        setup(clusterStateWith(metadata, seeded, true), now, TimeValue.timeValueDays(30), List.of(identityHandler));

        coordinator.tick();

        ArgumentCaptor<KeyRotationCoordinator.ReEncryptApplyTask> taskCaptor = ArgumentCaptor.forClass(
            KeyRotationCoordinator.ReEncryptApplyTask.class
        );

        assertEquals(1, calls.get());
        verify(taskQueue).submitTask(eq("re-encrypt-" + TestCustom.TYPE), taskCaptor.capture(), any());

        KeyRotationCoordinator.ReEncryptApplyTask task = taskCaptor.getValue();
        assertSame(seeded, task.expectedOld());
        assertSame(seeded, task.newCustom());
        assertEquals("k1", task.expectedActiveKeyId());
    }

    public void testHandlerReturningNullForExistingCustomDoesNotSubmitApplyTask() {
        long now = 100L;
        ProjectEncryptionKeyMetadata metadata = new ProjectEncryptionKeyMetadata(
            Map.of("k1", entry(50L)),
            "k1",
            PASSWORD_ID,
            Map.of(),
            NO_OP_ENCRYPTION
        );
        TestCustom seeded = TestCustom.encryptedUnder("k1");
        AtomicInteger calls = new AtomicInteger();
        EncryptedDataHandler<TestCustom> nullReturningHandler = new EncryptedDataHandler<>() {
            @Override
            public String customName() {
                return TestCustom.TYPE;
            }

            @Override
            public TestCustom reEncrypt(TestCustom current, UnaryOperator<EncryptedData> rewrapper) {
                calls.incrementAndGet();
                return null;
            }
        };
        setup(clusterStateWith(metadata, seeded, true), now, TimeValue.timeValueDays(30), List.of(nullReturningHandler));

        coordinator.tick();

        assertEquals(1, calls.get());
        verify(taskQueue, never()).submitTask(eq("re-encrypt-" + TestCustom.TYPE), any(), any());
    }

    public void testTickSubmitsRetireForKeysOlderThanGrace() {
        TimeValue checkInterval = TimeValue.timeValueMinutes(1);
        long now = 1_000_000L;
        long graceMillis = 10 * checkInterval.millis();
        long activeGeneratedAt = now - 15 * 60 * 1000L;
        long oldGeneratedAt = now - 30 * 60 * 1000L;
        ProjectEncryptionKeyMetadata metadata = new ProjectEncryptionKeyMetadata(
            Map.of("older", entry(now - 45 * 60 * 1000L), "old", entry(oldGeneratedAt), "active", entry(activeGeneratedAt)),
            "active",
            PASSWORD_ID,
            Map.of(),
            NO_OP_ENCRYPTION
        );
        setup(clusterStateWith(metadata, true), now, TimeValue.timeValueDays(30), checkInterval);

        coordinator.tick();

        verify(taskQueue).submitTask(
            eq("retire-project-encryption-keys"),
            eq(new KeyRotationCoordinator.RetireKeysTask(now - graceMillis, "active")),
            any()
        );
    }

    public void testTickDoesNotSubmitRetireWhenAllKeysWithinGrace() {
        TimeValue checkInterval = TimeValue.timeValueMinutes(1);
        long now = 1_000_000L;
        long activeGeneratedAt = now - 60 * 1000L;
        long oldGeneratedAt = now - 5 * 60 * 1000L;

        ProjectEncryptionKeyMetadata metadata = new ProjectEncryptionKeyMetadata(
            Map.of("older", entry(now - 8 * 60 * 1000L), "old", entry(oldGeneratedAt), "active", entry(activeGeneratedAt)),
            "active",
            PASSWORD_ID,
            Map.of(),
            NO_OP_ENCRYPTION
        );
        setup(clusterStateWith(metadata, true), now, TimeValue.timeValueDays(30), checkInterval);

        coordinator.tick();

        verify(taskQueue, never()).submitTask(
            eq("retire-project-encryption-keys"),
            isA(KeyRotationCoordinator.RetireKeysTask.class),
            any()
        );
    }

    public void testRetireGateHonorsHandlerKeyIds() {
        TimeValue checkInterval = TimeValue.timeValueMinutes(1);
        long now = 1_000_000L;
        long activeGeneratedAt = now - 15 * 60 * 1000L;
        long oldGeneratedAt = now - 30 * 60 * 1000L;
        ProjectEncryptionKeyMetadata metadata = new ProjectEncryptionKeyMetadata(
            Map.of("older", entry(now - 45 * 60 * 1000L), "old", entry(oldGeneratedAt), "active", entry(activeGeneratedAt)),
            "active",
            PASSWORD_ID,
            Map.of(TestCustom.TYPE, "older"),
            NO_OP_ENCRYPTION
        );
        setup(clusterStateWith(metadata, true), now, TimeValue.timeValueDays(30), checkInterval);

        coordinator.tick();

        verify(taskQueue, never()).submitTask(
            eq("retire-project-encryption-keys"),
            isA(KeyRotationCoordinator.RetireKeysTask.class),
            any()
        );
    }

    public void testReEncryptApplyTaskUpdatesCustomAndHandlerKeyIds() throws Exception {
        long now = 100L;
        ProjectEncryptionKeyMetadata metadata = new ProjectEncryptionKeyMetadata(
            Map.of("k1", entry(50L)),
            "k1",
            PASSWORD_ID,
            Map.of(),
            NO_OP_ENCRYPTION
        );
        TestCustom oldCustom = TestCustom.encryptedUnder("old-key");
        TestCustom newCustom = TestCustom.encryptedUnder("k1");
        ClusterState state = clusterStateWith(metadata, oldCustom, true);

        SimpleBatchedExecutor<KeyRotationCoordinator.KeyRotationTask, Void> executor = newExecutor(now);
        ActionListener<Void> listener = listenerCapturingResponses(new AtomicInteger());
        KeyRotationCoordinator.ReEncryptApplyTask task = new KeyRotationCoordinator.ReEncryptApplyTask(
            TestCustom.TYPE,
            oldCustom,
            newCustom,
            "k1",
            listener
        );

        Tuple<ClusterState, Void> result = executor.executeTask(task, state);

        ProjectState projectState = DefaultProjectResolver.INSTANCE.getProjectState(result.v1());
        assertSame("new custom installed", newCustom, projectState.metadata().custom(TestCustom.TYPE));
        ProjectEncryptionKeyMetadata updated = projectState.metadata().custom(ProjectEncryptionKeyMetadata.TYPE);
        assertEquals("handlerKeyIds entry recorded", "k1", updated.getHandlerKeyIds().get(TestCustom.TYPE));
    }

    public void testReEncryptApplyTaskDropsOnSliceConflict() throws Exception {
        long now = 100L;
        ProjectEncryptionKeyMetadata metadata = new ProjectEncryptionKeyMetadata(
            Map.of("k1", entry(50L)),
            "k1",
            PASSWORD_ID,
            Map.of(),
            NO_OP_ENCRYPTION
        );
        TestCustom expectedOld = TestCustom.encryptedUnder("old-key");
        TestCustom conflictingCurrent = TestCustom.encryptedUnder("intervening-write");
        TestCustom newCustom = TestCustom.encryptedUnder("k1");
        ClusterState state = clusterStateWith(metadata, conflictingCurrent, true);

        SimpleBatchedExecutor<KeyRotationCoordinator.KeyRotationTask, Void> executor = newExecutor(now);
        KeyRotationCoordinator.ReEncryptApplyTask task = new KeyRotationCoordinator.ReEncryptApplyTask(
            TestCustom.TYPE,
            expectedOld,
            newCustom,
            "k1",
            ActionListener.noop()
        );

        Tuple<ClusterState, Void> result = executor.executeTask(task, state);

        assertSame("cluster state unchanged on conflict", state, result.v1());
    }

    public void testReEncryptApplyTaskDropsOnActiveKeyDrift() throws Exception {
        long now = 100L;
        ProjectEncryptionKeyMetadata metadata = new ProjectEncryptionKeyMetadata(
            Map.of("k1", entry(50L), "k2", entry(60L)),
            "k2",
            PASSWORD_ID,
            Map.of(),
            NO_OP_ENCRYPTION
        );
        TestCustom oldCustom = TestCustom.encryptedUnder("old-key");
        TestCustom newCustomForK1 = TestCustom.encryptedUnder("k1");
        ClusterState state = clusterStateWith(metadata, oldCustom, true);

        SimpleBatchedExecutor<KeyRotationCoordinator.KeyRotationTask, Void> executor = newExecutor(now);
        KeyRotationCoordinator.ReEncryptApplyTask task = new KeyRotationCoordinator.ReEncryptApplyTask(
            TestCustom.TYPE,
            oldCustom,
            newCustomForK1,
            "k1", // computed against k1, but active is now k2
            ActionListener.noop()
        );

        Tuple<ClusterState, Void> result = executor.executeTask(task, state);

        assertSame("cluster state unchanged when activeKeyId drifted", state, result.v1());
    }

    private static SimpleBatchedExecutor<KeyRotationCoordinator.KeyRotationTask, Void> newExecutor(long now) {
        return new KeyRotationCoordinator.KeyRotationExecutor(DefaultProjectResolver.INSTANCE, NO_OP_ENCRYPTION, false);
    }

    private static ActionListener<Void> listenerCapturingResponses(AtomicInteger counter) {
        return ActionListener.wrap(unused -> counter.incrementAndGet(), e -> { throw new AssertionError(e); });
    }

    /**
     * Creates a handler that builds a new {@link TestCustom} pretending the data has been re-encrypted under {@code expectedKeyId}.
     */
    private static EncryptedDataHandler<TestCustom> captureHandler(AtomicInteger calls, String expectedKeyId) {
        return new EncryptedDataHandler<>() {
            @Override
            public String customName() {
                return TestCustom.TYPE;
            }

            @Override
            public TestCustom reEncrypt(TestCustom current, UnaryOperator<EncryptedData> rewrapper) {
                calls.incrementAndGet();
                return TestCustom.encryptedUnder(expectedKeyId);
            }
        };
    }

    /**
     * Test-local {@link Metadata.ProjectCustom} carrying nothing but a synthetic "keyId" string. Used to seed cluster state for tests
     * that exercise the executor's CAS branches.
     */
    static final class TestCustom extends AbstractNamedDiffable<Metadata.ProjectCustom> implements Metadata.ProjectCustom {
        static final String TYPE = "test_kc_custom";

        private final String keyId;

        private TestCustom(String keyId) {
            this.keyId = Objects.requireNonNull(keyId);
        }

        static TestCustom encryptedUnder(String keyId) {
            return new TestCustom(keyId);
        }

        @Override
        public String getWriteableName() {
            return TYPE;
        }

        @Override
        public TransportVersion getMinimalSupportedVersion() {
            return TransportVersion.current();
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeString(keyId);
        }

        public static NamedDiff<Metadata.ProjectCustom> readDiffFrom(StreamInput in) throws IOException {
            return readDiffFrom(Metadata.ProjectCustom.class, TYPE, in);
        }

        @Override
        public EnumSet<Metadata.XContentContext> context() {
            return EnumSet.of(Metadata.XContentContext.GATEWAY);
        }

        @Override
        public Iterator<? extends ToXContent> toXContentChunked(ToXContent.Params params) {
            return ChunkedToXContentHelper.chunk((builder, ignored) -> builder.field("key_id", keyId));
        }

        @Override
        public boolean equals(Object o) {
            return o instanceof TestCustom other && keyId.equals(other.keyId);
        }

        @Override
        public int hashCode() {
            return keyId.hashCode();
        }
    }
}
