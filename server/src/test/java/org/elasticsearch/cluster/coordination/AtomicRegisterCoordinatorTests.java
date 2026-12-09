/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.cluster.coordination;

import org.apache.logging.log4j.Level;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.ContextPreservingActionListener;
import org.elasticsearch.cluster.ClusterName;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.coordination.AbstractCoordinatorTestCase.Cluster.ClusterNode;
import org.elasticsearch.cluster.coordination.stateless.AtomicRegisterPreVoteCollector;
import org.elasticsearch.cluster.coordination.stateless.DisruptibleHeartbeatStore;
import org.elasticsearch.cluster.coordination.stateless.Heartbeat;
import org.elasticsearch.cluster.coordination.stateless.HeartbeatStore;
import org.elasticsearch.cluster.coordination.stateless.SingleNodeReconfigurator;
import org.elasticsearch.cluster.coordination.stateless.StoreHeartbeatService;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.gateway.ClusterStateUpdaters;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.test.junit.annotations.TestLogging;
import org.elasticsearch.threadpool.ThreadPool;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.function.UnaryOperator;

import static org.elasticsearch.cluster.coordination.CoordinationStateTests.clusterState;
import static org.elasticsearch.cluster.coordination.stateless.StoreHeartbeatService.HEARTBEAT_FREQUENCY;
import static org.elasticsearch.cluster.coordination.stateless.StoreHeartbeatService.MAX_MISSED_HEARTBEATS;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.sameInstance;

/**
 * Tests that the Coordinator code runs correctly relying on atomic register compare-and-swap. Stateless will use implementations of atomic
 * register CAS in the cloud blob stores.
 *
 * StatelessCoordinationTests extends AtomicRegisterCoordinatorTests for testing, inheriting all the tests but using different
 * {@link ElectionStrategy} implementations, etc.
 */
@TestLogging(reason = "these tests do a lot of log-worthy things but we usually don't care", value = "org.elasticsearch:FATAL")
public class AtomicRegisterCoordinatorTests extends CoordinatorTests {

    @Override
    public void testLeaderDisconnectionWithDisconnectEventDetectedQuickly() {
        // must allow a little extra time for the heartbeat to expire before the election can happen
        testLeaderDisconnectionWithDisconnectEventDetectedQuickly(
            Settings.builder()
                .put(MAX_MISSED_HEARTBEATS.getKey(), 1)
                .put(HEARTBEAT_FREQUENCY.getKey(), TimeValue.timeValueSeconds(1))
                .build(),
            TimeValue.timeValueSeconds(1)
        );
    }

    /// An attempt should make the node the leader before the next attempt starts: the next attempt claims a higher term in the register
    /// straight away (see [AtomicRegisterElectionStrategy#onNewElection]), which unseats the leader elected by the earlier attempt.
    /// Becoming leader takes four forks in sequence, each delayed by up to `delayVariabilityMillis`: start_join, the applier task,
    /// the join request and the join/ping responses (both pings are sent together, so only the slower one counts), hence the
    /// multiplier of 4. The election duration setting is capped at 10 minutes, so the test caps the delay variability at 10 minutes / 4.
    @Override
    protected int singleNodeElectionDurationVariabilityMultiplier() {
        return 4;
    }

    @Override
    @TestLogging(
        reason = "testing ClusterFormationFailureHelper logging",
        value = "org.elasticsearch.cluster.coordination.ClusterFormationFailureHelper:WARN"
    )
    public void testLogsWarningPeriodicallyIfClusterNotFormed() {
        testLogsWarningPeriodicallyIfClusterNotFormed(
            "master not discovered or elected yet, an election requires a node with id [",
            nodeId -> "*have discovered possible quorum *" + nodeId + "*discovery will continue*"
        );
    }

    @Override
    public void testAckListenerReceivesNacksIfLeaderStandsDown() {
        // must allow a little extra time for the heartbeat to expire before the election can happen
        testAckListenerReceivesNacksIfLeaderStandsDown(
            Settings.builder()
                .put(MAX_MISSED_HEARTBEATS.getKey(), 1)
                .put(HEARTBEAT_FREQUENCY.getKey(), TimeValue.timeValueSeconds(1))
                .put(FollowersChecker.FOLLOWER_CHECK_RETRY_COUNT_SETTING.getKey(), 1000)
                .build(),
            TimeValue.timeValueSeconds(1)
        );
    }

    @Override
    public void testAckListenerReceivesNacksIfPublicationTimesOut() {
        // The leader still has access to the register, therefore it acknowledges the state update
        testAckListenerReceivesNacksIfPublicationTimesOut(true);
    }

    @Nullable // null unless a test is holding commit checks
    private List<Runnable> heldCommitChecks;

    /// While a test is holding commit checks, captures a successful commit check instead of delivering it.
    protected ActionListener<Void> maybeHoldCommitCheck(ThreadPool threadPool, ActionListener<Void> listener) {
        final var held = heldCommitChecks;
        if (held == null) {
            return listener;
        }
        // deliver the held success later in the publication's (system) thread context
        final var contextPreserving = ContextPreservingActionListener.wrapPreservingContext(listener, threadPool.getThreadContext());
        return contextPreserving.delegateFailure((l, ignored) -> held.add(() -> l.onResponse(null)));
    }

    /// A commit check that succeeds only after the leader lost its term must not move the latest committed state backwards.
    public void testLateCommitCheckDoesNotMoveLatestCommittedStateBackwards() {
        final Settings settings = Settings.builder()
            .put(MAX_MISSED_HEARTBEATS.getKey(), 1)
            .put(HEARTBEAT_FREQUENCY.getKey(), TimeValue.timeValueSeconds(1))
            .put(FollowersChecker.FOLLOWER_CHECK_RETRY_COUNT_SETTING.getKey(), 1000)
            .build();
        try (Cluster cluster = new Cluster(3, true, settings)) {
            cluster.runRandomly();
            cluster.stabilise();
            final ClusterNode oldLeader = cluster.getAnyLeader();
            final ClusterNode follower0 = cluster.getAnyNodeExcept(oldLeader);
            final ClusterNode follower1 = cluster.getAnyNodeExcept(oldLeader, follower0);
            final long oldTerm = oldLeader.coordinator.getCurrentTerm();
            final ClusterState stateBefore = oldLeader.coordinator.getApplierState();
            assertThat(oldLeader.coordinator.getLatestCommittedState(), sameInstance(stateBefore));

            // the commit check passed, but its result is held back
            final List<Runnable> held = new ArrayList<>();
            heldCommitChecks = held;
            oldLeader.submitValue(randomValueOtherThan(value(stateBefore), ESTestCase::randomLong));
            cluster.runFor(DEFAULT_CLUSTER_STATE_UPDATE_DELAY, "publishing value");
            heldCommitChecks = null;
            assertThat(held, hasSize(1));
            assertThat(oldLeader.coordinator.getLastAcceptedState().version(), greaterThan(stateBefore.version()));
            assertThat(oldLeader.coordinator.getLatestCommittedState(), sameInstance(stateBefore));
            for (final ClusterNode node : cluster.clusterNodes) {
                assertThat(node.coordinator.getApplierState().version(), equalTo(stateBefore.version()));
            }
            assertTrue(oldLeader.coordinator.publicationInProgress());

            // fail over while the old leader's publication is still open
            oldLeader.blackhole();
            follower0.onDisconnectEventFrom(oldLeader);
            follower1.onDisconnectEventFrom(oldLeader);
            runUntil(cluster, () -> leaderOtherThan(cluster, oldLeader) != null, "electing a new leader");
            oldLeader.heal();
            // tell the old leader about the new term directly, with the check the new leader sends to its followers
            final ClusterNode newLeader = leaderOtherThan(cluster, oldLeader);
            oldLeader.onNode(
                () -> oldLeader.coordinator.onFollowerCheckRequest(
                    new FollowersChecker.FollowerCheckRequest(newLeader.coordinator.getCurrentTerm(), newLeader.getLocalNode())
                )
            ).run();
            assertThat(oldLeader.coordinator.getMode(), not(equalTo(Coordinator.Mode.LEADER)));
            // the new leader's first publication may have missed the old leader, a second one reaches it
            newLeader.submitValue(randomLong());
            runUntil(
                cluster,
                () -> oldLeader.coordinator.getApplierState().term() > oldTerm,
                "old leader applying a state from the new leader"
            );

            assertThat(oldLeader.coordinator.getMode(), not(equalTo(Coordinator.Mode.LEADER)));
            assertTrue(oldLeader.coordinator.publicationInProgress());
            assertThat(oldLeader.coordinator.getLatestCommittedState(), sameInstance(oldLeader.coordinator.getApplierState()));

            // the held success arrives late and sets the retained state again, to a state older than the applier state
            oldLeader.onNode(() -> held.forEach(Runnable::run)).run();
            assertThat(oldLeader.coordinator.getLatestCommittedState(), sameInstance(oldLeader.coordinator.getApplierState()));
            assertThat(oldLeader.coordinator.getLatestCommittedState().term(), greaterThan(oldTerm));

            cluster.runFor(DEFAULT_CLUSTER_STATE_UPDATE_DELAY, "failing the old publication");
            assertFalse(oldLeader.coordinator.publicationInProgress());
            cluster.stabilise();
        }
    }

    @Nullable
    private static ClusterNode leaderOtherThan(Cluster cluster, ClusterNode excluded) {
        ClusterNode result = null;
        for (final ClusterNode node : cluster.clusterNodes) {
            if (node != excluded
                && node.coordinator.getMode() == Coordinator.Mode.LEADER
                && (result == null || node.coordinator.getCurrentTerm() > result.coordinator.getCurrentTerm())) {
                result = node;
            }
        }
        return result;
    }

    private static void runUntil(Cluster cluster, BooleanSupplier condition, String description) {
        final long deadline = cluster.deterministicTaskQueue.getCurrentTimeMillis() + DEFAULT_STABILISATION_TIME;
        while (condition.getAsBoolean() == false) {
            assertThat("timed out " + description, cluster.deterministicTaskQueue.getCurrentTimeMillis(), lessThan(deadline));
            cluster.runFor(Cluster.DEFAULT_DELAY_VARIABILITY, description);
        }
    }

    @Override
    public void testClusterCannotFormWithFailingJoinValidation() throws Exception {
        // A single node can form a cluster if it is able to join (vote for) its own cluster, so we must disable all nodes from successfully
        // joining a cluster.
        clusterCannotFormWithFailingJoinValidation(true);
    }

    @Override
    @AwaitsFix(bugUrl = "ES-8099")
    public void testCannotJoinClusterWithDifferentUUID() {
        // Placeholder to implement a test wherein the blob store cluster state is suddenly swapped out with a different cluster's state
        // with a different UUID. The cluster nodes should recognize the UUID change and refuse to load the foreign cluster state.
    }

    @Override
    public void testUnhealthyNodesGetsRemoved() {
        // the test still applies with an atomic register, except for the assertions about the voting configuration
        testUnhealthyNodesGetsRemoved(false);
    }

    @Override
    public void testJoiningNodeReceivesFullState() {
        try (Cluster cluster = new Cluster(randomIntBetween(1, 5))) {
            cluster.runRandomly();
            cluster.stabilise();

            cluster.addNodesAndStabilise(1);
            final Cluster.ClusterNode newNode = cluster.clusterNodes.get(cluster.clusterNodes.size() - 1);
            final PublishClusterStateStats newNodePublishStats = newNode.coordinator.stats().getPublishStats();
            // initial cluster state send when joining
            assertEquals(1L, newNodePublishStats.getFullClusterStateReceivedCount());
            // no reconfiguration
            assertEquals(0, newNodePublishStats.getCompatibleClusterStateDiffReceivedCount());
            assertEquals(0L, newNodePublishStats.getIncompatibleClusterStateDiffReceivedCount());
        }
    }

    @TestLogging(reason = "testing WARN logging", value = "org.elasticsearch.cluster.coordination:WARN")
    public void testWarnLoggingOnRegisterFailures() {
        try (Cluster cluster = new Cluster(1)) {
            final var coordinatorStrategy = (AtomicRegisterCoordinatorStrategy) cluster.getCoordinatorStrategy();
            cluster.runRandomly();
            cluster.stabilise();
            final var clusterNode = cluster.getAnyLeader();

            try (var mockLog = MockLog.capture(Coordinator.class, Coordinator.CoordinatorPublication.class)) {

                clusterNode.disconnect();
                mockLog.addExpectation(
                    new MockLog.SeenEventExpectation(
                        "write heartbeat failure",
                        Coordinator.class.getCanonicalName(),
                        Level.WARN,
                        "failed to write heartbeat for term [" + clusterNode.coordinator.getCurrentTerm() + "]"
                    )
                );
                cluster.runFor(HEARTBEAT_FREQUENCY.get(Settings.EMPTY).millis(), "warnings");
                mockLog.assertAllExpectationsMatched();
                clusterNode.heal();

                coordinatorStrategy.disruptElections = true;
                mockLog.addExpectation(
                    new MockLog.SeenEventExpectation(
                        "acquire term failure",
                        Coordinator.class.getCanonicalName(),
                        Level.WARN,
                        "election attempt for [*] in term [" + (clusterNode.coordinator.getCurrentTerm() + 1) + "] failed"
                    )
                );
                cluster.runFor(DEFAULT_ELECTION_DELAY, "warnings");
                mockLog.assertAllExpectationsMatched();
                coordinatorStrategy.disruptElections = false;

                coordinatorStrategy.disruptPublications = true;
                mockLog.addExpectation(
                    new MockLog.SeenEventExpectation(
                        "verify term failure",
                        Coordinator.CoordinatorPublication.class.getCanonicalName(),
                        Level.WARN,
                        "publication of cluster state version [*] in term [*] failed to commit after reaching quorum"
                    )
                );
                cluster.runFor(DEFAULT_ELECTION_DELAY + DEFAULT_CLUSTER_STATE_UPDATE_DELAY, "publication warnings");
                mockLog.assertAllExpectationsMatched();
                coordinatorStrategy.disruptPublications = false;
            }

            cluster.stabilise();
        }
    }

    @Override
    @AwaitsFix(bugUrl = "https://github.com/elastic/elasticsearch/issues/98488") // also #98419
    public void testElectionSchedulingAfterDiscoveryOutage() {}

    @Override
    public void testMasterIneligibleDataNodePersistsStateAsynchronously() {
        // node state is not persisted by a GatewayMetaState when using an atomic register, so there are no asynchronous writes to test
    }

    @Override
    public void testMasterIneligibleDataNodeRestartedBeforeAsynchronousWritesRun() {
        // node state is not persisted by a GatewayMetaState when using an atomic register, so there are no asynchronous writes to test
    }

    @Override
    protected CoordinatorStrategy createCoordinatorStrategy() {
        return new AtomicRegisterCoordinatorStrategy();
    }

    @Override
    protected boolean canRestartWithDifferentRoles() {
        // nodes here have no role-dependent local persisted state: it all lives in the shared register store
        return false;
    }

    /**
     * Strategy used to inject custom behavior into the {@link AbstractCoordinatorTestCase} test infrastructure.
     */
    class AtomicRegisterCoordinatorStrategy implements CoordinatorStrategy {
        private final AtomicLong currentTermRef = new AtomicLong();
        private final AtomicReference<Heartbeat> heartBeatRef = new AtomicReference<>();
        private final SharedStore sharedStore = new SharedStore();
        private boolean disruptElections;
        private boolean disruptPublications;

        @Override
        public CoordinationServices getCoordinationServices(
            ThreadPool threadPool,
            Settings settings,
            ClusterSettings clusterSettings,
            CoordinationState.PersistedState persistedState,
            DisruptibleRegisterConnection disruptibleRegisterConnection
        ) {
            final TimeValue heartbeatFrequency = HEARTBEAT_FREQUENCY.get(settings);
            final var atomicRegister = new AtomicRegister(currentTermRef, disruptibleRegisterConnection);
            final var atomicHeartbeat = new StoreHeartbeatService(
                new DisruptibleHeartbeatStore(new SharedHeartbeatStore(heartBeatRef), disruptibleRegisterConnection),
                threadPool,
                heartbeatFrequency,
                TimeValue.timeValueMillis(heartbeatFrequency.millis() * MAX_MISSED_HEARTBEATS.get(settings)),
                listener -> atomicRegister.readCurrentTerm(listener.map(OptionalLong::of))
            );
            var reconfigurator = new SingleNodeReconfigurator(settings, clusterSettings);
            var electionStrategy = new AtomicRegisterElectionStrategy(
                atomicRegister,
                () -> disruptElections,
                () -> disruptPublications,
                l -> maybeHoldCommitCheck(threadPool, l)
            );
            return new CoordinationServices() {
                @Override
                public ElectionStrategy getElectionStrategy() {
                    return electionStrategy;
                }

                @Override
                public Reconfigurator getReconfigurator() {
                    return reconfigurator;
                }

                @Override
                public LeaderHeartbeatService getLeaderHeartbeatService() {
                    return atomicHeartbeat;
                }

                @Override
                public PreVoteCollector.Factory getPreVoteCollectorFactory() {
                    return (
                        transportService,
                        startElection,
                        updateMaxTermSeen,
                        electionStrategy,
                        nodeHealthService,
                        leaderHeartbeatService) -> new AtomicRegisterPreVoteCollector(atomicHeartbeat, startElection);
                }
            };
        }

        @Override
        public CoordinationState.PersistedState createFreshPersistedState(
            DiscoveryNode localNode,
            BooleanSupplier disruptStorage,
            ThreadPool threadPool
        ) {
            return new AtomicRegisterPersistedState(localNode, sharedStore);
        }

        @Override
        public CoordinationState.PersistedState createPersistedStateFromExistingState(
            DiscoveryNode newLocalNode,
            CoordinationState.PersistedState oldState,
            Function<Metadata, Metadata> adaptGlobalMetadata,
            Function<Long, Long> adaptCurrentTerm,
            LongSupplier currentTimeInMillisSupplier,
            NamedWriteableRegistry namedWriteableRegistry,
            BooleanSupplier disruptStorage,
            ThreadPool threadPool
        ) {
            return new AtomicRegisterPersistedState(newLocalNode, sharedStore);
        }

        @Override
        public boolean verifyElectionSchedulerState(Cluster.ClusterNode clusterNode) {
            // If the register is disrupted then today we remain HEALTHY and retry via the election mechanism. We should use a different
            // retry mechanism instead. See https://github.com/elastic/elasticsearch/issues/98488.
            return (clusterNode.isRegisterDisconnected() || clusterNode.isRegisterBlackholed()) == false;
        }
    }

    static class AtomicRegisterElectionStrategy extends ElectionStrategy {
        private final AtomicRegister register;
        private final BooleanSupplier disruptElectionsSupplier;
        private final BooleanSupplier disruptPublicationsSupplier;
        private final UnaryOperator<ActionListener<Void>> commitCheckWrapper;

        AtomicRegisterElectionStrategy(
            AtomicRegister register,
            BooleanSupplier disruptElectionsSupplier,
            BooleanSupplier disruptPublicationsSupplier,
            UnaryOperator<ActionListener<Void>> commitCheckWrapper
        ) {
            this.register = register;
            this.disruptElectionsSupplier = disruptElectionsSupplier;
            this.disruptPublicationsSupplier = disruptPublicationsSupplier;
            this.commitCheckWrapper = commitCheckWrapper;
        }

        @Override
        protected boolean satisfiesAdditionalQuorumConstraints(
            DiscoveryNode localNode,
            long localCurrentTerm,
            long localAcceptedTerm,
            long localAcceptedVersion,
            CoordinationMetadata.VotingConfiguration lastCommittedConfiguration,
            CoordinationMetadata.VotingConfiguration lastAcceptedConfiguration,
            CoordinationState.VoteCollection joinVotes
        ) {
            return true;
        }

        @Override
        public boolean isElectionQuorum(
            DiscoveryNode localNode,
            long localCurrentTerm,
            long localAcceptedTerm,
            long localAcceptedVersion,
            CoordinationMetadata.VotingConfiguration lastCommittedConfiguration,
            CoordinationMetadata.VotingConfiguration lastAcceptedConfiguration,
            CoordinationState.VoteCollection joinVotes
        ) {
            assert lastCommittedConfiguration.isEmpty() == false;
            assert lastAcceptedConfiguration.isEmpty() == false;

            // Safety is guaranteed by the blob store CAS which guaranteed that we only create one StartJoinRequest per term, so elect as
            // the master the current node as soon as it has voted for itself.
            return joinVotes.containsVoteFor(localNode);
        }

        @Override
        public boolean isPublishQuorum(
            CoordinationState.VoteCollection voteCollection,
            CoordinationMetadata.VotingConfiguration lastCommittedConfiguration,
            CoordinationMetadata.VotingConfiguration latestPublishedConfiguration
        ) {
            assert latestPublishedConfiguration.getNodeIds().size() == 1;

            return voteCollection.isQuorum(latestPublishedConfiguration);
        }

        @Override
        public void onNewElection(DiscoveryNode localNode, long proposedTerm, ActionListener<StartJoinRequest> listener) {
            if (disruptElectionsSupplier.getAsBoolean()) {
                listener.onFailure(new IOException("simulating failure to acquire term during election"));
                return;
            }

            register.readCurrentTerm(listener.delegateFailure((l1, currentTerm) -> {
                final var electionTerm = Math.max(proposedTerm, currentTerm + 1);
                register.compareAndExchange(
                    currentTerm,
                    electionTerm,
                    l1.delegateFailure((l2, witness) -> ActionListener.completeWith(l2, () -> {
                        if (witness.equals(currentTerm)) {
                            return new StartJoinRequest(localNode, electionTerm);
                        } else {
                            throw new CoordinationStateRejectedException("couldn't claim " + electionTerm + ", current term is " + witness);
                        }
                    }))
                );
            }));
        }

        @Override
        public boolean isInvalidReconfiguration(
            ClusterState clusterState,
            CoordinationMetadata.VotingConfiguration lastAcceptedConfiguration,
            CoordinationMetadata.VotingConfiguration lastCommittedConfiguration
        ) {
            // TODO: Move into a fixed dummy VotingConfiguration
            return false;
        }

        @Override
        public void beforeCommit(long term, long version, ActionListener<Void> listener) {
            // TODO: add a test to ensure that this gets called

            if (disruptPublicationsSupplier.getAsBoolean()) {
                listener.onFailure(new IOException("simulating failure to verify term during publication"));
                return;
            }

            final var wrappedListener = commitCheckWrapper.apply(listener);
            register.readCurrentTerm(wrappedListener.delegateFailure((l, currentTerm) -> ActionListener.completeWith(l, () -> {
                if (currentTerm == term) {
                    return null;
                } else {
                    assert term < currentTerm : term + " vs " + currentTerm;
                    throw new CoordinationStateRejectedException(
                        Strings.format(
                            "could not commit cluster state version %d in term %d, current term is now %d",
                            version,
                            term,
                            currentTerm
                        )
                    );
                }
            })));
        }
    }

    record PersistentClusterState(long term, long version, Metadata state) {}

    private static class SharedStore {
        private final Map<Long, PersistentClusterState> clusterStateByTerm = new HashMap<>();

        private void writeClusterState(ClusterState clusterState) {
            clusterStateByTerm.put(
                clusterState.term(),
                new PersistentClusterState(clusterState.term(), clusterState.version(), clusterState.metadata())
            );
        }

        void getClusterStateForTerm(long termGoal, ActionListener<PersistentClusterState> listener) {
            ActionListener.completeWith(listener, () -> {
                for (long term = termGoal; term > 0; term--) {
                    var persistedState = clusterStateByTerm.get(term);
                    if (persistedState != null) {
                        return persistedState;
                    }
                }
                return null;
            });
        }
    }

    private static class SharedHeartbeatStore implements HeartbeatStore {

        private final AtomicReference<Heartbeat> hearbeatRef;

        SharedHeartbeatStore(AtomicReference<Heartbeat> hearbeatRef) {
            this.hearbeatRef = hearbeatRef;
        }

        @Override
        public void writeHeartbeat(Heartbeat newHeartbeat, ActionListener<Void> listener) {
            hearbeatRef.set(newHeartbeat);
            listener.onResponse(null);
        }

        @Override
        public void readLatestHeartbeat(ActionListener<Heartbeat> listener) {
            listener.onResponse(hearbeatRef.get());
        }
    }

    private static class AtomicRegister {
        private final AtomicLong currentTermRef;
        private final DisruptibleRegisterConnection disruptibleRegisterConnection;

        AtomicRegister(AtomicLong currentTermRef, DisruptibleRegisterConnection disruptibleRegisterConnection) {
            this.currentTermRef = currentTermRef;
            this.disruptibleRegisterConnection = disruptibleRegisterConnection;
        }

        void readCurrentTerm(ActionListener<Long> listener) {
            disruptibleRegisterConnection.runDisrupted(listener, l -> l.onResponse(currentTermRef.get()));
        }

        void compareAndExchange(long expected, long updated, ActionListener<Long> listener) {
            disruptibleRegisterConnection.runDisrupted(listener, l -> l.onResponse(currentTermRef.compareAndExchange(expected, updated)));
        }
    }

    class AtomicRegisterPersistedState implements CoordinationState.PersistedState {
        private final DiscoveryNode localNode;
        private final SharedStore sharedStore;
        private long currentTerm;
        private ClusterState latestAcceptedState;

        AtomicRegisterPersistedState(DiscoveryNode localNode, SharedStore sharedStore) {
            this.localNode = localNode;
            this.sharedStore = sharedStore;
            this.latestAcceptedState = ClusterStateUpdaters.addStateNotRecoveredBlock(
                clusterState(
                    0L,
                    0L,
                    localNode,
                    CoordinationMetadata.VotingConfiguration.of(localNode),
                    CoordinationMetadata.VotingConfiguration.of(localNode),
                    0L
                )
            );
        }

        @Override
        public long getCurrentTerm() {
            return currentTerm;
        }

        @Override
        public ClusterState getLastAcceptedState() {
            return latestAcceptedState;
        }

        @Override
        public void setCurrentTerm(long currentTerm) {
            this.currentTerm = currentTerm;
        }

        @Override
        public void setLastAcceptedState(ClusterState clusterState) {
            if (clusterState.nodes().isLocalNodeElectedMaster()) {
                sharedStore.writeClusterState(clusterState);
            }
            latestAcceptedState = clusterState;
        }

        @Override
        public void close() {
            assertTrue(openPersistedStates.remove(this));
        }

        @Override
        public void getLatestStoredState(long term, ActionListener<ClusterState> listener) {
            sharedStore.getClusterStateForTerm(term - 1, listener.map(latestClusterState -> {
                if (latestClusterState == null) {
                    return null;
                }

                if (isLatestAcceptedStateStale(latestClusterState) == false) {
                    return null;
                }

                if (latestClusterState.term() > currentTerm) {
                    return null;
                }

                return ClusterStateUpdaters.recoverClusterBlocks(
                    ClusterStateUpdaters.addStateNotRecoveredBlock(
                        ClusterState.builder(ClusterName.DEFAULT)
                            .metadata(
                                Metadata.builder(latestClusterState.state())
                                    .coordinationMetadata(
                                        new CoordinationMetadata(
                                            latestClusterState.term(),
                                            // Keep the previous configuration so the assertions don't complain about a different committed
                                            // configuration, we'll change it right away
                                            latestAcceptedState.getLastCommittedConfiguration(),
                                            CoordinationMetadata.VotingConfiguration.of(localNode),
                                            Set.of()
                                        )
                                    )
                            )
                            .version(latestClusterState.version())
                            .nodes(latestAcceptedState.nodes().withMasterNodeId(null))
                            .build()
                    )
                );
            }));
        }

        boolean isLatestAcceptedStateStale(PersistentClusterState latestClusterState) {
            return latestClusterState.state().clusterUUID().equals(latestAcceptedState.metadata().clusterUUID()) == false
                || latestClusterState.term() > latestAcceptedState.term()
                || (latestClusterState.term() == latestAcceptedState.term()
                    && latestClusterState.version() > latestAcceptedState.version());
        }

        @Override
        public String toString() {
            return "AtomicRegisterPersistedState[" + localNode.descriptionWithoutAttributes() + "]";
        }
    }
}
