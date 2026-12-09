/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.NoShardAvailableActionException;
import org.elasticsearch.action.OriginalIndices;
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.cluster.ClusterName;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodeUtils;
import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.cluster.node.VersionInformation;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.cluster.project.TestProjectResolvers;
import org.elasticsearch.cluster.routing.AllocationId;
import org.elasticsearch.cluster.routing.GlobalRoutingTable;
import org.elasticsearch.cluster.routing.IndexRoutingTable;
import org.elasticsearch.cluster.routing.IndexShardRoutingTable;
import org.elasticsearch.cluster.routing.RoutingTable;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.routing.ShardRoutingState;
import org.elasticsearch.cluster.routing.SplitShardCountSummary;
import org.elasticsearch.cluster.routing.TestShardRouting;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.breaker.CircuitBreaker.Durability;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ConcurrentCollections;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.compute.operator.DriverCompletionInfo;
import org.elasticsearch.compute.test.ComputeTestCase;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.SliceSelection;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.index.shard.ShardNotFoundException;
import org.elasticsearch.node.Node;
import org.elasticsearch.node.NodeClosedException;
import org.elasticsearch.node.ResponseCollectorService;
import org.elasticsearch.search.internal.AliasFilter;
import org.elasticsearch.search.scheduling.SearchLoadMetrics;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskCancelHelper;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.telemetry.InstrumentType;
import org.elasticsearch.telemetry.Measurement;
import org.elasticsearch.telemetry.RecordingMeterRegistry;
import org.elasticsearch.telemetry.metric.MeterRegistry;
import org.elasticsearch.test.ClusterServiceUtils;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.threadpool.FixedExecutorBuilder;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.NodeDisconnectedException;
import org.elasticsearch.transport.NodeNotConnectedException;
import org.elasticsearch.transport.RemoteTransportException;
import org.elasticsearch.transport.SendRequestTransportException;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xpack.esql.plugin.DataNodeRequestSender.CopyState;
import org.elasticsearch.xpack.esql.plugin.DataNodeRequestSender.NodeFailure;
import org.elasticsearch.xpack.esql.plugin.DataNodeRequestSender.NodeListener;
import org.elasticsearch.xpack.esql.plugin.DataNodeRequestSender.SentCopy;
import org.elasticsearch.xpack.esql.plugin.DataNodeRequestSender.ShardCopy;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Stream;

import static java.util.stream.Collectors.toMap;
import static org.elasticsearch.cluster.node.DiscoveryNodeRole.DATA_COLD_NODE_ROLE;
import static org.elasticsearch.cluster.node.DiscoveryNodeRole.DATA_FROZEN_NODE_ROLE;
import static org.elasticsearch.cluster.node.DiscoveryNodeRole.DATA_HOT_NODE_ROLE;
import static org.elasticsearch.cluster.node.DiscoveryNodeRole.DATA_WARM_NODE_ROLE;
import static org.elasticsearch.core.TimeValue.timeValueNanos;
import static org.elasticsearch.xpack.esql.plugin.DataNodeRequestSender.NodeRequest;
import static org.hamcrest.Matchers.anEmptyMap;
import static org.hamcrest.Matchers.anyOf;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasKey;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.in;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.sameInstance;

public class DataNodeRequestSenderTests extends ComputeTestCase {

    /** The resolution attempts of a sender, unless a test sets them. */
    private static final int DEFAULT_RESOLUTION_ATTEMPTS = 10;

    private ThreadPool threadPool;
    private ClusterService clusterService;
    private Executor executor = null;
    /** The version of the last state built by {@link #routingState}, so that every state published is newer than the one before. */
    private final AtomicLong stateVersion = new AtomicLong();
    private ReplicaSelectionStats replicaSelectionStats;

    private final DiscoveryNode node1 = DiscoveryNodeUtils.builder("node-1").roles(Set.of(DATA_HOT_NODE_ROLE)).build();
    private final DiscoveryNode node2 = DiscoveryNodeUtils.builder("node-2").roles(Set.of(DATA_HOT_NODE_ROLE)).build();
    private final DiscoveryNode node3 = DiscoveryNodeUtils.builder("node-3").roles(Set.of(DATA_HOT_NODE_ROLE)).build();
    private final DiscoveryNode node4 = DiscoveryNodeUtils.builder("node-4").roles(Set.of(DATA_HOT_NODE_ROLE)).build();
    private final DiscoveryNode node5 = DiscoveryNodeUtils.builder("node-5").roles(Set.of(DATA_HOT_NODE_ROLE)).build();
    private final DataNodeRequest.Shard shard1 = new DataNodeRequest.Shard(new ShardId("index", "n/a", 1), SplitShardCountSummary.UNSET);
    private final DataNodeRequest.Shard shard2 = new DataNodeRequest.Shard(new ShardId("index", "n/a", 2), SplitShardCountSummary.UNSET);
    private final DataNodeRequest.Shard shard3 = new DataNodeRequest.Shard(
        new ShardId("index", "n/a", 3),
        SplitShardCountSummary.fromInt(3)
    );
    private final DataNodeRequest.Shard shard4 = new DataNodeRequest.Shard(new ShardId("index", "n/a", 4), SplitShardCountSummary.UNSET);
    private final DataNodeRequest.Shard shard5 = new DataNodeRequest.Shard(new ShardId("index", "n/a", 5), SplitShardCountSummary.UNSET);

    @Before
    public void setThreadPool() {
        int numThreads = randomBoolean() ? 1 : between(2, 16);
        var settings = Settings.builder().put(Node.NODE_NAME_SETTING.getKey(), "TransportActionTests").build();
        threadPool = new ThreadPool(
            new ThreadContext(settings),
            settings,
            MeterRegistry.NOOP,
            (s, allocatedProcessors) -> Map.of(),
            new FixedExecutorBuilder(Settings.EMPTY, ThreadPool.Names.SEARCH, numThreads, 1024, "", EsExecutors.TaskTrackingConfig.DEFAULT),
            // This pool is built without the default executors, so it has no generic one of its own, which the cluster service runs on.
            new FixedExecutorBuilder(Settings.EMPTY, ThreadPool.Names.GENERIC, numThreads, 1024, "", EsExecutors.TaskTrackingConfig.DEFAULT)
        );
        executor = threadPool.executor(ThreadPool.Names.SEARCH);
        clusterService = ClusterServiceUtils.createClusterService(threadPool);
        stateVersion.set(clusterService.state().version());
        replicaSelectionStats = new ReplicaSelectionStats(
            new ResponseCollectorService(clusterService),
            EsExecutors.DIRECT_EXECUTOR_SERVICE
        );
    }

    @After
    public void shutdownThreadPool() {
        clusterService.close();
        terminate(threadPool);
    }

    public void testEmpty() {
        var future = sendRequests(
            randomBoolean(),
            -1,
            List.of(),
            (node, shardIds, aliasFilters, listener) -> fail("expect no data-node request is sent")
        );
        var resp = safeGet(future);
        assertThat(resp.totalShards, equalTo(0));
    }

    public void testOnePass() {
        var targetShards = List.of(
            targetShard(shard1, node1),
            targetShard(shard2, node2, node4),
            targetShard(shard3, node1, node2),
            targetShard(shard4, node2, node3)
        );
        Queue<NodeRequest> sent = ConcurrentCollections.newQueue();
        var future = sendRequests(randomBoolean(), -1, targetShards, (node, shards, aliasFilters, listener) -> {
            sent.add(nodeRequest(node, shards));
            runWithDelay(() -> listener.onResponse(new DataNodeComputeResponse(DriverCompletionInfo.EMPTY, Map.of())));
        });
        safeGet(future);
        assertThat(sent.size(), equalTo(2));
        assertThat(sent, containsInAnyOrder(nodeRequest(node1, shard1, shard3), nodeRequest(node2, shard2, shard4)));
    }

    /**
     * Each response feeds the load that its node reported into the statistics that rank the copies for later queries. A request
     * counts as in flight from its sending to its completion, whether it succeeds or fails.
     */
    public void testFeedsReplicaSelectionStats() {
        var targetShards = List.of(targetShard(shard1, node1), targetShard(shard2, node2), targetShard(shard3, node3));
        Map<String, Map<String, Long>> pendingWhenSent = ConcurrentCollections.newConcurrentMap();
        var future = sendRequests(true, -1, targetShards, (node, shards, aliasFilters, listener) -> {
            pendingWhenSent.put(node.getId(), replicaSelectionStats.pendingRequests());
            var response = new DataNodeComputeResponse(DriverCompletionInfo.EMPTY, Map.of());
            if (node.equals(node1)) {
                runWithDelay(() -> listener.onResponse(response.withNodeLoad(3, 5_000_000)));
            } else if (node.equals(node2)) {
                // a node of an older version reports no load
                runWithDelay(() -> listener.onResponse(response));
            } else {
                runWithDelay(() -> listener.onFailure(new IOException("test request level failure"), true));
            }
        });
        var response = safeGet(future);
        assertThat(response.failedShards, equalTo(1));
        for (DiscoveryNode node : List.of(node1, node2, node3)) {
            assertThat(pendingWhenSent.get(node.getId()).get(node.getId()), equalTo(1L));
        }
        assertThat(replicaSelectionStats.pendingRequests(), equalTo(Map.of()));
        var stats = replicaSelectionStats.collector().getAllNodeStatistics();
        assertThat(stats.keySet(), equalTo(Set.of(node1.getId())));
        assertThat(stats.get(node1.getId()).queueSize, equalTo(3));
        assertThat(stats.get(node1.getId()).serviceTime, equalTo(5_000_000.0));
    }

    public void testMissingShards() {
        {
            var targetShards = List.of(targetShard(shard1, node1), targetShard(shard3), targetShard(shard4, node2, node3));
            var future = sendRequests(false, -1, targetShards, (node, shardIds, aliasFilters, listener) -> {
                fail("expect no data-node request is sent when target shards are missing");
            });
            expectThrows(NoShardAvailableActionException.class, containsString("no shard copies found"), future::actionGet);
        }
        {
            var targetShards = List.of(targetShard(shard1, node1), targetShard(shard3), targetShard(shard4, node2, node3));
            var future = sendRequests(true, -1, targetShards, (node, shardIds, aliasFilters, listener) -> {
                assertThat(shard3, not(in(shardIds)));
                runWithDelay(() -> listener.onResponse(new DataNodeComputeResponse(DriverCompletionInfo.EMPTY, Map.of())));
            });
            ComputeResponse resp = safeGet(future);
            assertThat(resp.totalShards, equalTo(3));
            assertThat(resp.failedShards, equalTo(1));
            assertThat(resp.successfulShards, equalTo(2));
            assertThat(resp.failures, not(empty()));
            assertNotNull(resp.failures.get(0).shard());
            assertThat(resp.failures.get(0).shard().getShardId(), equalTo(shard3.shardId()));
            assertThat(resp.failures.get(0).reason(), containsString("no shard copies found"));
        }
    }

    public void testRetryThenSuccess() {
        var targetShards = List.of(
            targetShard(shard1, node1),
            targetShard(shard2, node4, node2),
            targetShard(shard3, node2, node3),
            targetShard(shard4, node2, node3),
            targetShard(shard5, node1, node3, node2)
        );
        Queue<NodeRequest> sent = ConcurrentCollections.newQueue();
        var future = sendRequests(randomBoolean(), -1, targetShards, (node, shardIds, aliasFilters, listener) -> {
            sent.add(nodeRequest(node, shardIds));
            Map<ShardId, Exception> failures = new HashMap<>();
            if (node.equals(node1) && shardIds.contains(shard5)) {
                failures.put(shard5.shardId(), new IOException("test"));
            }
            if (node.equals(node4) && shardIds.contains(shard2)) {
                failures.put(shard2.shardId(), new IOException("test"));
            }
            runWithDelay(() -> listener.onResponse(new DataNodeComputeResponse(DriverCompletionInfo.EMPTY, failures)));
        });
        try {
            future.actionGet(1, TimeUnit.MINUTES);
        } catch (Exception e) {
            throw new AssertionError(e);
        }
        assertThat(sent, hasSize(5));
        assertThat(
            take(sent, 3),
            containsInAnyOrder(nodeRequest(node1, shard1, shard5), nodeRequest(node4, shard2), nodeRequest(node2, shard3, shard4))
        );
        assertThat(take(sent, 2), containsInAnyOrder(nodeRequest(node2, shard2), nodeRequest(node3, shard5)));
    }

    public void testRetryButFail() {
        var targetShards = List.of(
            targetShard(shard1, node1),
            targetShard(shard2, node4, node2),
            targetShard(shard3, node2, node3),
            targetShard(shard4, node2, node3),
            targetShard(shard5, node1, node3, node2)
        );
        Queue<NodeRequest> sent = ConcurrentCollections.newQueue();
        var future = sendRequests(false, -1, targetShards, (node, shardIds, aliasFilters, listener) -> {
            sent.add(nodeRequest(node, shardIds));
            Map<ShardId, Exception> failures = new HashMap<>();
            if (shardIds.contains(shard5)) {
                failures.put(shard5.shardId(), new IOException("test failure for shard5"));
            }
            runWithDelay(() -> listener.onResponse(new DataNodeComputeResponse(DriverCompletionInfo.EMPTY, failures)));
        });
        var error = expectThrows(Exception.class, future::actionGet);
        assertNotNull(ExceptionsHelper.unwrap(error, IOException.class));
        // {node-1, node-2, node-4}, {node-3}, {node-2}
        assertThat(sent.size(), equalTo(5));
        assertThat(
            take(sent, 3),
            containsInAnyOrder(nodeRequest(node1, shard1, shard5), nodeRequest(node2, shard3, shard4), nodeRequest(node4, shard2))
        );
        assertThat(take(sent, 1), containsInAnyOrder(nodeRequest(node3, shard5)));
        assertThat(take(sent, 1), containsInAnyOrder(nodeRequest(node2, shard5)));
    }

    public void testDoNotRetryOnRequestLevelFailure() {
        var targetShards = List.of(targetShard(shard1, node1), targetShard(shard2, node2), targetShard(shard3, node1));
        Queue<NodeRequest> sent = ConcurrentCollections.newQueue();
        AtomicBoolean failed = new AtomicBoolean();
        var future = sendRequests(false, -1, targetShards, (node, shardIds, aliasFilters, listener) -> {
            sent.add(nodeRequest(node, shardIds));
            if (node1.equals(node) && failed.compareAndSet(false, true)) {
                runWithDelay(() -> listener.onFailure(new IOException("test request level failure"), true));
            } else {
                runWithDelay(() -> listener.onResponse(new DataNodeComputeResponse(DriverCompletionInfo.EMPTY, Map.of())));
            }
        });
        Exception exception = expectThrows(Exception.class, future::actionGet);
        assertNotNull(ExceptionsHelper.unwrap(exception, IOException.class));
        // one round: {node-1, node-2}
        assertThat(sent.size(), equalTo(2));
        assertThat(sent, containsInAnyOrder(nodeRequest(node1, shard1, shard3), nodeRequest(node2, shard2)));
    }

    public void testAllowPartialResults() {
        var targetShards = List.of(targetShard(shard1, node1), targetShard(shard2, node2), targetShard(shard3, node1, node2));
        Queue<NodeRequest> sent = ConcurrentCollections.newQueue();
        AtomicBoolean failed = new AtomicBoolean();
        var future = sendRequests(true, -1, targetShards, (node, shardIds, aliasFilters, listener) -> {
            sent.add(nodeRequest(node, shardIds));
            if (node1.equals(node) && failed.compareAndSet(false, true)) {
                runWithDelay(() -> listener.onFailure(new IOException("test request level failure"), true));
            } else {
                runWithDelay(() -> listener.onResponse(new DataNodeComputeResponse(DriverCompletionInfo.EMPTY, Map.of())));
            }
        });
        var response = safeGet(future);
        assertThat(response.totalShards, equalTo(3));
        assertThat(response.failedShards, equalTo(2));
        assertThat(response.successfulShards, equalTo(1));
        // one round: {node-1, node-2}
        assertThat(sent.size(), equalTo(2));
        assertThat(sent, containsInAnyOrder(nodeRequest(node1, shard1, shard3), nodeRequest(node2, shard2)));
    }

    public void testNonFatalErrorIsRetriedOnAnotherShard() {
        var targetShards = List.of(targetShard(shard1, node1, node2));
        var sent = ConcurrentCollections.<NodeRequest>newQueue();
        var response = safeGet(sendRequests(false, -1, targetShards, (node, shardIds, aliasFilters, listener) -> {
            sent.add(nodeRequest(node, shardIds));
            if (Objects.equals(node1, node)) {
                runWithDelay(() -> listener.onFailure(new RuntimeException("test request level non fatal failure"), false));
            } else {
                runWithDelay(() -> listener.onResponse(new DataNodeComputeResponse(DriverCompletionInfo.EMPTY, Map.of())));
            }
        }));
        assertThat(response.totalShards, equalTo(1));
        assertThat(response.successfulShards, equalTo(1));
        assertThat(response.failedShards, equalTo(0));
        assertThat(sent.size(), equalTo(2));
    }

    /**
     * A request that failed adds its peak memory to the query, but not its documents: its shard is retried on another node, which
     * counts them.
     */
    public void testFailedRequestAddsOnlyItsPeakMemory() {
        var targetShards = List.of(targetShard(shard1, node1, node2));
        var threadContext = threadPool.getThreadContext();
        var response = safeGet(sendRequests(false, -1, targetShards, (node, shardIds, aliasFilters, listener) -> {
            if (Objects.equals(node1, node)) {
                runWithDelay(() -> {
                    ActionListener<DataNodeComputeResponse> failing = DataNodeComputeHandler.reportingFailedPeakMemory(
                        threadContext,
                        listener,
                        ActionListener.wrap(listener::onResponse, e -> listener.onFailure(e, false))
                    );
                    FailedComputeUsageHeader.write(threadContext, usage(3, 100));
                    failing.onFailure(new RuntimeException("test request level non fatal failure"));
                    assertThat("the usage doesn't reach the client", threadContext.getResponseHeaders(), anEmptyMap());
                });
            } else {
                runWithDelay(() -> listener.onResponse(new DataNodeComputeResponse(usage(5, 10), Map.of())));
            }
        }));
        assertThat(response.successfulShards, equalTo(1));
        assertThat(response.getCompletionInfo().documentsFound(), equalTo(5L));
        assertThat(response.getCompletionInfo().peakMemoryBytes(), equalTo(100L));
    }

    private static DriverCompletionInfo usage(long documentsFound, long peakMemoryBytes) {
        return new DriverCompletionInfo(
            documentsFound,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            SearchLoadMetrics.EMPTY,
            peakMemoryBytes,
            List.of(),
            List.of(),
            Map.of(),
            false,
            false,
            Set.of()
        );
    }

    public void testNonFatalFailedOnAllNodes() {
        var targetShards = List.of(targetShard(shard1, node1, node2));
        var sent = ConcurrentCollections.<NodeRequest>newQueue();
        var future = sendRequests(false, -1, targetShards, (node, shardIds, aliasFilters, listener) -> {
            sent.add(nodeRequest(node, shardIds));
            runWithDelay(() -> listener.onFailure(new RuntimeException("test request level non fatal failure"), false));
        });
        expectThrows(RuntimeException.class, equalTo("test request level non fatal failure"), future::actionGet);
        assertThat(sent.size(), equalTo(2));
    }

    public void testDoNotRetryCircuitBreakerException() {
        var targetShards = List.of(targetShard(shard1, node1, node2));
        var sent = ConcurrentCollections.<NodeRequest>newQueue();
        var future = sendRequests(false, -1, targetShards, (node, shardIds, aliasFilters, listener) -> {
            sent.add(nodeRequest(node, shardIds));
            runWithDelay(() -> listener.onFailure(new CircuitBreakingException("cbe", randomFrom(Durability.values())), false));
        });
        expectThrows(CircuitBreakingException.class, equalTo("cbe"), future::actionGet);
        assertThat(sent.size(), equalTo(1));
    }

    /**
     * A request that failed does not take back what the requests that succeeded did: the failure carries no completion info, so the
     * usage is reported to the consumer given to the sender, which is how the query is metered with it.
     */
    public void testSuccessfulWorkerUsageSurvivesSiblingFailure() {
        var targetShards = List.of(targetShard(shard1, node1), targetShard(shard2, node2));
        long cpuNanos = between(1, 1_000_000);
        DriverCompletionInfo succeeded = new DriverCompletionInfo(
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            cpuNanos,
            0,
            SearchLoadMetrics.EMPTY,
            0L,
            List.of(),
            List.of(),
            Map.of(),
            false,
            false,
            Set.of()
        );
        // the sibling fails after the worker that succeeded has answered, whichever of them is asked first
        CompletableFuture<Void> workerAnswered = new CompletableFuture<>();
        AtomicReference<DriverCompletionInfo> reported = new AtomicReference<>();
        var future = sendRequests(
            false,
            -1,
            targetShards,
            shardIds -> { throw new AssertionError("No shard resolution is expected here"); },
            (node, shardIds, aliasFilters, listener) -> {
                if (node1.equals(node)) {
                    runWithDelay(() -> {
                        listener.onResponse(new DataNodeComputeResponse(succeeded, Map.of()));
                        workerAnswered.complete(null);
                    });
                } else {
                    workerAnswered.thenRun(
                        () -> listener.onFailure(new CircuitBreakingException("cbe", randomFrom(Durability.values())), false)
                    );
                }
            },
            usage -> assertTrue("reported once", reported.compareAndSet(null, usage))
        );
        expectThrows(CircuitBreakingException.class, equalTo("cbe"), future::actionGet);
        assertNotNull("the usage is reported", reported.get());
        assertThat(reported.get().cpuNanos(), equalTo(cpuNanos));
    }

    public void testLimitConcurrentNodes() {
        final int shards = 10;
        var targetShards = new ArrayList<DataNodeRequestSender.TargetShard>(shards);
        for (int i = 0; i < shards; i++) {
            targetShards.add(
                targetShard(
                    new DataNodeRequest.Shard(new ShardId("index", "n/a", i), SplitShardCountSummary.UNSET),
                    DiscoveryNodeUtils.builder("node-" + i).roles(Set.of(DATA_HOT_NODE_ROLE)).build()
                )
            );
        }

        // this will force requests to pile up
        boolean forceConcurrent = randomBoolean();

        var concurrency = randomIntBetween(1, 2);
        AtomicInteger maxConcurrentRequests = new AtomicInteger(0);
        AtomicInteger concurrentRequests = new AtomicInteger(0);
        var sent = ConcurrentCollections.<NodeRequest>newQueue();
        var response = safeGet(sendRequests(randomBoolean(), concurrency, targetShards, (node, shardIds, aliasFilters, listener) -> {
            concurrentRequests.incrementAndGet();

            while (true) {
                var priorMax = maxConcurrentRequests.get();
                var newMax = Math.max(priorMax, concurrentRequests.get());
                if (newMax <= priorMax || maxConcurrentRequests.compareAndSet(priorMax, newMax)) {
                    break;
                }
            }

            sent.add(nodeRequest(node, shardIds));
            runWithDelay(() -> {
                if (forceConcurrent) {
                    int maxRetries = 0;
                    // This forces the requests to pile up to test the concurrency limit is respected
                    while (maxConcurrentRequests.get() < concurrency && maxRetries++ < 100) {
                        try {
                            Thread.sleep(100);
                        } catch (InterruptedException e) {
                            throw new RuntimeException(e);
                        }
                    }
                }
                concurrentRequests.decrementAndGet();
                listener.onResponse(new DataNodeComputeResponse(DriverCompletionInfo.EMPTY, Map.of()));
            });
        }));
        assertThat(sent.size(), equalTo(shards));
        if (forceConcurrent) {
            // Since we forced the concurrency, we should hit the exact concurrency limit here
            assertThat(maxConcurrentRequests.get(), equalTo(concurrency));
        } else {
            // Since the requests are not forced to run concurrently, we might not hit the concurrency limit
            // But we never have to exceed it
            assertThat(maxConcurrentRequests.get(), is(lessThanOrEqualTo(concurrency)));
        }
        assertThat(response.totalShards, equalTo(shards));
        assertThat(response.successfulShards, equalTo(shards));
        assertThat(response.failedShards, equalTo(0));
    }

    public void testSkipNodes() {
        var targetShards = List.of(
            targetShard(shard1, node1),
            targetShard(shard2, node2),
            targetShard(shard3, node3),
            targetShard(shard4, node4),
            targetShard(shard5, node5)
        );

        AtomicInteger processed = new AtomicInteger(0);
        var response = safeGet(sendRequests(randomBoolean(), 1, targetShards, (node, shardIds, aliasFilters, listener) -> {
            runWithDelay(() -> {
                if (processed.incrementAndGet() == 1) {
                    listener.onResponse(new DataNodeComputeResponse(DriverCompletionInfo.EMPTY, Map.of()));
                } else {
                    listener.onSkip();
                }
            });
        }));
        assertThat(response.totalShards, equalTo(5));
        assertThat(response.successfulShards, equalTo(1));
        assertThat(response.skippedShards, equalTo(4));
        assertThat(response.failedShards, equalTo(0));
    }

    public void testSkipRemovesPriorNonFatalErrors() {
        var targetShards = List.of(targetShard(shard1, node1, node2), targetShard(shard2, node3));

        var sent = ConcurrentCollections.<NodeRequest>newQueue();
        var response = safeGet(sendRequests(randomBoolean(), 1, targetShards, (node, shardIds, aliasFilters, listener) -> {
            sent.add(nodeRequest(node, shardIds));
            runWithDelay(() -> {
                if (Objects.equals(node.getId(), node1.getId()) && shardIds.equals(List.of(shard1))) {
                    listener.onFailure(new RuntimeException("test request level non fatal failure"), false);
                } else if (Objects.equals(node.getId(), node3.getId()) && shardIds.equals(List.of(shard2))) {
                    listener.onResponse(new DataNodeComputeResponse(DriverCompletionInfo.EMPTY, Map.of()));
                } else if (Objects.equals(node.getId(), node2.getId()) && shardIds.equals(List.of(shard1))) {
                    listener.onSkip();
                }
            });
        }));
        assertThat(sent.size(), equalTo(3));
        assertThat(response.totalShards, equalTo(2));
        assertThat(response.successfulShards, equalTo(1));
        assertThat(response.skippedShards, equalTo(1));
        assertThat(response.failedShards, equalTo(0));
    }

    public void testQueryHotShardsFirst() {
        var warnNode = DiscoveryNodeUtils.builder("node-2").roles(Set.of(DATA_WARM_NODE_ROLE)).build();
        var coldNode = DiscoveryNodeUtils.builder("node-3").roles(Set.of(DATA_COLD_NODE_ROLE)).build();
        var frozenNode = DiscoveryNodeUtils.builder("node-4").roles(Set.of(DATA_FROZEN_NODE_ROLE)).build();
        var targetShards = shuffledList(
            List.of(
                targetShard(shard1, node1),
                targetShard(shard2, warnNode),
                targetShard(shard3, coldNode),
                targetShard(shard4, frozenNode)
            )
        );
        var sent = ConcurrentCollections.<NodeRequest>newQueue();
        safeGet(sendRequests(randomBoolean(), -1, targetShards, (node, shardIds, aliasFilters, listener) -> {
            sent.add(nodeRequest(node, shardIds));
            runWithDelay(() -> listener.onResponse(new DataNodeComputeResponse(DriverCompletionInfo.EMPTY, Map.of())));
        }));
        assertThat(
            sent,
            contains(
                nodeRequest(node1, shard1),
                nodeRequest(warnNode, shard2),
                nodeRequest(coldNode, shard3),
                nodeRequest(frozenNode, shard4)
            )
        );
    }

    public void testQueryHotShardsFirstWhenIlmMovesShard() {
        var warmNode2 = DiscoveryNodeUtils.builder("node-2").roles(Set.of(DATA_WARM_NODE_ROLE)).build();
        var targetShards = shuffledList(
            List.of(targetShard(shard1, node1), targetShard(shard2, shuffledList(List.of(node2, warmNode2)).toArray(DiscoveryNode[]::new)))
        );
        var sent = ConcurrentCollections.<NodeRequest>newQueue();
        safeGet(sendRequests(randomBoolean(), -1, targetShards, (node, shardIds, aliasFilters, listener) -> {
            sent.add(nodeRequest(node, shardIds));
            runWithDelay(() -> listener.onResponse(new DataNodeComputeResponse(DriverCompletionInfo.EMPTY, Map.of())));
        }));
        assertThat(take(sent, 1), contains(nodeRequest(node1, shard1)));
        assertThat(take(sent, 1), anyOf(contains(nodeRequest(node2, shard2)), contains(nodeRequest(warmNode2, shard2))));
    }

    public void testRetryMovedShard() {
        var attempt = new AtomicInteger(0);
        var response = safeGet(
            sendRequests(randomBoolean(), -1, List.of(targetShard(shard1, node1)), shardIds -> switch (attempt.incrementAndGet()) {
                case 1 -> Map.of(shard1.shardId(), List.of(node2));
                case 2 -> Map.of(shard1.shardId(), List.of(node3));
                default -> Map.of(shard1.shardId(), List.of(node4));
            },
                (node, shardIds, aliasFilters, listener) -> runWithDelay(
                    () -> listener.onResponse(
                        Objects.equals(node, node4)
                            ? new DataNodeComputeResponse(DriverCompletionInfo.EMPTY, Map.of())
                            : new DataNodeComputeResponse(
                                DriverCompletionInfo.EMPTY,
                                Map.of(shard1.shardId(), new ShardNotFoundException(shard1.shardId()))
                            )
                    )
                )
            )
        );
        assertThat(response.totalShards, equalTo(1));
        assertThat(response.successfulShards, equalTo(1));
        assertThat(response.skippedShards, equalTo(0));
        assertThat(response.failedShards, equalTo(0));
        assertThat(attempt.get(), equalTo(3));
    }

    public void testRetryMultipleMovedShards() {
        var attempt = new AtomicInteger(0);
        var response = safeGet(
            sendRequests(
                randomBoolean(),
                -1,
                List.of(targetShard(shard1, node1), targetShard(shard2, node2), targetShard(shard3, node3)),
                shardIds -> shardIds.stream().collect(toMap(Function.identity(), shardId -> List.of(randomFrom(node1, node2, node3)))),
                (node, shards, aliasFilters, listener) -> runWithDelay(
                    () -> listener.onResponse(
                        attempt.incrementAndGet() <= 6
                            ? new DataNodeComputeResponse(
                                DriverCompletionInfo.EMPTY,
                                shards.stream()
                                    .map(DataNodeRequest.Shard::shardId)
                                    .collect(toMap(Function.identity(), ShardNotFoundException::new))
                            )
                            : new DataNodeComputeResponse(DriverCompletionInfo.EMPTY, Map.of())
                    )
                )
            )
        );
        assertThat(response.totalShards, equalTo(3));
        assertThat(response.successfulShards, equalTo(3));
        assertThat(response.skippedShards, equalTo(0));
        assertThat(response.failedShards, equalTo(0));
    }

    public void testDoesNotRetryMovedShardIndefinitely() {
        var attempt = new AtomicInteger(0);
        var response = safeGet(sendRequests(true, -1, List.of(targetShard(shard1, node1)), shardIds -> {
            attempt.incrementAndGet();
            return Map.of(shard1.shardId(), List.of(node2));
        },
            (node, shardIds, aliasFilters, listener) -> runWithDelay(
                () -> listener.onResponse(
                    new DataNodeComputeResponse(
                        DriverCompletionInfo.EMPTY,
                        Map.of(shard1.shardId(), new ShardNotFoundException(shard1.shardId()))
                    )
                )
            )
        ));
        assertThat(response.totalShards, equalTo(1));
        assertThat(response.successfulShards, equalTo(0));
        assertThat(response.skippedShards, equalTo(0));
        assertThat(response.failedShards, equalTo(1));
        assertThat(attempt.get(), equalTo(10));
    }

    public void testRetryOnlyMovedShards() {
        var attempt = new AtomicInteger(0);
        var resolvedShards = Collections.synchronizedSet(new HashSet<>());
        var response = safeGet(
            sendRequests(randomBoolean(), -1, List.of(targetShard(shard1, node1, node3), targetShard(shard2, node2)), shardIds -> {
                attempt.incrementAndGet();
                resolvedShards.addAll(shardIds);
                return Map.of(shard2.shardId(), List.of(node4));
            }, (node, shardIds, aliasFilters, listener) -> runWithDelay(() -> {
                if (Objects.equals(node, node1)) {
                    // search is going to be retried from replica on node3 without shard resolution
                    listener.onResponse(
                        new DataNodeComputeResponse(
                            DriverCompletionInfo.EMPTY,
                            Map.of(shard1.shardId(), new ShardNotFoundException(shard1.shardId()))
                        )
                    );
                } else if (Objects.equals(node, node2)) {
                    // search is going to be retried after resolving new shard node since there are no replicas
                    listener.onResponse(
                        new DataNodeComputeResponse(
                            DriverCompletionInfo.EMPTY,
                            Map.of(shard2.shardId(), new ShardNotFoundException(shard2.shardId()))
                        )
                    );
                } else {
                    listener.onResponse(new DataNodeComputeResponse(DriverCompletionInfo.EMPTY, Map.of()));
                }
            }))
        );
        assertThat(response.totalShards, equalTo(2));
        assertThat(response.successfulShards, equalTo(2));
        assertThat(response.skippedShards, equalTo(0));
        assertThat(response.failedShards, equalTo(0));
        assertThat(attempt.get(), equalTo(1));
        assertThat("Must retry only affected shards", resolvedShards, contains(shard2.shardId()));
    }

    public void testRetryUnassignedShardWithoutPartialResults() {
        var attempt = new AtomicInteger(0);
        var future = sendRequests(false, -1, List.of(targetShard(shard1, node1), targetShard(shard2, node2)), shardIds -> {
            attempt.incrementAndGet();
            return Map.of(shard1.shardId(), List.of());
        },
            (node, shardIds, aliasFilters, listener) -> runWithDelay(
                () -> listener.onResponse(
                    Objects.equals(shardIds, List.of(shard2))
                        ? new DataNodeComputeResponse(DriverCompletionInfo.EMPTY, Map.of())
                        : new DataNodeComputeResponse(
                            DriverCompletionInfo.EMPTY,
                            Map.of(shard1.shardId(), new ShardNotFoundException(shard1.shardId()))
                        )
                )
            )

        );
        expectThrows(NoShardAvailableActionException.class, containsString("no such shard"), future::actionGet);
        assertThat(attempt.get(), equalTo(1));
    }

    public void testRetryUnassignedShardWithPartialResults() {
        var attempt = new AtomicInteger(0);
        var response = safeGet(sendRequests(true, -1, List.of(targetShard(shard1, node1), targetShard(shard2, node2)), shardIds -> {
            attempt.incrementAndGet();
            return Map.of(shard1.shardId(), List.of());
        },
            (node, shardIds, aliasFilters, listener) -> runWithDelay(
                () -> listener.onResponse(
                    Objects.equals(shardIds, List.of(shard2))
                        ? new DataNodeComputeResponse(DriverCompletionInfo.EMPTY, Map.of())
                        : new DataNodeComputeResponse(
                            DriverCompletionInfo.EMPTY,
                            Map.of(shard1.shardId(), new ShardNotFoundException(shard1.shardId()))
                        )
                )
            )
        ));
        assertThat(response.totalShards, equalTo(2));
        assertThat(response.successfulShards, equalTo(1));
        assertThat(response.skippedShards, equalTo(0));
        assertThat(response.failedShards, equalTo(1));
        assertThat(attempt.get(), equalTo(1));
    }

    public void testNodeFailureClassification() {
        assertThat(
            DataNodeRequestSender.classifyNodeFailure(new NodeDisconnectedException(node1, ComputeService.DATA_ACTION_NAME)),
            equalTo(NodeFailure.UNREACHABLE)
        );
        assertThat(
            DataNodeRequestSender.classifyNodeFailure(new NodeNotConnectedException(node1, "not connected")),
            equalTo(NodeFailure.UNREACHABLE)
        );
        assertThat(
            DataNodeRequestSender.classifyNodeFailure(
                new SendRequestTransportException(node1, "action", new NodeNotConnectedException(node1, "not connected"))
            ),
            equalTo(NodeFailure.UNREACHABLE)
        );
        assertThat(
            "a coordinator that is closing itself says nothing about the target",
            DataNodeRequestSender.classifyNodeFailure(localNodeClosed(node1)),
            equalTo(NodeFailure.OTHER)
        );
        assertThat(
            "a failure that the target sends back as it closes says nothing about whether it can be reached",
            DataNodeRequestSender.classifyNodeFailure(new RemoteTransportException("remote", new NodeClosedException(node1))),
            equalTo(NodeFailure.OTHER)
        );
        assertThat(
            "a connection failure of the target to another node",
            DataNodeRequestSender.classifyNodeFailure(
                new RemoteTransportException("remote", new NodeDisconnectedException(node2, ComputeService.DATA_ACTION_NAME))
            ),
            equalTo(NodeFailure.OTHER)
        );
        assertThat(
            DataNodeRequestSender.classifyNodeFailure(new RemoteTransportException("remote", new IOException("io"))),
            equalTo(NodeFailure.OTHER)
        );
        assertThat(DataNodeRequestSender.classifyNodeFailure(new IOException("io")), equalTo(NodeFailure.OTHER));
    }

    /**
     * A lost connection leaves the node out only for the shard that lost it: another one may be resolved onto that node, since the
     * loss may have been transient.
     */
    public void testUnreachableNodeIsLeftOutOnlyForItsShard() {
        Exception lostConnection = new NodeDisconnectedException(node1, ComputeService.DATA_ACTION_NAME);
        var resolved = ConcurrentCollections.<Set<ShardId>>newQueue();
        var sent = ConcurrentCollections.<NodeRequest>newQueue();
        var node1Attempts = new AtomicInteger();
        // shard2 is only resolved again once shard1 has been retried, so node1 has failed by then
        var shard1Retried = new SubscribableListener<Void>();
        var future = sendRequests(true, -1, List.of(targetShard(shard1, node1), targetShard(shard2, node2)), shardIds -> {
            resolved.add(Set.copyOf(shardIds));
            // the routing places both shards on node1, alone for shard2
            return shardIds.contains(shard1.shardId())
                ? Map.of(shard1.shardId(), List.of(node1, node3))
                : Map.of(shard2.shardId(), List.of(node1));
        }, (node, shardIds, aliasFilters, listener) -> {
            sent.add(nodeRequest(node, shardIds));
            if (node.equals(node2)) {
                shard1Retried.addListener(
                    ActionListener.running(
                        () -> runWithDelay(
                            () -> listener.onResponse(
                                new DataNodeComputeResponse(
                                    DriverCompletionInfo.EMPTY,
                                    Map.of(shard2.shardId(), new ShardNotFoundException(shard2.shardId()))
                                )
                            )
                        )
                    )
                );
            } else if (node.equals(node1) && node1Attempts.incrementAndGet() == 1) {
                runWithDelay(() -> listener.onFailure(lostConnection, false));
            } else {
                if (shardIds.contains(shard1)) {
                    shard1Retried.onResponse(null);
                }
                runWithDelay(() -> listener.onResponse(new DataNodeComputeResponse(DriverCompletionInfo.EMPTY, Map.of())));
            }
        });
        var response = safeGet(future);
        assertThat(resolved, contains(Set.of(shard1.shardId()), Set.of(shard2.shardId())));
        assertThat(response.totalShards, equalTo(2));
        assertThat(
            "shard1 does not go back to the node that failed it, and shard2 goes to the node that was unreachable for shard1",
            sent,
            containsInAnyOrder(
                nodeRequest(node1, shard1),
                nodeRequest(node2, shard2),
                nodeRequest(node3, shard1),
                nodeRequest(node1, shard2)
            )
        );
        assertThat(response.successfulShards, equalTo(2));
        assertThat(response.failedShards, equalTo(0));
    }

    /**
     * The failure of a compute comes out of a {@code ComputeListener} without its transport wrapper, so it cannot be classified any
     * more: a connection failure that the data node ran into itself would look like a lost connection to that node. The caller says
     * what the request's failure meant, and here it meant nothing about the node, so the shard is not resolved again.
     */
    public void testUnwrappedConnectionFailureOfTheDataNodeIsNotResolvedAgain() {
        var sent = ConcurrentCollections.<NodeRequest>newQueue();
        var response = safeGet(sendRequests(true, -1, List.of(targetShard(shard1, node1)), (node, shardIds, aliasFilters, listener) -> {
            sent.add(nodeRequest(node, shardIds));
            runWithDelay(
                () -> listener.onFailure(new NodeDisconnectedException(node2, ComputeService.DATA_ACTION_NAME), false, NodeFailure.OTHER)
            );
        }));
        assertThat(response.failedShards, equalTo(1));
        assertThat(response.failures.get(0).getCause(), instanceOf(NodeDisconnectedException.class));
        assertThat(sent, contains(nodeRequest(node1, shard1)));
    }

    /**
     * A shard-level failure in a response says nothing about the node, which did answer: even a connection failure there does not make
     * the shard resolve again.
     */
    public void testConnectionFailureAsShardLevelFailureIsNotResolvedAgain() {
        var sent = ConcurrentCollections.<NodeRequest>newQueue();
        var response = safeGet(sendRequests(true, -1, List.of(targetShard(shard1, node1)), (node, shardIds, aliasFilters, listener) -> {
            sent.add(nodeRequest(node, shardIds));
            runWithDelay(
                () -> listener.onResponse(
                    new DataNodeComputeResponse(
                        DriverCompletionInfo.EMPTY,
                        Map.of(shard1.shardId(), new NodeDisconnectedException(node2, ComputeService.DATA_ACTION_NAME))
                    )
                )
            );
        }));
        assertThat(response.failedShards, equalTo(1));
        assertThat(response.failures.get(0).getCause(), instanceOf(NodeDisconnectedException.class));
        assertThat(sent, contains(nodeRequest(node1, shard1)));
    }

    /**
     * A node that cannot be reached, before any page was received, makes the shard resolve again. The node is left out of the new
     * copies, also when the routing still lists it, and before the other copy.
     */
    public void testRetryUnreachableNodeElsewhere() {
        var attempt = new AtomicInteger();
        Queue<NodeRequest> sent = ConcurrentCollections.newQueue();
        Exception lostConnection = randomLostConnection(node1);
        // the routing may still list the departing node
        boolean departingNodeListedFirst = randomBoolean();
        var response = safeGet(sendRequests(randomBoolean(), -1, List.of(targetShard(shard1, node1)), shardIds -> {
            attempt.incrementAndGet();
            return Map.of(shard1.shardId(), departingNodeListedFirst ? List.of(node1, node2) : List.of(node2, node1));
        }, (node, shardIds, aliasFilters, listener) -> {
            sent.add(nodeRequest(node, shardIds));
            if (node.equals(node1)) {
                runWithDelay(() -> listener.onFailure(lostConnection, false));
            } else {
                runWithDelay(() -> listener.onResponse(new DataNodeComputeResponse(DriverCompletionInfo.EMPTY, Map.of())));
            }
        }));
        assertThat(response.totalShards, equalTo(1));
        assertThat(response.successfulShards, equalTo(1));
        assertThat(response.failedShards, equalTo(0));
        assertThat(attempt.get(), equalTo(1));
        assertThat(sent, contains(nodeRequest(node1, shard1), nodeRequest(node2, shard1)));
    }

    /**
     * If the only copy that resolving again finds is on the node that could not be reached, the shard fails in the same pass, with
     * that original failure: nothing waits for the routing to change, and the node is not asked again.
     */
    public void testUnreachableNodeIsNotRetriedWhenItHoldsTheOnlyCopy() {
        var attempt = new AtomicInteger();
        var sentTo = ConcurrentCollections.<DiscoveryNode>newQueue();
        Exception lostConnection = randomLostConnection(node1);
        boolean allowPartialResults = randomBoolean();
        var future = sendRequests(allowPartialResults, -1, List.of(targetShard(shard1, node1), targetShard(shard2, node2)), shardIds -> {
            attempt.incrementAndGet();
            return Map.of(shard1.shardId(), List.of(node1));
        }, (node, shardIds, aliasFilters, listener) -> {
            sentTo.add(node);
            if (node.equals(node1)) {
                runWithDelay(() -> listener.onFailure(lostConnection, false));
            } else {
                runWithDelay(() -> listener.onResponse(new DataNodeComputeResponse(DriverCompletionInfo.EMPTY, Map.of())));
            }
        });
        if (allowPartialResults) {
            var response = safeGet(future);
            assertThat(response.totalShards, equalTo(2));
            assertThat(response.successfulShards, equalTo(1));
            assertThat(response.failedShards, equalTo(1));
            assertThat(response.failures, hasSize(1));
            assertThat(response.failures.get(0).getCause(), instanceOf(lostConnection.getCause().getClass()));
        } else {
            Exception e = expectThrows(Exception.class, future::actionGet);
            assertThat(e, instanceOf(lostConnection.getCause().getClass()));
        }
        assertThat(attempt.get(), equalTo(1));
        assertThat("the node is asked once", sentTo.stream().filter(node1::equals).count(), equalTo(1L));
    }

    /**
     * A node that cannot be reached while the routing still lists it does not use up the resolution attempts: the shard that failed
     * on it is not given that node again, so resolving it gives no copy and is not charged. Here a single attempt is left for a
     * shard that moved afterwards, which `main` would retry too.
     */
    public void testUnreachableNodeDoesNotSpendTheAttemptsOfOtherShards() {
        var sent = ConcurrentCollections.<NodeRequest>newQueue();
        // shard2 only fails once the failure of shard1 has been handled
        var shard1Failed = new SubscribableListener<Void>();
        var response = safeGet(sendRequests(true, -1, List.of(targetShard(shard1, node1), targetShard(shard2, node2)), 1, shardIds -> {
            var resolved = new HashMap<ShardId, List<DiscoveryNode>>();
            if (shardIds.contains(shard1.shardId())) {
                resolved.put(shard1.shardId(), List.of(node1));
            }
            if (shardIds.contains(shard2.shardId())) {
                resolved.put(shard2.shardId(), List.of(node3));
            }
            return resolved;
        }, (node, shardIds, aliasFilters, listener) -> {
            sent.add(nodeRequest(node, shardIds));
            if (node.equals(node1)) {
                runWithDelay(() -> {
                    listener.onFailure(randomLostConnection(node1), false);
                    shard1Failed.onResponse(null);
                });
            } else if (node.equals(node2)) {
                shard1Failed.addListener(ActionListener.running(() -> runWithDelay(() -> listener.onResponse(shardNotFound(shard2)))));
            } else {
                runWithDelay(() -> listener.onResponse(new DataNodeComputeResponse(DriverCompletionInfo.EMPTY, Map.of())));
            }
        }));
        assertThat(sent, containsInAnyOrder(nodeRequest(node1, shard1), nodeRequest(node2, shard2), nodeRequest(node3, shard2)));
        assertThat(response.totalShards, equalTo(2));
        assertThat(response.successfulShards, equalTo(1));
        assertThat(response.failedShards, equalTo(1));
        assertThat(response.failures.get(0).shard().getShardId(), equalTo(shard1.shardId()));
    }

    /**
     * A request that fails while it is being sent, as one to a node that is not connected does, is picked up by the loop that is
     * sending, in its next pass, and not by another loop entered from inside it. Here every resolution places the shard on yet
     * another node that cannot be reached, so its request fails in every pass: entered from inside, the loops would nest once per
     * pass. The requests of the other tests complete on another thread, so they do not get here.
     */
    public void testInlineConnectionFailureDoesNotNestTheSendLoop() {
        int passes = 1000;
        var resolutions = new AtomicInteger();
        var stackDepths = ConcurrentCollections.<Long>newQueue();
        var response = safeGet(sendRequests(randomBoolean(), -1, List.of(targetShard(shard1, node1)), -1, shardIds -> {
            int resolution = resolutions.incrementAndGet();
            DiscoveryNode node = resolution < passes ? DiscoveryNodeUtils.create("not-connected-" + resolution) : node2;
            return Map.of(shard1.shardId(), List.of(node));
        }, (node, shardIds, aliasFilters, listener) -> {
            if (node.equals(node2)) {
                runWithDelay(() -> listener.onResponse(new DataNodeComputeResponse(DriverCompletionInfo.EMPTY, Map.of())));
            } else {
                stackDepths.add(StackWalker.getInstance().walk(Stream::count));
                // on the calling thread, which is sending and holds the lock for it, as a failed getConnection does
                listener.onFailure(new NodeNotConnectedException(node, "not connected"), false);
            }
        }));
        assertThat(response.successfulShards, equalTo(1));
        assertThat(response.failedShards, equalTo(0));
        assertThat(stackDepths, hasSize(passes));
        assertThat("every request is sent from the same depth of the stack", Set.copyOf(stackDepths), hasSize(1));
    }

    /**
     * A node that may have received data of the query fails its shards for good, whatever its failure says about the node and
     * whatever is left of the resolution attempts: another copy would produce the same data again.
     */
    public void testReceivedDataFailureIsNeverResolvedAgain() {
        var sent = ConcurrentCollections.<NodeRequest>newQueue();
        NodeFailure nodeFailure = randomFrom(NodeFailure.UNREACHABLE, NodeFailure.OTHER);
        var response = safeGet(
            sendRequests(true, -1, List.of(targetShard(shard1, node1, node2)), randomFrom(-1, 0, DEFAULT_RESOLUTION_ATTEMPTS), shardIds -> {
                throw new AssertionError("no shard resolution is expected here");
            }, (node, shardIds, aliasFilters, listener) -> {
                sent.add(nodeRequest(node, shardIds));
                // either failure sends the shard to another copy, unless the node may have received data
                Exception failure = switch (nodeFailure) {
                    case UNREACHABLE -> new NodeDisconnectedException(node, ComputeService.DATA_ACTION_NAME);
                    case OTHER -> new ShardNotFoundException(shard1.shardId());
                };
                runWithDelay(() -> listener.onFailure(failure, true, nodeFailure));
            })
        );
        assertThat("the other listed copy is not asked either", sent, contains(nodeRequest(node1, shard1)));
        assertThat(response.failedShards, equalTo(1));
        Class<? extends Exception> reported = switch (nodeFailure) {
            case UNREACHABLE -> NodeDisconnectedException.class;
            // a shard that is not available is reported as that, whichever failure said so
            case OTHER -> NoShardAvailableActionException.class;
        };
        assertThat(response.failures.get(0).getCause(), instanceOf(reported));
    }

    /**
     * With partial results the failure of the data node request says about the node what any failure of a request does. Without
     * them no failure of it is read as one of the node, a lost connection included: it has cancelled the query by the time the sender
     * hears of it.
     */
    public void testDataRequestFailureClassification() {
        Exception disconnected = new NodeDisconnectedException(node1, ComputeService.DATA_ACTION_NAME);
        assertThat(DataNodeRequestSender.classifyDataRequestFailure(disconnected, true), equalTo(NodeFailure.UNREACHABLE));
        assertThat(DataNodeRequestSender.classifyDataRequestFailure(new IOException("io"), true), equalTo(NodeFailure.OTHER));
        for (Exception e : List.of(disconnected, randomLostConnection(node1), new IOException("io"))) {
            assertThat(e.toString(), DataNodeRequestSender.classifyDataRequestFailure(e, false), equalTo(NodeFailure.OTHER));
        }
    }

    /**
     * A coordinator that is closing fails its own requests with a {@link NodeClosedException}. That says nothing about the target:
     * the shard is not resolved again.
     */
    public void testLocalNodeClosedIsNotResolvedAgain() {
        var sent = ConcurrentCollections.<NodeRequest>newQueue();
        var response = safeGet(sendRequests(true, -1, List.of(targetShard(shard1, node1)), (node, shardIds, aliasFilters, listener) -> {
            sent.add(nodeRequest(node, shardIds));
            runWithDelay(() -> listener.onFailure(localNodeClosed(node), false));
        }));
        assertThat(response.failedShards, equalTo(1));
        assertThat(response.failures.get(0).getCause(), instanceOf(NodeClosedException.class));
        assertThat(sent, contains(nodeRequest(node1, shard1)));
    }

    /**
     * A shard is resolved again only if every failure seen for it allows that: a failure that does not, followed by a disconnect from
     * another copy, fails the shard with the first failure.
     */
    public void testIneligibleFailureThenDisconnectDoesNotResolveAgain() {
        var sent = ConcurrentCollections.<NodeRequest>newQueue();
        var response = safeGet(
            sendRequests(true, -1, List.of(targetShard(shard1, node1, node2)), (node, shardIds, aliasFilters, listener) -> {
                sent.add(nodeRequest(node, shardIds));
                if (node.equals(node1)) {
                    runWithDelay(() -> listener.onFailure(new IOException("not retryable elsewhere"), false));
                } else {
                    runWithDelay(() -> listener.onFailure(randomLostConnection(node), false));
                }
            })
        );
        assertThat(response.failedShards, equalTo(1));
        assertThat(response.failures.get(0).getCause(), instanceOf(IOException.class));
        assertThat(sent, contains(nodeRequest(node1, shard1), nodeRequest(node2, shard1)));
    }

    /**
     * Once pages were received from a node, its disconnect fails the shard as before, without resolving it again.
     */
    public void testDisconnectAfterPagesIsNotRetried() {
        var response = safeGet(
            sendRequests(
                true,
                -1,
                List.of(targetShard(shard1, node1)),
                (node, shardIds, aliasFilters, listener) -> runWithDelay(
                    () -> listener.onFailure(new NodeDisconnectedException(node, ComputeService.DATA_ACTION_NAME), true)
                )
            )
        );
        assertThat(response.failedShards, equalTo(1));
        assertThat(response.failures.get(0).getCause(), instanceOf(NodeDisconnectedException.class));
    }

    /**
     * A shard that was retried on another node, and fails there for good because that node disconnects after pages were received,
     * reports the failure of that node and not the one of the node it was retried from.
     */
    public void testDisconnectAfterPagesOnReplacementReportsThatFailure() {
        var sent = ConcurrentCollections.<NodeRequest>newQueue();
        boolean allowPartialResults = randomBoolean();
        // the nodes of this test have no name, so the two failures are told apart by instance
        Exception disconnected = new NodeDisconnectedException(node2, ComputeService.DATA_ACTION_NAME);
        var future = sendRequests(
            allowPartialResults,
            -1,
            List.of(targetShard(shard1, node1)),
            shardIds -> Map.of(shard1.shardId(), List.of(node2)),
            (node, shardIds, aliasFilters, listener) -> {
                sent.add(nodeRequest(node, shardIds));
                if (node.equals(node1)) {
                    runWithDelay(() -> listener.onFailure(randomLostConnection(node1), false));
                } else {
                    runWithDelay(() -> listener.onFailure(disconnected, true, NodeFailure.UNREACHABLE));
                }
            }
        );
        final Throwable reported;
        if (allowPartialResults) {
            var response = safeGet(future);
            assertThat(response.failedShards, equalTo(1));
            assertThat(response.failures, hasSize(1));
            reported = response.failures.get(0).getCause();
        } else {
            reported = expectThrows(Exception.class, future::actionGet);
        }
        assertThat(reported, sameInstance(disconnected));
        assertThat(sent, contains(nodeRequest(node1, shard1), nodeRequest(node2, shard1)));
    }

    /**
     * A query that is cancelled before the lost connection to its data node arrives does not resolve the shard again: nothing is
     * started on another node for the cancellation to stop.
     */
    public void testCancelledQueryIsNotResolvedAgain() {
        var resolutions = new AtomicInteger();
        var sent = ConcurrentCollections.<NodeRequest>newQueue();
        CancellableTask task = newTask();
        Exception lostConnection = randomLostConnection(node1);
        boolean allowPartialResults = randomBoolean();
        PlainActionFuture<ComputeResponse> future = setup(List.of(targetShard(shard1, node1)), (node, shardIds, aliasFilters, listener) -> {
            sent.add(nodeRequest(node, shardIds));
            if (node.equals(node1)) {
                runWithDelay(() -> {
                    TaskCancelHelper.cancel(task, "test");
                    listener.onFailure(lostConnection, false);
                });
            } else {
                runWithDelay(() -> listener.onResponse(new DataNodeComputeResponse(DriverCompletionInfo.EMPTY, Map.of())));
            }
        }).task(task).allowPartialResults(allowPartialResults).resolver(shardIds -> {
            resolutions.incrementAndGet();
            return Map.of(shard1.shardId(), List.of(node2));
        }).start();
        if (allowPartialResults) {
            var response = safeGet(future);
            assertThat(response.failedShards, equalTo(1));
            assertThat(response.failures.get(0).getCause(), instanceOf(lostConnection.getCause().getClass()));
        } else {
            Exception e = expectThrows(Exception.class, future::actionGet);
            assertThat(e, instanceOf(lostConnection.getCause().getClass()));
        }
        assertThat("the shard is not resolved again", resolutions.get(), equalTo(0));
        assertThat(sent, contains(nodeRequest(node1, shard1)));
    }

    /**
     * A sender that spends its resolution attempts is counted once, however many of its shards fail for it afterwards.
     */
    public void testExhaustedAttemptsAreCountedOncePerSender() {
        var registry = new RecordingMeterRegistry();
        var response = safeGet(
            sendRequestsRecording(
                registry,
                1,
                newTask(),
                List.of(targetShard(shard1, node1), targetShard(shard2, node2)),
                shardIds -> Map.of(shard1.shardId(), List.of(node3), shard2.shardId(), List.of(node4)),
                allShardsNotFound()
            )
        );
        assertThat(response.failedShards, equalTo(2));
        assertThat(attemptsExhausted(registry), equalTo(1L));
    }

    /**
     * A sender with no resolution attempts is counted at its first stranded shard, without resolving it again, and only once.
     */
    public void testZeroAttemptsAreCountedOnFirstStrandedShard() {
        var registry = new RecordingMeterRegistry();
        var response = safeGet(
            sendRequestsRecording(registry, 0, newTask(), List.of(targetShard(shard1, node1), targetShard(shard2, node2)), shardIds -> {
                throw new AssertionError("no attempts to resolve again");
            }, allShardsNotFound())
        );
        assertThat(response.failedShards, equalTo(2));
        assertThat(attemptsExhausted(registry), equalTo(1L));
    }

    private Sender allShardsNotFound() {
        return (node, shardIds, aliasFilters, listener) -> runWithDelay(
            () -> listener.onResponse(
                new DataNodeComputeResponse(
                    DriverCompletionInfo.EMPTY,
                    shardIds.stream().collect(toMap(DataNodeRequest.Shard::shardId, s -> new ShardNotFoundException(s.shardId())))
                )
            )
        );
    }

    /**
     * A shard that is resolved again and found within the attempts leaves the counter alone.
     */
    public void testResolutionWithinTheAttemptsIsNotCounted() {
        var registry = new RecordingMeterRegistry();
        var response = safeGet(
            sendRequestsRecording(
                registry,
                1,
                newTask(),
                List.of(targetShard(shard1, node1)),
                shardIds -> Map.of(shard1.shardId(), List.of(node2)),
                (node, shardIds, aliasFilters, listener) -> runWithDelay(
                    () -> listener.onResponse(
                        node.equals(node1) ? shardNotFound(shard1) : new DataNodeComputeResponse(DriverCompletionInfo.EMPTY, Map.of())
                    )
                )
            )
        );
        assertThat(response.successfulShards, equalTo(1));
        assertThat(response.failedShards, equalTo(0));
        assertThat(attemptsExhausted(registry), equalTo(0L));
    }

    /**
     * A cancelled query that finds its attempts spent is not counted: it did not fail for them.
     */
    public void testCancelledQueryWithSpentAttemptsIsNotCounted() {
        var registry = new RecordingMeterRegistry();
        CancellableTask task = newTask();
        Exception lostConnection = randomLostConnection(node1);
        var future = sendRequestsRecording(registry, 0, task, List.of(targetShard(shard1, node1)), shardIds -> {
            throw new AssertionError("a cancelled query is not resolved again");
        }, (node, shardIds, aliasFilters, listener) -> runWithDelay(() -> {
            TaskCancelHelper.cancel(task, "test");
            listener.onFailure(lostConnection, false);
        }));
        assertThat(safeGet(future).failedShards, equalTo(1));
        assertThat(attemptsExhausted(registry), equalTo(0L));
    }

    private PlainActionFuture<ComputeResponse> sendRequestsRecording(
        RecordingMeterRegistry registry,
        int unavailableShardResolutionAttempts,
        CancellableTask task,
        List<DataNodeRequestSender.TargetShard> shards,
        Resolver resolver,
        Sender sender
    ) {
        return setup(shards, sender).allowPartialResults(true)
            .attempts(unavailableShardResolutionAttempts)
            .task(task)
            .resolver(resolver)
            .metrics(new ShardResolutionMetrics(registry))
            .start();
    }

    private static long attemptsExhausted(RecordingMeterRegistry registry) {
        return registry.getRecorder()
            .getMeasurements(InstrumentType.LONG_COUNTER, ShardResolutionMetrics.ATTEMPTS_EXHAUSTED)
            .stream()
            .mapToLong(Measurement::getLong)
            .sum();
    }

    /**
     * Without partial results, the first failure of a cancelled query is reported at once, and the failure of a second node request
     * arrives afterwards. The shard of the first request has no copy left, but it is not failed again as if it never had one: that
     * failure would win over the cancellation, and the query would fail with "no shard copies found".
     */
    public void testCancelledQueryFailsWithTheCancellationAfterItsFirstFailureIsReported() {
        var secondRequest = new AtomicReference<NodeListener>();
        var firstFailureReported = new AtomicBoolean();
        PlainActionFuture<ComputeResponse> future = new PlainActionFuture<>();
        var sender = setup(List.of(targetShard(shard1, node1), targetShard(shard2, node2)), (node, shardIds, aliasFilters, listener) -> {
            if (node.equals(node1)) {
                runWithDelay(() -> listener.onFailure(new TaskCancelledException("cancelled before node-1 ran"), true));
            } else {
                secondRequest.set(listener);
            }
        }).resolver(shardIds -> { throw new AssertionError("No shard resolution is expected here"); }).build();
        sender.startComputeOnDataNodes(Set.of(randomAlphaOfLength(10)), () -> {
            // called for each reported failure: the first one lets the second request fail, in a later pass
            if (firstFailureReported.compareAndSet(false, true) == false) {
                return;
            }
            NodeListener second = secondRequest.get();
            assertNotNull("both requests are sent in the first pass", second);
            runWithDelay(() -> second.onFailure(new TaskCancelledException("cancelled before node-2 ran"), true));
        }, usage -> {}, future);
        Exception e = expectThrows(Exception.class, future::actionGet);
        assertNotNull(e.toString(), ExceptionsHelper.unwrap(e, TaskCancelledException.class));
        assertNull(e.toString(), ExceptionsHelper.unwrap(e, NoShardAvailableActionException.class));
    }

    /**
     * A data node request that loses its connection before any page was received lets the shard be resolved again, unless a page
     * fetch from the node also failed for a reason of the node's own: the shard then fails with that failure when its listed copies
     * are used up, as it would without the lost connection. The failures are passed through the listener the handler builds.
     */
    public void testLostConnectionWithAnIndependentFetchFailureIsNotResolvedAgain() {
        assertLostConnectionOfDataRequest(true);
        assertLostConnectionOfDataRequest(false);
    }

    private void assertLostConnectionOfDataRequest(boolean independentFetchFailure) {
        var resolutions = new AtomicInteger();
        var sent = ConcurrentCollections.<NodeRequest>newQueue();
        Exception disconnected = new NodeDisconnectedException(node1, ComputeService.DATA_ACTION_NAME);
        EsRejectedExecutionException rejected = new EsRejectedExecutionException("rejected");
        // the replacement only shows when the shard is resolved again
        var response = safeGet(sendRequests(true, -1, List.of(targetShard(shard1, node1)), shardIds -> {
            resolutions.incrementAndGet();
            return Map.of(shard1.shardId(), List.of(node2));
        }, (node, shardIds, aliasFilters, listener) -> {
            sent.add(nodeRequest(node, shardIds));
            if (node.equals(node1)) {
                // the exchange was opened, the data node request was sent and lost its connection
                ActionListener<DataNodeComputeResponse> nodeRequestListener = DataNodeComputeHandler.nodeRequestListener(
                    listener,
                    new AtomicLong(),
                    false,
                    new AtomicBoolean(true),
                    new AtomicReference<>(NodeFailure.UNREACHABLE),
                    new AtomicReference<>(independentFetchFailure ? new RemoteTransportException("fetch", rejected) : null)
                );
                runWithDelay(() -> nodeRequestListener.onFailure(disconnected));
            } else {
                runWithDelay(() -> listener.onResponse(new DataNodeComputeResponse(DriverCompletionInfo.EMPTY, Map.of())));
            }
        }));
        if (independentFetchFailure) {
            assertThat("the shard is not resolved again", resolutions.get(), equalTo(0));
            assertThat(sent, contains(nodeRequest(node1, shard1)));
            assertThat(response.failedShards, equalTo(1));
            assertThat(response.failures.get(0).getCause(), sameInstance(rejected));
        } else {
            assertThat(resolutions.get(), equalTo(1));
            assertThat(sent, contains(nodeRequest(node1, shard1), nodeRequest(node2, shard1)));
            assertThat(response.successfulShards, equalTo(1));
            assertThat(response.failedShards, equalTo(0));
        }
    }

    /**
     * A data node request that loses its connection before any page was received is resolved again with partial results, and not
     * without them: the failure is passed to the sender the way the handler classifies it, and without partial results the shard
     * fails with it, the resolver is not asked and no other node gets a request.
     */
    public void testDataRequestDisconnectIsOnlyResolvedAgainWithPartialResults() {
        assertDataRequestDisconnectIsOnlyResolvedAgainWithPartialResults(true);
        assertDataRequestDisconnectIsOnlyResolvedAgainWithPartialResults(false);
    }

    private void assertDataRequestDisconnectIsOnlyResolvedAgainWithPartialResults(boolean allowPartialResults) {
        var resolutions = new AtomicInteger();
        var sent = ConcurrentCollections.<NodeRequest>newQueue();
        Exception disconnected = new NodeDisconnectedException(node1, ComputeService.DATA_ACTION_NAME);
        var future = sendRequests(allowPartialResults, -1, List.of(targetShard(shard1, node1)), shardIds -> {
            resolutions.incrementAndGet();
            return Map.of(shard1.shardId(), List.of(node2));
        }, (node, shardIds, aliasFilters, listener) -> {
            sent.add(nodeRequest(node, shardIds));
            if (node.equals(node1)) {
                NodeFailure nodeFailure = DataNodeRequestSender.classifyDataRequestFailure(disconnected, allowPartialResults);
                runWithDelay(() -> listener.onFailure(disconnected, false, nodeFailure));
            } else {
                runWithDelay(() -> listener.onResponse(new DataNodeComputeResponse(DriverCompletionInfo.EMPTY, Map.of())));
            }
        });
        if (allowPartialResults) {
            var response = safeGet(future);
            assertThat(response.successfulShards, equalTo(1));
            assertThat(response.failedShards, equalTo(0));
            assertThat(resolutions.get(), equalTo(1));
            assertThat(sent, contains(nodeRequest(node1, shard1), nodeRequest(node2, shard1)));
        } else {
            Exception e = expectThrows(Exception.class, future::actionGet);
            assertThat(e, instanceOf(NodeDisconnectedException.class));
            assertThat("the shard is not resolved again", resolutions.get(), equalTo(0));
            assertThat(sent, contains(nodeRequest(node1, shard1)));
        }
    }

    /**
     * What a resolution lists for a shard, in the order a retry tries the copies: the active ones, then the target of each
     * relocation. A shard, an index or a project that the state does not have is a case and not an exception.
     */
    public void testResolve() {
        Copy moving = relocating(node1, "allocation-1", node2);
        DiscoveryNode departed = DiscoveryNodeUtils.builder("departed").roles(Set.of(DATA_HOT_NODE_ROLE)).build();
        ClusterState state = routingState(
            ProjectId.DEFAULT,
            Map.of(
                shard1.shardId(),
                List.of(moving),
                shard2.shardId(),
                List.of(
                    started(node3, "allocation-2"),
                    initializing(node4, "allocation-3"),
                    started(departed, "allocation-4"),
                    relocating(node2, "allocation-5", node5).indexOnly()
                )
            )
        );
        Set<ShardId> shardIds = Set.of(shard1.shardId(), shard2.shardId(), shard3.shardId());

        Map<ShardId, List<ShardCopy>> resolved = DataNodeRequestSender.resolve(state, ProjectId.DEFAULT, shardIds);
        assertThat(
            resolved.get(shard1.shardId()),
            contains(
                new ShardCopy(node1, "allocation-1", CopyState.ACTIVE),
                new ShardCopy(node2, moving.targetAllocationId(), CopyState.RELOCATION_TARGET)
            )
        );
        assertThat(
            "left out: an initializing copy that is no relocation target, a copy on a node the state does not list, and a copy that "
                + "is not searchable, with its relocation target",
            resolved.get(shard2.shardId()),
            contains(new ShardCopy(node3, "allocation-2", CopyState.ACTIVE))
        );
        assertThat("the index has no such shard", resolved, not(hasKey(shard3.shardId())));

        assertThat(
            "the project has no such index",
            DataNodeRequestSender.resolve(routingState(ProjectId.DEFAULT, Map.of()), ProjectId.DEFAULT, shardIds),
            anEmptyMap()
        );
        assertThat(
            "the state has no such project",
            DataNodeRequestSender.resolve(state, ProjectId.fromId("deleted"), shardIds),
            anEmptyMap()
        );
    }

    /**
     * The copy a request goes to is read from the applied state: an active copy, or the target of a relocation, which is not active
     * yet. A node on which the state shows no such copy gives nothing to record, and neither does a copy that is not searchable,
     * which {@link DataNodeRequestSender#resolve} does not list either.
     */
    public void testSentCopy() {
        Copy moving = relocating(node1, "allocation-1", node2);
        ClusterState state = routingState(
            ProjectId.DEFAULT,
            Map.of(
                shard1.shardId(),
                List.of(moving),
                shard2.shardId(),
                List.of(
                    started(node3, "allocation-2"),
                    initializing(node4, "allocation-3"),
                    relocating(node2, "allocation-5", node5).indexOnly()
                )
            )
        );
        DataNodeRequestSender sender = senderOfProject(ProjectId.DEFAULT);

        assertThat(sender.sentCopy(state, shard1.shardId(), node1), equalTo(new SentCopy("allocation-1", true)));
        assertThat(sender.sentCopy(state, shard1.shardId(), node2), equalTo(new SentCopy(moving.targetAllocationId(), false)));
        assertThat(sender.sentCopy(state, shard2.shardId(), node3), equalTo(new SentCopy("allocation-2", true)));
        assertNull("an initializing copy that is no relocation target", sender.sentCopy(state, shard2.shardId(), node4));
        assertNull("an active copy that is not searchable", sender.sentCopy(state, shard2.shardId(), node2));
        assertNull("the relocation target of a copy that is not searchable", sender.sentCopy(state, shard2.shardId(), node5));
        assertNull("no copy on the node", sender.sentCopy(state, shard2.shardId(), node1));
        assertNull("no such shard", sender.sentCopy(state, shard3.shardId(), node1));
        assertNull("no such index", sender.sentCopy(routingState(ProjectId.DEFAULT, Map.of()), shard1.shardId(), node1));
        assertNull("no such project", senderOfProject(ProjectId.fromId("deleted")).sentCopy(state, shard1.shardId(), node1));
    }

    /** A sender built where the request header names the project, as it is for a request for that project. */
    private DataNodeRequestSender senderOfProject(ProjectId projectId) {
        Sender unused = (node, shardIds, aliasFilters, listener) -> { throw new AssertionError("no request is expected here"); };
        return withProjectHeader(
            projectId,
            () -> setup(List.of(), unused).projectResolver(TestProjectResolvers.usingRequestHeader(threadPool.getThreadContext())).build()
        );
    }

    public void testUntriedCopies() {
        ShardCopy active1 = new ShardCopy(node1, "allocation-1", CopyState.ACTIVE);
        ShardCopy active2 = new ShardCopy(node2, "allocation-2", CopyState.ACTIVE);
        ShardCopy target = new ShardCopy(node3, "allocation-3", CopyState.RELOCATION_TARGET);
        List<ShardCopy> copies = List.of(active1, active2, target);

        assertThat("nothing was tried", DataNodeRequestSender.untriedCopies(copies, Map.of()), contains(node1, node2, node3));
        assertThat(
            "a copy that was tried while active is not asked again",
            DataNodeRequestSender.untriedCopies(copies, Map.of("allocation-1", true)),
            contains(node2, node3)
        );
        assertThat(
            "a relocation target that was tried is not asked again",
            DataNodeRequestSender.untriedCopies(copies, Map.of("allocation-3", false)),
            contains(node1, node2)
        );
        assertThat(
            "the same copy, started since it was tried as a relocation target, is untried",
            DataNodeRequestSender.untriedCopies(
                List.of(active1, new ShardCopy(node3, "allocation-3", CopyState.ACTIVE)),
                Map.of("allocation-3", false)
            ),
            contains(node1, node3)
        );
        assertThat(
            "a copy that was tried while active is tried, however it is listed now",
            DataNodeRequestSender.untriedCopies(
                List.of(new ShardCopy(node3, "allocation-3", CopyState.ACTIVE)),
                Map.of("allocation-3", true)
            ),
            empty()
        );
        assertThat(
            "a new allocation on a node that was tried is untried",
            DataNodeRequestSender.untriedCopies(
                List.of(new ShardCopy(node1, "allocation-4", CopyState.ACTIVE)),
                Map.of("allocation-1", true)
            ),
            contains(node1)
        );
        assertThat(
            "a copy tried while it was a relocation target is untried once active, the others stay tried",
            DataNodeRequestSender.untriedCopies(copies, Map.of("allocation-1", true, "allocation-2", false, "allocation-3", true)),
            contains(node2)
        );
        assertThat(DataNodeRequestSender.untriedCopies(List.of(), Map.of()), empty());
    }

    /**
     * The shard is relocating when its source answers "not available": the retry follows it to the relocation target, which the
     * active copies alone would not do.
     */
    public void testReResolutionTriesRelocationTarget() {
        Queue<NodeRequest> sent = ConcurrentCollections.newQueue();
        publish(Map.of(shard1.shardId(), List.of(relocating(node1, "allocation-1", node2))));
        ComputeResponse response = safeGet(setup(List.of(targetShard(shard1, node1)), (node, shards, aliasFilters, listener) -> {
            sent.add(nodeRequest(node, shards));
            runWithDelay(() -> listener.onResponse(node.equals(node1) ? shardNotFound(shard1) : ok()));
        }).allowPartialResults(randomBoolean()).start());
        assertThat(response.successfulShards, equalTo(1));
        assertThat(response.failedShards, equalTo(0));
        assertThat(sent, contains(nodeRequest(node1, shard1), nodeRequest(node2, shard1)));
    }

    /**
     * The shard is relocating, and its target answers "not available" while the routing still shows it initializing. By the time
     * that failure is handled the state that shows the target started is applied. What counts is how the routing showed the copy
     * when the request was sent, which is recorded then: read at the failure, the target would look tried while active, and the
     * retry would go back to the source, which is still listed and has nothing, and not to the target, which has the shard now.
     */
    public void testStartedStateAppliedBeforeFailureIsHandled() {
        Queue<NodeRequest> sent = ConcurrentCollections.newQueue();
        AtomicInteger requestsToTarget = new AtomicInteger();
        Copy moving = relocating(node1, "allocation-1", node2);
        publish(Map.of(shard1.shardId(), List.of(moving)));
        ComputeResponse response = safeGet(setup(List.of(targetShard(shard1, node1, node2)), (node, shards, aliasFilters, listener) -> {
            sent.add(nodeRequest(node, shards));
            if (node.equals(node1)) {
                runWithDelay(() -> listener.onResponse(shardNotFound(shard1)));
            } else if (requestsToTarget.incrementAndGet() == 1) {
                runWithDelay(() -> {
                    publish(Map.of(shard1.shardId(), List.of(started(node1, "allocation-1"), started(node2, moving.targetAllocationId()))));
                    listener.onResponse(shardNotFound(shard1));
                });
            } else {
                runWithDelay(() -> listener.onResponse(ok()));
            }
        }).start());
        assertThat(response.successfulShards, equalTo(1));
        assertThat(response.failedShards, equalTo(0));
        assertThat(sent, contains(nodeRequest(node1, shard1), nodeRequest(node2, shard1), nodeRequest(node2, shard1)));
    }

    /**
     * The shard comes back on the node that could not be reached, under a new allocation, so the copy is untried. The node is
     * still not asked again for this shard, and the shard fails in the same pass: an unreachable node is left out for the shard also
     * where the routing lists a copy there that was not tried.
     */
    public void testUntriedCopyOnUnreachableNodeIsNotUsed() {
        Queue<NodeRequest> sent = ConcurrentCollections.newQueue();
        Exception lostConnection = randomLostConnection(node1);
        boolean allowPartialResults = randomBoolean();
        publish(Map.of(shard1.shardId(), List.of(started(node1, "allocation-1"))));
        var future = setup(List.of(targetShard(shard1, node1)), (node, shards, aliasFilters, listener) -> {
            sent.add(nodeRequest(node, shards));
            runWithDelay(() -> {
                publish(Map.of(shard1.shardId(), List.of(started(node1, "allocation-2"))));
                listener.onFailure(lostConnection, false);
            });
        }).allowPartialResults(allowPartialResults).start();
        if (allowPartialResults) {
            var response = safeGet(future);
            assertThat(response.failedShards, equalTo(1));
            assertThat(response.failures.get(0).getCause(), instanceOf(lostConnection.getCause().getClass()));
        } else {
            Exception e = expectThrows(Exception.class, future::actionGet);
            assertThat(e, instanceOf(lostConnection.getCause().getClass()));
        }
        assertThat("the node is asked once", sent, contains(nodeRequest(node1, shard1)));
    }

    /**
     * The routing lists an active copy on a node that the state does not list, e.g. one that has just left. The copy is not a
     * candidate: the node is never asked and the retry goes to the copies on listed nodes, or, when every one of those was tried,
     * to the active copies on listed nodes, as a stall always did.
     */
    public void testCopyOnNodeMissingFromTheStateIsNotUsed() {
        DiscoveryNode departed = DiscoveryNodeUtils.builder("departed").roles(Set.of(DATA_HOT_NODE_ROLE)).build();
        Queue<NodeRequest> sent = ConcurrentCollections.newQueue();
        publish(
            Map.of(
                shard1.shardId(),
                List.of(started(node1, "allocation-1"), started(departed, "allocation-2"), started(node2, "allocation-3"))
            )
        );
        ComputeResponse response = safeGet(setup(List.of(targetShard(shard1, node1)), (node, shards, aliasFilters, listener) -> {
            sent.add(nodeRequest(node, shards));
            runWithDelay(() -> listener.onResponse(node.equals(node1) ? shardNotFound(shard1) : ok()));
        }).allowPartialResults(randomBoolean()).start());
        assertThat(response.successfulShards, equalTo(1));
        assertThat(response.failedShards, equalTo(0));
        assertThat(sent, contains(nodeRequest(node1, shard1), nodeRequest(node2, shard1)));

        sent.clear();
        publish(Map.of(shard1.shardId(), List.of(started(node1, "allocation-1"), started(departed, "allocation-2"))));
        var future = setup(List.of(targetShard(shard1, node1)), (node, shards, aliasFilters, listener) -> {
            sent.add(nodeRequest(node, shards));
            runWithDelay(() -> listener.onResponse(shardNotFound(shard1)));
        }).attempts(2).start();
        expectThrows(NoShardAvailableActionException.class, containsString("no such shard"), () -> future.actionGet(10, TimeUnit.SECONDS));
        assertThat(
            "the copy on the listed node is asked again until the attempts are spent, and the departed node never",
            sent,
            contains(nodeRequest(node1, shard1), nodeRequest(node1, shard1), nodeRequest(node1, shard1))
        );
    }

    /**
     * Resolution does not depend on the thread context after the sender started: the project comes from the header of the request
     * and the responses are handled on threads that do not carry it. Not the default project, which such a thread would fall back
     * to, and which the state here does not have.
     */
    public void testResolveInNonDefaultProject() {
        ProjectId projectId = randomUniqueProjectId();
        Queue<NodeRequest> sent = ConcurrentCollections.newQueue();
        publish(projectId, Map.of(shard1.shardId(), List.of(started(node1, "allocation-1"))));
        PlainActionFuture<ComputeResponse> future = withProjectHeader(
            projectId,
            () -> setup(List.of(targetShard(shard1, node1)), (node, shards, aliasFilters, listener) -> {
                sent.add(nodeRequest(node, shards));
                // the response is handled where the header is absent; a stashed context would keep it, as it is one that is copied
                try (ThreadContext.StoredContext ignored = threadPool.getThreadContext().newEmptyContext()) {
                    runWithDelay(() -> {
                        if (node.equals(node1)) {
                            publish(projectId, Map.of(shard1.shardId(), List.of(started(node2, "allocation-2"))));
                            listener.onResponse(shardNotFound(shard1));
                        } else {
                            listener.onResponse(ok());
                        }
                    });
                }
            }).projectResolver(TestProjectResolvers.usingRequestHeader(threadPool.getThreadContext())).start()
        );
        ComputeResponse response = safeGet(future);
        assertThat(response.successfulShards, equalTo(1));
        assertThat(response.failedShards, equalTo(0));
        assertThat(sent, contains(nodeRequest(node1, shard1), nodeRequest(node2, shard1)));
    }

    /**
     * The index is deleted while the request is out. The routing has no copy of the shard and none will come: the shard fails in
     * the pass that handles the failure, with that failure, and the sender does not hang.
     */
    public void testDeletedIndexFailsTheShard() {
        publish(Map.of(shard1.shardId(), List.of(started(node1, "allocation-1"))));
        var future = setup(List.of(targetShard(shard1, node1)), (node, shards, aliasFilters, listener) -> runWithDelay(() -> {
            publish(Map.of());
            listener.onResponse(shardNotFound(shard1));
        })).start();

        expectThrows(NoShardAvailableActionException.class, containsString("no such shard"), () -> future.actionGet(10, TimeUnit.SECONDS));
    }

    /** Runs the action on this thread with the request header that names the project, as a request for that project arrives. */
    private <T> T withProjectHeader(ProjectId projectId, Supplier<T> action) {
        ThreadContext threadContext = threadPool.getThreadContext();
        try (ThreadContext.StoredContext ignored = threadContext.newStoredContext()) {
            threadContext.putHeader(Task.X_ELASTIC_PROJECT_ID_HTTP_HEADER, projectId.id());
            return action.get();
        }
    }

    private static DataNodeComputeResponse ok() {
        return new DataNodeComputeResponse(DriverCompletionInfo.EMPTY, Map.of());
    }

    /**
     * One copy of a shard as a published routing table lists it. The allocation id is explicit, since it is what the sender tells
     * copies apart by.
     */
    private record Copy(
        DiscoveryNode node,
        AllocationId allocationId,
        ShardRoutingState state,
        @Nullable DiscoveryNode relocatingTo,
        ShardRouting.Role role
    ) {

        /** The id the copy on the relocation target has, and keeps once it has started there. */
        String targetAllocationId() {
            assert relocatingTo != null;
            return allocationId.getRelocationId();
        }

        /** The same copy as one that indexes only, which no search goes to. */
        Copy indexOnly() {
            return new Copy(node, allocationId, state, relocatingTo, ShardRouting.Role.INDEX_ONLY);
        }

        ShardRouting routing(ShardId shardId, boolean primary) {
            var builder = TestShardRouting.shardRoutingBuilder(shardId, node.getId(), primary, state)
                .withAllocationId(allocationId)
                .withRole(role);
            if (relocatingTo != null) {
                builder.withRelocatingNodeId(relocatingTo.getId());
            }
            return builder.build();
        }
    }

    private static Copy started(DiscoveryNode node, String allocationId) {
        return new Copy(node, AllocationId.newInitializing(allocationId), ShardRoutingState.STARTED, null, ShardRouting.Role.DEFAULT);
    }

    private static Copy initializing(DiscoveryNode node, String allocationId) {
        return new Copy(node, AllocationId.newInitializing(allocationId), ShardRoutingState.INITIALIZING, null, ShardRouting.Role.DEFAULT);
    }

    private static Copy relocating(DiscoveryNode node, String allocationId, DiscoveryNode target) {
        AllocationId relocation = AllocationId.newRelocation(AllocationId.newInitializing(allocationId));
        return new Copy(node, relocation, ShardRoutingState.RELOCATING, target, ShardRouting.Role.DEFAULT);
    }

    /**
     * A cluster state, newer than every one built before, that routes the given shards of one index in the project. The first copy
     * of a shard is its primary.
     * <p>
     * An index routing table needs every shard from 0 to its highest one, and the shards of these tests start at 1: the shards that
     * are not given are filled in, started on {@code node5}.
     *
     * @param projectId the project the routing belongs to
     * @param routing   the copies per shard; empty for a project without the index
     */
    private ClusterState routingState(ProjectId projectId, Map<ShardId, List<Copy>> routing) {
        Metadata.Builder metadata = Metadata.builder();
        GlobalRoutingTable.Builder globalRouting = GlobalRoutingTable.builder();
        RoutingTable.Builder projectRouting = RoutingTable.builder();
        if (routing.isEmpty() == false) {
            Index index = routing.keySet().iterator().next().getIndex();
            int highestShard = routing.keySet().stream().mapToInt(ShardId::id).max().orElseThrow();
            IndexRoutingTable.Builder indexTable = IndexRoutingTable.builder(index);
            for (int id = 0; id <= highestShard; id++) {
                ShardId shardId = new ShardId(index, id);
                List<Copy> copies = routing.getOrDefault(shardId, List.of(started(node5, "filler-" + id)));
                var shardTable = new IndexShardRoutingTable.Builder(shardId);
                for (int i = 0; i < copies.size(); i++) {
                    shardTable.addShard(copies.get(i).routing(shardId, i == 0));
                }
                indexTable.addIndexShard(shardTable);
            }
            projectRouting.add(indexTable.build());
        }
        metadata.put(ProjectMetadata.builder(projectId));
        globalRouting.put(projectId, projectRouting.build());
        return ClusterState.builder(ClusterName.DEFAULT)
            .version(stateVersion.incrementAndGet())
            .nodes(DiscoveryNodes.builder().add(node1).add(node2).add(node3).add(node4).add(node5))
            .metadata(metadata)
            .routingTable(globalRouting.build())
            .build();
    }

    /** Applies a new state with this routing for the default project, and returns once every listener has seen it. */
    private void publish(Map<ShardId, List<Copy>> routing) {
        publish(ProjectId.DEFAULT, routing);
    }

    private void publish(ProjectId projectId, Map<ShardId, List<Copy>> routing) {
        ClusterServiceUtils.setState(clusterService, routingState(projectId, routing));
    }

    private static SendRequestTransportException localNodeClosed(DiscoveryNode target) {
        DiscoveryNode coordinator = DiscoveryNodeUtils.create("coordinator");
        return new SendRequestTransportException(target, ComputeService.DATA_ACTION_NAME, new NodeClosedException(coordinator));
    }

    /**
     * A connection that was lost when sending; the cause is what the shard failure reports.
     */
    private static Exception randomLostConnection(DiscoveryNode node) {
        return randomBoolean()
            ? new SendRequestTransportException(
                node,
                ComputeService.DATA_ACTION_NAME,
                new NodeDisconnectedException(node, ComputeService.DATA_ACTION_NAME)
            )
            : new SendRequestTransportException(node, "open_exchange", new NodeNotConnectedException(node, "not connected"));
    }

    private static DataNodeComputeResponse shardNotFound(DataNodeRequest.Shard shard) {
        return new DataNodeComputeResponse(
            DriverCompletionInfo.EMPTY,
            Map.of(shard.shardId(), new ShardNotFoundException(shard.shardId()))
        );
    }

    static DataNodeRequestSender.TargetShard targetShard(DataNodeRequest.Shard shard, DiscoveryNode... nodes) {
        return new DataNodeRequestSender.TargetShard(
            shard.shardId(),
            new ArrayList<>(Arrays.asList(nodes)),
            null,
            shard.splitShardCountSummary()
        );
    }

    static DataNodeRequestSender.NodeRequest nodeRequest(DiscoveryNode node, DataNodeRequest.Shard... shardIds) {
        return nodeRequest(node, Arrays.asList(shardIds));
    }

    static DataNodeRequestSender.NodeRequest nodeRequest(DiscoveryNode node, List<DataNodeRequest.Shard> shards) {
        var copy = new ArrayList<>(shards);
        Collections.sort(copy, Comparator.comparing(DataNodeRequest.Shard::shardId));
        return new NodeRequest(node, copy, Map.of());
    }

    static <T> Collection<T> take(Queue<T> queue, int limit) {
        var result = new ArrayList<T>(limit);
        for (int i = 0; i < limit; i++) {
            result.add(queue.remove());
        }
        return result;
    }

    void runWithDelay(Runnable runnable) {
        if (randomBoolean()) {
            threadPool.schedule(runnable, timeValueNanos(between(0, 5000)), executor);
        } else {
            executor.execute(runnable);
        }
    }

    PlainActionFuture<ComputeResponse> sendRequests(
        boolean allowPartialResults,
        int concurrentRequests,
        List<DataNodeRequestSender.TargetShard> shards,
        Sender sender
    ) {
        return sendRequests(allowPartialResults, concurrentRequests, shards, shardIds -> {
            throw new AssertionError("No shard resolution is expected here");
        }, sender);
    }

    PlainActionFuture<ComputeResponse> sendRequests(
        boolean allowPartialResults,
        int concurrentRequests,
        List<DataNodeRequestSender.TargetShard> shards,
        Resolver resolver,
        Sender sender
    ) {
        return sendRequests(allowPartialResults, concurrentRequests, shards, DEFAULT_RESOLUTION_ATTEMPTS, resolver, sender);
    }

    PlainActionFuture<ComputeResponse> sendRequests(
        boolean allowPartialResults,
        int concurrentRequests,
        List<DataNodeRequestSender.TargetShard> shards,
        int unavailableShardResolutionAttempts,
        Resolver resolver,
        Sender sender
    ) {
        return sendRequests(
            allowPartialResults,
            concurrentRequests,
            shards,
            unavailableShardResolutionAttempts,
            resolver,
            sender,
            usage -> {}
        );
    }

    PlainActionFuture<ComputeResponse> sendRequests(
        boolean allowPartialResults,
        int concurrentRequests,
        List<DataNodeRequestSender.TargetShard> shards,
        Resolver resolver,
        Sender sender,
        Consumer<DriverCompletionInfo> onFailureUsage
    ) {
        return sendRequests(allowPartialResults, concurrentRequests, shards, DEFAULT_RESOLUTION_ATTEMPTS, resolver, sender, onFailureUsage);
    }

    PlainActionFuture<ComputeResponse> sendRequests(
        boolean allowPartialResults,
        int concurrentRequests,
        List<DataNodeRequestSender.TargetShard> shards,
        int unavailableShardResolutionAttempts,
        Resolver resolver,
        Sender sender,
        Consumer<DriverCompletionInfo> onFailureUsage
    ) {
        PlainActionFuture<ComputeResponse> future = new PlainActionFuture<>();
        setup(shards, sender).allowPartialResults(allowPartialResults)
            .concurrentRequests(concurrentRequests)
            .attempts(unavailableShardResolutionAttempts)
            .resolver(resolver)
            .build()
            .startComputeOnDataNodes(Set.of(randomAlphaOfLength(10)), () -> {}, onFailureUsage, future);
        return future;
    }

    private SenderSetup setup(List<DataNodeRequestSender.TargetShard> shards, Sender sender) {
        return new SenderSetup(shards, sender);
    }

    private static CancellableTask newTask() {
        return new CancellableTask(
            randomNonNegativeLong(),
            "type",
            "action",
            randomAlphaOfLength(10),
            TaskId.EMPTY_TASK_ID,
            Collections.emptyMap()
        );
    }

    /**
     * What one sender under test is built from. Everything but the shards and the node behaviour has a default: partial results
     * off, no limit on concurrent requests, ten resolution attempts, the default project and no metrics.
     * <p>
     * The sender runs in one of two modes:
     * <ul>
     * <li>Legacy mode, with a {@link #resolver}: the re-resolution comes from the lambda, as node lists, and the allocation id of
     * a copy is its node id, which is also the copy a request is recorded as sent to.</li>
     * <li>Routing mode, without one: the sender resolves from the states the test publishes, see {@link #routingState}. The first
     * resolution stays with the shards given here and must list the nodes the published state does.</li>
     * </ul>
     */
    private final class SenderSetup {
        private final List<DataNodeRequestSender.TargetShard> shards;
        private final Sender sender;
        private CancellableTask task = newTask();
        private SliceSelection slices = SliceSelection.UNSPECIFIED;
        private boolean allowPartialResults = false;
        private int concurrentRequests = -1;
        private int attempts = DEFAULT_RESOLUTION_ATTEMPTS;
        private Resolver resolver = null;
        private ProjectResolver projectResolver = TestProjectResolvers.DEFAULT_PROJECT_ONLY;
        private ShardResolutionMetrics metrics = ShardResolutionMetrics.NOOP;

        private SenderSetup(List<DataNodeRequestSender.TargetShard> shards, Sender sender) {
            this.shards = shards;
            this.sender = sender;
        }

        SenderSetup task(CancellableTask task) {
            this.task = task;
            return this;
        }

        SenderSetup slices(SliceSelection slices) {
            this.slices = slices;
            return this;
        }

        SenderSetup allowPartialResults(boolean allowPartialResults) {
            this.allowPartialResults = allowPartialResults;
            return this;
        }

        SenderSetup concurrentRequests(int concurrentRequests) {
            this.concurrentRequests = concurrentRequests;
            return this;
        }

        /** The pragma {@code unavailable_shard_resolution_attempts}. */
        SenderSetup attempts(int attempts) {
            this.attempts = attempts;
            return this;
        }

        /** Switches to legacy mode. */
        SenderSetup resolver(Resolver resolver) {
            this.resolver = resolver;
            return this;
        }

        /** The project is read from it once, on the thread that builds the sender. */
        SenderSetup projectResolver(ProjectResolver projectResolver) {
            this.projectResolver = projectResolver;
            return this;
        }

        SenderSetup metrics(ShardResolutionMetrics metrics) {
            this.metrics = metrics;
            return this;
        }

        PlainActionFuture<ComputeResponse> start() {
            PlainActionFuture<ComputeResponse> future = new PlainActionFuture<>();
            build().startComputeOnDataNodes(Set.of(randomAlphaOfLength(10)), () -> {}, usage -> {}, future);
            return future;
        }

        DataNodeRequestSender build() {
            TransportService transportService = MockTransportService.createNewService(
                Settings.EMPTY,
                VersionInformation.CURRENT,
                TransportVersion.current(),
                threadPool
            );
            return new DataNodeRequestSender(
                clusterService,
                projectResolver,
                transportService,
                executor,
                task,
                new OriginalIndices(new String[0], SearchRequest.DEFAULT_INDICES_OPTIONS),
                null,
                slices,
                "",
                allowPartialResults,
                concurrentRequests,
                attempts,
                metrics,
                replicaSelectionStats
            ) {
                @Override
                void searchShards(Set<String> concreteIndices, ActionListener<TargetShards> listener) {
                    runWithDelay(
                        () -> listener.onResponse(
                            new TargetShards(shards.stream().collect(toMap(TargetShard::shardId, Function.identity())), shards.size(), 0)
                        )
                    );
                }

                @Override
                Map<ShardId, List<ShardCopy>> resolveShards(Set<ShardId> shardIds) {
                    if (resolver == null) {
                        return super.resolveShards(shardIds);
                    }
                    Map<ShardId, List<ShardCopy>> copies = new HashMap<>();
                    resolver.resolve(shardIds)
                        .forEach(
                            (shardId, nodes) -> copies.put(
                                shardId,
                                nodes.stream().map(node -> new ShardCopy(node, node.getId(), CopyState.ACTIVE)).toList()
                            )
                        );
                    return copies;
                }

                @Override
                SentCopy sentCopy(ClusterState applied, ShardId shardId, DiscoveryNode node) {
                    return resolver == null ? super.sentCopy(applied, shardId, node) : new SentCopy(node.getId(), true);
                }

                @Override
                protected void sendRequest(
                    DiscoveryNode node,
                    List<DataNodeRequest.Shard> shards,
                    Map<Index, AliasFilter> aliasFilters,
                    NodeListener listener
                ) {
                    sender.sendRequestToOneNode(node, shards, aliasFilters, listener);
                }
            };
        }
    }

    /**
     * A selection of named slices routes the query to the shards that hold them. Without a slice-enabled index there is
     * nothing to route by: the filter the selection is derived from matches no document.
     */
    public void testSliceSelectionRoutesShardResolution() {
        Sender unused = (node, shardIds, aliasFilters, listener) -> { throw new AssertionError("no request is expected here"); };
        Resolver noResolution = shardIds -> { throw new AssertionError("no shard resolution is expected here"); };

        for (boolean anySliceEnabled : List.of(true, false)) {
            var request = setup(List.of(), unused).resolver(noResolution).build().searchShardsRequest(anySliceEnabled);
            assertNull(request.routing());
            assertFalse(request.isRoutingFromSlice());
        }

        var request = setup(List.of(), unused).slices(SliceSelection.of(List.of("s1", "s2")))
            .resolver(noResolution)
            .build()
            .searchShardsRequest(true);
        assertThat(request.routing(), equalTo("s1,s2"));
        assertTrue(request.isRoutingFromSlice());
        assertThat(request.searchSlice(), equalTo("s1,s2"));

        request = setup(List.of(), unused).slices(SliceSelection.of(List.of("s1", "s2")))
            .resolver(noResolution)
            .build()
            .searchShardsRequest(false);
        assertNull(request.routing());
        assertFalse(request.isRoutingFromSlice());
    }

    interface Resolver {
        Map<ShardId, List<DiscoveryNode>> resolve(Set<ShardId> shardIds);
    }

    interface Sender {
        void sendRequestToOneNode(
            DiscoveryNode node,
            List<DataNodeRequest.Shard> shards,
            Map<Index, AliasFilter> aliasFilters,
            NodeListener listener
        );
    }
}
