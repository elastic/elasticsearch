/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.search;

import com.carrotsearch.randomizedtesting.generators.RandomPicks;

import org.apache.lucene.search.Explanation;
import org.apache.lucene.search.TotalHits;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.SetOnce;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.LatchedActionListener;
import org.elasticsearch.action.MockResolvedIndices;
import org.elasticsearch.action.OriginalIndices;
import org.elasticsearch.action.OriginalIndicesTests;
import org.elasticsearch.action.ResolvedIndexExpression;
import org.elasticsearch.action.ResolvedIndexExpressions;
import org.elasticsearch.action.ResolvedIndices;
import org.elasticsearch.action.admin.cluster.shards.ClusterSearchShardsGroup;
import org.elasticsearch.action.admin.cluster.shards.ClusterSearchShardsResponse;
import org.elasticsearch.action.support.ActionFilter;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.ActionTestUtils;
import org.elasticsearch.action.support.ChannelActionListener;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.support.replication.ClusterStateCreationUtils;
import org.elasticsearch.client.internal.node.NodeClient;
import org.elasticsearch.cluster.ClusterName;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.ProjectState;
import org.elasticsearch.cluster.block.ClusterBlocks;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodeUtils;
import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.cluster.node.VersionInformation;
import org.elasticsearch.cluster.project.TestProjectResolvers;
import org.elasticsearch.cluster.routing.GlobalRoutingTable;
import org.elasticsearch.cluster.routing.IndexRoutingTable;
import org.elasticsearch.cluster.routing.IndexShardRoutingTable;
import org.elasticsearch.cluster.routing.RecoveryPriority;
import org.elasticsearch.cluster.routing.RoutingTable;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.routing.ShardRoutingState;
import org.elasticsearch.cluster.routing.SplitShardCountSummary;
import org.elasticsearch.cluster.routing.TestShardRouting;
import org.elasticsearch.cluster.routing.UnassignedInfo;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.UUIDs;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.bytes.ReleasableBytesReference;
import org.elasticsearch.common.document.DocumentField;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.DelayableWriteable;
import org.elasticsearch.common.io.stream.NamedWriteableAwareStreamInput;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.logging.activity.ActivityLogWriterProvider;
import org.elasticsearch.common.logging.activity.QueryMetrics;
import org.elasticsearch.common.logging.activity.QuerySinkRegistry;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.transport.TransportAddress;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.concurrent.CountDown;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.set.Sets;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.query.InnerHitBuilder;
import org.elasticsearch.index.query.MatchAllQueryBuilder;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.index.query.QueryRewriteContext;
import org.elasticsearch.index.query.TermsQueryBuilder;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.indices.IndicesServiceTests.TestActionActionLoggingFieldsProvider;
import org.elasticsearch.indices.TestIndexNameExpressionResolver;
import org.elasticsearch.indices.breaker.NoneCircuitBreakerService;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.rest.action.search.SearchResponseMetrics;
import org.elasticsearch.search.AbstractSearchTestCase;
import org.elasticsearch.search.DocValueFormat;
import org.elasticsearch.search.DummyQueryBuilder;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.SearchHitRamUsageEstimator;
import org.elasticsearch.search.SearchHits;
import org.elasticsearch.search.SearchModule;
import org.elasticsearch.search.SearchResponseUtils;
import org.elasticsearch.search.SearchService;
import org.elasticsearch.search.SearchShardTarget;
import org.elasticsearch.search.SearchSortValues;
import org.elasticsearch.search.aggregations.InternalAggregations;
import org.elasticsearch.search.aggregations.metrics.Max;
import org.elasticsearch.search.aggregations.metrics.MaxAggregationBuilder;
import org.elasticsearch.search.builder.PointInTimeBuilder;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.search.collapse.CollapseBuilder;
import org.elasticsearch.search.crossproject.CrossProjectModeDecider;
import org.elasticsearch.search.fetch.subphase.highlight.HighlightField;
import org.elasticsearch.search.internal.AliasFilter;
import org.elasticsearch.search.internal.SearchContext;
import org.elasticsearch.search.internal.ShardSearchContextId;
import org.elasticsearch.search.profile.ProfileResult;
import org.elasticsearch.search.profile.SearchProfileQueryPhaseResult;
import org.elasticsearch.search.profile.SearchProfileResults;
import org.elasticsearch.search.profile.SearchProfileShardResult;
import org.elasticsearch.search.profile.aggregation.AggregationProfileShardResult;
import org.elasticsearch.search.scheduling.QueryScheduler;
import org.elasticsearch.search.sort.SortBuilders;
import org.elasticsearch.search.suggest.SuggestBuilder;
import org.elasticsearch.search.suggest.term.TermSuggestionBuilder;
import org.elasticsearch.search.vectors.KnnSearchBuilder;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.telemetry.TelemetryProvider;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.NodeDisconnectedException;
import org.elasticsearch.transport.RemoteClusterAware;
import org.elasticsearch.transport.RemoteClusterConnectionTests;
import org.elasticsearch.transport.RemoteClusterService;
import org.elasticsearch.transport.RemoteClusterServiceTests;
import org.elasticsearch.transport.RemoteTransportException;
import org.elasticsearch.transport.Transport;
import org.elasticsearch.transport.TransportConnectionListener;
import org.elasticsearch.transport.TransportException;
import org.elasticsearch.transport.TransportRequest;
import org.elasticsearch.transport.TransportRequestOptions;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.usage.UsageService;
import org.elasticsearch.xcontent.Text;
import org.junit.After;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.IntStream;

import static org.elasticsearch.action.search.SearchRequest.DEFAULT_PRE_FILTER_SHARD_SIZE;
import static org.elasticsearch.test.InternalAggregationTestCase.emptyReduceContextBuilder;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.awaitLatch;
import static org.hamcrest.CoreMatchers.containsString;
import static org.hamcrest.CoreMatchers.equalTo;
import static org.hamcrest.CoreMatchers.instanceOf;
import static org.hamcrest.CoreMatchers.sameInstance;
import static org.hamcrest.CoreMatchers.startsWith;
import static org.hamcrest.Matchers.arrayContaining;
import static org.hamcrest.Matchers.both;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.not;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class TransportSearchActionTests extends ESTestCase {

    private final ThreadPool threadPool = new TestThreadPool(getClass().getName());

    @After
    public void closeThreadPool() throws Exception {
        ThreadPool.terminate(threadPool, 10, TimeUnit.SECONDS);
    }

    /**
     * A search charges its coordination work to the indices of its own cluster: those without a cluster alias, and those that carry
     * the alias this cluster has in the search that sent it a sub-request, but not those of a remote cluster.
     */
    public void testCoordinatorShardsAreThoseOfThisClusterThatAreRead() {
        Index unaliased = new Index("unaliased", randomUUID());
        Index remote = new Index("remote", randomUUID());
        Index sentByCoordinator = new Index("sent_by_coordinator", randomUUID());
        Index skipped = new Index("skipped", randomUUID());
        OriginalIndices originalIndices = OriginalIndices.NONE;
        SearchShardIterator skippedIterator = createSearchShardIterator(0, skipped, originalIndices, null);
        skippedIterator.skip(true);
        List<SearchShardIterator> iterators = List.of(
            createSearchShardIterator(0, unaliased, originalIndices, null),
            createSearchShardIterator(0, remote, originalIndices, "remote_cluster"),
            createSearchShardIterator(0, sentByCoordinator, originalIndices, "this_cluster"),
            skippedIterator
        );

        // the shards of other clusters, and those that can_match skips, are not read by this cluster
        assertThat(
            TransportSearchAction.coordinatorShards(iterators, "this_cluster"),
            equalTo(List.of(new ShardId(unaliased, 0), new ShardId(sentByCoordinator, 0)))
        );
        // a search that was not sent as a sub-request has only the shards without an alias
        assertThat(TransportSearchAction.coordinatorShards(iterators, null), equalTo(List.of(new ShardId(unaliased, 0))));
    }

    private static SearchShardIterator createSearchShardIterator(
        int id,
        Index index,
        OriginalIndices originalIndices,
        String clusterAlias
    ) {
        ShardId shardId = new ShardId(index, id);
        List<ShardRouting> shardRoutings = SearchShardIteratorTests.randomShardRoutings(shardId);
        return new SearchShardIterator(clusterAlias, shardId, shardRoutings, originalIndices, SplitShardCountSummary.UNSET);
    }

    private static ResolvedIndices createMockResolvedIndices(
        OriginalIndices localIndices,
        Map<String, OriginalIndices> remoteIndicesByCluster
    ) {
        return new MockResolvedIndices(remoteIndicesByCluster, localIndices, Map.of());
    }

    public void testMergeShardsIterators() {
        Index[] indices = new Index[randomIntBetween(1, 10)];
        for (int i = 0; i < indices.length; i++) {
            if (randomBoolean() && i > 0) {
                Index existingIndex = indices[randomIntBetween(0, i - 1)];
                indices[i] = new Index(existingIndex.getName(), randomAlphaOfLength(10));
            } else {
                indices[i] = new Index(randomAlphaOfLengthBetween(5, 10), randomAlphaOfLength(10));
            }
        }
        Arrays.sort(indices, (o1, o2) -> {
            int nameCompareTo = o1.getName().compareTo(o2.getName());
            if (nameCompareTo == 0) {
                return o1.getUUID().compareTo(o2.getUUID());
            }
            return nameCompareTo;
        });
        String[] remoteClusters = new String[randomIntBetween(1, 3)];
        for (int i = 0; i < remoteClusters.length; i++) {
            remoteClusters[i] = randomAlphaOfLengthBetween(5, 10);
        }
        Arrays.sort(remoteClusters);

        List<SearchShardIterator> expected = new ArrayList<>();
        String localClusterAlias = randomAlphaOfLengthBetween(5, 10);
        OriginalIndices localIndices = OriginalIndicesTests.randomOriginalIndices();
        List<SearchShardIterator> localShardIterators = new ArrayList<>();
        List<SearchShardIterator> remoteShardIterators = new ArrayList<>();
        int numShards = randomIntBetween(0, 10);
        for (int i = 0; i < numShards; i++) {
            int numIndices = randomIntBetween(0, indices.length);
            for (int j = 0; j < numIndices; j++) {
                Index index = indices[j];
                boolean localIndex = randomBoolean();
                if (localIndex) {
                    SearchShardIterator localIterator = createSearchShardIterator(i, index, localIndices, localClusterAlias);
                    localShardIterators.add(localIterator);
                    if (rarely()) {
                        String remoteClusterAlias = randomFrom(remoteClusters);
                        // simulate scenario where the local cluster is also registered as a remote one
                        SearchShardIterator remoteIterator = createSearchShardIterator(
                            i,
                            index,
                            OriginalIndicesTests.randomOriginalIndices(),
                            remoteClusterAlias
                        );
                        remoteShardIterators.add(remoteIterator);
                        assert remoteClusterAlias.equals(localClusterAlias) == false;
                        if (remoteClusterAlias.compareTo(localClusterAlias) < 0) {
                            expected.add(remoteIterator);
                            expected.add(localIterator);
                        } else {
                            expected.add(localIterator);
                            expected.add(remoteIterator);
                        }
                    } else {
                        expected.add(localIterator);
                    }
                } else if (rarely()) {
                    int numClusters = randomIntBetween(1, remoteClusters.length);
                    for (int k = 0; k < numClusters; k++) {
                        // simulate scenario where the same cluster is registered multiple times with different aliases
                        String clusterAlias = remoteClusters[k];
                        SearchShardIterator iterator = createSearchShardIterator(
                            i,
                            index,
                            OriginalIndicesTests.randomOriginalIndices(),
                            clusterAlias
                        );
                        expected.add(iterator);
                        remoteShardIterators.add(iterator);
                    }
                } else {
                    SearchShardIterator iterator = createSearchShardIterator(
                        i,
                        index,
                        OriginalIndicesTests.randomOriginalIndices(),
                        randomFrom(remoteClusters)
                    );
                    expected.add(iterator);
                    remoteShardIterators.add(iterator);
                }
            }
        }

        Collections.shuffle(localShardIterators, random());
        Collections.shuffle(remoteShardIterators, random());

        List<SearchShardIterator> groupShardsIterator = TransportSearchAction.mergeShardsIterators(
            localShardIterators,
            remoteShardIterators
        );
        List<SearchShardIterator> result = new ArrayList<>();
        for (SearchShardIterator searchShardIterator : groupShardsIterator) {
            result.add(searchShardIterator);
        }
        result.sort(SearchShardIterator::compareTo);
        assertEquals(expected, result);
    }

    public void testProcessRemoteShards() {
        Map<String, SearchShardsResponse> searchShardsResponseMap = new LinkedHashMap<>();
        // first cluster - new response
        {
            List<DiscoveryNode> nodes = List.of(DiscoveryNodeUtils.create("node1"), DiscoveryNodeUtils.create("node2"));
            Map<String, AliasFilter> aliasFilters1 = Map.of(
                "foo_id",
                AliasFilter.of(new TermsQueryBuilder("foo", "bar"), "some_alias_for_foo", "some_other_foo_alias"),
                "bar_id",
                AliasFilter.of(new MatchAllQueryBuilder(), Strings.EMPTY_ARRAY)
            );
            List<SearchShardsGroup> groups = List.of(
                new SearchShardsGroup(new ShardId("foo", "foo_id", 0), List.of("node1", "node2"), false, SplitShardCountSummary.UNSET),
                new SearchShardsGroup(new ShardId("foo", "foo_id", 1), List.of("node2", "node1"), true, SplitShardCountSummary.UNSET),
                new SearchShardsGroup(new ShardId("bar", "bar_id", 0), List.of("node2", "node1"), false, SplitShardCountSummary.UNSET)
            );
            searchShardsResponseMap.put("test_cluster_1", new SearchShardsResponse(groups, 0, nodes, aliasFilters1));
        }
        // second cluster - legacy response
        {
            DiscoveryNode[] nodes2 = new DiscoveryNode[] { DiscoveryNodeUtils.create("node3") };
            ClusterSearchShardsGroup[] groups2 = new ClusterSearchShardsGroup[] {
                new ClusterSearchShardsGroup(
                    new ShardId("xyz", "xyz_id", 0),
                    new ShardRouting[] { TestShardRouting.newShardRouting("xyz", 0, "node3", true, ShardRoutingState.STARTED) }
                ) };
            Map<String, AliasFilter> aliasFilters2 = Map.of("xyz", AliasFilter.of(null, "some_alias_for_xyz"));
            searchShardsResponseMap.put(
                "test_cluster_2",
                SearchShardsResponse.fromLegacyResponse(new ClusterSearchShardsResponse(groups2, nodes2, aliasFilters2))
            );
        }
        Map<String, OriginalIndices> remoteIndicesByCluster = Map.of(
            "test_cluster_1",
            new OriginalIndices(new String[] { "fo*", "ba*" }, SearchRequest.DEFAULT_INDICES_OPTIONS),
            "test_cluster_2",
            new OriginalIndices(new String[] { "x*" }, SearchRequest.DEFAULT_INDICES_OPTIONS)
        );
        Map<String, AliasFilter> aliasFilters = new HashMap<>();
        searchShardsResponseMap.values().forEach(r -> aliasFilters.putAll(r.getAliasFilters()));
        List<SearchShardIterator> iteratorList = TransportSearchAction.getRemoteShardsIterator(
            searchShardsResponseMap,
            remoteIndicesByCluster,
            aliasFilters
        );
        assertThat(iteratorList, hasSize(4));
        {
            SearchShardIterator shardIt = iteratorList.get(0);
            assertTrue(shardIt.prefiltered());
            assertFalse(shardIt.skip());
            assertThat(shardIt.shardId(), equalTo(new ShardId("foo", "foo_id", 0)));
            assertArrayEquals(new String[] { "some_alias_for_foo", "some_other_foo_alias" }, shardIt.getOriginalIndices().indices());
            assertEquals("test_cluster_1", shardIt.getClusterAlias());
            assertEquals("foo", shardIt.shardId().getIndexName());
            SearchShardTarget shard = shardIt.nextOrNull();
            assertNotNull(shard);
            assertEquals(shard.getShardId().getIndexName(), "foo");
            assertThat(shard.getNodeId(), equalTo("node1"));
            shard = shardIt.nextOrNull();
            assertNotNull(shard);
            assertEquals(shard.getShardId().getIndexName(), "foo");
            assertThat(shard.getNodeId(), equalTo("node2"));
            assertNull(shardIt.nextOrNull());
        }
        {
            SearchShardIterator shardIt = iteratorList.get(1);
            assertTrue(shardIt.prefiltered());
            assertTrue(shardIt.skip());
            assertThat(shardIt.shardId(), equalTo(new ShardId("foo", "foo_id", 1)));
            assertArrayEquals(new String[] { "some_alias_for_foo", "some_other_foo_alias" }, shardIt.getOriginalIndices().indices());
            assertEquals("test_cluster_1", shardIt.getClusterAlias());
            assertEquals("foo", shardIt.shardId().getIndexName());
            SearchShardTarget shard = shardIt.nextOrNull();
            assertNotNull(shard);
            assertEquals(shard.getShardId().getIndexName(), "foo");
            assertThat(shard.getNodeId(), equalTo("node2"));
            shard = shardIt.nextOrNull();
            assertNotNull(shard);
            assertEquals(shard.getShardId().getIndexName(), "foo");
            assertThat(shard.getNodeId(), equalTo("node1"));
            assertNull(shardIt.nextOrNull());
        }
        {
            SearchShardIterator shardIt = iteratorList.get(2);
            assertTrue(shardIt.prefiltered());
            assertFalse(shardIt.skip());
            assertThat(shardIt.shardId(), equalTo(new ShardId("bar", "bar_id", 0)));
            assertArrayEquals(new String[] { "bar" }, shardIt.getOriginalIndices().indices());
            assertEquals("test_cluster_1", shardIt.getClusterAlias());
            SearchShardTarget shard = shardIt.nextOrNull();
            assertNotNull(shard);
            assertEquals(shard.getShardId().getIndexName(), "bar");
            assertThat(shard.getNodeId(), equalTo("node2"));
            shard = shardIt.nextOrNull();
            assertNotNull(shard);
            assertEquals(shard.getShardId().getIndexName(), "bar");
            assertThat(shard.getNodeId(), equalTo("node1"));
            assertNull(shardIt.nextOrNull());
        }
        {
            SearchShardIterator shardIt = iteratorList.get(3);
            assertFalse(shardIt.prefiltered());
            assertFalse(shardIt.skip());
            assertArrayEquals(new String[] { "some_alias_for_xyz" }, shardIt.getOriginalIndices().indices());
            assertThat(shardIt.shardId(), equalTo(new ShardId("xyz", "xyz_id", 0)));
            assertEquals("test_cluster_2", shardIt.getClusterAlias());
            SearchShardTarget shard = shardIt.nextOrNull();
            assertNotNull(shard);
            assertEquals(shard.getShardId().getIndexName(), "xyz");
            assertThat(shard.getNodeId(), equalTo("node3"));
            assertNull(shardIt.nextOrNull());
        }
    }

    public void testBuildConnectionLookup() {
        Function<String, DiscoveryNode> localNodes = (nodeId) -> DiscoveryNodeUtils.create(
            "local-" + nodeId,
            new TransportAddress(TransportAddress.META_ADDRESS, 1024)
        );
        BiFunction<String, String, DiscoveryNode> remoteNodes = (clusterAlias, nodeId) -> DiscoveryNodeUtils.create(
            "remote-" + nodeId,
            new TransportAddress(TransportAddress.META_ADDRESS, 2048)
        );
        BiFunction<String, DiscoveryNode, Transport.Connection> nodeToConnection = (clusterAlias, node) -> new Transport.Connection() {
            @Override
            public DiscoveryNode getNode() {
                return node;
            }

            @Override
            public TransportVersion getTransportVersion() {
                return TransportVersion.current();
            }

            @Override
            public void sendRequest(long requestId, String action, TransportRequest request, TransportRequestOptions options)
                throws TransportException {}

            @Override
            public void addCloseListener(ActionListener<Void> listener) {}

            @Override
            public void addRemovedListener(ActionListener<Void> listener) {}

            @Override
            public boolean isClosed() {
                return false;
            }

            @Override
            public void close() {}

            @Override
            public void incRef() {}

            @Override
            public boolean tryIncRef() {
                return true;
            }

            @Override
            public boolean decRef() {
                assert false : "shouldn't release a mock connection";
                return false;
            }

            @Override
            public boolean hasReferences() {
                return true;
            }

            @Override
            public void onRemoved() {
                assert false : "shouldn't remove a mock connection";
            }
        };

        {
            BiFunction<String, String, Transport.Connection> connectionLookup = TransportSearchAction.buildConnectionLookup(
                null,
                localNodes,
                remoteNodes,
                nodeToConnection
            );

            Transport.Connection localConnection = connectionLookup.apply(null, randomAlphaOfLengthBetween(5, 10));
            assertThat(localConnection.getNode().getId(), startsWith("local-"));
            Transport.Connection remoteConnection = connectionLookup.apply(
                randomAlphaOfLengthBetween(5, 10),
                randomAlphaOfLengthBetween(5, 10)
            );
            assertThat(remoteConnection.getNode().getId(), startsWith("remote-"));
        }
        {
            String requestClusterAlias = randomAlphaOfLengthBetween(5, 10);
            BiFunction<String, String, Transport.Connection> connectionLookup = TransportSearchAction.buildConnectionLookup(
                requestClusterAlias,
                localNodes,
                remoteNodes,
                nodeToConnection
            );

            Transport.Connection localConnection = connectionLookup.apply(requestClusterAlias, randomAlphaOfLengthBetween(5, 10));
            assertThat(localConnection.getNode().getId(), startsWith("local-"));
        }
    }

    private MockTransportService[] startTransport(
        int numClusters,
        DiscoveryNode[] nodes,
        Map<String, OriginalIndices> remoteIndices,
        Settings.Builder settingsBuilder,
        boolean skipUnavailable
    ) {
        MockTransportService[] mockTransportServices = new MockTransportService[numClusters];
        for (int i = 0; i < numClusters; i++) {
            List<DiscoveryNode> knownNodes = new CopyOnWriteArrayList<>();
            MockTransportService remoteSeedTransport = RemoteClusterConnectionTests.startTransport(
                "node_remote" + i,
                knownNodes,
                VersionInformation.CURRENT,
                TransportVersion.current(),
                threadPool
            );
            mockTransportServices[i] = remoteSeedTransport;
            DiscoveryNode remoteSeedNode = remoteSeedTransport.getLocalNode();
            knownNodes.add(remoteSeedNode);
            nodes[i] = remoteSeedNode;
            settingsBuilder.put("cluster.remote.remote" + i + ".seeds", remoteSeedNode.getAddress().toString());
            settingsBuilder.put("cluster.remote.remote" + i + ".skip_unavailable", Boolean.toString(skipUnavailable));
            remoteIndices.put("remote" + i, new OriginalIndices(new String[] { "index" }, IndicesOptions.lenientExpandOpen()));
        }
        return mockTransportServices;
    }

    public void testCCSRemoteReduceMergeFails() throws Exception {
        int numClusters = randomIntBetween(2, 10);
        DiscoveryNode[] nodes = new DiscoveryNode[numClusters];
        Map<String, OriginalIndices> remoteIndicesByCluster = new HashMap<>();
        Settings.Builder builder = Settings.builder();
        boolean skipUnavailable = randomBoolean();
        MockTransportService[] mockTransportServices = startTransport(numClusters, nodes, remoteIndicesByCluster, builder, skipUnavailable);
        Settings settings = builder.build();
        boolean local = randomBoolean();
        OriginalIndices localIndices = local ? new OriginalIndices(new String[] { "index" }, SearchRequest.DEFAULT_INDICES_OPTIONS) : null;
        TransportSearchAction.SearchTimeProvider timeProvider = new TransportSearchAction.SearchTimeProvider(0, 0, () -> 0);
        ResolvedIndices mockResolvedIndices = createMockResolvedIndices(localIndices, remoteIndicesByCluster);

        try (
            MockTransportService service = MockTransportService.createNewService(
                settings,
                VersionInformation.CURRENT,
                TransportVersion.current(),
                threadPool,
                null
            )
        ) {
            service.start();
            service.acceptIncomingRequests();
            RemoteClusterService remoteClusterService = service.getRemoteClusterService();
            SearchRequest searchRequest = new SearchRequest();
            searchRequest.preference("null_target");
            final CountDownLatch latch = new CountDownLatch(1);
            SetOnce<Tuple<SearchRequest, ActionListener<SearchResponse>>> setOnce = new SetOnce<>();
            AtomicReference<Exception> failure = new AtomicReference<>();
            LatchedActionListener<SearchResponse> listener = new LatchedActionListener<>(
                ActionListener.wrap(r -> fail("no response expected"), failure::set),
                latch
            );

            TaskId parentTaskId = new TaskId("n", 1);
            SearchTask task = new SearchTask(2, "search", "search", () -> "desc", parentTaskId, Collections.emptyMap());
            TransportSearchAction.ccsRemoteReduce(
                task,
                parentTaskId,
                searchRequest,
                mockResolvedIndices,
                new SearchResponse.Clusters(localIndices, remoteIndicesByCluster, true, alias -> randomBoolean()),
                timeProvider,
                emptyReduceContextBuilder(),
                remoteClusterService,
                threadPool,
                listener,
                (r, l) -> setOnce.set(Tuple.tuple(r, l)),
                service,
                null,
                newLimitedBreaker(ByteSizeValue.ofMb(100)),
                TransportRequestOptions.EMPTY
            );
            if (localIndices == null) {
                assertNull(setOnce.get());
            } else {
                Tuple<SearchRequest, ActionListener<SearchResponse>> tuple = setOnce.get();
                assertEquals("", tuple.v1().getLocalClusterAlias());
                assertThat(tuple.v2(), instanceOf(TransportSearchAction.CCSActionListener.class));
                resolveWithEmptySearchResponse(tuple);
            }
            awaitLatch(latch, 5, TimeUnit.SECONDS);
            assertNotNull(failure.get());
            // the intention here is not to test that we throw NPE, rather to trigger a situation that makes
            // SearchResponseMerger#getMergedResponse fail unexpectedly and verify that the listener is properly notified with the NPE
            assertThat(failure.get(), instanceOf(NullPointerException.class));
            assertEquals(0, service.getConnectionManager().size());
        } finally {
            for (MockTransportService mockTransportService : mockTransportServices) {
                mockTransportService.close();
            }
        }
    }

    public void testCCSRemoteReduce() throws Exception {
        testCCSRemoteReduce(false);
        testCCSRemoteReduce(true);
    }

    private void testCCSRemoteReduce(boolean local) throws Exception {
        int numClusters = randomIntBetween(1, 10);
        DiscoveryNode[] nodes = new DiscoveryNode[numClusters];
        Map<String, OriginalIndices> remoteIndicesByCluster = new HashMap<>();
        Settings.Builder builder = Settings.builder();
        boolean skipUnavailable = randomBoolean();
        MockTransportService[] mockTransportServices = startTransport(numClusters, nodes, remoteIndicesByCluster, builder, skipUnavailable);
        Settings settings = builder.build();
        OriginalIndices localIndices = local ? new OriginalIndices(new String[] { "index" }, SearchRequest.DEFAULT_INDICES_OPTIONS) : null;
        int totalClusters = numClusters + (local ? 1 : 0);
        TransportSearchAction.SearchTimeProvider timeProvider = new TransportSearchAction.SearchTimeProvider(0, 0, () -> 0);
        ResolvedIndices mockResolvedIndices = createMockResolvedIndices(localIndices, remoteIndicesByCluster);

        try (
            MockTransportService service = MockTransportService.createNewService(
                settings,
                VersionInformation.CURRENT,
                TransportVersion.current(),
                threadPool,
                null
            )
        ) {
            service.start();
            service.acceptIncomingRequests();
            RemoteClusterService remoteClusterService = service.getRemoteClusterService();
            // using from: 0 and size: 10
            {
                SearchRequest searchRequest = new SearchRequest();
                final CountDownLatch latch = new CountDownLatch(1);
                SetOnce<Tuple<SearchRequest, ActionListener<SearchResponse>>> setOnce = new SetOnce<>();
                final SetOnce<SearchResponse> response = new SetOnce<>();
                LatchedActionListener<SearchResponse> listener = new LatchedActionListener<>(
                    ActionTestUtils.assertNoFailureListener(newValue -> {
                        newValue.incRef();
                        response.set(newValue);
                    }),
                    latch
                );
                TaskId parentTaskId = new TaskId("n", 1);
                SearchTask task = new SearchTask(2, "search", "search", () -> "desc", parentTaskId, Collections.emptyMap());
                TransportSearchAction.ccsRemoteReduce(
                    task,
                    parentTaskId,
                    searchRequest,
                    mockResolvedIndices,
                    new SearchResponse.Clusters(localIndices, remoteIndicesByCluster, true, alias -> randomBoolean()),
                    timeProvider,
                    emptyReduceContextBuilder(),
                    remoteClusterService,
                    threadPool,
                    listener,
                    (r, l) -> setOnce.set(Tuple.tuple(r, l)),
                    service,
                    null,
                    newLimitedBreaker(ByteSizeValue.ofMb(100)),
                    TransportRequestOptions.EMPTY
                );
                if (localIndices == null) {
                    assertNull(setOnce.get());
                } else {
                    Tuple<SearchRequest, ActionListener<SearchResponse>> tuple = setOnce.get();
                    assertEquals("", tuple.v1().getLocalClusterAlias());
                    assertThat(tuple.v2(), instanceOf(TransportSearchAction.CCSActionListener.class));
                    resolveWithEmptySearchResponse(tuple);
                }
                awaitLatch(latch, 5, TimeUnit.SECONDS);

                SearchResponse searchResponse = response.get();
                try {
                    assertEquals(0, searchResponse.getClusters().getClusterStateCount(SearchResponse.Cluster.Status.SKIPPED));
                    assertEquals(0, searchResponse.getClusters().getClusterStateCount(SearchResponse.Cluster.Status.RUNNING));
                    assertEquals(0, searchResponse.getClusters().getClusterStateCount(SearchResponse.Cluster.Status.PARTIAL));
                    assertEquals(0, searchResponse.getClusters().getClusterStateCount(SearchResponse.Cluster.Status.FAILED));
                    assertEquals(totalClusters, searchResponse.getClusters().getTotal());
                    assertEquals(
                        totalClusters,
                        searchResponse.getClusters().getClusterStateCount(SearchResponse.Cluster.Status.SUCCESSFUL)
                    );
                    assertEquals(totalClusters == 1 ? 1 : totalClusters + 1, searchResponse.getNumReducePhases());
                } finally {
                    searchResponse.decRef();
                }
            }

            // using from: 3 and size: 2
            {
                SearchSourceBuilder sourceBuilder = new SearchSourceBuilder().from(3).size(2).trackTotalHitsUpTo(7);
                SearchRequest searchRequest = new SearchRequest(new String[] { "*", "*:*" }, sourceBuilder);
                final CountDownLatch latch = new CountDownLatch(1);
                SetOnce<Tuple<SearchRequest, ActionListener<SearchResponse>>> setOnce = new SetOnce<>();
                final SetOnce<SearchResponse> response = new SetOnce<>();
                LatchedActionListener<SearchResponse> listener = new LatchedActionListener<>(
                    ActionTestUtils.assertNoFailureListener(newValue -> {
                        newValue.incRef();
                        response.set(newValue);
                    }),
                    latch
                );
                TaskId parentTaskId = new TaskId("n", 1);
                SearchTask task = new SearchTask(2, "search", "search", () -> "desc", parentTaskId, Collections.emptyMap());
                TransportSearchAction.ccsRemoteReduce(
                    task,
                    parentTaskId,
                    searchRequest,
                    mockResolvedIndices,
                    new SearchResponse.Clusters(localIndices, remoteIndicesByCluster, true, alias -> randomBoolean()),
                    timeProvider,
                    emptyReduceContextBuilder(),
                    remoteClusterService,
                    threadPool,
                    listener,
                    (r, l) -> setOnce.set(Tuple.tuple(r, l)),
                    service,
                    null,
                    newLimitedBreaker(ByteSizeValue.ofMb(100)),
                    TransportRequestOptions.EMPTY
                );
                if (localIndices == null) {
                    assertNull(setOnce.get());
                } else {
                    Tuple<SearchRequest, ActionListener<SearchResponse>> tuple = setOnce.get();
                    assertEquals("", tuple.v1().getLocalClusterAlias());
                    assertThat(tuple.v2(), instanceOf(TransportSearchAction.CCSActionListener.class));
                    resolveWithEmptySearchResponse(tuple);
                }
                awaitLatch(latch, 5, TimeUnit.SECONDS);

                SearchResponse searchResponse = response.get();
                try {
                    if (totalClusters > 1) {
                        try (SearchResponseMerger merger = task.getSearchResponseMergerSupplier().get()) {
                            assertEquals(3, merger.from);
                            assertEquals(2, merger.size);
                            assertEquals(7, merger.trackTotalHitsUpTo);
                        }
                    }
                    assertEquals(0, searchResponse.getClusters().getClusterStateCount(SearchResponse.Cluster.Status.SKIPPED));
                    assertEquals(0, searchResponse.getClusters().getClusterStateCount(SearchResponse.Cluster.Status.RUNNING));
                    assertEquals(0, searchResponse.getClusters().getClusterStateCount(SearchResponse.Cluster.Status.PARTIAL));
                    assertEquals(0, searchResponse.getClusters().getClusterStateCount(SearchResponse.Cluster.Status.FAILED));
                    assertEquals(totalClusters, searchResponse.getClusters().getTotal());
                    assertEquals(
                        totalClusters,
                        searchResponse.getClusters().getClusterStateCount(SearchResponse.Cluster.Status.SUCCESSFUL)
                    );
                    assertEquals(totalClusters == 1 ? 1 : totalClusters + 1, searchResponse.getNumReducePhases());
                } finally {
                    searchResponse.decRef();
                }
            }

        } finally {
            for (MockTransportService mockTransportService : mockTransportServices) {
                mockTransportService.close();
            }
        }
    }

    public void testCCSRemoteReduceWhereRemoteClustersFail() throws Exception {
        int numClusters = randomIntBetween(1, 10);
        DiscoveryNode[] nodes = new DiscoveryNode[numClusters];
        Map<String, OriginalIndices> remoteIndicesByCluster = new HashMap<>();
        Settings.Builder builder = Settings.builder();
        boolean skipUnavailable = randomBoolean();
        MockTransportService[] mockTransportServices = startTransport(numClusters, nodes, remoteIndicesByCluster, builder, skipUnavailable);
        Settings settings = builder.build();
        boolean local = randomBoolean();
        OriginalIndices localIndices = local ? new OriginalIndices(new String[] { "index" }, SearchRequest.DEFAULT_INDICES_OPTIONS) : null;
        TransportSearchAction.SearchTimeProvider timeProvider = new TransportSearchAction.SearchTimeProvider(0, 0, () -> 0);
        ResolvedIndices mockResolvedIndices = createMockResolvedIndices(localIndices, remoteIndicesByCluster);

        try (
            MockTransportService service = MockTransportService.createNewService(
                settings,
                VersionInformation.CURRENT,
                TransportVersion.current(),
                threadPool,
                null
            )
        ) {
            service.start();
            service.acceptIncomingRequests();
            RemoteClusterService remoteClusterService = service.getRemoteClusterService();
            {
                SearchRequest searchRequest = new SearchRequest();
                searchRequest.preference("index_not_found");
                final CountDownLatch latch = new CountDownLatch(1);
                SetOnce<Tuple<SearchRequest, ActionListener<SearchResponse>>> setOnce = new SetOnce<>();
                AtomicReference<Exception> failure = new AtomicReference<>();
                LatchedActionListener<SearchResponse> listener = new LatchedActionListener<>(ActionListener.wrap(r -> {
                    if (skipUnavailable) {
                        assertThat(r.getClusters().getClusterStateCount(SearchResponse.Cluster.Status.SKIPPED), equalTo(numClusters));
                    } else {
                        fail("no response expected");  // failure should be returned, not SearchResponse
                    }
                }, failure::set), latch);

                TaskId parentTaskId = new TaskId("n", 1);
                SearchTask task = new SearchTask(2, "search", "search", () -> "desc", parentTaskId, Collections.emptyMap());
                TransportSearchAction.ccsRemoteReduce(
                    task,
                    parentTaskId,
                    searchRequest,
                    mockResolvedIndices,
                    new SearchResponse.Clusters(localIndices, remoteIndicesByCluster, true, alias -> randomBoolean()),
                    timeProvider,
                    emptyReduceContextBuilder(),
                    remoteClusterService,
                    threadPool,
                    listener,
                    (r, l) -> setOnce.set(Tuple.tuple(r, l)),
                    service,
                    null,
                    newLimitedBreaker(ByteSizeValue.ofMb(100)),
                    TransportRequestOptions.EMPTY
                );
                if (localIndices == null) {
                    assertNull(setOnce.get());
                } else {
                    Tuple<SearchRequest, ActionListener<SearchResponse>> tuple = setOnce.get();
                    assertEquals("", tuple.v1().getLocalClusterAlias());
                    assertThat(tuple.v2(), instanceOf(TransportSearchAction.CCSActionListener.class));
                    resolveWithEmptySearchResponse(tuple);
                }
                awaitLatch(latch, 5, TimeUnit.SECONDS);
                if (skipUnavailable) {
                    assertNull(failure.get());
                } else {
                    assertNotNull(failure.get());
                    assertThat(failure.get(), instanceOf(RemoteTransportException.class));
                    RemoteTransportException remoteTransportException = (RemoteTransportException) failure.get();
                    assertEquals(RestStatus.NOT_FOUND, remoteTransportException.status());
                }
            }

        } finally {
            for (MockTransportService mockTransportService : mockTransportServices) {
                mockTransportService.close();
            }
        }
    }

    public void testCCSRemoteReduceWithDisconnectedRemoteClusters() throws Exception {
        int numClusters = randomIntBetween(1, 10);
        DiscoveryNode[] nodes = new DiscoveryNode[numClusters];
        Map<String, OriginalIndices> remoteIndicesByCluster = new HashMap<>();
        Settings.Builder builder = Settings.builder();
        MockTransportService[] mockTransportServices = startTransport(numClusters, nodes, remoteIndicesByCluster, builder, false);
        Settings settings = builder.build();
        boolean local = randomBoolean();
        OriginalIndices localIndices = local ? new OriginalIndices(new String[] { "index" }, SearchRequest.DEFAULT_INDICES_OPTIONS) : null;
        int totalClusters = numClusters + (local ? 1 : 0);
        TransportSearchAction.SearchTimeProvider timeProvider = new TransportSearchAction.SearchTimeProvider(0, 0, () -> 0);
        ResolvedIndices mockResolvedIndices = createMockResolvedIndices(localIndices, remoteIndicesByCluster);

        try (
            MockTransportService service = MockTransportService.createNewService(
                settings,
                VersionInformation.CURRENT,
                TransportVersion.current(),
                threadPool,
                null
            )
        ) {
            service.start();
            service.acceptIncomingRequests();
            RemoteClusterService remoteClusterService = service.getRemoteClusterService();

            int numDisconnectedClusters = randomIntBetween(1, numClusters);
            Set<DiscoveryNode> disconnectedNodes = Sets.newHashSetWithExpectedSize(numDisconnectedClusters);
            Set<Integer> disconnectedNodesIndices = Sets.newHashSetWithExpectedSize(numDisconnectedClusters);
            while (disconnectedNodes.size() < numDisconnectedClusters) {
                int i = randomIntBetween(0, numClusters - 1);
                if (disconnectedNodes.add(nodes[i])) {
                    assertTrue(disconnectedNodesIndices.add(i));
                }
            }

            CountDownLatch disconnectedLatch = new CountDownLatch(numDisconnectedClusters);
            RemoteClusterServiceTests.addConnectionListener(
                remoteClusterService,
                remoteIndicesByCluster.keySet(),
                new TransportConnectionListener() {
                    @Override
                    public void onNodeDisconnected(DiscoveryNode node, @Nullable Exception closeException) {
                        if (disconnectedNodes.remove(node)) {
                            disconnectedLatch.countDown();
                        }
                    }
                }
            );
            for (DiscoveryNode disconnectedNode : disconnectedNodes) {
                service.addFailToSendNoConnectRule(disconnectedNode.getAddress());
            }

            {
                SearchRequest searchRequest = new SearchRequest();
                final CountDownLatch latch = new CountDownLatch(1);
                SetOnce<Tuple<SearchRequest, ActionListener<SearchResponse>>> setOnce = new SetOnce<>();
                AtomicReference<Exception> failure = new AtomicReference<>();
                LatchedActionListener<SearchResponse> listener = new LatchedActionListener<>(
                    ActionListener.wrap(r -> fail("no response expected"), failure::set),
                    latch
                );
                TaskId parentTaskId = new TaskId("n", 1);
                SearchTask task = new SearchTask(2, "search", "search", () -> "desc", parentTaskId, Collections.emptyMap());
                TransportSearchAction.ccsRemoteReduce(
                    task,
                    parentTaskId,
                    searchRequest,
                    mockResolvedIndices,
                    new SearchResponse.Clusters(localIndices, remoteIndicesByCluster, true, alias -> randomBoolean()),
                    timeProvider,
                    emptyReduceContextBuilder(),
                    remoteClusterService,
                    threadPool,
                    listener,
                    (r, l) -> setOnce.set(Tuple.tuple(r, l)),
                    service,
                    null,
                    newLimitedBreaker(ByteSizeValue.ofMb(100)),
                    TransportRequestOptions.EMPTY
                );
                if (localIndices == null) {
                    assertNull(setOnce.get());
                } else {
                    Tuple<SearchRequest, ActionListener<SearchResponse>> tuple = setOnce.get();
                    assertEquals("", tuple.v1().getLocalClusterAlias());
                    assertThat(tuple.v2(), instanceOf(TransportSearchAction.CCSActionListener.class));
                    resolveWithEmptySearchResponse(tuple);
                }
                awaitLatch(latch, 5, TimeUnit.SECONDS);
                assertNotNull(failure.get());
                assertThat(failure.get(), instanceOf(RemoteTransportException.class));
                assertThat(failure.get().getMessage(), containsString("error while communicating with remote cluster ["));
                assertThat(failure.get().getCause(), instanceOf(NodeDisconnectedException.class));
            }

            // setting skip_unavailable to true for all the disconnected clusters will make the request succeed again
            for (int i : disconnectedNodesIndices) {
                RemoteClusterServiceTests.updateSkipUnavailable(remoteClusterService, "remote" + i, true);
            }

            {
                SearchRequest searchRequest = new SearchRequest();
                final CountDownLatch latch = new CountDownLatch(1);
                SetOnce<Tuple<SearchRequest, ActionListener<SearchResponse>>> setOnce = new SetOnce<>();
                SetOnce<SearchResponse> response = new SetOnce<>();
                LatchedActionListener<SearchResponse> listener = new LatchedActionListener<>(
                    ActionTestUtils.assertNoFailureListener(newValue -> {
                        newValue.mustIncRef();
                        response.set(newValue);
                    }),
                    latch
                );
                Set<String> clusterAliases = new HashSet<>(remoteClusterService.getRegisteredRemoteClusterNames());
                if (localIndices != null) {
                    clusterAliases.add("");
                }
                TaskId parentTaskId = new TaskId("n", 1);
                SearchTask task = new SearchTask(2, "search", "search", () -> "desc", parentTaskId, Collections.emptyMap());
                TransportSearchAction.ccsRemoteReduce(
                    task,
                    parentTaskId,
                    searchRequest,
                    mockResolvedIndices,
                    new SearchResponse.Clusters(localIndices, remoteIndicesByCluster, true, alias -> randomBoolean()),
                    timeProvider,
                    emptyReduceContextBuilder(),
                    remoteClusterService,
                    threadPool,
                    listener,
                    (r, l) -> setOnce.set(Tuple.tuple(r, l)),
                    service,
                    null,
                    newLimitedBreaker(ByteSizeValue.ofMb(100)),
                    TransportRequestOptions.EMPTY
                );
                if (localIndices == null) {
                    assertNull(setOnce.get());
                } else {
                    Tuple<SearchRequest, ActionListener<SearchResponse>> tuple = setOnce.get();
                    assertEquals("", tuple.v1().getLocalClusterAlias());
                    assertThat(tuple.v2(), instanceOf(TransportSearchAction.CCSActionListener.class));
                    resolveWithEmptySearchResponse(tuple);
                }
                awaitLatch(latch, 5, TimeUnit.SECONDS);

                SearchResponse searchResponse = response.get();
                try {
                    assertEquals(
                        disconnectedNodesIndices.size(),
                        searchResponse.getClusters().getClusterStateCount(SearchResponse.Cluster.Status.SKIPPED)
                    );
                    assertEquals(totalClusters, searchResponse.getClusters().getTotal());
                    int successful = totalClusters - disconnectedNodesIndices.size();
                    assertEquals(successful, searchResponse.getClusters().getClusterStateCount(SearchResponse.Cluster.Status.SUCCESSFUL));
                    assertEquals(0, searchResponse.getClusters().getClusterStateCount(SearchResponse.Cluster.Status.RUNNING));
                    assertEquals(0, searchResponse.getClusters().getClusterStateCount(SearchResponse.Cluster.Status.PARTIAL));
                    assertEquals(0, searchResponse.getClusters().getClusterStateCount(SearchResponse.Cluster.Status.FAILED));
                    assertEquals(successful == 0 ? 0 : successful + 1, searchResponse.getNumReducePhases());
                } finally {
                    searchResponse.decRef();
                }
            }

            // give transport service enough time to realize that the node is down, and to notify the connection listeners
            // so that RemoteClusterConnection is left with no connected nodes, hence it will retry connecting next
            assertTrue(disconnectedLatch.await(5, TimeUnit.SECONDS));

            service.clearAllRules();
            if (randomBoolean()) {
                for (int i : disconnectedNodesIndices) {
                    if (randomBoolean()) {
                        RemoteClusterServiceTests.updateSkipUnavailable(remoteClusterService, "remote" + i, true);
                    }
                }
            }

            // put the following in assert busy as connections are lazily reestablished
            assertBusy(() -> {
                SearchRequest searchRequest = new SearchRequest();
                final CountDownLatch latch = new CountDownLatch(1);
                SetOnce<Tuple<SearchRequest, ActionListener<SearchResponse>>> setOnce = new SetOnce<>();
                AtomicReference<SearchResponse> response = new AtomicReference<>();
                LatchedActionListener<SearchResponse> listener = new LatchedActionListener<>(
                    ActionTestUtils.assertNoFailureListener(newValue -> {
                        newValue.mustIncRef();
                        response.set(newValue);
                    }),
                    latch
                );
                Set<String> clusterAliases = new HashSet<>(remoteClusterService.getRegisteredRemoteClusterNames());
                if (localIndices != null) {
                    clusterAliases.add("");
                }
                TaskId parentTaskId = new TaskId("n", 1);
                SearchTask task = new SearchTask(2, "search", "search", () -> "desc", parentTaskId, Collections.emptyMap());
                TransportSearchAction.ccsRemoteReduce(
                    task,
                    parentTaskId,
                    searchRequest,
                    mockResolvedIndices,
                    new SearchResponse.Clusters(localIndices, remoteIndicesByCluster, true, alias -> randomBoolean()),
                    timeProvider,
                    emptyReduceContextBuilder(),
                    remoteClusterService,
                    threadPool,
                    listener,
                    (r, l) -> setOnce.set(Tuple.tuple(r, l)),
                    service,
                    null,
                    newLimitedBreaker(ByteSizeValue.ofMb(100)),
                    TransportRequestOptions.EMPTY
                );
                if (localIndices == null) {
                    assertNull(setOnce.get());
                } else {
                    Tuple<SearchRequest, ActionListener<SearchResponse>> tuple = setOnce.get();
                    assertEquals("", tuple.v1().getLocalClusterAlias());
                    assertThat(tuple.v2(), instanceOf(TransportSearchAction.CCSActionListener.class));
                    resolveWithEmptySearchResponse(tuple);
                }
                awaitLatch(latch, 5, TimeUnit.SECONDS);

                SearchResponse searchResponse = response.get();
                try {
                    assertEquals(0, searchResponse.getClusters().getClusterStateCount(SearchResponse.Cluster.Status.SKIPPED));
                    assertEquals(totalClusters, searchResponse.getClusters().getTotal());
                    assertEquals(
                        totalClusters,
                        searchResponse.getClusters().getClusterStateCount(SearchResponse.Cluster.Status.SUCCESSFUL)
                    );
                    assertEquals(0, searchResponse.getClusters().getClusterStateCount(SearchResponse.Cluster.Status.RUNNING));
                    assertEquals(0, searchResponse.getClusters().getClusterStateCount(SearchResponse.Cluster.Status.PARTIAL));
                    assertEquals(0, searchResponse.getClusters().getClusterStateCount(SearchResponse.Cluster.Status.FAILED));
                    assertEquals(totalClusters == 1 ? 1 : totalClusters + 1, searchResponse.getNumReducePhases());
                } finally {
                    searchResponse.decRef();
                }
            });
            assertEquals(0, service.getConnectionManager().size());
        } finally {
            for (MockTransportService mockTransportService : mockTransportServices) {
                mockTransportService.close();
            }
        }
    }

    /** A single remote cluster's hits stay on this node until the response built from them is released, so they stay charged until then. */
    public void testCCSRemoteReduceKeepsSingleClusterHitsCharged() throws Exception {
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(100));
        Tuple<SearchResponse, Exception> result = ccsRemoteReduceOneHitPerCluster(1, breaker);
        assertNull(result.v2());
        SearchResponse response = result.v1();
        try {
            assertEquals(1, response.getHits().getHits().length);
            assertTrue(response.hasCoordinatorFetchCharge());
            long hitsBytes = SearchResponseMerger.estimateHitBytes(response.getHits().getHits(), Set.of());
            assertThat(hitsBytes, greaterThan(0L));
            assertThat(breaker.getUsed(), equalTo(hitsBytes));
        } finally {
            response.decRef();
        }
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    /**
     * A trip fails the search even though every cluster can be skipped, with one cluster or several. With several, it trips on the second
     * response and releases the first.
     */
    public void testCCSRemoteReduceFailsWhenCoordinatorBreakerTrips() throws Exception {
        assertCoordinatorBreakerTripFailsSearch(1, ByteSizeValue.ZERO);
        long oneResponse = oneHitResponseBytes();
        assertCoordinatorBreakerTripFailsSearch(2, ByteSizeValue.ofBytes(oneResponse + oneResponse / 2));
    }

    private void assertCoordinatorBreakerTripFailsSearch(int numClusters, ByteSizeValue limit) throws Exception {
        CircuitBreaker breaker = newLimitedBreaker(limit);
        Tuple<SearchResponse, Exception> result = ccsRemoteReduceOneHitPerCluster(numClusters, breaker);
        assertNull(result.v1());
        assertThat(result.v2(), instanceOf(CircuitBreakingException.class));
        assertThat(breaker.getTrippedCount(), equalTo(1L));
        // The merger is released after the listener is notified.
        assertBusy(() -> assertThat(breaker.getUsed(), equalTo(0L)));
    }

    /**
     * With no room at all, each remote response trips on arrival, so there is one trip per cluster, and the search fails although every
     * cluster can be skipped.
     */
    public void testCCSRemoteReduceFailsWhenResponsesTripOnArrival() throws Exception {
        assertResponsesTripOnArrival(1);
        assertResponsesTripOnArrival(2);
    }

    private void assertResponsesTripOnArrival(int numClusters) throws Exception {
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ZERO);
        Tuple<SearchResponse, Exception> result = ccsRemoteReduceOneHitPerCluster(numClusters, breaker);
        assertNull(result.v1());
        assertThat(result.v2(), instanceOf(CircuitBreakingException.class));
        assertThat(breaker.getTrippedCount(), equalTo((long) numClusters));
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    /**
     * A search that resolved lookup values charges the request that sends it to a remote cluster to the request breaker while the
     * request is written. A trip while it is written is a trip on this node, so it fails the search even though every cluster can be
     * skipped.
     */
    public void testCCSRemoteReduceFailsWhenTheRequestTripsWhileWritten() throws Exception {
        for (int numClusters : new int[] { 1, 2 }) {
            CircuitBreaker requestBreaker = newLimitedBreaker(ByteSizeValue.ZERO);
            CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(100));
            Tuple<SearchResponse, Exception> result = ccsRemoteReduce(
                numClusters,
                breaker,
                TransportRequestOptions.of(null, TransportRequestOptions.Type.REG, requestBreaker),
                newSearchTask(),
                new SearchRequest().preference("null_target"),
                remote -> {}
            );
            assertNull(result.v1());
            assertThat(result.v2(), instanceOf(CircuitBreakingException.class));
            assertThat(requestBreaker.getTrippedCount(), greaterThan(0L));
            assertThat(requestBreaker.getUsed(), equalTo(0L));
            assertBusy(() -> assertThat(breaker.getUsed(), equalTo(0L)));
        }
    }

    public void testRemoteResponseHandlerReservesUnderTheMergerLabel() {
        var breaker = new SearchResponseMergerTests.LabelRecordingBreaker();
        var handler = new TransportSearchAction.RemoteResponseHandler(ActionListener.noop(), EsExecutors.DIRECT_EXECUTOR_SERVICE, breaker);
        handler.reserveResponseBytes(100).close();
        assertThat(breaker.charged, contains(SearchResponseMerger.BREAKER_LABEL));
    }

    /**
     * While a remote response is read, both its bytes and the values copied out of them are charged. The charge for the values is released
     * before the listener runs, which charges the hits itself.
     */
    public void testRemoteResponseHitsAreChargedWhileRead() throws IOException {
        int length = between(100_000, 1_000_000);
        long overhead = 4096;
        // A slice of the response, already charged with its bytes
        assertThat(
            chargedForReading(hit(0, new BytesArray(new byte[length]), "x")),
            both(greaterThan(SearchHitRamUsageEstimator.BASE_BYTES)).and(lessThan(overhead))
        );
        String latin1 = "x".repeat(length);
        assertThat(chargedForReading(hit(0, null, latin1)), both(greaterThan((long) length)).and(lessThan(length + overhead)));
        // One character outside Latin-1 makes the whole string take 2 bytes per character
        String utf16 = latin1 + "\u20ac";
        assertThat(chargedForReading(hit(0, null, utf16)), both(greaterThan(2L * length)).and(lessThan(2L * length + overhead)));
        // A small value takes a few bytes in the response, and a few hundred on the heap with the objects around it
        int fields = between(100, 1000);
        SearchHit manyFields = hit(0, null, "x");
        for (int i = 0; i < fields; i++) {
            manyFields.setDocumentField(new DocumentField("f" + i, List.of("x")));
        }
        assertThat(chargedForReading(manyFields), greaterThan(200L * fields));
    }

    /** Every part of a hit that is copied out of the response is charged, not only its document fields. */
    public void testRemoteResponseHitPartsAreChargedWhileRead() throws IOException {
        String text = "x".repeat(10_000);
        long withoutPart = chargedForReading(hit(0, null, "x"));
        Map<String, Consumer<SearchHit>> parts = Map.of(
            "metadata field",
            hit -> hit.addDocumentFields(Map.of(), Map.of("_meta", new DocumentField("_meta", List.of(text)))),
            "highlight",
            hit -> hit.highlightFields(Map.of("field", new HighlightField("field", new Text[] { new Text(text) }))),
            "explanation",
            hit -> hit.explanation(Explanation.match(1F, text)),
            "sort values",
            hit -> hit.sortValues(SearchSortValues.fromFormattedAndRaw(new Object[] { text }, new Object[] { 1L })),
            "raw sort values",
            hit -> hit.sortValues(SearchSortValues.fromFormattedAndRaw(new Object[] { 1L }, new Object[] { new BytesRef(text) })),
            "matched queries",
            hit -> hit.matchedQueries(Map.of(text, 1F))
        );
        for (Map.Entry<String, Consumer<SearchHit>> part : parts.entrySet()) {
            SearchHit hit = hit(0, null, "x");
            part.getValue().accept(hit);
            assertThat(part.getKey(), chargedForReading(hit), greaterThan(withoutPart + text.length()));
        }
    }

    /** Reads a response of one hit like {@code InboundHandler} does, and returns what was charged on top of its serialized bytes. */
    private static long chargedForReading(SearchHit hit) throws IOException {
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(10));
        AtomicLong usedInListener = new AtomicLong(-1);
        var handler = remoteResponseHandler(ActionListener.wrap(r -> usedInListener.set(breaker.getUsed()), ESTestCase::fail), breaker);
        final SearchResponse response;
        final long charged;
        try (ReleasableBytesReference bytes = serializeAndRelease(responseOf(hit))) {
            try (Releasable arrived = handler.reserveResponseBytes(bytes.length()); StreamInput in = bytes.streamInput()) {
                response = handler.read(in);
                charged = breaker.getUsed() - bytes.length();
            }
        }
        try {
            handler.handleResponse(response);
        } finally {
            response.decRef();
        }
        assertThat(usedInListener.get(), equalTo(0L));
        assertThat(breaker.getUsed(), equalTo(0L));
        return charged;
    }

    /**
     * A trip part-way through reading a remote response releases what was read so far, inner hits included, and reaches the listener as
     * the trip itself, so it counts as this node's failure and the cluster isn't skipped.
     */
    public void testRemoteResponseTripWhileReadReleasesHits() throws IOException {
        String value = "x".repeat((int) ShardResponseReservation.DECODED_CHUNK_BYTES / 2);
        SearchHit[] hits = new SearchHit[3];
        for (int i = 0; i < hits.length; i++) {
            hits[i] = hit(i, new BytesArray("{}"), "x");
            SearchHit innerHit = hit(i, new BytesArray("{}"), value);
            hits[i].setInnerHits(
                Map.of("inner", new SearchHits(new SearchHit[] { innerHit }, new TotalHits(1, TotalHits.Relation.EQUAL_TO), 1F))
            );
        }
        ReleasableBytesReference bytes = serializeAndRelease(responseOf(hits));
        // The breaker is checked once a chunk is charged, which is after the second hit is read. Both hits then hold their source and their
        // inner hit.
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofBytes(bytes.length() + value.length()));
        AtomicReference<Exception> failure = new AtomicReference<>();
        var handler = remoteResponseHandler(ActionListener.wrap(r -> fail("unexpected response"), failure::set), breaker);

        final CircuitBreakingException trip;
        try (Releasable arrived = handler.reserveResponseBytes(bytes.length()); StreamInput in = bytes.streamInput()) {
            trip = expectThrows(CircuitBreakingException.class, () -> handler.read(in));
            assertThat("the third hit was not read", in.available(), both(greaterThan(value.length())).and(lessThan(2 * value.length())));
        }
        bytes.close();
        assertFalse("a hit still holds the bytes of the response", bytes.hasReferences());
        handler.handleException(new RemoteTransportException("Failed to deserialize response", trip));
        assertSame(trip, failure.get());
        assertTrue(TransportSearchAction.isTripOnThisNode(failure.get()));
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    /**
     * The profile of a remote response carries the search source, whose terms values are charged when they are read from a request. They
     * are not charged here, since a trip after the hits are read would leak them.
     */
    public void testRemoteResponseProfileIsNotChargedWhileRead() throws IOException {
        SearchProfileResults profile = new SearchProfileResults(Map.of());
        List<String> terms = IntStream.range(0, 50_000).mapToObj(i -> "term" + i).toList();
        profile.setOriginalSource(new SearchSourceBuilder().query(new TermsQueryBuilder("field", terms)));
        SearchHits hits = new SearchHits(
            new SearchHit[] { hit(0, new BytesArray("{}"), "x") },
            new TotalHits(1, TotalHits.Relation.EQUAL_TO),
            1F
        );
        final ReleasableBytesReference bytes;
        try {
            bytes = serializeAndRelease(SearchResponseUtils.response(hits).profileResults(profile).build());
        } finally {
            hits.decRef();
        }
        // The terms values take more than a chunk, so charging them would check the breaker and trip it.
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofBytes(bytes.length() + ShardResponseReservation.DECODED_CHUNK_BYTES));
        var handler = remoteResponseHandler(ActionListener.wrap(r -> {}, ESTestCase::fail), breaker);
        var registry = new NamedWriteableRegistry(new SearchModule(Settings.EMPTY, List.of()).getNamedWriteables());
        try (
            Releasable arrived = handler.reserveResponseBytes(bytes.length());
            StreamInput in = new NamedWriteableAwareStreamInput(bytes.streamInput(), registry)
        ) {
            SearchResponse response = handler.read(in);
            try {
                assertThat(breaker.getUsed() - bytes.length(), both(greaterThan(0L)).and(lessThan(4096L)));
                handler.handleResponse(response);
            } finally {
                response.decRef();
            }
        }
        bytes.close();
        assertFalse("a hit still holds the bytes of the response", bytes.hasReferences());
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    /** The charge for reading a remote response is released when the response is rejected after the read. */
    public void testRemoteResponseReadChargeIsReleasedOnFailure() throws IOException {
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(10));
        AtomicReference<Exception> failure = new AtomicReference<>();
        var handler = remoteResponseHandler(ActionListener.wrap(r -> fail("unexpected response"), failure::set), breaker);
        try (ReleasableBytesReference bytes = serializeAndRelease(oneHitResponse()); StreamInput in = bytes.streamInput()) {
            handler.read(in).decRef();
        }
        assertThat(breaker.getUsed(), greaterThan(0L));
        TransportException serializationFailure = new TransportException("Failed to deserialize response");
        handler.handleException(serializationFailure);
        assertSame(serializationFailure, failure.get());
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    /**
     * A remote response fits as it arrives, and its hits fit once its bytes are released, but not both together while it is read. The
     * search fails although the cluster can be skipped.
     */
    public void testCCSRemoteReduceFailsWhenAResponseTripsWhileRead() throws Exception {
        String value = "x".repeat((int) ShardResponseReservation.DECODED_CHUNK_BYTES / 2);
        final int responseBytes;
        try (
            ReleasableBytesReference bytes = serializeAndRelease(responseOf(hit(0, null, value), hit(1, null, value), hit(2, null, value)))
        ) {
            responseBytes = bytes.length();
        }
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofBytes(responseBytes + value.length()));
        Tuple<SearchResponse, Exception> result = ccsRemoteReduce(
            1,
            breaker,
            newSearchTask(),
            new SearchRequest(),
            remote -> remote.addRequestHandlingBehavior(
                TransportSearchAction.NAME,
                (requestHandler, request, channel, task) -> ActionListener.respondAndRelease(
                    new ChannelActionListener<>(channel),
                    responseOf(hit(0, null, value), hit(1, null, value), hit(2, null, value))
                )
            )
        );
        assertNull(result.v1());
        assertThat(result.v2(), instanceOf(CircuitBreakingException.class));
        assertThat(breaker.getTrippedCount(), equalTo(1L));
        assertBusy(() -> assertThat(breaker.getUsed(), equalTo(0L)));
    }

    private static TransportSearchAction.RemoteResponseHandler remoteResponseHandler(
        ActionListener<SearchResponse> listener,
        CircuitBreaker breaker
    ) {
        return new TransportSearchAction.RemoteResponseHandler(listener, EsExecutors.DIRECT_EXECUTOR_SERVICE, breaker);
    }

    private static SearchHit hit(int docId, @Nullable BytesReference source, String fieldValue) {
        SearchHit hit = new SearchHit(docId, Integer.toString(docId));
        if (source != null) {
            hit.sourceRef(source);
        }
        hit.setDocumentField(new DocumentField("field", List.of(fieldValue)));
        return hit;
    }

    private static SearchResponse responseOf(SearchHit... hits) {
        SearchHits searchHits = new SearchHits(hits, new TotalHits(hits.length, TotalHits.Relation.EQUAL_TO), 1F);
        try {
            return SearchResponseUtils.successfulResponse(searchHits);
        } finally {
            searchHits.decRef();
        }
    }

    /** The serialized response in a buffer whose slices retain it, like a transport message. */
    private static ReleasableBytesReference serializeAndRelease(SearchResponse response) throws IOException {
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            response.writeTo(out);
            return new ReleasableBytesReference(new BytesArray(BytesReference.toBytes(out.bytes())), () -> {});
        } finally {
            response.decRef();
        }
    }

    /**
     * A trip on this node receiving a cluster's response fails the search even if the cluster can be skipped, while a 429 the remote
     * cluster returns still only skips it.
     */
    public void testCCSListenerFailsSearchOnTripReceivingResponse() {
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(10));
        CCSListeners ccs = new CCSListeners(breaker, 10, true, "overloaded", "tripped");

        CircuitBreakingException remoteTrip = new CircuitBreakingException("remote", 2, 1, CircuitBreaker.Durability.TRANSIENT);
        ccs.listeners.get("overloaded").onFailure(new RemoteTransportException("remote failed", remoteTrip));
        assertThat(ccs.clusters.getCluster("overloaded").getStatus(), equalTo(SearchResponse.Cluster.Status.SKIPPED));

        CircuitBreakingException localTrip = new CircuitBreakingException("local", 2, 1, CircuitBreaker.Durability.TRANSIENT);
        ccs.listeners.get("tripped").onFailure(localTrip);
        assertThat(ccs.clusters.getCluster("tripped").getStatus(), equalTo(SearchResponse.Cluster.Status.FAILED));

        CircuitBreakingException e = expectThrows(CircuitBreakingException.class, ccs.future::actionGet);
        assertSame(localTrip, e);
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    /**
     * Once a trip has failed the search, a cluster that answers later is marked successful but is neither held for the merge nor reported
     * as a partial result, and a cluster that fails later does not replace the trip as the failure the search returns.
     */
    public void testCCSListenerStopsHoldingResponsesOnceTripped() {
        long oneResponse = oneHitResponseBytes();
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofBytes(oneResponse + oneResponse / 2));
        CCSListeners ccs = new CCSListeners(breaker, 10, "held", "tripped", "late", "failed");

        ActionListener.respondAndRelease(ccs.listeners.get("held"), oneHitResponse());
        assertThat(ccs.merger.numResponses(), equalTo(1));
        assertThat(breaker.getTrippedCount(), equalTo(0L));
        ActionListener.respondAndRelease(ccs.listeners.get("tripped"), oneHitResponse());
        assertThat(breaker.getTrippedCount(), equalTo(1L));
        ActionListener.respondAndRelease(ccs.listeners.get("late"), oneHitResponse());
        assertThat(ccs.merger.numResponses(), equalTo(1));
        assertThat(breaker.getTrippedCount(), equalTo(1L));
        assertThat(ccs.clusters.getCluster("late").getStatus(), equalTo(SearchResponse.Cluster.Status.SUCCESSFUL));
        assertThat(ccs.reported, contains("held"));
        ccs.listeners.get("failed").onFailure(new ElasticsearchException("boom"));

        CircuitBreakingException e = expectThrows(CircuitBreakingException.class, ccs.future::actionGet);
        assertThat(e.getSuppressed().length, equalTo(1));
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    /**
     * A trip after another failure becomes the failure the search returns, so the caller gets a 429.
     */
    public void testCCSListenerTripReplacesEarlierFailure() {
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofBytes(oneHitResponseBytes() / 2));
        CCSListeners ccs = new CCSListeners(breaker, 10, "failed", "tripped");

        ccs.listeners.get("failed").onFailure(new ElasticsearchException("boom"));
        ActionListener.respondAndRelease(ccs.listeners.get("tripped"), oneHitResponse());
        assertThat(breaker.getTrippedCount(), equalTo(1L));
        assertThat(ccs.merger.numResponses(), equalTo(0));

        CircuitBreakingException e = expectThrows(CircuitBreakingException.class, ccs.future::actionGet);
        assertThat(e.getSuppressed().length, equalTo(1));
        assertThat(ExceptionsHelper.unwrapCause(e.getSuppressed()[0]).getMessage(), equalTo("boom"));
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    /**
     * A failure that is not a trip leaves the clusters that answer later as they were: their responses are still held and reported, so
     * async search keeps them in the partial results it returns with the failure.
     */
    public void testCCSListenerKeepsResponsesAfterOtherFailures() {
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(10));
        CCSListeners ccs = new CCSListeners(breaker, 10, "failed", "late");

        ccs.listeners.get("failed").onFailure(new ElasticsearchException("boom"));
        ActionListener.respondAndRelease(ccs.listeners.get("late"), oneHitResponse());
        assertThat(ccs.merger.numResponses(), equalTo(1));
        assertThat(ccs.reported, contains("late"));
        assertThat(ccs.clusters.getCluster("late").getStatus(), equalTo(SearchResponse.Cluster.Status.SUCCESSFUL));

        Exception e = expectThrows(Exception.class, ccs.future::actionGet);
        assertThat(ExceptionsHelper.unwrapCause(e).getMessage(), equalTo("boom"));
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    /**
     * The hits the merged response keeps stay charged once the listener has closed the merger, which releases the rest, until the
     * response is released. Each response is charged while it waits for the others.
     */
    public void testCCSListenerKeepsMergedHitsCharged() {
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(10));
        CCSListeners ccs = new CCSListeners(breaker, 2, "first", "second");
        SearchResponse first = SearchResponseMergerTests.responseWithHits("first", 3, 100f);
        SearchResponse second = SearchResponseMergerTests.responseWithHits("second", 3, 50f);
        long firstBytes = TransportMultiSearchAction.estimateActualBytes(first);
        long reserved = firstBytes + TransportMultiSearchAction.estimateActualBytes(second);

        ActionListener.respondAndRelease(ccs.listeners.get("first"), first);
        assertThat(breaker.getUsed(), equalTo(firstBytes));
        ActionListener.respondAndRelease(ccs.listeners.get("second"), second);

        SearchResponse merged = ccs.future.actionGet();
        try {
            // Only the first cluster's hits make the top 2.
            assertThat(merged.getHits().getHits().length, equalTo(2));
            long keptBytes = SearchResponseMerger.estimateHitBytes(merged.getHits().getHits(), Set.of());
            assertThat(keptBytes, lessThan(reserved));
            assertThat(breaker.getUsed(), equalTo(keptBytes));
        } finally {
            merged.decRef();
        }
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    /**
     * The merger async search uses for partial results merges responses the main merger already holds and charges, so it must not charge
     * them again.
     */
    public void testPartialResultsMergerIsNotCharged() throws Exception {
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(100));
        SearchTask task = newSearchTask();
        Tuple<SearchResponse, Exception> result = ccsRemoteReduce(2, breaker, task, new SearchRequest(), remote -> {});
        assertNull(result.v2());
        try {
            assertThat(result.v1().getClusters().getClusterStateCount(SearchResponse.Cluster.Status.SUCCESSFUL), equalTo(2));
        } finally {
            result.v1().decRef();
        }
        // The merger is released after the listener is notified.
        assertBusy(() -> assertThat(breaker.getUsed(), equalTo(0L)));

        try (SearchResponseMerger partialResults = task.getSearchResponseMergerSupplier().get()) {
            SearchResponse response = oneHitResponse();
            try {
                partialResults.add(response);
            } finally {
                response.decRef();
            }
            assertThat(partialResults.numResponses(), equalTo(1));
            assertThat(breaker.getUsed(), equalTo(0L));
        }
    }

    /**
     * A remote response read over the transport records the size of its aggregations as the remote wrote them, so the merger doesn't
     * serialize them again to estimate them.
     */
    public void testRemoteResponsesReadOverTheTransportKnowTheirAggregationsSize() throws Exception {
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(100));
        SearchTask task = newSearchTask();
        List<Long> written = new CopyOnWriteArrayList<>();
        List<Long> measured = new CopyOnWriteArrayList<>();
        // Sees the cluster responses that the merger holds.
        task.setProgressListener(new SearchProgressListener() {
            @Override
            protected void onClusterResponseMinimizeRoundtrips(String clusterAlias, SearchResponse searchResponse) {
                measured.add(searchResponse.serializedAggregationsBytes());
            }
        });
        Tuple<SearchResponse, Exception> result = ccsRemoteReduce(
            2,
            breaker,
            task,
            new SearchRequest().source(new SearchSourceBuilder().aggregation(new MaxAggregationBuilder("max").field("f"))),
            remote -> remote.addRequestHandlingBehavior(TransportSearchAction.TYPE.name(), (handler, request, channel, t) -> {
                SearchResponse response = responseWithAggregations();
                try {
                    written.add(DelayableWriteable.getUncompressedSerializedSize(response.getAggregations()));
                    channel.sendResponse(response);
                } finally {
                    response.decRef();
                }
            })
        );
        assertNull(result.v2());
        result.v1().decRef();
        assertThat(written, hasSize(2));
        assertThat(written, everyItem(greaterThan(0L)));
        assertThat(measured, containsInAnyOrder(written.toArray()));
    }

    private static SearchResponse responseWithAggregations() {
        SearchHits hits = SearchHits.empty(new TotalHits(0, TotalHits.Relation.EQUAL_TO), Float.NaN);
        try {
            return new SearchResponse(
                hits,
                InternalAggregations.from(List.of(new Max("max", randomDouble(), DocValueFormat.RAW, Map.of()))),
                null,
                false,
                null,
                null,
                1,
                null,
                1,
                1,
                0,
                0,
                List.of(),
                List.of(),
                SearchResponse.Clusters.EMPTY,
                null,
                null,
                null
            );
        } finally {
            hits.decRef();
        }
    }

    private static SearchTask newSearchTask() {
        return new SearchTask(2, "search", "search", () -> "desc", new TaskId("n", 1), Collections.emptyMap());
    }

    /** Listeners for a minimize_roundtrips search over remote clusters, merged with a breaker. */
    private static final class CCSListeners {
        final SearchResponse.Clusters clusters;
        final SearchResponseMerger merger;
        final PlainActionFuture<SearchResponse> future = new PlainActionFuture<>();
        final List<String> reported = new CopyOnWriteArrayList<>();
        final Map<String, ActionListener<SearchResponse>> listeners = new HashMap<>();

        /** Over clusters that can't be skipped. */
        CCSListeners(CircuitBreaker breaker, int size, String... aliases) {
            this(breaker, size, false, aliases);
        }

        CCSListeners(CircuitBreaker breaker, int size, boolean skipUnavailable, String... aliases) {
            Map<String, OriginalIndices> remoteIndices = new HashMap<>();
            for (String alias : aliases) {
                remoteIndices.put(alias, new OriginalIndices(new String[] { "index" }, IndicesOptions.lenientExpandOpen()));
            }
            clusters = new SearchResponse.Clusters(null, remoteIndices, true, alias -> skipUnavailable);
            merger = TransportSearchAction.createSearchResponseMerger(
                new SearchSourceBuilder().size(size),
                new TransportSearchAction.SearchTimeProvider(0, 0, () -> 0),
                emptyReduceContextBuilder(),
                SearchCoordinatorContext.none(),
                breaker
            );
            // Async search keeps the responses it is told about as its partial results.
            SearchProgressListener progressListener = new SearchProgressListener() {
                @Override
                protected void onClusterResponseMinimizeRoundtrips(String clusterAlias, SearchResponse searchResponse) {
                    reported.add(clusterAlias);
                }
            };
            CountDown countDown = new CountDown(aliases.length);
            AtomicReference<Exception> exceptions = new AtomicReference<>();
            // Takes a reference to the merged response, as the REST layer does until the response is written.
            ActionListener<SearchResponse> original = ActionListener.wrap(response -> {
                response.mustIncRef();
                future.onResponse(response);
            }, future::onFailure);
            for (String alias : aliases) {
                listeners.put(
                    alias,
                    TransportSearchAction.createCCSListener(
                        alias,
                        skipUnavailable,
                        countDown,
                        exceptions,
                        merger,
                        clusters,
                        progressListener,
                        original
                    )
                );
            }
        }
    }

    /** The estimate of {@link #oneHitResponse()}, as the merger charges it. */
    private static long oneHitResponseBytes() {
        SearchResponse response = oneHitResponse();
        try {
            return TransportMultiSearchAction.estimateActualBytes(response);
        } finally {
            response.decRef();
        }
    }

    /** The response the remote clusters started by {@link #startTransport} return for the {@code null_target} preference. */
    private static SearchResponse oneHitResponse() {
        SearchHits searchHits = new SearchHits(new SearchHit[] { new SearchHit(0) }, new TotalHits(1, TotalHits.Relation.EQUAL_TO), 1F);
        try {
            return SearchResponseUtils.successfulResponse(searchHits);
        } finally {
            searchHits.decRef();
        }
    }

    /**
     * Runs a search with minimize_roundtrips over {@code numClusters} remote clusters, which can all be skipped and each return one hit.
     *
     * @return the response, which the caller must release, or the failure
     */
    private Tuple<SearchResponse, Exception> ccsRemoteReduceOneHitPerCluster(int numClusters, CircuitBreaker breaker) throws Exception {
        // The remote clusters started by startTransport answer this preference with one hit.
        return ccsRemoteReduce(numClusters, breaker, newSearchTask(), new SearchRequest().preference("null_target"), remote -> {});
    }

    /**
     * Runs {@code searchRequest} with minimize_roundtrips over {@code numClusters} remote clusters, which can all be skipped, after
     * {@code setUpRemote} has run on each of them.
     *
     * @return the response, which the caller must release, or the failure
     */
    private Tuple<SearchResponse, Exception> ccsRemoteReduce(
        int numClusters,
        CircuitBreaker breaker,
        SearchTask task,
        SearchRequest searchRequest,
        Consumer<MockTransportService> setUpRemote
    ) throws Exception {
        return ccsRemoteReduce(numClusters, breaker, TransportRequestOptions.EMPTY, task, searchRequest, setUpRemote);
    }

    /**
     * Same as {@link #ccsRemoteReduce(int, CircuitBreaker, SearchTask, SearchRequest, Consumer)}, sending the search to the remote
     * clusters with {@code remoteRequestOptions}.
     */
    private Tuple<SearchResponse, Exception> ccsRemoteReduce(
        int numClusters,
        CircuitBreaker breaker,
        TransportRequestOptions remoteRequestOptions,
        SearchTask task,
        SearchRequest searchRequest,
        Consumer<MockTransportService> setUpRemote
    ) throws Exception {
        DiscoveryNode[] nodes = new DiscoveryNode[numClusters];
        Map<String, OriginalIndices> remoteIndicesByCluster = new HashMap<>();
        Settings.Builder builder = Settings.builder();
        MockTransportService[] mockTransportServices = startTransport(numClusters, nodes, remoteIndicesByCluster, builder, true);
        for (MockTransportService remote : mockTransportServices) {
            setUpRemote.accept(remote);
        }
        try (
            MockTransportService service = MockTransportService.createNewService(
                builder.build(),
                VersionInformation.CURRENT,
                TransportVersion.current(),
                threadPool,
                null
            )
        ) {
            service.start();
            service.acceptIncomingRequests();
            CountDownLatch latch = new CountDownLatch(1);
            SetOnce<SearchResponse> response = new SetOnce<>();
            SetOnce<Exception> failure = new SetOnce<>();
            LatchedActionListener<SearchResponse> listener = new LatchedActionListener<>(ActionListener.wrap(r -> {
                r.incRef();
                response.set(r);
            }, failure::set), latch);
            TransportSearchAction.ccsRemoteReduce(
                task,
                task.getParentTaskId(),
                searchRequest,
                createMockResolvedIndices(null, remoteIndicesByCluster),
                new SearchResponse.Clusters(null, remoteIndicesByCluster, true, alias -> true),
                new TransportSearchAction.SearchTimeProvider(0, 0, () -> 0),
                // Reduces the aggregations the request asks for.
                searchRequest.source() == null || searchRequest.source().aggregations() == null
                    ? emptyReduceContextBuilder()
                    : emptyReduceContextBuilder(searchRequest.source().aggregations()),
                service.getRemoteClusterService(),
                threadPool,
                listener,
                (r, l) -> fail("no local indices to search"),
                service,
                // Connects to a remote cluster that isn't connected yet, instead of skipping it.
                TimeValue.timeValueSeconds(30),
                breaker,
                remoteRequestOptions
            );
            // As long as the search may wait to connect.
            awaitLatch(latch, 30, TimeUnit.SECONDS);
            return Tuple.tuple(response.get(), failure.get());
        } finally {
            for (MockTransportService mockTransportService : mockTransportServices) {
                mockTransportService.close();
            }
        }
    }

    private static void resolveWithEmptySearchResponse(Tuple<SearchRequest, ActionListener<SearchResponse>> tuple) {
        ActionListener.respondAndRelease(
            tuple.v2(),
            new SearchResponse(
                SearchHits.empty(new TotalHits(0, TotalHits.Relation.EQUAL_TO), Float.NaN),
                InternalAggregations.EMPTY,
                null,
                false,
                null,
                null,
                1,
                null,
                1,
                1,
                0,
                100,
                List.of(),
                List.of(),
                SearchResponse.Clusters.EMPTY,
                null,
                null,
                null
            )
        );
    }

    public void testCollectSearchShards() throws Exception {
        int numClusters = randomIntBetween(2, 10);
        DiscoveryNode[] nodes = new DiscoveryNode[numClusters];
        Map<String, OriginalIndices> remoteIndicesByCluster = new HashMap<>();
        Settings.Builder builder = Settings.builder();
        MockTransportService[] mockTransportServices = startTransport(numClusters, nodes, remoteIndicesByCluster, builder, false);
        Settings settings = builder.build();
        try (
            MockTransportService service = MockTransportService.createNewService(
                settings,
                VersionInformation.CURRENT,
                TransportVersion.current(),
                threadPool,
                null
            )
        ) {
            service.start();
            service.acceptIncomingRequests();

            TransportSearchAction.SearchTimeProvider timeProvider = new TransportSearchAction.SearchTimeProvider(0, 0, () -> 0);
            RemoteClusterService remoteClusterService = service.getRemoteClusterService();
            TaskId parentTaskId = new TaskId("n", 1);
            {
                final CountDownLatch latch = new CountDownLatch(1);
                AtomicReference<Map<String, SearchShardsResponse>> response = new AtomicReference<>();
                var clusters = new SearchResponse.Clusters(null, remoteIndicesByCluster, false, clusterAlias -> true);
                TransportSearchAction.collectSearchShards(
                    parentTaskId,
                    IndicesOptions.lenientExpandOpen(),
                    null,
                    null,
                    false,
                    new MatchAllQueryBuilder(),
                    randomBoolean(),
                    null,
                    remoteIndicesByCluster,
                    clusters,
                    timeProvider,
                    service,
                    new LatchedActionListener<>(ActionTestUtils.assertNoFailureListener(response::set), latch),
                    null,
                    false,
                    null,
                    null,
                    TransportRequestOptions.EMPTY
                );
                awaitLatch(latch, 5, TimeUnit.SECONDS);
                assertNotNull(response.get());
                Map<String, SearchShardsResponse> map = response.get();
                assertEquals(numClusters, map.size());
                for (int i = 0; i < numClusters; i++) {
                    String clusterAlias = "remote" + i;
                    assertTrue(map.containsKey(clusterAlias));
                    SearchShardsResponse shardsResponse = map.get(clusterAlias);
                    assertThat(shardsResponse.getNodes(), hasSize(1));
                }
                assertThat(clusters.getClusterStateCount(SearchResponse.Cluster.Status.SKIPPED), equalTo(0));
            }
            {
                final CountDownLatch latch = new CountDownLatch(1);
                AtomicReference<Exception> failure = new AtomicReference<>();
                var clusters = new SearchResponse.Clusters(null, remoteIndicesByCluster, false, clusterAlias -> true);
                TransportSearchAction.collectSearchShards(
                    parentTaskId,
                    IndicesOptions.lenientExpandOpen(),
                    "index_not_found",
                    null,
                    false,
                    new MatchAllQueryBuilder(),
                    randomBoolean(),
                    null,
                    remoteIndicesByCluster,
                    clusters,
                    timeProvider,
                    service,
                    new LatchedActionListener<>(ActionListener.wrap(r -> fail("no response expected"), failure::set), latch),
                    null,
                    false,
                    null,
                    null,
                    TransportRequestOptions.EMPTY
                );
                awaitLatch(latch, 5, TimeUnit.SECONDS);
                assertEquals(numClusters, clusters.getClusterStateCount(SearchResponse.Cluster.Status.FAILED));
                assertNotNull(failure.get());
                assertThat(failure.get(), instanceOf(RemoteTransportException.class));
                RemoteTransportException remoteTransportException = (RemoteTransportException) failure.get();
                assertEquals(RestStatus.NOT_FOUND, remoteTransportException.status());
            }

            int numDisconnectedClusters = randomIntBetween(1, numClusters);
            Set<DiscoveryNode> disconnectedNodes = Sets.newHashSetWithExpectedSize(numDisconnectedClusters);
            Set<Integer> disconnectedNodesIndices = Sets.newHashSetWithExpectedSize(numDisconnectedClusters);
            while (disconnectedNodes.size() < numDisconnectedClusters) {
                int i = randomIntBetween(0, numClusters - 1);
                if (disconnectedNodes.add(nodes[i])) {
                    assertTrue(disconnectedNodesIndices.add(i));
                }
            }

            CountDownLatch disconnectedLatch = new CountDownLatch(numDisconnectedClusters);
            RemoteClusterServiceTests.addConnectionListener(
                remoteClusterService,
                remoteIndicesByCluster.keySet(),
                new TransportConnectionListener() {
                    @Override
                    public void onNodeDisconnected(DiscoveryNode node, @Nullable Exception closeException) {
                        if (disconnectedNodes.remove(node)) {
                            disconnectedLatch.countDown();
                        }
                    }
                }
            );
            for (DiscoveryNode disconnectedNode : disconnectedNodes) {
                service.addFailToSendNoConnectRule(disconnectedNode.getAddress());
            }

            {
                final CountDownLatch latch = new CountDownLatch(1);
                AtomicReference<Exception> failure = new AtomicReference<>();
                var clusters = new SearchResponse.Clusters(null, remoteIndicesByCluster, false, clusterAlias -> false);
                TransportSearchAction.collectSearchShards(
                    parentTaskId,
                    IndicesOptions.lenientExpandOpen(),
                    null,
                    null,
                    false,
                    new MatchAllQueryBuilder(),
                    randomBoolean(),
                    null,
                    remoteIndicesByCluster,
                    clusters,
                    timeProvider,
                    service,
                    new LatchedActionListener<>(ActionListener.wrap(r -> fail("no response expected"), failure::set), latch),
                    null,
                    false,
                    null,
                    null,
                    TransportRequestOptions.EMPTY
                );
                awaitLatch(latch, 5, TimeUnit.SECONDS);
                assertEquals(numDisconnectedClusters, clusters.getClusterStateCount(SearchResponse.Cluster.Status.FAILED));
                assertNotNull(failure.get());
                assertThat(failure.get(), instanceOf(RemoteTransportException.class));
                assertThat(failure.get().getMessage(), containsString("error while communicating with remote cluster ["));
                assertThat(failure.get().getCause(), instanceOf(NodeDisconnectedException.class));
            }

            // setting skip_unavailable to true for all the disconnected clusters will make the request succeed again
            for (int i : disconnectedNodesIndices) {
                RemoteClusterServiceTests.updateSkipUnavailable(remoteClusterService, "remote" + i, true);
            }

            {
                final CountDownLatch latch = new CountDownLatch(1);
                AtomicReference<Map<String, SearchShardsResponse>> response = new AtomicReference<>();
                var clusters = new SearchResponse.Clusters(null, remoteIndicesByCluster, false, clusterAlias -> true);
                TransportSearchAction.collectSearchShards(
                    parentTaskId,
                    IndicesOptions.lenientExpandOpen(),
                    null,
                    null,
                    false,
                    new MatchAllQueryBuilder(),
                    randomBoolean(),
                    null,
                    remoteIndicesByCluster,
                    clusters,
                    timeProvider,
                    service,
                    new LatchedActionListener<>(ActionTestUtils.assertNoFailureListener(response::set), latch),
                    null,
                    false,
                    null,
                    null,
                    TransportRequestOptions.EMPTY
                );
                awaitLatch(latch, 5, TimeUnit.SECONDS);
                assertNotNull(response.get());
                Map<String, SearchShardsResponse> map = response.get();
                assertEquals(numClusters - disconnectedNodesIndices.size(), map.size());
                assertEquals(disconnectedNodesIndices.size(), clusters.getClusterStateCount(SearchResponse.Cluster.Status.SKIPPED));
                for (int i = 0; i < numClusters; i++) {
                    String clusterAlias = "remote" + i;
                    if (disconnectedNodesIndices.contains(i)) {
                        assertFalse(map.containsKey(clusterAlias));
                    } else {
                        assertNotNull(map.get(clusterAlias));
                    }
                }
            }

            // give transport service enough time to realize that the node is down, and to notify the connection listeners
            // so that RemoteClusterConnection is left with no connected nodes, hence it will retry connecting next
            assertTrue(disconnectedLatch.await(5, TimeUnit.SECONDS));

            service.clearAllRules();
            if (randomBoolean()) {
                for (int i : disconnectedNodesIndices) {
                    if (randomBoolean()) {
                        RemoteClusterServiceTests.updateSkipUnavailable(remoteClusterService, "remote" + i, true);
                    }

                }
            }
            // run the following under assertBusy as connections are lazily reestablished
            assertBusy(() -> {
                final CountDownLatch latch = new CountDownLatch(1);
                AtomicReference<Map<String, SearchShardsResponse>> response = new AtomicReference<>();
                var clusters = new SearchResponse.Clusters(null, remoteIndicesByCluster, false, clusterAlias -> true);
                TransportSearchAction.collectSearchShards(
                    parentTaskId,
                    IndicesOptions.lenientExpandOpen(),
                    null,
                    null,
                    false,
                    new MatchAllQueryBuilder(),
                    randomBoolean(),
                    null,
                    remoteIndicesByCluster,
                    clusters,
                    timeProvider,
                    service,
                    new LatchedActionListener<>(ActionTestUtils.assertNoFailureListener(response::set), latch),
                    null,
                    false,
                    null,
                    null,
                    TransportRequestOptions.EMPTY
                );
                awaitLatch(latch, 5, TimeUnit.SECONDS);
                assertEquals(0, clusters.getClusterStateCount(SearchResponse.Cluster.Status.SKIPPED));
                assertNotNull(response.get());
                Map<String, SearchShardsResponse> map = response.get();
                assertEquals(numClusters, map.size());
                for (int i = 0; i < numClusters; i++) {
                    String clusterAlias = "remote" + i;
                    assertTrue(map.containsKey(clusterAlias));
                    assertNotNull(map.get(clusterAlias));
                }
            });
            assertEquals(0, service.getConnectionManager().size());
        } finally {
            for (MockTransportService mockTransportService : mockTransportServices) {
                mockTransportService.close();
            }
        }
    }

    /**
     * A search that resolved lookup values and does not minimize round trips charges the search shards request that it sends to each
     * remote cluster to the request breaker while the request is written. A trip while it is written is a trip on this node, not a failure
     * of the remote cluster, so it fails the search even though every cluster can be skipped.
     */
    public void testCollectSearchShardsFailsWhenTheRequestTripsWhileWritten() throws Exception {
        int numClusters = randomIntBetween(1, 3);
        DiscoveryNode[] nodes = new DiscoveryNode[numClusters];
        Map<String, OriginalIndices> remoteIndicesByCluster = new HashMap<>();
        Settings.Builder builder = Settings.builder();
        MockTransportService[] mockTransportServices = startTransport(numClusters, nodes, remoteIndicesByCluster, builder, true);
        CircuitBreaker requestBreaker = newLimitedBreaker(ByteSizeValue.ZERO);
        try (
            MockTransportService service = MockTransportService.createNewService(
                builder.build(),
                VersionInformation.CURRENT,
                TransportVersion.current(),
                threadPool,
                null
            )
        ) {
            service.start();
            service.acceptIncomingRequests();
            CountDownLatch latch = new CountDownLatch(1);
            AtomicReference<Exception> failure = new AtomicReference<>();
            var clusters = new SearchResponse.Clusters(null, remoteIndicesByCluster, false, clusterAlias -> true);
            TransportSearchAction.collectSearchShards(
                new TaskId("n", 1),
                IndicesOptions.lenientExpandOpen(),
                null,
                null,
                false,
                new MatchAllQueryBuilder(),
                randomBoolean(),
                null,
                remoteIndicesByCluster,
                clusters,
                new TransportSearchAction.SearchTimeProvider(0, 0, () -> 0),
                service,
                new LatchedActionListener<>(ActionListener.wrap(r -> fail("no response expected"), failure::set), latch),
                // Connects to a remote cluster that isn't connected yet, instead of skipping it.
                TimeValue.timeValueSeconds(30),
                false,
                null,
                null,
                TransportRequestOptions.of(null, TransportRequestOptions.Type.REG, requestBreaker)
            );
            awaitLatch(latch, 30, TimeUnit.SECONDS);
            assertThat(failure.get(), instanceOf(CircuitBreakingException.class));
            assertThat(clusters.getClusterStateCount(SearchResponse.Cluster.Status.SKIPPED), equalTo(0));
            assertThat(clusters.getClusterStateCount(SearchResponse.Cluster.Status.FAILED), equalTo(numClusters));
            assertThat(requestBreaker.getTrippedCount(), greaterThan(0L));
            assertThat(requestBreaker.getUsed(), equalTo(0L));
        } finally {
            for (MockTransportService mockTransportService : mockTransportServices) {
                mockTransportService.close();
            }
        }
    }

    public void testCreateSearchResponseMerger() {
        TransportSearchAction.SearchTimeProvider timeProvider = new TransportSearchAction.SearchTimeProvider(0, 0, () -> 0);
        {
            SearchSourceBuilder source = new SearchSourceBuilder();
            assertEquals(-1, source.size());
            assertEquals(-1, source.from());
            assertNull(source.trackTotalHitsUpTo());
            try (
                SearchResponseMerger merger = TransportSearchAction.createSearchResponseMerger(
                    source,
                    timeProvider,
                    emptyReduceContextBuilder(),
                    SearchCoordinatorContext.none(),
                    null
                )
            ) {
                assertEquals(0, merger.from);
                assertEquals(10, merger.size);
                assertEquals(SearchContext.DEFAULT_TRACK_TOTAL_HITS_UP_TO, merger.trackTotalHitsUpTo);
                assertEquals(0, source.from());
                assertEquals(10, source.size());
                assertNull(source.trackTotalHitsUpTo());
            }
        }
        {
            try (
                SearchResponseMerger merger = TransportSearchAction.createSearchResponseMerger(
                    null,
                    timeProvider,
                    emptyReduceContextBuilder(),
                    SearchCoordinatorContext.none(),
                    null
                )
            ) {
                assertEquals(0, merger.from);
                assertEquals(10, merger.size);
                assertEquals(SearchContext.DEFAULT_TRACK_TOTAL_HITS_UP_TO, merger.trackTotalHitsUpTo);
            }
        }
        {
            SearchSourceBuilder source = new SearchSourceBuilder();
            int originalFrom = randomIntBetween(0, 1000);
            source.from(originalFrom);
            int originalSize = randomIntBetween(0, 1000);
            source.size(originalSize);
            int trackTotalHitsUpTo = randomIntBetween(0, Integer.MAX_VALUE);
            source.trackTotalHitsUpTo(trackTotalHitsUpTo);
            try (
                SearchResponseMerger merger = TransportSearchAction.createSearchResponseMerger(
                    source,
                    timeProvider,
                    emptyReduceContextBuilder(),
                    SearchCoordinatorContext.none(),
                    null
                )
            ) {
                assertEquals(0, source.from());
                assertEquals(originalFrom + originalSize, source.size());
                assertEquals(trackTotalHitsUpTo, (int) source.trackTotalHitsUpTo());
                assertEquals(originalFrom, merger.from);
                assertEquals(originalSize, merger.size);
                assertEquals(trackTotalHitsUpTo, merger.trackTotalHitsUpTo);
            }
        }
    }

    public void testGetSearchProfileResultsReturnsNullWhenResponseHasNoProfile() {
        SearchCoordinatorContext context = SearchCoordinatorContext.snapshotProfileCoordinatorMetadata(
            new SearchRequest("idx").source(new SearchSourceBuilder().query(QueryBuilders.matchAllQuery()).profile(true))
        );
        SearchResponse response = newTestSearchResponse(null);
        try {
            assertNull(TransportSearchAction.getSearchProfileResults(response, context));
        } finally {
            response.decRef();
        }
    }

    public void testGetSearchProfileResultsReturnsNullWhenProfileMapIsEmpty() {
        SearchCoordinatorContext context = SearchCoordinatorContext.snapshotProfileCoordinatorMetadata(
            new SearchRequest("idx").source(new SearchSourceBuilder().query(QueryBuilders.matchAllQuery()).profile(true))
        );
        SearchResponse response = newTestSearchResponse(new SearchProfileResults(Map.of()));
        try {
            assertNull(TransportSearchAction.getSearchProfileResults(response, context));
        } finally {
            response.decRef();
        }
    }

    public void testGetSearchProfileResultsAppliesCoordinatorMetadataWhenProfilePresent() {
        SearchSourceBuilder coordinatorSource = new SearchSourceBuilder().query(QueryBuilders.termQuery("f", "v")).profile(true).size(11);
        SearchSourceBuilder expectedSnapshot = new SearchSourceBuilder().query(QueryBuilders.termQuery("f", "v")).profile(true).size(11);
        String[] coordinatorIndices = new String[] { "wildcard-*", "alias" };
        SearchCoordinatorContext context = SearchCoordinatorContext.snapshotProfileCoordinatorMetadata(
            new SearchRequest(coordinatorIndices).source(coordinatorSource)
        );
        Map<String, SearchProfileShardResult> shardResults = newProfileShardResults();
        SearchResponse response = newTestSearchResponse(new SearchProfileResults(shardResults));
        try {
            SearchProfileResults result = TransportSearchAction.getSearchProfileResults(response, context);
            assertNotNull(result);
            assertEquals(shardResults, result.getShardResults());
            assertEquals(expectedSnapshot, result.getOriginalSource());
            assertArrayEquals(coordinatorIndices, result.getRequestIndices());
        } finally {
            response.decRef();
        }
    }

    public void testGetSearchProfileResultsLeavesMetadataNullForNoneContext() {
        Map<String, SearchProfileShardResult> shardResults = newProfileShardResults();
        SearchResponse response = newTestSearchResponse(new SearchProfileResults(shardResults));
        try {
            SearchProfileResults result = TransportSearchAction.getSearchProfileResults(response, SearchCoordinatorContext.none());
            assertNotNull(result);
            assertEquals(shardResults, result.getShardResults());
            assertNull(result.getOriginalSource());
            assertNull(result.getRequestIndices());
        } finally {
            response.decRef();
        }
    }

    /**
     * The helper must always return a {@link SearchProfileResults} that is independent of the input response's profile object so the
     * coordinator metadata is only attached to the merged output (the source is mutated by snapshotting before this point).
     */
    public void testGetSearchProfileResultsReturnsFreshInstance() {
        Map<String, SearchProfileShardResult> shardResults = newProfileShardResults();
        SearchProfileResults inputProfile = new SearchProfileResults(shardResults);
        SearchResponse response = newTestSearchResponse(inputProfile);
        try {
            SearchCoordinatorContext context = SearchCoordinatorContext.snapshotProfileCoordinatorMetadata(
                new SearchRequest("idx").source(new SearchSourceBuilder().profile(true))
            );
            SearchProfileResults result = TransportSearchAction.getSearchProfileResults(response, context);
            assertNotNull(result);
            assertNotSame("helper should not mutate the input response's profile object", inputProfile, result);
            assertNull("input profile metadata must remain unchanged", inputProfile.getOriginalSource());
            assertNull("input profile indices must remain unchanged", inputProfile.getRequestIndices());
        } finally {
            response.decRef();
        }
    }

    private static SearchResponse newTestSearchResponse(SearchProfileResults profile) {
        return new SearchResponse(
            SearchHits.empty(new TotalHits(0, TotalHits.Relation.EQUAL_TO), Float.NaN),
            null,
            null,
            false,
            null,
            profile,
            1,
            null,
            1,
            1,
            0,
            100L,
            List.of(),
            SearchResponse.Clusters.EMPTY
        );
    }

    private static Map<String, SearchProfileShardResult> newProfileShardResults() {
        SearchShardTarget target = new SearchShardTarget(
            "node-" + randomAlphaOfLength(6),
            new ShardId("idx-" + randomAlphaOfLength(4), randomUUID(), 0),
            null
        );
        SearchProfileShardResult shardResult = new SearchProfileShardResult(
            new SearchProfileQueryPhaseResult(List.of(), new AggregationProfileShardResult(List.of())),
            randomBoolean() ? null : new ProfileResult("fetch", "", Map.of(), Map.of(), 1, List.of())
        );
        return Map.of(target.toString(), shardResult);
    }

    public void testShouldMinimizeRoundtrips() throws Exception {
        {
            SearchRequest searchRequest = new SearchRequest();
            assertTrue(TransportSearchAction.shouldMinimizeRoundtrips(searchRequest));
        }
        {
            SearchRequest searchRequest = new SearchRequest();
            searchRequest.source(new SearchSourceBuilder());
            assertTrue(TransportSearchAction.shouldMinimizeRoundtrips(searchRequest));
        }
        {
            SearchRequest searchRequest = new SearchRequest();
            searchRequest.scroll(TimeValue.timeValueSeconds(5));
            assertFalse(TransportSearchAction.shouldMinimizeRoundtrips(searchRequest));
        }
        {
            SearchRequest searchRequest = new SearchRequest();
            SearchSourceBuilder source = new SearchSourceBuilder();
            searchRequest.source(source);
            CollapseBuilder collapseBuilder = new CollapseBuilder("field");
            source.collapse(collapseBuilder);
            collapseBuilder.setInnerHits(new InnerHitBuilder("inner"));
            assertFalse(TransportSearchAction.shouldMinimizeRoundtrips(searchRequest));
        }
        {
            SearchRequest searchRequest = new SearchRequest();
            searchRequest.searchType(SearchType.DFS_QUERY_THEN_FETCH);
            assertFalse(TransportSearchAction.shouldMinimizeRoundtrips(searchRequest));
        }
        {
            SearchRequest searchRequest = AbstractSearchTestCase.randomSearchRequest();
            searchRequest.scroll(null);
            searchRequest.searchType(SearchType.QUERY_THEN_FETCH);
            SearchSourceBuilder source = searchRequest.source();
            if (source != null) {
                source.pointInTimeBuilder(null);
                source.knnSearch(List.of());
                CollapseBuilder collapse = source.collapse();
                if (collapse != null) {
                    collapse.setInnerHits(Collections.emptyList());
                }
            }
            searchRequest.setCcsMinimizeRoundtrips(true);
            assertTrue(TransportSearchAction.shouldMinimizeRoundtrips(searchRequest));
            searchRequest.setCcsMinimizeRoundtrips(false);
            assertFalse(TransportSearchAction.shouldMinimizeRoundtrips(searchRequest));
        }
        {
            SearchRequest searchRequest = new SearchRequest();
            SearchSourceBuilder source = new SearchSourceBuilder();
            source.knnSearch(List.of(new KnnSearchBuilder("field", new float[] { 1, 2, 3 }, 10, 50, 10f, null, null)));
            searchRequest.source(source);

            searchRequest.setCcsMinimizeRoundtrips(true);
            assertFalse(TransportSearchAction.shouldMinimizeRoundtrips(searchRequest));
            searchRequest.setCcsMinimizeRoundtrips(false);
            assertFalse(TransportSearchAction.shouldMinimizeRoundtrips(searchRequest));
        }
    }

    public void testAdjustSearchType() {
        {
            // If the search includes kNN, we should always use DFS_QUERY_THEN_FETCH
            SearchRequest searchRequest = new SearchRequest();
            SearchSourceBuilder source = new SearchSourceBuilder();
            source.knnSearch(List.of(new KnnSearchBuilder("field", new float[] { 1, 2, 3 }, 10, 50, 10f, null, null)));
            searchRequest.source(source);

            TransportSearchAction.adjustSearchType(searchRequest, randomBoolean());
            assertEquals(SearchType.DFS_QUERY_THEN_FETCH, searchRequest.searchType());
        }
        {
            // Suggest-only searches should always use QUERY_THEN_FETCH
            SearchRequest searchRequest = new SearchRequest().searchType(RandomPicks.randomFrom(random(), SearchType.values()));
            SearchSourceBuilder source = new SearchSourceBuilder();
            source.suggest(new SuggestBuilder().addSuggestion("field", new TermSuggestionBuilder("value")));
            searchRequest.source(source);

            TransportSearchAction.adjustSearchType(searchRequest, randomBoolean());
            assertFalse(searchRequest.requestCache());
            assertEquals(SearchType.QUERY_THEN_FETCH, searchRequest.searchType());
        }
        {
            // Single-shard searches should always use QUERY_THEN_FETCH in absence of kNN search
            SearchRequest searchRequest = new SearchRequest().searchType(RandomPicks.randomFrom(random(), SearchType.values()));

            TransportSearchAction.adjustSearchType(searchRequest, true);
            assertEquals(SearchType.QUERY_THEN_FETCH, searchRequest.searchType());
        }
    }

    public void testShouldPreFilterSearchShards() {
        int numIndices = randomIntBetween(2, 10);
        String[] indices = new String[numIndices];
        for (int i = 0; i < numIndices; i++) {
            indices[i] = randomAlphaOfLengthBetween(5, 10);
        }
        final ProjectId projectId = randomProjectIdOrDefault();
        final ClusterState clusterState = ClusterState.builder(ClusterName.DEFAULT)
            .putProjectMetadata(ProjectMetadata.builder(projectId).build())
            .build();
        final ProjectState projectState = clusterState.projectState(projectId);
        {
            SearchRequest searchRequest = new SearchRequest();
            assertFalse(
                TransportSearchAction.shouldPreFilterSearchShards(
                    projectState,
                    searchRequest,
                    indices,
                    randomIntBetween(2, 128),
                    DEFAULT_PRE_FILTER_SHARD_SIZE
                )
            );
            assertFalse(
                TransportSearchAction.shouldPreFilterSearchShards(
                    projectState,
                    searchRequest,
                    indices,
                    randomIntBetween(129, 10000),
                    DEFAULT_PRE_FILTER_SHARD_SIZE
                )
            );
        }
        {
            SearchRequest searchRequest = new SearchRequest().source(
                new SearchSourceBuilder().query(QueryBuilders.rangeQuery("timestamp"))
            );
            assertFalse(
                TransportSearchAction.shouldPreFilterSearchShards(
                    projectState,
                    searchRequest,
                    indices,
                    randomIntBetween(2, DEFAULT_PRE_FILTER_SHARD_SIZE),
                    DEFAULT_PRE_FILTER_SHARD_SIZE
                )
            );
            assertTrue(
                TransportSearchAction.shouldPreFilterSearchShards(
                    projectState,
                    searchRequest,
                    indices,
                    randomIntBetween(DEFAULT_PRE_FILTER_SHARD_SIZE + 1, 10000),
                    DEFAULT_PRE_FILTER_SHARD_SIZE
                )
            );
        }
        {
            SearchRequest searchRequest = new SearchRequest().source(new SearchSourceBuilder().sort(SortBuilders.fieldSort("timestamp")));
            assertTrue(
                TransportSearchAction.shouldPreFilterSearchShards(
                    projectState,
                    searchRequest,
                    indices,
                    randomIntBetween(2, DEFAULT_PRE_FILTER_SHARD_SIZE - 1),
                    DEFAULT_PRE_FILTER_SHARD_SIZE
                )
            );
            assertTrue(
                TransportSearchAction.shouldPreFilterSearchShards(
                    projectState,
                    searchRequest,
                    indices,
                    randomIntBetween(DEFAULT_PRE_FILTER_SHARD_SIZE - 1, 10000),
                    DEFAULT_PRE_FILTER_SHARD_SIZE
                )
            );
        }
        {
            SearchRequest searchRequest = new SearchRequest().source(new SearchSourceBuilder().sort(SortBuilders.fieldSort("timestamp")))
                .scroll(TimeValue.timeValueMinutes(5));
            assertTrue(
                TransportSearchAction.shouldPreFilterSearchShards(
                    projectState,
                    searchRequest,
                    indices,
                    randomIntBetween(2, DEFAULT_PRE_FILTER_SHARD_SIZE),
                    DEFAULT_PRE_FILTER_SHARD_SIZE
                )
            );
            assertTrue(
                TransportSearchAction.shouldPreFilterSearchShards(
                    projectState,
                    searchRequest,
                    indices,
                    randomIntBetween(DEFAULT_PRE_FILTER_SHARD_SIZE + 1, 10000),
                    DEFAULT_PRE_FILTER_SHARD_SIZE
                )
            );
        }
    }

    public void testShouldPreFilterSearchShardsWithReadOnly() {
        final ProjectId projectId = randomProjectIdOrDefault();
        int numIndices = randomIntBetween(2, 10);
        int numReadOnly = randomIntBetween(1, numIndices);
        String[] indices = new String[numIndices];
        ClusterBlocks.Builder blocksBuilder = ClusterBlocks.builder();
        for (int i = 0; i < numIndices; i++) {
            indices[i] = randomAlphaOfLengthBetween(5, 10);
            if (--numReadOnly >= 0) {
                if (randomBoolean()) {
                    blocksBuilder.addIndexBlock(projectId, indices[i], IndexMetadata.INDEX_WRITE_BLOCK);
                } else {
                    blocksBuilder.addIndexBlock(projectId, indices[i], IndexMetadata.INDEX_READ_ONLY_BLOCK);
                }
            }
        }
        final ClusterState clusterState = ClusterState.builder(ClusterName.DEFAULT)
            .blocks(blocksBuilder)
            .putProjectMetadata(ProjectMetadata.builder(projectId).build())
            .build();
        final ProjectState projectState = clusterState.projectState(projectId);
        {
            SearchRequest searchRequest = new SearchRequest();
            assertFalse(
                TransportSearchAction.shouldPreFilterSearchShards(
                    projectState,
                    searchRequest,
                    indices,
                    randomIntBetween(2, DEFAULT_PRE_FILTER_SHARD_SIZE - 1),
                    DEFAULT_PRE_FILTER_SHARD_SIZE
                )
            );
            assertFalse(
                TransportSearchAction.shouldPreFilterSearchShards(
                    projectState,
                    searchRequest,
                    indices,
                    randomIntBetween(DEFAULT_PRE_FILTER_SHARD_SIZE - 1, 10000),
                    DEFAULT_PRE_FILTER_SHARD_SIZE
                )
            );
        }
        {
            SearchRequest searchRequest = new SearchRequest().source(
                new SearchSourceBuilder().query(QueryBuilders.rangeQuery("timestamp"))
            );
            assertTrue(
                TransportSearchAction.shouldPreFilterSearchShards(
                    projectState,
                    searchRequest,
                    indices,
                    randomIntBetween(2, DEFAULT_PRE_FILTER_SHARD_SIZE - 1),
                    DEFAULT_PRE_FILTER_SHARD_SIZE
                )
            );
            assertTrue(
                TransportSearchAction.shouldPreFilterSearchShards(
                    projectState,
                    searchRequest,
                    indices,
                    randomIntBetween(DEFAULT_PRE_FILTER_SHARD_SIZE - 1, 10000),
                    DEFAULT_PRE_FILTER_SHARD_SIZE
                )
            );
        }
        {
            SearchRequest searchRequest = new SearchRequest().source(
                new SearchSourceBuilder().query(QueryBuilders.rangeQuery("timestamp"))
            );
            searchRequest.scroll(TimeValue.timeValueSeconds(5));
            assertTrue(
                TransportSearchAction.shouldPreFilterSearchShards(
                    projectState,
                    searchRequest,
                    indices,
                    randomIntBetween(2, DEFAULT_PRE_FILTER_SHARD_SIZE - 1),
                    DEFAULT_PRE_FILTER_SHARD_SIZE
                )
            );
            assertTrue(
                TransportSearchAction.shouldPreFilterSearchShards(
                    projectState,
                    searchRequest,
                    indices,
                    randomIntBetween(DEFAULT_PRE_FILTER_SHARD_SIZE - 1, 10000),
                    DEFAULT_PRE_FILTER_SHARD_SIZE
                )
            );
        }
        {
            SearchRequest searchRequest = new SearchRequest().source(
                new SearchSourceBuilder().query(QueryBuilders.rangeQuery("timestamp"))
            );
            searchRequest.searchType(SearchType.DFS_QUERY_THEN_FETCH);
            assertFalse(
                TransportSearchAction.shouldPreFilterSearchShards(
                    projectState,
                    searchRequest,
                    indices,
                    randomIntBetween(2, DEFAULT_PRE_FILTER_SHARD_SIZE - 1),
                    DEFAULT_PRE_FILTER_SHARD_SIZE
                )
            );
            assertFalse(
                TransportSearchAction.shouldPreFilterSearchShards(
                    projectState,
                    searchRequest,
                    indices,
                    randomIntBetween(DEFAULT_PRE_FILTER_SHARD_SIZE - 1, 10000),
                    DEFAULT_PRE_FILTER_SHARD_SIZE
                )
            );
        }
    }

    public void testLocalShardIteratorFromPointInTime() {
        final int numberOfShards = randomIntBetween(1, 5);
        final int numberOfReplicas = randomIntBetween(0, 2);
        final String[] indices = { "test-1", "test-2" };
        final ProjectId project = randomProjectIdOrDefault();
        final ClusterState clusterState = ClusterStateCreationUtils.stateWithAssignedPrimariesAndReplicas(
            project,
            indices,
            numberOfShards,
            numberOfReplicas
        );
        final IndexMetadata indexMetadata = clusterState.metadata().getProject(project).index("test-1");
        Map<ShardId, SearchContextIdForNode> contexts = new HashMap<>();
        Set<ShardId> relocatedContexts = new HashSet<>();
        Map<String, AliasFilter> aliasFilterMap = new HashMap<>();
        for (int shardId = 0; shardId < numberOfShards; shardId++) {
            final String targetNode;
            if (randomBoolean()) {
                final IndexRoutingTable routingTable = clusterState.routingTable(project).index(indexMetadata.getIndex());
                targetNode = randomFrom(routingTable.shard(shardId).assignedShards()).currentNodeId();
            } else {
                // relocated or no longer assigned
                relocatedContexts.add(new ShardId(indexMetadata.getIndex(), shardId));
                targetNode = randomFrom(clusterState.nodes().getAllNodes()).getId();
            }
            contexts.put(
                new ShardId(indexMetadata.getIndex(), shardId),
                new SearchContextIdForNode(
                    null,
                    targetNode,
                    new ShardSearchContextId(UUIDs.randomBase64UUID(), randomNonNegativeLong(), null)
                )
            );
            aliasFilterMap.putIfAbsent(indexMetadata.getIndexUUID(), AliasFilter.EMPTY);
        }
        TimeValue keepAlive = randomBoolean() ? null : TimeValue.timeValueSeconds(between(30, 3600));

        final List<SearchShardIterator> shardIterators = TransportSearchAction.getLocalShardsIteratorFromPointInTime(
            clusterState.projectState(project),
            null,
            null,
            new SearchContextId(contexts, aliasFilterMap),
            keepAlive,
            randomBoolean()
        );
        shardIterators.sort(Comparator.comparing(SearchShardIterator::shardId));
        assertThat(shardIterators, hasSize(numberOfShards));
        for (int id = 0; id < numberOfShards; id++) {
            final ShardId shardId = new ShardId(indexMetadata.getIndex(), id);
            final SearchShardIterator shardIterator = shardIterators.get(id);
            final SearchContextIdForNode context = contexts.get(shardId);
            if (context.getSearchContextId().isRetryable() == false) {
                assertThat(shardIterator.getTargetNodeIds(), hasSize(1));
            } else {
                final List<String> targetNodes = clusterState.routingTable(project)
                    .index(indexMetadata.getIndex())
                    .shard(id)
                    .assignedShards()
                    .stream()
                    .map(ShardRouting::currentNodeId)
                    .toList();
                if (relocatedContexts.contains(shardId)) {
                    targetNodes.add(context.getNode());
                }
                assertThat(shardIterator.getTargetNodeIds(), containsInAnyOrder(targetNodes.toArray(new String[0])));
            }
            assertThat(shardIterator.getTargetNodeIds().get(0), equalTo(context.getNode()));
            assertThat(shardIterator.getSearchContextId(), equalTo(context.getSearchContextId()));
            assertThat(shardIterator.getSearchContextKeepAlive(), equalTo(keepAlive));
        }

        // Fails when some indices don't exist and `allowPartialSearchResults` is false.
        ShardId anotherShardId = new ShardId(new Index("another-index", IndexMetadata.INDEX_UUID_NA_VALUE), randomIntBetween(0, 10));
        contexts.put(
            anotherShardId,
            new SearchContextIdForNode(
                null,
                randomFrom(clusterState.nodes().getAllNodes()).getId(),
                new ShardSearchContextId(UUIDs.randomBase64UUID(), randomNonNegativeLong(), null)
            )
        );
        IndexNotFoundException error = expectThrows(IndexNotFoundException.class, () -> {
            TransportSearchAction.getLocalShardsIteratorFromPointInTime(
                clusterState.projectState(project),
                null,
                null,
                new SearchContextId(contexts, aliasFilterMap),
                keepAlive,
                false
            );
        });
        assertThat(error.getIndex().getName(), equalTo("another-index"));
        // Ok when some indices don't exist and `allowPartialSearchResults` is true.
        Optional<SearchShardIterator> anotherShardIterator = TransportSearchAction.getLocalShardsIteratorFromPointInTime(
            clusterState.projectState(project),
            null,
            null,
            new SearchContextId(contexts, aliasFilterMap),
            keepAlive,
            true
        ).stream().filter(si -> si.shardId().equals(anotherShardId)).findFirst();
        assertTrue(anotherShardIterator.isPresent());
        assertThat(anotherShardIterator.get().getTargetNodeIds(), hasSize(0));
    }

    public void testLocalShardIteratorFromPointInTimeThrows404WhenNodeMissing() {
        final int numberOfShards = randomIntBetween(1, 5);
        final int numberOfReplicas = 0;
        final String[] indices = { "test-1" };
        final ProjectId project = randomProjectIdOrDefault();
        final ClusterState clusterState = ClusterStateCreationUtils.stateWithAssignedPrimariesAndReplicas(
            project,
            indices,
            numberOfShards,
            numberOfReplicas
        );
        final IndexMetadata indexMetadata = clusterState.metadata().getProject(project).index("test-1");

        Map<ShardId, SearchContextIdForNode> contexts = new HashMap<>();
        Map<String, AliasFilter> aliasFilterMap = new HashMap<>();

        // Create a context pointing to a node that doesn't exist in the cluster
        String missingNodeId = "missing-node-" + UUIDs.randomBase64UUID();
        ShardId shardId = new ShardId(indexMetadata.getIndex(), 0);
        contexts.put(
            shardId,
            new SearchContextIdForNode(
                null,
                missingNodeId,
                new ShardSearchContextId(UUIDs.randomBase64UUID(), randomNonNegativeLong(), null)
            )
        );
        aliasFilterMap.put(indexMetadata.getIndexUUID(), AliasFilter.EMPTY);

        // Add remaining shards with valid nodes
        for (int id = 1; id < numberOfShards; id++) {
            final IndexRoutingTable routingTable = clusterState.routingTable(project).index(indexMetadata.getIndex());
            String targetNode = randomFrom(routingTable.shard(id).assignedShards()).currentNodeId();
            contexts.put(
                new ShardId(indexMetadata.getIndex(), id),
                new SearchContextIdForNode(
                    null,
                    targetNode,
                    new ShardSearchContextId(UUIDs.randomBase64UUID(), randomNonNegativeLong(), null)
                )
            );
        }

        TimeValue keepAlive = TimeValue.timeValueSeconds(between(30, 3600));
        String encodedPitId = "test-pit-id-" + UUIDs.randomBase64UUID();

        SearchContextMissingNodesException exception = expectThrows(
            SearchContextMissingNodesException.class,
            () -> TransportSearchAction.getLocalShardsIteratorFromPointInTime(
                clusterState.projectState(project),
                IndicesOptions.strictExpandOpen(),
                null,
                new SearchContextId(contexts, aliasFilterMap),
                keepAlive,
                false // allowPartialSearchResults
            )
        );

        assertThat(exception.status(), equalTo(RestStatus.NOT_FOUND));
        assertThat(exception.getContextType(), equalTo(SearchContextMissingNodesException.ContextType.PIT));
        assertThat(exception.getMissingNodeIds(), containsInAnyOrder(missingNodeId));
        assertThat(exception.getMessage(), containsString("pit"));
        assertThat(exception.getMessage(), containsString(missingNodeId));
    }

    public void testLocalShardIteratorFromPointInTimeAllowsPartialResultsWhenNodeMissing() {
        final int numberOfShards = randomIntBetween(2, 5);
        final int numberOfReplicas = 0;
        final String[] indices = { "test-1" };
        final ProjectId project = randomProjectIdOrDefault();
        final ClusterState clusterState = ClusterStateCreationUtils.stateWithAssignedPrimariesAndReplicas(
            project,
            indices,
            numberOfShards,
            numberOfReplicas
        );
        final IndexMetadata indexMetadata = clusterState.metadata().getProject(project).index("test-1");

        Map<ShardId, SearchContextIdForNode> contexts = new HashMap<>();
        Map<String, AliasFilter> aliasFilterMap = new HashMap<>();

        String missingNodeId = "missing-node-" + UUIDs.randomBase64UUID();
        contexts.put(
            new ShardId(indexMetadata.getIndex(), 0),
            new SearchContextIdForNode(
                null,
                missingNodeId,
                new ShardSearchContextId(UUIDs.randomBase64UUID(), randomNonNegativeLong(), null)
            )
        );
        aliasFilterMap.put(indexMetadata.getIndexUUID(), AliasFilter.EMPTY);

        for (int id = 1; id < numberOfShards; id++) {
            final IndexRoutingTable routingTable = clusterState.routingTable(project).index(indexMetadata.getIndex());
            String targetNode = randomFrom(routingTable.shard(id).assignedShards()).currentNodeId();
            contexts.put(
                new ShardId(indexMetadata.getIndex(), id),
                new SearchContextIdForNode(
                    null,
                    targetNode,
                    new ShardSearchContextId(UUIDs.randomBase64UUID(), randomNonNegativeLong(), null)
                )
            );
        }

        TimeValue keepAlive = TimeValue.timeValueSeconds(between(30, 3600));
        String encodedPitId = "test-pit-id-" + UUIDs.randomBase64UUID();

        List<SearchShardIterator> iterators = TransportSearchAction.getLocalShardsIteratorFromPointInTime(
            clusterState.projectState(project),
            IndicesOptions.strictExpandOpen(),
            null,
            new SearchContextId(contexts, aliasFilterMap),
            keepAlive,
            true  // allowPartialSearchResults
        );

        assertThat(iterators, hasSize(numberOfShards));

        Optional<SearchShardIterator> missingNodeIterator = iterators.stream().filter(it -> it.shardId().id() == 0).findFirst();
        assertTrue(missingNodeIterator.isPresent());
        assertThat(missingNodeIterator.get().getTargetNodeIds(), hasSize(0));
    }

    public void testCCSCompatibilityCheck() throws Exception {
        Settings settings = Settings.builder()
            .put("node.name", TransportSearchAction.class.getSimpleName())
            .put(SearchService.CCS_VERSION_CHECK_SETTING.getKey(), "true")
            .build();
        ActionFilters actionFilters = mock(ActionFilters.class);
        when(actionFilters.filters()).thenReturn(new ActionFilter[0]);
        TransportVersion transportVersion = TransportVersionUtils.getNextVersion(TransportVersion.minimumCCSVersion(), true);
        ThreadPool threadPool = new TestThreadPool(TransportSearchAction.class.getSimpleName(), settings);
        try {
            TransportService transportService = MockTransportService.createNewService(
                Settings.EMPTY,
                VersionInformation.CURRENT,
                transportVersion,
                threadPool
            );

            SearchRequest searchRequest = new SearchRequest();
            searchRequest.source(new SearchSourceBuilder().query(new DummyQueryBuilder() {
                @Override
                protected void doWriteTo(StreamOutput out) throws IOException {
                    throw new IllegalArgumentException("Not serializable to " + transportVersion);
                }
            }));
            NodeClient client = new NodeClient(settings, threadPool, TestProjectResolvers.alwaysThrow());

            SearchService searchService = mock(SearchService.class);
            when(searchService.getRewriteContext(any(), any(), any(), any(), any(), anyBoolean(), anyBoolean(), anyBoolean(), anyBoolean()))
                .thenReturn(new QueryRewriteContext(null, null, null, null, null, null, null, null, null));
            ClusterService clusterService = new ClusterService(
                settings,
                new ClusterSettings(settings, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS),
                threadPool,
                null
            );
            DiscoveryNode localNode = DiscoveryNodeUtils.create("local_node");
            clusterService.getClusterApplierService()
                .setInitialState(
                    ClusterState.builder(ClusterState.EMPTY_STATE)
                        .nodes(DiscoveryNodes.builder().add(localNode).localNodeId(localNode.getId()))
                        .build()
                );
            // coordinate() opens the part whose breaker the search charges. This search fails the compatibility check before using it.
            QueryScheduler queryScheduler = new QueryScheduler(System::nanoTime);
            when(searchService.coordinate(any())).thenAnswer(invocation -> {
                SearchTask searchTask = invocation.getArgument(0);
                return queryScheduler.part(new TaskId(localNode.getId(), searchTask.getId()), searchTask.getId());
            });

            TransportSearchAction action = new TransportSearchAction(
                threadPool,
                new NoneCircuitBreakerService(),
                transportService,
                searchService,
                null,
                new SearchTransportService(transportService, client, null),
                null,
                clusterService,
                actionFilters,
                TestProjectResolvers.usingRequestHeader(threadPool.getThreadContext()),
                TestIndexNameExpressionResolver.newInstance(threadPool.getThreadContext()),
                null,
                null,
                new SearchResponseMetrics(TelemetryProvider.NOOP.getMeterRegistry()),
                new QueryMetrics(TelemetryProvider.NOOP.getMeterRegistry()),
                client,
                new UsageService(),
                new QuerySinkRegistry(List.of()),
                new TestActionActionLoggingFieldsProvider(),
                ActivityLogWriterProvider.NOOP,
                CrossProjectModeDecider.NOOP
            );

            CountDownLatch latch = new CountDownLatch(1);
            SearchTask task = new SearchTask(1, "search", "search", () -> "desc", TaskId.EMPTY_TASK_ID, Collections.emptyMap());
            action.doExecute(task, searchRequest, new ActionListener<>() {

                @Override
                public void onResponse(SearchResponse response) {
                    latch.countDown();
                    fail("should not be called");
                }

                @Override
                public void onFailure(Exception ex) {
                    assertThat(
                        ex.getMessage(),
                        containsString("[class org.elasticsearch.action.search.SearchRequest] is not compatible with version")
                    );
                    assertThat(ex.getMessage(), containsString("and the 'search.check_ccs_compatibility' setting is enabled."));
                    assertEquals("Not serializable to " + transportVersion, ex.getCause().getMessage());
                    latch.countDown();
                }
            });
            latch.await();
        } finally {
            assertTrue(ESTestCase.terminate(threadPool));
        }
    }

    public void testValidateAndResolveSearchSliceRoutingRequiresSliceWhenEnabled() {
        SearchRequest request = new SearchRequest("slice-enabled-index");
        IndexMetadata metadata = IndexMetadata.builder("slice-enabled-index")
            .settings(
                settings(IndexVersion.current()).put(IndexMetadata.SETTING_INDEX_UUID, "slice-enabled-uuid")
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                    .put("index.slice.enabled", true)
            )
            .build();
        SearchSliceMissingException e = expectThrows(
            SearchSliceMissingException.class,
            () -> TransportSearchAction.validateAndResolveSearchSliceRouting(
                request,
                Map.of(metadata.getIndex(), metadata),
                request.indices()
            )
        );
        assertThat(e.getMessage(), containsString("[_slice] is required when [index.slice.enabled] is true"));
        assertThat(e.getMessage(), not(containsString("slice-enabled-index")));
    }

    public void testValidateAndResolveSearchSliceRoutingRejectsRoutingWhenSliceEnabled() {
        SearchRequest request = new SearchRequest("slice-enabled-index");
        request.routing("r1");
        IndexMetadata metadata = IndexMetadata.builder("slice-enabled-index")
            .settings(
                settings(IndexVersion.current()).put(IndexMetadata.SETTING_INDEX_UUID, "slice-enabled-uuid")
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                    .put("index.slice.enabled", true)
            )
            .build();
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> TransportSearchAction.validateAndResolveSearchSliceRouting(
                request,
                Map.of(metadata.getIndex(), metadata),
                request.indices()
            )
        );
        assertThat(e.getMessage(), containsString("[routing] is not allowed when [index.slice.enabled] is true"));
        assertThat(e.getMessage(), containsString("use [_slice] instead"));
    }

    public void testValidateAndResolveSearchSliceRoutingAcceptsSliceWhenDisabled() {
        SearchRequest request = new SearchRequest("slice-disabled-index");
        request.searchSlice("s1");
        IndexMetadata metadata = IndexMetadata.builder("slice-disabled-index")
            .settings(
                settings(IndexVersion.current()).put(IndexMetadata.SETTING_INDEX_UUID, "slice-disabled-uuid")
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
            )
            .build();
        String requestedSlice = TransportSearchAction.validateAndResolveSearchSliceRouting(
            request,
            Map.of(metadata.getIndex(), metadata),
            request.indices()
        );
        assertEquals("s1", requestedSlice);
        assertEquals("s1", request.routing());
        assertTrue(request.isRoutingFromSlice());
    }

    public void testValidateAndResolveSearchSliceRoutingAcceptsMixedTargets() {
        SearchRequest request = new SearchRequest("slice-enabled-index", "slice-disabled-index");
        request.routing("s1,s2");
        request.searchSlice("s1,s2");
        IndexMetadata enabled = IndexMetadata.builder("slice-enabled-index")
            .settings(
                settings(IndexVersion.current()).put(IndexMetadata.SETTING_INDEX_UUID, "slice-enabled-uuid")
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                    .put("index.slice.enabled", true)
            )
            .build();
        IndexMetadata disabled = IndexMetadata.builder("slice-disabled-index")
            .settings(
                settings(IndexVersion.current()).put(IndexMetadata.SETTING_INDEX_UUID, "slice-disabled-uuid")
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
            )
            .build();
        String requestedSlice = TransportSearchAction.validateAndResolveSearchSliceRouting(
            request,
            Map.of(enabled.getIndex(), enabled, disabled.getIndex(), disabled),
            request.indices()
        );
        assertEquals("s1,s2", requestedSlice);
        assertEquals("s1,s2", request.routing());
    }

    public void testValidateAndResolveSearchSliceRoutingAllowsSliceForRemoteResolution() {
        SearchRequest request = new SearchRequest("remote:idx");
        request.routing("s1");
        request.searchSlice("s1");
        String requestedSlice = TransportSearchAction.validateAndResolveSearchSliceRouting(request, Map.of(), request.indices());
        assertEquals("s1", requestedSlice);
        assertEquals("s1", request.routing());
    }

    public void testValidateAndResolveSearchSliceRoutingRequiresSliceForPitWhenSliceEnabled() {
        SearchRequest request = new SearchRequest("slice-enabled-index").source(
            new SearchSourceBuilder().pointInTimeBuilder(new PointInTimeBuilder(BytesArray.EMPTY))
        );
        IndexMetadata enabled = IndexMetadata.builder("slice-enabled-index")
            .settings(
                settings(IndexVersion.current()).put(IndexMetadata.SETTING_INDEX_UUID, "slice-enabled-uuid")
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                    .put("index.slice.enabled", true)
            )
            .build();
        SearchSliceMissingException e = expectThrows(
            SearchSliceMissingException.class,
            () -> TransportSearchAction.validateAndResolveSearchSliceRouting(
                request,
                Map.of(enabled.getIndex(), enabled),
                request.indices()
            )
        );
        assertThat(e.getMessage(), containsString("[_slice] is required when [index.slice.enabled] is true"));
    }

    public void testValidateAndResolveSearchSliceRoutingKeepsSliceRoutingForPit() {
        SearchRequest request = new SearchRequest("slice-enabled-index").source(
            new SearchSourceBuilder().pointInTimeBuilder(new PointInTimeBuilder(BytesArray.EMPTY))
        );
        request.searchSlice("tenant-a");
        IndexMetadata enabled = IndexMetadata.builder("slice-enabled-index")
            .settings(
                settings(IndexVersion.current()).put(IndexMetadata.SETTING_INDEX_UUID, "slice-enabled-uuid")
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                    .put("index.slice.enabled", true)
            )
            .build();
        String requestedSlice = TransportSearchAction.validateAndResolveSearchSliceRouting(
            request,
            Map.of(enabled.getIndex(), enabled),
            request.indices()
        );
        assertEquals("tenant-a", requestedSlice);
        assertEquals("tenant-a", request.searchSlice());
        assertEquals("tenant-a", request.routing());
        assertTrue(request.isRoutingFromSlice());
    }

    /**
     * Verifies that {@link TransportSearchAction#reconcileProjects} excludes a cluster whose
     * {@link SearchShardsResponse} has no groups (i.e. the searched alias/index does not exist on
     * that cluster). This is a precondition for the {@code numSkippedShards} pruning fix.
     */
    public void testReconcileProjectsExcludesClusterWithEmptyGroups() {
        String indexExpr = "my-alias";
        SearchShardsGroup group = new SearchShardsGroup(
            new ShardId("my-index", "my-index-uuid", 0),
            List.of("node1"),
            false,
            SplitShardCountSummary.UNSET
        );
        // project-a has a shard; project-b has no groups (alias not present on that cluster)
        Map<String, SearchShardsResponse> shardResponses = Map.of(
            "project-a",
            new SearchShardsResponse(List.of(group), 0, List.of(), Map.of()),
            "project-b",
            new SearchShardsResponse(List.of(), 0, List.of(), Map.of())
        );

        Map<String, SearchResponse.Cluster> clusterMap = new HashMap<>();
        clusterMap.put(
            RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY,
            new SearchResponse.Cluster(
                RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY,
                indexExpr,
                false,
                SearchResponse.LOCAL_CLUSTER_NAME_REPRESENTATION
            )
        );
        clusterMap.put("project-a", new SearchResponse.Cluster("project-a", indexExpr, false, null));
        clusterMap.put("project-b", new SearchResponse.Cluster("project-b", indexExpr, false, null));
        SearchResponse.Clusters projects = new SearchResponse.Clusters(clusterMap, false);

        // origin resolved with SUCCESS so the origin-cluster check inside reconcileProjects triggers
        ResolvedIndexExpressions.Builder builder = new ResolvedIndexExpressions.Builder();
        builder.addExpressions(
            indexExpr,
            new HashSet<>(Set.of("my-index")),
            ResolvedIndexExpression.LocalIndexResolutionResult.SUCCESS,
            // Both linked projects are referenced by the original expression; project-b is later
            // pruned because its SearchShards response has no groups.
            Set.of("project-a:" + indexExpr, "project-b:" + indexExpr)
        );
        ResolvedIndexExpressions originExpressions = builder.build();

        SearchResponse.Clusters result = TransportSearchAction.reconcileProjects(originExpressions, shardResponses, projects);

        assertThat(result.getClusterAliases(), containsInAnyOrder(RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY, "project-a"));
        assertFalse("project-b must be excluded because it returned empty groups", result.getClusterAliases().contains("project-b"));
    }

    public void testReconcileProjectsReturnsEmptyWhenOnlyOriginRemains() {
        String indexExpr = "my-local-alias";
        Map<String, SearchShardsResponse> shardResponses = Map.of("project-a", new SearchShardsResponse(List.of(), 0, List.of(), Map.of()));

        Map<String, SearchResponse.Cluster> clusterMap = new HashMap<>();
        clusterMap.put(
            RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY,
            new SearchResponse.Cluster(
                RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY,
                indexExpr,
                false,
                SearchResponse.LOCAL_CLUSTER_NAME_REPRESENTATION
            )
        );
        clusterMap.put("project-a", new SearchResponse.Cluster("project-a", indexExpr, false, null));
        SearchResponse.Clusters projects = new SearchResponse.Clusters(clusterMap, false);

        ResolvedIndexExpressions.Builder builder = new ResolvedIndexExpressions.Builder();
        builder.addExpressions(
            indexExpr,
            new HashSet<>(Set.of("my-local-index")),
            ResolvedIndexExpression.LocalIndexResolutionResult.SUCCESS,
            Set.of()
        );
        ResolvedIndexExpressions originExpressions = builder.build();

        SearchResponse.Clusters result = TransportSearchAction.reconcileProjects(originExpressions, shardResponses, projects);
        assertSame(SearchResponse.Clusters.EMPTY, result);
    }

    public void testReconcileProjectsRetainsFailureOnlyProject() {
        String indexExpr = "my-alias";
        Map<String, SearchShardsResponse> shardResponses = Map.of("project-a", new SearchShardsResponse(List.of(), 0, List.of(), Map.of()));

        SearchShardTarget shardTarget = new SearchShardTarget("node-1", new ShardId("my-index", "uuid", 0), "project-a");
        ShardSearchFailure failure = new ShardSearchFailure(new IllegalStateException("simulated"), shardTarget);

        Map<String, SearchResponse.Cluster> clusterMap = new HashMap<>();
        clusterMap.put(
            "project-a",
            new SearchResponse.Cluster(
                "project-a",
                indexExpr,
                false,
                SearchResponse.Cluster.Status.RUNNING,
                null,
                null,
                null,
                null,
                List.of(failure),
                null,
                false,
                null
            )
        );
        SearchResponse.Clusters projects = new SearchResponse.Clusters(clusterMap, false);

        ResolvedIndexExpressions.Builder builder = new ResolvedIndexExpressions.Builder();
        builder.addExpressions(
            indexExpr,
            new HashSet<>(Set.of("my-index")),
            ResolvedIndexExpression.LocalIndexResolutionResult.CONCRETE_RESOURCE_NOT_VISIBLE,
            Set.of()
        );
        ResolvedIndexExpressions originExpressions = builder.build();

        SearchResponse.Clusters result = TransportSearchAction.reconcileProjects(originExpressions, shardResponses, projects);
        assertThat(result.getClusterAliases(), containsInAnyOrder("project-a"));
        assertThat(result.getCluster("project-a").getFailures(), hasSize(1));
    }

    public void testIgnoreIndicesWithIndexRefreshBlock() {
        int numIndices = randomIntBetween(1, 10);
        String[] concreteIndices = new String[numIndices];
        for (int i = 0; i < numIndices; i++) {
            concreteIndices[i] = "index" + i;
        }

        List<String> shuffledIndices = Arrays.asList(concreteIndices);
        Collections.shuffle(shuffledIndices, random());
        concreteIndices = shuffledIndices.toArray(new String[0]);

        final ProjectId projectId = randomProjectIdOrDefault();
        ClusterBlocks.Builder blocksBuilder = ClusterBlocks.builder();
        int numBlockedIndices = randomIntBetween(0, numIndices);
        for (int i = 0; i < numBlockedIndices; i++) {
            blocksBuilder.addIndexBlock(projectId, concreteIndices[i], IndexMetadata.INDEX_REFRESH_BLOCK);
        }
        final ClusterState clusterState = ClusterState.builder(ClusterName.DEFAULT)
            .putProjectMetadata(ProjectMetadata.builder(projectId).build())
            .blocks(blocksBuilder)
            .build();
        final ProjectState projectState = clusterState.projectState(projectId);

        String[] actual = TransportSearchAction.ignoreBlockedIndices(projectState, concreteIndices);
        String[] expected = Arrays.stream(concreteIndices)
            .filter(index -> clusterState.blocks().hasIndexBlock(projectId, index, IndexMetadata.INDEX_REFRESH_BLOCK) == false)
            .toArray(String[]::new);

        assertThat(Arrays.asList(actual), containsInAnyOrder(expected));
    }

    public void testIgnoreIndicesWithoutSlices() {
        final ProjectId projectId = randomProjectIdOrDefault();
        final ProjectMetadata.Builder project = ProjectMetadata.builder(projectId);
        for (String index : List.of("sliced", "plain")) {
            project.put(
                IndexMetadata.builder(index)
                    .settings(
                        settings(IndexVersion.current()).put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
                            .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                            .put(IndexSettings.SLICE_ENABLED.getKey(), index.equals("sliced"))
                    )
                    .build(),
                false
            );
        }
        final ProjectState projectState = ClusterState.builder(ClusterName.DEFAULT)
            .putProjectMetadata(project)
            .build()
            .projectState(projectId);
        final String[] indices = new String[] { "sliced", "plain" };

        final SearchRequest named = new SearchRequest(indices).searchSlice(randomFrom("s1", "s1,s2"));
        assertThat(TransportSearchAction.ignoreIndicesWithoutSlices(projectState, named, indices), arrayContaining("sliced"));

        // no slice or a routing value searches every index
        for (SearchRequest request : List.of(new SearchRequest(indices), new SearchRequest(indices).routing("s1"))) {
            assertThat(TransportSearchAction.ignoreIndicesWithoutSlices(projectState, request, indices), arrayContaining(indices));
        }
    }

    /**
     * The master lifts the refresh block once all search shards are active, but applies that state after the other nodes. Until then
     * a node may still see the block on an index that is ready for search, and must not skip it.
     */
    public void testDoNotIgnoreReadyForSearchIndicesWithIndexRefreshBlock() {
        final ProjectId projectId = randomProjectIdOrDefault();
        final ClusterState ready = ClusterStateCreationUtils.stateWithAssignedPrimariesAndReplicas(
            projectId,
            new String[] { "ready" },
            randomIntBetween(1, 3),
            randomIntBetween(0, 2)
        );
        final int notReadyShards = randomIntBetween(2, 3);
        final ClusterState notReady = ClusterStateCreationUtils.stateWithAssignedPrimariesAndReplicas(
            projectId,
            new String[] { "not-ready" },
            notReadyShards,
            randomIntBetween(0, 2)
        );
        // Leave one shard with no active searchable copy. readyForSearch() requires every shard to have one.
        final int unreadyShardId = randomIntBetween(0, notReadyShards - 1);
        final IndexRoutingTable assigned = notReady.routingTable(projectId).index("not-ready");
        final IndexRoutingTable.Builder notReadyRouting = IndexRoutingTable.builder(assigned.getIndex());
        for (int shardId = 0; shardId < assigned.size(); shardId++) {
            IndexShardRoutingTable shardRoutingTable = assigned.shard(shardId);
            for (int copy = 0; copy < shardRoutingTable.size(); copy++) {
                ShardRouting shardRouting = shardRoutingTable.shard(copy);
                if (shardId == unreadyShardId) {
                    notReadyRouting.addShard(
                        shardRouting.moveToUnassigned(
                            new UnassignedInfo(UnassignedInfo.Reason.INDEX_CREATED, null),
                            RecoveryPriority.UNASSIGNED_EXPECTED
                        )
                    );
                } else {
                    notReadyRouting.addShard(shardRouting);
                }
            }
        }
        final ClusterState clusterState = ClusterState.builder(ready)
            .metadata(
                Metadata.builder(ready.metadata())
                    .put(
                        ProjectMetadata.builder(ready.metadata().getProject(projectId))
                            .put(notReady.metadata().getProject(projectId).index("not-ready"), false)
                    )
            )
            .routingTable(
                GlobalRoutingTable.builder(ready.globalRoutingTable())
                    .put(projectId, RoutingTable.builder(ready.routingTable(projectId)).add(notReadyRouting.build()))
                    .build()
            )
            .blocks(
                ClusterBlocks.builder()
                    .addIndexBlock(projectId, "ready", IndexMetadata.INDEX_REFRESH_BLOCK)
                    .addIndexBlock(projectId, "not-ready", IndexMetadata.INDEX_REFRESH_BLOCK)
            )
            .build();

        assertThat(clusterState.routingTable(projectId).index("ready").readyForSearch(), equalTo(true));
        assertThat(clusterState.routingTable(projectId).index("not-ready").readyForSearch(), equalTo(false));

        String[] actual = TransportSearchAction.ignoreBlockedIndices(
            clusterState.projectState(projectId),
            new String[] { "ready", "not-ready" }
        );

        assertThat(actual, arrayContaining("ready"));
    }

    public void testCcsClusterInfoUpdateInternalCancel_UpdatesStatus() {
        String indexExpr = "indexExpression";
        Map<String, SearchResponse.Cluster> clusterMap = new HashMap<>();
        clusterMap.put(
            RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY,
            new SearchResponse.Cluster(
                RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY,
                indexExpr,
                false,
                SearchResponse.LOCAL_CLUSTER_NAME_REPRESENTATION
            )
        );
        String aliasA = "project-a";
        clusterMap.put(aliasA, new SearchResponse.Cluster(aliasA, indexExpr, false, null));
        String aliasB = "project-b";
        clusterMap.put(aliasB, new SearchResponse.Cluster(aliasB, indexExpr, false, null));
        SearchResponse.Clusters projects = new SearchResponse.Clusters(clusterMap, false);

        // Confirm the initial state
        for (String alias : projects.getClusterAliases()) {
            assertThat(projects.getCluster(alias).getStatus(), equalTo(SearchResponse.Cluster.Status.RUNNING));
            assertThat(projects.getCluster(alias).getFailures(), empty());
        }

        var local = projects.getCluster(RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY);

        // Set one cluster to skipped
        TransportSearchAction.ccsClusterInfoUpdateInternalCancel(projects, aliasA, true);
        assertThat(projects.getCluster(aliasA).getStatus(), equalTo(SearchResponse.Cluster.Status.SKIPPED));
        assertThat(projects.getCluster(aliasA).getFailures(), empty());

        // Set one cluster to failed
        TransportSearchAction.ccsClusterInfoUpdateInternalCancel(projects, aliasB, false);
        assertThat(projects.getCluster(aliasB).getStatus(), equalTo(SearchResponse.Cluster.Status.FAILED));
        assertThat(projects.getCluster(aliasB).getFailures(), empty());

        // Confirm the other cluster is unmodified
        assertThat(projects.getCluster(RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY), sameInstance(local));
    }
}
