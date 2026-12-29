/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.cluster.metadata;

import org.apache.lucene.util.automaton.Automaton;
import org.apache.lucene.util.automaton.RegExp;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.ResourceAlreadyExistsException;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.admin.indices.alias.Alias;
import org.elasticsearch.action.admin.indices.create.CreateIndexClusterStateUpdateRequest;
import org.elasticsearch.action.admin.indices.shrink.ResizeType;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.support.master.ShardsAcknowledgedResponse;
import org.elasticsearch.action.support.replication.ClusterStateCreationUtils;
import org.elasticsearch.cluster.ClusterName;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.ESAllocationTestCase;
import org.elasticsearch.cluster.EmptyClusterInfoService;
import org.elasticsearch.cluster.TestShardRoutingRoleStrategies;
import org.elasticsearch.cluster.block.ClusterBlockException;
import org.elasticsearch.cluster.block.ClusterBlocks;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodeRole;
import org.elasticsearch.cluster.node.DiscoveryNodeUtils;
import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.cluster.routing.GlobalRoutingTable;
import org.elasticsearch.cluster.routing.GlobalRoutingTableTestHelper;
import org.elasticsearch.cluster.routing.RoutingTable;
import org.elasticsearch.cluster.routing.allocation.AllocationService;
import org.elasticsearch.cluster.routing.allocation.DataTier;
import org.elasticsearch.cluster.routing.allocation.ExistingShardsAllocator;
import org.elasticsearch.cluster.routing.allocation.allocator.BalancedShardsAllocator;
import org.elasticsearch.cluster.routing.allocation.decider.AllocationDeciders;
import org.elasticsearch.cluster.routing.allocation.decider.MaxRetryAllocationDecider;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.cluster.service.ClusterStateTaskExecutorUtils;
import org.elasticsearch.cluster.version.CompatibilityVersions;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.compress.CompressedXContent;
import org.elasticsearch.common.settings.IndexScopedSettings;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexModule;
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.index.IndexSettingProvider;
import org.elasticsearch.index.IndexSettingProviders;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexSortConfig;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.MappingLookup;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.index.query.SearchExecutionContextHelper;
import org.elasticsearch.index.shard.IndexLongFieldRange;
import org.elasticsearch.indices.AssociatedIndexDescriptor;
import org.elasticsearch.indices.EmptySystemIndices;
import org.elasticsearch.indices.IndexCreationException;
import org.elasticsearch.indices.IndexLimitExceededException;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.indices.InvalidAliasNameException;
import org.elasticsearch.indices.InvalidIndexNameException;
import org.elasticsearch.indices.ShardLimitValidator;
import org.elasticsearch.indices.SystemIndexDescriptor;
import org.elasticsearch.indices.SystemIndexDescriptorUtils;
import org.elasticsearch.indices.SystemIndices;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.snapshots.EmptySnapshotsInfoService;
import org.elasticsearch.test.ClusterServiceUtils;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.test.gateway.TestGatewayAllocator;
import org.elasticsearch.test.index.IndexVersionUtils;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xcontent.NamedXContentRegistry;
import org.elasticsearch.xcontent.XContentFactory;
import org.hamcrest.Matchers;
import org.junit.Before;
import org.mockito.ArgumentCaptor;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.elasticsearch.cluster.metadata.IndexMetadata.INDEX_NUMBER_OF_ROUTING_SHARDS_SETTING;
import static org.elasticsearch.cluster.metadata.IndexMetadata.INDEX_NUMBER_OF_SHARDS_SETTING;
import static org.elasticsearch.cluster.metadata.IndexMetadata.INDEX_READ_ONLY_BLOCK;
import static org.elasticsearch.cluster.metadata.IndexMetadata.SETTING_NUMBER_OF_SHARDS;
import static org.elasticsearch.cluster.metadata.IndexMetadata.SETTING_READ_ONLY;
import static org.elasticsearch.cluster.metadata.IndexMetadata.SETTING_VERSION_CREATED;
import static org.elasticsearch.cluster.metadata.MetadataCreateIndexService.CLUSTER_MAX_INDICES_PER_PROJECT_ENABLED_SETTING;
import static org.elasticsearch.cluster.metadata.MetadataCreateIndexService.CLUSTER_MAX_INDICES_PER_PROJECT_SETTING;
import static org.elasticsearch.cluster.metadata.MetadataCreateIndexService.buildIndexMetadata;
import static org.elasticsearch.cluster.metadata.MetadataCreateIndexService.clusterStateCreateIndex;
import static org.elasticsearch.cluster.metadata.MetadataCreateIndexService.getIndexNumberOfRoutingShards;
import static org.elasticsearch.cluster.metadata.MetadataCreateIndexService.parseV1Mappings;
import static org.elasticsearch.cluster.metadata.MetadataCreateIndexService.resolveAndValidateAliases;
import static org.elasticsearch.cluster.routing.ShardRoutingState.INITIALIZING;
import static org.elasticsearch.index.IndexSettings.INDEX_SOFT_DELETES_SETTING;
import static org.elasticsearch.indices.ShardLimitValidatorTests.createTestShardLimitService;
import static org.elasticsearch.indices.SystemIndicesTests.newFeature;
import static org.hamcrest.Matchers.aMapWithSize;
import static org.hamcrest.Matchers.anEmptyMap;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.endsWith;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasKey;
import static org.hamcrest.Matchers.hasValue;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.iterableWithSize;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.startsWith;
import static org.mockito.AdditionalAnswers.returnsFirstArg;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class MetadataCreateIndexServiceTests extends ESTestCase {

    private ProjectId projectId;
    private CreateIndexClusterStateUpdateRequest request;
    private SearchExecutionContext searchExecutionContext;

    @Before
    public void setupCreateIndexRequestAndAliasValidator() {
        projectId = randomProjectIdOrDefault();
        request = new CreateIndexClusterStateUpdateRequest("create index", projectId, "test", "test");
        Settings indexSettings = indexSettings(IndexVersion.current(), 1, 1).build();
        searchExecutionContext = SearchExecutionContextHelper.createSimple(
            new IndexSettings(IndexMetadata.builder("test").settings(indexSettings).build(), indexSettings),
            parserConfig(),
            writableRegistry()
        );
    }

    private ClusterState createClusterState(String name, int numShards, int numReplicas, Settings settings) {
        int numRoutingShards = settings.getAsInt(IndexMetadata.INDEX_NUMBER_OF_ROUTING_SHARDS_SETTING.getKey(), numShards);
        Metadata.Builder metaBuilder = Metadata.builder();
        IndexMetadata indexMetadata = IndexMetadata.builder(name)
            .settings(settings(IndexVersion.current()).put(settings))
            .numberOfShards(numShards)
            .numberOfReplicas(numReplicas)
            .setRoutingNumShards(numRoutingShards)
            .build();
        metaBuilder.put(ProjectMetadata.builder(projectId).put(indexMetadata, false));
        Metadata metadata = metaBuilder.build();
        RoutingTable.Builder routingTableBuilder = RoutingTable.builder(TestShardRoutingRoleStrategies.DEFAULT_ROLE_ONLY);
        routingTableBuilder.addAsNew(metadata.getProject(projectId).index(name));

        return ClusterState.builder(ClusterName.DEFAULT)
            .metadata(metadata)
            .routingTable(GlobalRoutingTableTestHelper.buildRoutingTable(metadata, RoutingTable.Builder::addAsNew))
            .blocks(ClusterBlocks.builder().addBlocks(projectId, indexMetadata))
            .build();
    }

    public static boolean isShrinkable(int source, int target) {
        int x = source / target;
        assert source > target : source + " <= " + target;
        return target * x == source;
    }

    public static boolean isSplitable(int source, int target) {
        int x = target / source;
        assert source < target : source + " >= " + target;
        return source * x == target;
    }

    public void testResizeCannotChangeSortExpression() {
        ClusterState state = createClusterState("source", 2, 0, Settings.builder().put("index.blocks.write", true).build());
        Settings targetSettings = Settings.builder().put("index.number_of_shards", 1).put("index.sort", "field1 DESC").build();
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> validateShrinkIndex(state, "source", "target", targetSettings)
        );
        assertEquals("can't change setting [index.sort] during resize", e.getMessage());
    }

    public void testValidateShrinkIndex() {
        int numShards = randomIntBetween(2, 42);
        ClusterState state = createClusterState(
            "source",
            numShards,
            randomIntBetween(0, 10),
            Settings.builder().put("index.blocks.write", true).build()
        );

        assertEquals(
            "index [source] already exists",
            expectThrows(ResourceAlreadyExistsException.class, () -> validateShrinkIndex(state, "target", "source", Settings.EMPTY))
                .getMessage()
        );

        assertEquals(
            "no such index [no_such_index]",
            expectThrows(IndexNotFoundException.class, () -> validateShrinkIndex(state, "no_such_index", "target", Settings.EMPTY))
                .getMessage()
        );

        Settings targetSettings = Settings.builder().put("index.number_of_shards", 1).build();
        assertEquals(
            "can't shrink an index with only one shard",
            expectThrows(
                IllegalArgumentException.class,
                () -> validateShrinkIndex(
                    createClusterState("source", 1, 0, Settings.builder().put("index.blocks.write", true).build()),
                    "source",
                    "target",
                    targetSettings
                )
            ).getMessage()
        );

        assertEquals(
            "the number of target shards [10] must be less that the number of source shards [5]",
            expectThrows(
                IllegalArgumentException.class,
                () -> validateShrinkIndex(
                    createClusterState("source", 5, 0, Settings.builder().put("index.blocks.write", true).build()),
                    "source",
                    "target",
                    Settings.builder().put("index.number_of_shards", 10).build()
                )
            ).getMessage()
        );

        assertEquals(
            "index source must be read-only to resize index. use \"index.blocks.write=true\"",
            expectThrows(
                IllegalStateException.class,
                () -> validateShrinkIndex(
                    createClusterState("source", randomIntBetween(2, 100), randomIntBetween(0, 10), Settings.EMPTY),
                    "source",
                    "target",
                    targetSettings
                )
            ).getMessage()
        );

        assertEquals(
            "index source must have all shards allocated on the same node to shrink index",
            expectThrows(
                IllegalStateException.class,
                () -> validateShrinkIndex(state, "source", "target", targetSettings)

            ).getMessage()
        );
        assertEquals(
            "the number of source shards [8] must be a multiple of [3]",
            expectThrows(
                IllegalArgumentException.class,
                () -> validateShrinkIndex(
                    createClusterState("source", 8, randomIntBetween(0, 10), Settings.builder().put("index.blocks.write", true).build()),
                    "source",
                    "target",
                    Settings.builder().put("index.number_of_shards", 3).build()
                )
            ).getMessage()
        );

        // create one that won't fail
        ClusterState clusterState = ClusterState.builder(
            createClusterState("source", numShards, 0, Settings.builder().put("index.blocks.write", true).build())
        ).nodes(DiscoveryNodes.builder().add(newNode("node1"))).build();
        AllocationService service = new AllocationService(
            new AllocationDeciders(Collections.singleton(new MaxRetryAllocationDecider())),
            new TestGatewayAllocator(),
            new BalancedShardsAllocator(Settings.EMPTY),
            EmptyClusterInfoService.INSTANCE,
            EmptySnapshotsInfoService.INSTANCE,
            TestShardRoutingRoleStrategies.DEFAULT_ROLE_ONLY
        );

        GlobalRoutingTable routingTable = service.reroute(clusterState, "reroute", ActionListener.noop()).globalRoutingTable();
        clusterState = ClusterState.builder(clusterState).routingTable(routingTable).build();
        // now we start the shard
        routingTable = ESAllocationTestCase.startShardsAndReroute(
            service,
            clusterState,
            clusterState.routingTable(projectId).index("source").shardsWithState(INITIALIZING)
        ).globalRoutingTable();
        clusterState = ClusterState.builder(clusterState).routingTable(routingTable).build();
        int targetShards;
        do {
            targetShards = randomIntBetween(1, numShards / 2);
        } while (isShrinkable(numShards, targetShards) == false);
        validateShrinkIndex(clusterState, "source", "target", Settings.builder().put("index.number_of_shards", targetShards).build());
    }

    public void testUserIndicesLimit() {
        var indexLimit = randomIntBetween(10, 30);
        Settings nodeSettings = Settings.builder()
            .put(CLUSTER_MAX_INDICES_PER_PROJECT_SETTING.getKey(), indexLimit)
            .put(CLUSTER_MAX_INDICES_PER_PROJECT_ENABLED_SETTING.getKey(), true)
            .build();

        withTemporaryClusterService((clusterService, threadPool) -> {
            var totalUserIndices = indexLimit + randomIntBetween(0, 10);
            String[] indices = new String[totalUserIndices + randomIntBetween(1, 10)];
            for (int i = 0; i < totalUserIndices; i++) {
                indices[i] = "index-" + i;
            }
            for (int i = totalUserIndices; i < indices.length; i++) {
                indices[i] = randomFrom(".synonyms-000000", ".tasks-000000") + i;
            }
            DiscoveryNodes discoveryNodes = DiscoveryNodes.builder().add(newNode("node1")).build();
            final Tuple<ProjectMetadata.Builder, RoutingTable.Builder> tuple = ClusterStateCreationUtils
                .projectWithAssignedPrimariesAndReplicas(projectId, indices, between(1, 5), 0, discoveryNodes);

            ClusterState clusterState = ClusterState.builder(new ClusterName("test"))
                .nodes(discoveryNodes)
                .routingTable(GlobalRoutingTable.builder().put(projectId, tuple.v2()).build())
                .metadata(Metadata.builder().put(tuple.v1()))
                .build();

            List<String> patterns = new ArrayList<>();
            for (int i = 0; i < randomIntBetween(10, 20); i++) {
                patterns.add(randomIdentifier("."));
            }

            List<SystemIndices.Feature> features = patterns.stream()
                .map(pattern -> newFeature(List.of(new AssociatedIndexDescriptor(pattern + "*", "Description"))))
                .toList();
            SystemIndices systemIndices = new SystemIndices(features);

            IndicesService indicesService = mock(IndicesService.class);
            MetadataCreateIndexService checkerService = new MetadataCreateIndexService(
                Settings.EMPTY,
                clusterService,
                indicesService,
                null,
                createTestShardLimitService(randomIntBetween(1, 1000), clusterService),
                newEnvironment(),
                new IndexScopedSettings(Settings.EMPTY, IndexScopedSettings.BUILT_IN_INDEX_SETTINGS),
                threadPool,
                null,
                systemIndices,
                false,
                new IndexSettingProviders(Set.of())
            );

            CreateIndexClusterStateUpdateRequest userIndexCreateRequest = new CreateIndexClusterStateUpdateRequest(
                "test",
                projectId,
                "just-another-user-index",
                "just-another-user-index"
            );

            IndexLimitExceededException e = expectThrows(
                IndexLimitExceededException.class,
                () -> checkerService.validateIndexLimit(clusterState.getMetadata().getProject(projectId), userIndexCreateRequest)
            );
            assertThat(e.getMessage(), startsWith("This action would add an index, but this project currently has ["));

            String synonymsIndexName = ".synonyms-001";
            SystemIndexDescriptor systemIndexDescriptor = systemIndices.findMatchingDescriptor(synonymsIndexName);
            CreateIndexClusterStateUpdateRequest systemIndexCreateRequest = new CreateIndexClusterStateUpdateRequest(
                "test",
                projectId,
                synonymsIndexName,
                synonymsIndexName
            ).systemIndexDescriptor(systemIndexDescriptor);
            try {
                checkerService.validateIndexLimit(clusterState.getMetadata().getProject(projectId), systemIndexCreateRequest);
            } catch (Exception ex) {
                fail(ex, "System indices creation should not be limited by indices total.");
            }

            // Feature associated indices are exempt from the limit
            for (int i = 0; i < patterns.size(); i++) {
                var index = randomFrom(patterns) + randomIndexName();
                CreateIndexClusterStateUpdateRequest featureIndexCreateRequest = new CreateIndexClusterStateUpdateRequest(
                    "test",
                    projectId,
                    index,
                    index
                );
                try {
                    checkerService.validateIndexLimit(clusterState.getMetadata().getProject(projectId), featureIndexCreateRequest);
                } catch (Exception ex) {
                    fail(ex, "Feature associated indices creation should not be limited by indices total.");
                }
            }
        }, nodeSettings, Set.of(CLUSTER_MAX_INDICES_PER_PROJECT_SETTING));
    }

    public void testValidateSplitIndex() {
        int numShards = randomIntBetween(1, 42);
        Settings targetSettings = Settings.builder().put("index.number_of_shards", numShards * 2).build();
        ClusterState state = createClusterState(
            "source",
            numShards,
            randomIntBetween(0, 10),
            Settings.builder().put("index.blocks.write", true).build()
        );

        assertEquals(
            "index [source] already exists",
            expectThrows(ResourceAlreadyExistsException.class, () -> validateSplitIndex(state, "target", "source", targetSettings))
                .getMessage()
        );

        assertEquals(
            "no such index [no_such_index]",
            expectThrows(IndexNotFoundException.class, () -> validateSplitIndex(state, "no_such_index", "target", targetSettings))
                .getMessage()
        );

        assertEquals(
            "the number of source shards [10] must be less that the number of target shards [5]",
            expectThrows(
                IllegalArgumentException.class,
                () -> validateSplitIndex(
                    createClusterState("source", 10, 0, Settings.builder().put("index.blocks.write", true).build()),
                    "source",
                    "target",
                    Settings.builder().put("index.number_of_shards", 5).build()
                )
            ).getMessage()
        );

        assertEquals(
            "index source must be read-only to resize index. use \"index.blocks.write=true\"",
            expectThrows(
                IllegalStateException.class,
                () -> validateSplitIndex(
                    createClusterState("source", randomIntBetween(2, 100), randomIntBetween(0, 10), Settings.EMPTY),
                    "source",
                    "target",
                    targetSettings
                )
            ).getMessage()
        );

        assertEquals(
            "the number of source shards [3] must be a factor of [4]",
            expectThrows(
                IllegalArgumentException.class,
                () -> validateSplitIndex(
                    createClusterState("source", 3, randomIntBetween(0, 10), Settings.builder().put("index.blocks.write", true).build()),
                    "source",
                    "target",
                    Settings.builder().put("index.number_of_shards", 4).build()
                )
            ).getMessage()
        );

        int targetShards;
        do {
            targetShards = randomIntBetween(numShards + 1, 100);
        } while (isSplitable(numShards, targetShards) == false);
        ClusterState clusterState = ClusterState.builder(
            createClusterState(
                "source",
                numShards,
                0,
                Settings.builder().put("index.blocks.write", true).put("index.number_of_routing_shards", targetShards).build()
            )
        ).nodes(DiscoveryNodes.builder().add(newNode("node1"))).build();
        AllocationService service = new AllocationService(
            new AllocationDeciders(Collections.singleton(new MaxRetryAllocationDecider())),
            new TestGatewayAllocator(),
            new BalancedShardsAllocator(Settings.EMPTY),
            EmptyClusterInfoService.INSTANCE,
            EmptySnapshotsInfoService.INSTANCE,
            TestShardRoutingRoleStrategies.DEFAULT_ROLE_ONLY
        );

        GlobalRoutingTable routingTable = service.reroute(clusterState, "reroute", ActionListener.noop()).globalRoutingTable();
        clusterState = ClusterState.builder(clusterState).routingTable(routingTable).build();
        // now we start the shard
        routingTable = ESAllocationTestCase.startShardsAndReroute(
            service,
            clusterState,
            clusterState.routingTable(projectId).index("source").shardsWithState(INITIALIZING)
        ).globalRoutingTable();
        clusterState = ClusterState.builder(clusterState).routingTable(routingTable).build();

        validateSplitIndex(clusterState, "source", "target", Settings.builder().put("index.number_of_shards", targetShards).build());
    }

    public void testPrepareResizeIndexSettings() {
        final IndexVersion version = IndexVersionUtils.randomWriteVersion();
        final Settings.Builder indexSettingsBuilder = Settings.builder()
            .put("index.version.created", version)
            .put("index.similarity.default.type", "BM25")
            .put("index.analysis.analyzer.default.tokenizer", "keyword")
            .put("index.soft_deletes.enabled", "true");
        if (randomBoolean()) {
            indexSettingsBuilder.put("index.allocation.max_retries", randomIntBetween(1, 1000));
        }
        runPrepareResizeIndexSettingsTest(
            indexSettingsBuilder.build(),
            Settings.EMPTY,
            Collections.emptyList(),
            randomBoolean(),
            settings -> {
                assertThat("similarity settings must be copied", settings.get("index.similarity.default.type"), equalTo("BM25"));
                assertThat(
                    "analysis settings must be copied",
                    settings.get("index.analysis.analyzer.default.tokenizer"),
                    equalTo("keyword")
                );
                assertThat(settings.get("index.routing.allocation.initial_recovery._id"), equalTo("node1"));
                assertThat(settings.get("index.allocation.max_retries"), nullValue());
                assertThat(settings.getAsVersionId("index.version.created", IndexVersion::fromId), equalTo(version));
                assertThat(settings.get("index.soft_deletes.enabled"), equalTo("true"));
            }
        );
    }

    public void testPrepareResizeIndexSettingsCopySettings() {
        final int maxMergeCount = randomIntBetween(1, 16);
        final int maxThreadCount = randomIntBetween(1, 16);
        final Setting<String> nonCopyableExistingIndexSetting = Setting.simpleString(
            "index.non_copyable.existing",
            Setting.Property.IndexScope,
            Setting.Property.NotCopyableOnResize
        );
        final Setting<String> nonCopyableRequestIndexSetting = Setting.simpleString(
            "index.non_copyable.request",
            Setting.Property.IndexScope,
            Setting.Property.NotCopyableOnResize
        );
        runPrepareResizeIndexSettingsTest(
            Settings.builder()
                .put("index.merge.scheduler.max_merge_count", maxMergeCount)
                .put("index.non_copyable.existing", "existing")
                .build(),
            Settings.builder()
                .put("index.blocks.write", (String) null)
                .put("index.merge.scheduler.max_thread_count", maxThreadCount)
                .put("index.non_copyable.request", "request")
                .build(),
            Arrays.asList(nonCopyableExistingIndexSetting, nonCopyableRequestIndexSetting),
            true,
            settings -> {
                assertNull(settings.getAsBoolean("index.blocks.write", null));
                assertThat(settings.get("index.routing.allocation.require._name"), equalTo("node1"));
                assertThat(settings.getAsInt("index.merge.scheduler.max_merge_count", null), equalTo(maxMergeCount));
                assertThat(settings.getAsInt("index.merge.scheduler.max_thread_count", null), equalTo(maxThreadCount));
                assertNull(settings.get("index.non_copyable.existing"));
                assertThat(settings.get("index.non_copyable.request"), equalTo("request"));
            }
        );
    }

    public void testPrepareResizeIndexSettingsAnalysisSettings() {
        // analysis settings from the request are not overwritten
        runPrepareResizeIndexSettingsTest(
            Settings.EMPTY,
            Settings.builder().put("index.analysis.analyzer.default.tokenizer", "whitespace").build(),
            Collections.emptyList(),
            randomBoolean(),
            settings -> assertThat(
                "analysis settings are not overwritten",
                settings.get("index.analysis.analyzer.default.tokenizer"),
                equalTo("whitespace")
            )
        );

    }

    public void testPrepareResizeIndexSettingsSimilaritySettings() {
        // similarity settings from the request are not overwritten
        runPrepareResizeIndexSettingsTest(
            Settings.EMPTY,
            Settings.builder().put("index.similarity.sim.type", "DFR").build(),
            Collections.emptyList(),
            randomBoolean(),
            settings -> assertThat("similarity settings are not overwritten", settings.get("index.similarity.sim.type"), equalTo("DFR"))
        );

    }

    public void testDoNotOverrideSoftDeletesSettingOnResize() {
        runPrepareResizeIndexSettingsTest(
            Settings.builder().put("index.soft_deletes.enabled", "false").build(),
            Settings.builder().put("index.soft_deletes.enabled", "true").build(),
            Collections.emptyList(),
            randomBoolean(),
            settings -> assertThat(settings.get("index.soft_deletes.enabled"), equalTo("true"))
        );
    }

    private void runPrepareResizeIndexSettingsTest(
        final Settings sourceSettings,
        final Settings requestSettings,
        final Collection<Setting<?>> additionalIndexScopedSettings,
        final boolean copySettings,
        final Consumer<Settings> consumer
    ) {
        final String indexName = randomAlphaOfLength(10);

        final Settings indexSettings = Settings.builder()
            .put("index.blocks.write", true)
            .put("index.routing.allocation.require._name", "node1")
            .put(sourceSettings)
            .build();

        final ClusterState initialClusterState = ClusterState.builder(
            createClusterState(indexName, randomIntBetween(2, 10), 0, indexSettings)
        ).nodes(DiscoveryNodes.builder().add(newNode("node1"))).build();

        final AllocationService service = new AllocationService(
            new AllocationDeciders(Collections.singleton(new MaxRetryAllocationDecider())),
            new TestGatewayAllocator(),
            new BalancedShardsAllocator(Settings.EMPTY),
            EmptyClusterInfoService.INSTANCE,
            EmptySnapshotsInfoService.INSTANCE,
            TestShardRoutingRoleStrategies.DEFAULT_ROLE_ONLY
        );

        final GlobalRoutingTable initialRoutingTable = service.reroute(initialClusterState, "reroute", ActionListener.noop())
            .globalRoutingTable();

        final ClusterState routingTableClusterState = ClusterState.builder(initialClusterState).routingTable(initialRoutingTable).build();

        // now we start the shard
        final GlobalRoutingTable routingTable = ESAllocationTestCase.startShardsAndReroute(
            service,
            routingTableClusterState,
            routingTableClusterState.routingTable(projectId).index(indexName).shardsWithState(INITIALIZING)
        ).globalRoutingTable();
        final ClusterState clusterState = ClusterState.builder(routingTableClusterState).routingTable(routingTable).build();

        final Settings.Builder indexSettingsBuilder = Settings.builder().put("index.number_of_shards", 1).put(requestSettings);
        final Set<Setting<?>> settingsSet = Stream.concat(
            IndexScopedSettings.BUILT_IN_INDEX_SETTINGS.stream(),
            additionalIndexScopedSettings.stream()
        ).collect(Collectors.toSet());
        MetadataCreateIndexService.prepareResizeIndexSettings(
            clusterState.metadata().getProject(projectId),
            clusterState.blocks(),
            clusterState.routingTable(projectId),
            indexSettingsBuilder,
            clusterState.metadata().getProject(projectId).index(indexName).getIndex(),
            "target",
            ResizeType.SHRINK,
            copySettings,
            new IndexScopedSettings(Settings.EMPTY, settingsSet)
        );
        consumer.accept(indexSettingsBuilder.build());
    }

    public void testCreateIndexInUnknownProject() {
        withTemporaryClusterService(((clusterService, threadPool) -> {
            MetadataCreateIndexService checkerService = new MetadataCreateIndexService(
                Settings.EMPTY,
                clusterService,
                null,
                null,
                createTestShardLimitService(randomIntBetween(1, 1000), clusterService),
                null,
                new IndexScopedSettings(Settings.EMPTY, IndexScopedSettings.BUILT_IN_INDEX_SETTINGS),
                threadPool,
                null,
                EmptySystemIndices.INSTANCE,
                false,
                new IndexSettingProviders(Set.of())
            );
            PlainActionFuture<ShardsAcknowledgedResponse> createIndexFuture = new PlainActionFuture<>();
            ProjectId unknownProjectId = randomUniqueProjectId();
            checkerService.createIndex(
                TimeValue.MAX_VALUE,
                TimeValue.MAX_VALUE,
                TimeValue.MAX_VALUE,
                new CreateIndexClusterStateUpdateRequest("test cause", unknownProjectId, "test_index", "test_index"),
                createIndexFuture
            );
            ExecutionException executionException = expectThrows(ExecutionException.class, createIndexFuture::get);
            assertThat(executionException.getCause(), instanceOf(IndexCreationException.class));
            assertThat(executionException.getCause().getMessage(), containsString("failed to create index [test_index]"));
            assertThat(executionException.getCause().getCause(), instanceOf(IllegalArgumentException.class));
            assertThat(executionException.getCause().getCause().getMessage(), containsString("no such project"));
        }));
    }

    public void testCreateIndexInProjectUnderDeletion() {
        projectId = randomUniqueProjectId();
        withTemporaryClusterService((clusterService, threadPool) -> {
            MetadataCreateIndexService checkerService = new MetadataCreateIndexService(
                Settings.EMPTY,
                clusterService,
                null,
                null,
                createTestShardLimitService(randomIntBetween(1, 1000), clusterService),
                null,
                new IndexScopedSettings(Settings.EMPTY, IndexScopedSettings.BUILT_IN_INDEX_SETTINGS),
                threadPool,
                null,
                EmptySystemIndices.INSTANCE,
                false,
                new IndexSettingProviders(Set.of())
            );
            ClusterServiceUtils.setState(
                clusterService,
                ClusterState.builder(clusterService.state())
                    .blocks(
                        ClusterBlocks.builder(clusterService.state().blocks())
                            .addProjectGlobalBlock(projectId, ProjectMetadata.PROJECT_UNDER_DELETION_BLOCK)
                    )
            );

            PlainActionFuture<ShardsAcknowledgedResponse> createIndexFuture = new PlainActionFuture<>();
            checkerService.createIndex(
                TimeValue.MAX_VALUE,
                TimeValue.MAX_VALUE,
                TimeValue.MAX_VALUE,
                new CreateIndexClusterStateUpdateRequest("test cause", projectId, "test_index", "test_index"),
                createIndexFuture
            );

            ExecutionException executionException = expectThrows(ExecutionException.class, createIndexFuture::get);
            assertThat(executionException.getCause(), instanceOf(ClusterBlockException.class));
            ClusterBlockException clusterBlockException = (ClusterBlockException) executionException.getCause();
            assertTrue(clusterBlockException.blocks().contains(ProjectMetadata.PROJECT_UNDER_DELETION_BLOCK));
            assertThat(clusterBlockException.status(), equalTo(RestStatus.NOT_FOUND));
        });
    }

    private DiscoveryNode newNode(String nodeId) {
        return DiscoveryNodeUtils.builder(nodeId).roles(Set.of(DiscoveryNodeRole.MASTER_ROLE, DiscoveryNodeRole.DATA_ROLE)).build();
    }

    public void testValidateIndexName() {
        withTemporaryClusterService(((clusterService, threadPool) -> {
            validateIndexName("index?name", "must not contain the following characters " + Strings.INVALID_FILENAME_CHARS);

            validateIndexName("index#name", "must not contain '#'");

            validateIndexName("_indexname", "must not start with '_', '-', or '+'");
            validateIndexName("-indexname", "must not start with '_', '-', or '+'");
            validateIndexName("+indexname", "must not start with '_', '-', or '+'");

            validateIndexName("INDEXNAME", "must be lowercase");

            validateIndexName("..", "must not be '.' or '..'");

            validateIndexName("foo:bar", "must not contain ':'");

            validateIndexName("", "must not be empty");
            validateIndexName(null, "must not be empty");
        }));
    }

    private static void validateIndexName(String indexName, String errorMessage) {
        ClusterState state = ClusterState.builder(ClusterName.DEFAULT).build();
        InvalidIndexNameException e = expectThrows(
            InvalidIndexNameException.class,
            () -> MetadataCreateIndexService.validateIndexName(indexName, state.metadata().getProject(), state.routingTable())
        );
        assertThat(e.getMessage(), endsWith(errorMessage));
    }

    public void testCalculateNumRoutingShards() {
        assertEquals(1024, MetadataCreateIndexService.calculateNumRoutingShards(1, IndexVersion.current()));
        assertEquals(1024, MetadataCreateIndexService.calculateNumRoutingShards(2, IndexVersion.current()));
        assertEquals(768, MetadataCreateIndexService.calculateNumRoutingShards(3, IndexVersion.current()));
        assertEquals(576, MetadataCreateIndexService.calculateNumRoutingShards(9, IndexVersion.current()));
        assertEquals(1024, MetadataCreateIndexService.calculateNumRoutingShards(512, IndexVersion.current()));
        assertEquals(2048, MetadataCreateIndexService.calculateNumRoutingShards(1024, IndexVersion.current()));
        assertEquals(4096, MetadataCreateIndexService.calculateNumRoutingShards(2048, IndexVersion.current()));

        for (int i = 0; i < 1000; i++) {
            int randomNumShards = randomIntBetween(1, 10000);
            int numRoutingShards = MetadataCreateIndexService.calculateNumRoutingShards(randomNumShards, IndexVersion.current());
            if (numRoutingShards <= 1024) {
                assertTrue("numShards: " + randomNumShards, randomNumShards < 513);
                assertTrue("numRoutingShards: " + numRoutingShards, numRoutingShards > 512);
            } else {
                assertEquals("numShards: " + randomNumShards, numRoutingShards / 2, randomNumShards);
            }

            double ratio = numRoutingShards / randomNumShards;
            int intRatio = (int) ratio;
            assertEquals(ratio, intRatio, 0.0d);
            assertTrue(1 < ratio);
            assertTrue(ratio <= 1024);
            assertEquals(0, intRatio % 2);
            assertEquals("ratio is not a power of two", intRatio, Integer.highestOneBit(intRatio));
        }
    }

    public void testValidateDotIndex() {
        List<SystemIndexDescriptor> systemIndexDescriptors = new ArrayList<>();
        systemIndexDescriptors.add(SystemIndexDescriptorUtils.createUnmanaged(".test-one*", "test"));
        Automaton patternAutomaton = new RegExp("\\.test-~(one.*)", RegExp.ALL | RegExp.DEPRECATED_COMPLEMENT).toAutomaton();

        systemIndexDescriptors.add(SystemIndexDescriptorUtils.createUnmanaged(".test-~(one*)", "test"));
        systemIndexDescriptors.add(SystemIndexDescriptorUtils.createUnmanaged(".pattern-test*", "test-1"));

        withTemporaryClusterService(((clusterService, threadPool) -> {
            MetadataCreateIndexService checkerService = new MetadataCreateIndexService(
                Settings.EMPTY,
                clusterService,
                null,
                null,
                createTestShardLimitService(randomIntBetween(1, 1000), clusterService),
                null,
                null,
                threadPool,
                null,
                new SystemIndices(Collections.singletonList(new SystemIndices.Feature("foo", "test feature", systemIndexDescriptors))),
                false,
                new IndexSettingProviders(Set.of())
            );
            // Check deprecations
            assertFalse(checkerService.validateDotIndex(".test2", false));
            assertWarnings(
                "index name [.test2] starts with a dot '.', in the next major version, index "
                    + "names starting with a dot are reserved for hidden indices and system indices"
            );

            // Check non-system hidden indices don't trigger a warning
            assertFalse(checkerService.validateDotIndex(".test2", true));

            // Check NO deprecation warnings if we give the index name
            assertTrue(checkerService.validateDotIndex(".test-one", false));
            assertTrue(checkerService.validateDotIndex(".test-3", false));

            // Check that patterns with wildcards work
            assertTrue(checkerService.validateDotIndex(".pattern-test", false));
            assertTrue(checkerService.validateDotIndex(".pattern-test-with-suffix", false));
            assertTrue(checkerService.validateDotIndex(".pattern-test-other-suffix", false));
        }));
    }

    @SuppressWarnings("unchecked")
    public void testParseMappingsAppliesDataFromTemplateAndRequest() throws Exception {
        IndexTemplateMetadata templateMetadata = addMatchingTemplate(templateBuilder -> {
            templateBuilder.putAlias(AliasMetadata.builder("alias1"));
            templateBuilder.putMapping("_doc", createMapping("mapping_from_template", "text"));
        });
        request.mappings(createMapping("mapping_from_request", "text").string());

        Map<String, Object> parsedMappings = MetadataCreateIndexService.parseV1Mappings(
            request.mappings(),
            List.of(templateMetadata.getMappings()),
            NamedXContentRegistry.EMPTY
        );

        assertThat(parsedMappings, hasKey("_doc"));
        Map<String, Object> doc = (Map<String, Object>) parsedMappings.get("_doc");
        assertThat(doc, hasKey("properties"));
        Map<String, Object> mappingsProperties = (Map<String, Object>) doc.get("properties");
        assertThat(mappingsProperties, hasKey("mapping_from_request"));
        assertThat(mappingsProperties, hasKey("mapping_from_template"));
    }

    public void testAggregateSettingsAppliesSettingsFromTemplatesAndRequest() {
        IndexTemplateMetadata templateMetadata = addMatchingTemplate(builder -> {
            builder.settings(Settings.builder().put("template_setting", "value1"));
        });
        ProjectMetadata projectMetadata = ProjectMetadata.builder(projectId).templates(Map.of("template_1", templateMetadata)).build();
        ClusterState clusterState = ClusterState.builder(ClusterName.DEFAULT).putProjectMetadata(projectMetadata).build();
        request.settings(Settings.builder().put("request_setting", "value2").build());

        Settings aggregatedIndexSettings = aggregateIndexSettings(
            clusterState,
            request,
            templateMetadata.settings(),
            null,
            null,
            Settings.EMPTY,
            IndexScopedSettings.DEFAULT_SCOPED_SETTINGS,
            randomShardLimitService(),
            Collections.emptySet()
        );

        assertThat(aggregatedIndexSettings.get("template_setting"), equalTo("value1"));
        assertThat(aggregatedIndexSettings.get("request_setting"), equalTo("value2"));
    }

    public void testAggregateSettingsKeepsSortExpression() {
        IndexTemplateMetadata templateMetadata = addMatchingTemplate(builder -> builder.settings(Settings.builder().put("a", "b")));
        ProjectMetadata projectMetadata = ProjectMetadata.builder(projectId).templates(Map.of("template_1", templateMetadata)).build();
        ClusterState clusterState = ClusterState.builder(ClusterName.DEFAULT).putProjectMetadata(projectMetadata).build();
        request.settings(Settings.builder().put("index.sort", "field1 DESC, field2").build());

        Settings aggregatedIndexSettings = aggregateIndexSettings(
            clusterState,
            request,
            templateMetadata.settings(),
            null,
            null,
            Settings.EMPTY,
            IndexScopedSettings.DEFAULT_SCOPED_SETTINGS,
            randomShardLimitService(),
            Collections.emptySet()
        );

        assertThat(aggregatedIndexSettings.get("index.sort"), equalTo("field1 DESC, field2"));
        assertThat(IndexSortConfig.INDEX_SORT_FIELD_SETTING.exists(aggregatedIndexSettings), equalTo(false));
    }

    private Settings aggregateIgnoreDynamicBeyondLimit(Settings templateSettings, Settings requestSettings) {
        IndexTemplateMetadata templateMetadata = addMatchingTemplate(builder -> builder.settings(templateSettings));
        ProjectMetadata projectMetadata = ProjectMetadata.builder(projectId).templates(Map.of("template_1", templateMetadata)).build();
        ClusterState clusterState = ClusterState.builder(ClusterName.DEFAULT).putProjectMetadata(projectMetadata).build();
        request.settings(requestSettings);
        return aggregateIndexSettings(
            clusterState,
            request,
            templateMetadata.settings(),
            null,
            null,
            Settings.EMPTY,
            IndexScopedSettings.DEFAULT_SCOPED_SETTINGS,
            randomShardLimitService(),
            Collections.emptySet()
        );
    }

    public void testAggregateSettingsTrimsIgnoreDynamicBeyondLimitFromTemplateSilently() {
        String key = MapperService.INDEX_MAPPING_IGNORE_DYNAMIC_BEYOND_LIMIT_SETTING.getKey();
        Settings aggregated = aggregateIgnoreDynamicBeyondLimit(
            Settings.builder().put(key, true).put(IndexSettings.MODE.getKey(), randomFrom("columnar", "logsdb_columnar")).build(),
            Settings.EMPTY
        );
        assertFalse(aggregated.hasValue(key));
        assertFalse(MapperService.INDEX_MAPPING_IGNORE_DYNAMIC_BEYOND_LIMIT_SETTING.get(aggregated));
    }

    public void testAggregateSettingsTrimsIgnoreDynamicBeyondLimitFromRequestWithWarning() {
        String key = MapperService.INDEX_MAPPING_IGNORE_DYNAMIC_BEYOND_LIMIT_SETTING.getKey();
        Settings aggregated = aggregateIgnoreDynamicBeyondLimit(
            Settings.EMPTY,
            Settings.builder().put(key, true).put(IndexSettings.MODE.getKey(), randomFrom("columnar", "logsdb_columnar")).build()
        );
        assertFalse(aggregated.hasValue(key));
        assertWarnings(
            "[index.mapping.total_fields.ignore_dynamic_beyond_limit: true] is ignored in columnar index modes, because fields beyond "
                + "the limit can't be kept in _source. Documents that exceed the limit are rejected instead."
        );
    }

    public void testAggregateSettingsKeepsIgnoreDynamicBeyondLimitFalseInColumnarMode() {
        String key = MapperService.INDEX_MAPPING_IGNORE_DYNAMIC_BEYOND_LIMIT_SETTING.getKey();
        Settings aggregated = aggregateIgnoreDynamicBeyondLimit(
            Settings.EMPTY,
            Settings.builder().put(key, false).put(IndexSettings.MODE.getKey(), "columnar").build()
        );
        assertThat(aggregated.get(key), equalTo("false"));
    }

    public void testAggregateSettingsKeepsIgnoreDynamicBeyondLimitOutsideStrictColumnarModes() {
        String key = MapperService.INDEX_MAPPING_IGNORE_DYNAMIC_BEYOND_LIMIT_SETTING.getKey();
        Settings aggregated = aggregateIgnoreDynamicBeyondLimit(
            Settings.builder().put(key, true).build(),
            Settings.builder().put(IndexSettings.MODE.getKey(), "logsdb").build()
        );
        assertThat(aggregated.get(key), equalTo("true"));
    }

    public void testAggregateSettingsKeepsIgnoreDynamicBeyondLimitOnOldColumnarIndices() {
        String key = MapperService.INDEX_MAPPING_IGNORE_DYNAMIC_BEYOND_LIMIT_SETTING.getKey();
        IndexVersion oldVersion = IndexVersionUtils.getPreviousVersion(IndexVersions.COLUMNAR_IGNORES_DYNAMIC_BEYOND_LIMIT);
        Settings aggregated = aggregateIgnoreDynamicBeyondLimit(
            Settings.builder().put(key, true).build(),
            Settings.builder()
                .put(IndexSettings.MODE.getKey(), "columnar")
                .put(IndexMetadata.SETTING_INDEX_VERSION_CREATED.getKey(), oldVersion)
                .build()
        );
        assertThat(aggregated.get(key), equalTo("true"));
    }

    public void testResizeKeepsIgnoreDynamicBeyondLimitOfOldColumnarSourceIndex() {
        String key = MapperService.INDEX_MAPPING_IGNORE_DYNAMIC_BEYOND_LIMIT_SETTING.getKey();
        IndexVersion oldVersion = IndexVersionUtils.getPreviousVersion(IndexVersions.COLUMNAR_IGNORES_DYNAMIC_BEYOND_LIMIT);
        request.resizeType(ResizeType.CLONE);
        request.copySettings(true);
        request.recoverFrom(new Index("sourceIndex", UUID.randomUUID().toString()));
        ClusterState clusterState = createClusterState(
            "sourceIndex",
            1,
            0,
            Settings.builder()
                .put("index.blocks.write", true)
                .put(IndexSettings.MODE.getKey(), "columnar")
                .put(IndexMetadata.SETTING_VERSION_CREATED, oldVersion)
                .put(key, true)
                .build()
        );

        Settings aggregated = aggregateIndexSettings(
            clusterState,
            request,
            Settings.EMPTY,
            List.of(),
            clusterState.metadata().getProject(projectId).index("sourceIndex"),
            Settings.EMPTY,
            IndexScopedSettings.DEFAULT_SCOPED_SETTINGS,
            randomShardLimitService(),
            Collections.emptySet()
        );

        assertThat(IndexMetadata.SETTING_INDEX_VERSION_CREATED.get(aggregated), equalTo(oldVersion));
        assertThat(aggregated.get(key), equalTo("true"));
    }

    public void testAggregateSettingsProviderOverrulesSettingsFromRequest() {
        IndexTemplateMetadata templateMetadata = addMatchingTemplate(builder -> {
            builder.settings(Settings.builder().put("template_setting", "value1"));
        });
        ProjectMetadata projectMetadata = ProjectMetadata.builder(projectId).templates(Map.of("template_1", templateMetadata)).build();
        ClusterState clusterState = ClusterState.builder(ClusterName.DEFAULT).putProjectMetadata(projectMetadata).build();
        request.settings(Settings.builder().put("request_setting", "value2").build());

        Settings aggregatedIndexSettings = aggregateIndexSettings(
            clusterState,
            request,
            templateMetadata.settings(),
            null,
            null,
            Settings.EMPTY,
            IndexScopedSettings.DEFAULT_SCOPED_SETTINGS,
            randomShardLimitService(),
            Set.of(new IndexSettingProvider() {
                @Override
                public void provideAdditionalSettings(
                    String indexName,
                    String dataStreamName,
                    IndexMode templateIndexMode,
                    boolean registryInstalledTemplate,
                    ProjectMetadata projectMetadata,
                    Instant resolvedAt,
                    Settings indexTemplateAndCreateRequestSettings,
                    List<CompressedXContent> combinedTemplateMappings,
                    IndexVersion indexVersion,
                    Settings.Builder additionalSettings
                ) {
                    additionalSettings.put("request_setting", "overrule_value").put("other_setting", "other_value");
                }

                @Override
                public Set<String> affectedSettings() {
                    return Set.of("request_setting", "other_setting");
                }

                @Override
                public boolean overrulesTemplateAndRequestSettings() {
                    return true;
                }
            })
        );

        assertThat(aggregatedIndexSettings.get("template_setting"), equalTo("value1"));
        assertThat(aggregatedIndexSettings.get("request_setting"), equalTo("overrule_value"));
        assertThat(aggregatedIndexSettings.get("other_setting"), equalTo("other_value"));
    }

    /**
     * When a failure store index is created, we must filter out any unsupported settings from the create request or from the template that
     * may have been provided by users in the create request or from the original data stream template. An exception to this is any settings
     * that have been provided by index setting providers which should be considered default values on indices.
     */
    public void testAggregateSettingsProviderIsNotFilteredOnFailureStore() {
        IndexTemplateMetadata templateMetadata = addMatchingTemplate(builder -> {
            builder.settings(Settings.builder().put("template_setting", "value1"));
        });
        ProjectMetadata projectMetadata = ProjectMetadata.builder(projectId).templates(Map.of("template_1", templateMetadata)).build();
        ClusterState clusterState = ClusterState.builder(ClusterName.DEFAULT).putProjectMetadata(projectMetadata).build();
        var request = new CreateIndexClusterStateUpdateRequest("create index", projectId, "test", "test").settings(
            Settings.builder().put("request_setting", "value2").build()
        ).isFailureIndex(true);

        Settings aggregatedIndexSettings = aggregateIndexSettings(
            clusterState,
            request,
            templateMetadata.settings(),
            null,
            null,
            Settings.EMPTY,
            IndexScopedSettings.DEFAULT_SCOPED_SETTINGS,
            randomShardLimitService(),
            Set.of(new IndexSettingProvider() {
                @Override
                public void provideAdditionalSettings(
                    String indexName,
                    String dataStreamName,
                    IndexMode templateIndexMode,
                    boolean registryInstalledTemplate,
                    ProjectMetadata projectMetadata,
                    Instant resolvedAt,
                    Settings indexTemplateAndCreateRequestSettings,
                    List<CompressedXContent> combinedTemplateMappings,
                    IndexVersion indexVersion,
                    Settings.Builder additionalSettings
                ) {
                    additionalSettings.put(ExistingShardsAllocator.EXISTING_SHARDS_ALLOCATOR_SETTING.getKey(), "override");
                }

                @Override
                public Set<String> affectedSettings() {
                    return Set.of(ExistingShardsAllocator.EXISTING_SHARDS_ALLOCATOR_SETTING.getKey());
                }

                @Override
                public boolean overrulesTemplateAndRequestSettings() {
                    return true;
                }
            })
        );

        assertThat(aggregatedIndexSettings.get("template_setting"), nullValue());
        assertThat(aggregatedIndexSettings.get(ExistingShardsAllocator.EXISTING_SHARDS_ALLOCATOR_SETTING.getKey()), equalTo("override"));
    }

    public void testAggregateSettingsProviderOverrulesNullFromRequest() {
        IndexTemplateMetadata templateMetadata = addMatchingTemplate(builder -> {
            builder.settings(Settings.builder().put("template_setting", "value1"));
        });
        ProjectMetadata projectMetadata = ProjectMetadata.builder(projectId).templates(Map.of("template_1", templateMetadata)).build();
        ClusterState clusterState = ClusterState.builder(ClusterName.DEFAULT).putProjectMetadata(projectMetadata).build();
        request.settings(Settings.builder().putNull("request_setting").build());

        Settings aggregatedIndexSettings = aggregateIndexSettings(
            clusterState,
            request,
            templateMetadata.settings(),
            null,
            null,
            Settings.EMPTY,
            IndexScopedSettings.DEFAULT_SCOPED_SETTINGS,
            randomShardLimitService(),
            Set.of(new IndexSettingProvider() {
                @Override
                public void provideAdditionalSettings(
                    String indexName,
                    String dataStreamName,
                    IndexMode templateIndexMode,
                    boolean registryInstalledTemplate,
                    ProjectMetadata projectMetadata,
                    Instant resolvedAt,
                    Settings indexTemplateAndCreateRequestSettings,
                    List<CompressedXContent> combinedTemplateMappings,
                    IndexVersion indexVersion,
                    Settings.Builder additionalSettings
                ) {
                    additionalSettings.put("request_setting", "overrule_value").put("other_setting", "other_value");
                }

                @Override
                public Set<String> affectedSettings() {
                    return Set.of("request_setting", "other_setting");
                }

                @Override
                public boolean overrulesTemplateAndRequestSettings() {
                    return true;
                }
            })
        );

        assertThat(aggregatedIndexSettings.get("template_setting"), equalTo("value1"));
        assertThat(aggregatedIndexSettings.get("request_setting"), equalTo("overrule_value"));
        assertThat(aggregatedIndexSettings.get("other_setting"), equalTo("other_value"));
    }

    public void testAggregateSettingsProviderOverrulesSettingsFromTemplates() {
        IndexTemplateMetadata templateMetadata = addMatchingTemplate(builder -> {
            builder.settings(Settings.builder().put("template_setting", "value1"));
        });
        ProjectMetadata projectMetadata = ProjectMetadata.builder(projectId).templates(Map.of("template_1", templateMetadata)).build();
        ClusterState clusterState = ClusterState.builder(ClusterName.DEFAULT).putProjectMetadata(projectMetadata).build();
        request.settings(Settings.builder().put("request_setting", "value2").build());

        Settings aggregatedIndexSettings = aggregateIndexSettings(
            clusterState,
            request,
            templateMetadata.settings(),
            null,
            null,
            Settings.EMPTY,
            IndexScopedSettings.DEFAULT_SCOPED_SETTINGS,
            randomShardLimitService(),
            Set.of(new IndexSettingProvider() {
                public void provideAdditionalSettings(
                    String indexName,
                    String dataStreamName,
                    IndexMode templateIndexMode,
                    boolean registryInstalledTemplate,
                    ProjectMetadata projectMetadata,
                    Instant resolvedAt,
                    Settings indexTemplateAndCreateRequestSettings,
                    List<CompressedXContent> combinedTemplateMappings,
                    IndexVersion indexVersion,
                    Settings.Builder additionalSettings
                ) {
                    additionalSettings.put("template_setting", "overrule_value").put("other_setting", "other_value");
                }

                @Override
                public Set<String> affectedSettings() {
                    return Set.of("template_setting", "other_setting");
                }

                @Override
                public boolean overrulesTemplateAndRequestSettings() {
                    return true;
                }
            })
        );

        assertThat(aggregatedIndexSettings.get("template_setting"), equalTo("overrule_value"));
        assertThat(aggregatedIndexSettings.get("request_setting"), equalTo("value2"));
        assertThat(aggregatedIndexSettings.get("other_setting"), equalTo("other_value"));
    }

    public void testAggregateSettingsProviderOverrulesNullFromTemplates() {
        IndexTemplateMetadata templateMetadata = addMatchingTemplate(builder -> {
            builder.settings(Settings.builder().putNull("template_setting"));
        });
        ProjectMetadata projectMetadata = ProjectMetadata.builder(projectId).templates(Map.of("template_1", templateMetadata)).build();
        ClusterState clusterState = ClusterState.builder(ClusterName.DEFAULT).putProjectMetadata(projectMetadata).build();
        request.settings(Settings.builder().put("request_setting", "value2").build());

        Settings aggregatedIndexSettings = aggregateIndexSettings(
            clusterState,
            request,
            templateMetadata.settings(),
            null,
            null,
            Settings.EMPTY,
            IndexScopedSettings.DEFAULT_SCOPED_SETTINGS,
            randomShardLimitService(),
            Set.of(new IndexSettingProvider() {
                @Override
                public void provideAdditionalSettings(
                    String indexName,
                    String dataStreamName,
                    IndexMode templateIndexMode,
                    boolean registryInstalledTemplate,
                    ProjectMetadata projectMetadata,
                    Instant resolvedAt,
                    Settings indexTemplateAndCreateRequestSettings,
                    List<CompressedXContent> combinedTemplateMappings,
                    IndexVersion indexVersion,
                    Settings.Builder additionalSettings
                ) {
                    additionalSettings.put("template_setting", "overrule_value").put("other_setting", "other_value");
                }

                @Override
                public Set<String> affectedSettings() {
                    return Set.of("template_setting", "other_setting");
                }

                @Override
                public boolean overrulesTemplateAndRequestSettings() {
                    return true;
                }
            })
        );

        assertThat(aggregatedIndexSettings.get("template_setting"), equalTo("overrule_value"));
        assertThat(aggregatedIndexSettings.get("request_setting"), equalTo("value2"));
        assertThat(aggregatedIndexSettings.get("other_setting"), equalTo("other_value"));
    }

    /**
     * A {@code null} in the request cancels the value of a non-overruling provider and also takes precedence over a value from the
     * template, so the setting is resolved to its default value.
     */
    public void testAggregateSettingsRequestNullCancelsProviderAndTemplateValue() {
        IndexTemplateMetadata templateMetadata = addMatchingTemplate(builder -> {
            builder.settings(Settings.builder().put("nullified_setting", "template_value").put("other_template_setting", "value"));
        });
        ProjectMetadata projectMetadata = ProjectMetadata.builder(projectId).templates(Map.of("template_1", templateMetadata)).build();
        ClusterState clusterState = ClusterState.builder(ClusterName.DEFAULT).putProjectMetadata(projectMetadata).build();
        request.settings(Settings.builder().putNull("nullified_setting").build());

        Settings aggregatedIndexSettings = aggregateIndexSettings(
            clusterState,
            request,
            templateMetadata.settings(),
            null,
            null,
            Settings.EMPTY,
            IndexScopedSettings.DEFAULT_SCOPED_SETTINGS,
            randomShardLimitService(),
            IndexSettingProviders.of(
                Set.of("nullified_setting", "other_provided_setting"),
                additionalSettings -> additionalSettings.put("nullified_setting", "provided_value").put("other_provided_setting", "value")
            ).getIndexSettingProviders()
        );

        assertThat(aggregatedIndexSettings.get("nullified_setting"), nullValue());
        assertThat(aggregatedIndexSettings.get("other_template_setting"), equalTo("value"));
        assertThat(aggregatedIndexSettings.get("other_provided_setting"), equalTo("value"));
    }

    public void testAggregateSettingsTemplateNullCancelsProviderValue() {
        IndexTemplateMetadata templateMetadata = addMatchingTemplate(builder -> {
            builder.settings(Settings.builder().putNull("nullified_setting"));
        });
        ProjectMetadata projectMetadata = ProjectMetadata.builder(projectId).templates(Map.of("template_1", templateMetadata)).build();
        ClusterState clusterState = ClusterState.builder(ClusterName.DEFAULT).putProjectMetadata(projectMetadata).build();

        Settings aggregatedIndexSettings = aggregateIndexSettings(
            clusterState,
            request,
            templateMetadata.settings(),
            null,
            null,
            Settings.EMPTY,
            IndexScopedSettings.DEFAULT_SCOPED_SETTINGS,
            randomShardLimitService(),
            IndexSettingProviders.of(
                Set.of("nullified_setting", "other_provided_setting"),
                additionalSettings -> additionalSettings.put("nullified_setting", "provided_value").put("other_provided_setting", "value")
            ).getIndexSettingProviders()
        );

        assertThat(aggregatedIndexSettings.get("nullified_setting"), nullValue());
        assertThat(aggregatedIndexSettings.get("other_provided_setting"), equalTo("value"));
    }

    public void testInvalidAliasName() {
        final String[] invalidAliasNames = new String[] { "-alias1", "+alias2", "_alias3", "a#lias", "al:ias", ".", ".." };
        String aliasName = randomFrom(invalidAliasNames);
        request.aliases(Set.of(new Alias(aliasName)));

        expectThrows(
            InvalidAliasNameException.class,
            () -> resolveAndValidateAliases(
                request.index(),
                request.aliases(),
                List.of(),
                ProjectMetadata.builder(randomUniqueProjectId()).build(),
                xContentRegistry(),
                searchExecutionContext,
                IndexNameExpressionResolver::resolveDateMathExpression,
                m -> false
            )
        );
    }

    public void testAliasNameWithMathExpression() {
        final String aliasName = "<date-math-based-{2021-01-19||/M{yyyy-MM-dd}}>";

        request.aliases(Set.of(new Alias(aliasName)));

        List<AliasMetadata> aliasMetadata = resolveAndValidateAliases(
            request.index(),
            request.aliases(),
            List.of(),
            ProjectMetadata.builder(randomUniqueProjectId()).build(),
            xContentRegistry(),
            searchExecutionContext,
            IndexNameExpressionResolver::resolveDateMathExpression,
            m -> false
        );

        assertEquals("date-math-based-2021-01-01", aliasMetadata.get(0).alias());
    }

    @SuppressWarnings("unchecked")
    public void testRequestDataHavePriorityOverTemplateData() throws Exception {
        CompressedXContent templateMapping = createMapping("test", "text");
        CompressedXContent reqMapping = createMapping("test", "keyword");

        IndexTemplateMetadata templateMetadata = addMatchingTemplate(
            builder -> builder.putAlias(AliasMetadata.builder("alias").searchRouting("fromTemplate").build())
                .putMapping("_doc", templateMapping)
                .settings(Settings.builder().put("key1", "templateValue"))
        );

        request.mappings(reqMapping.string());
        request.aliases(Set.of(new Alias("alias").searchRouting("fromRequest")));
        request.settings(Settings.builder().put("key1", "requestValue").build());

        Map<String, Object> parsedMappings = MetadataCreateIndexService.parseV1Mappings(
            request.mappings(),
            List.of(templateMetadata.mappings()),
            xContentRegistry()
        );
        List<AliasMetadata> resolvedAliases = resolveAndValidateAliases(
            request.index(),
            request.aliases(),
            MetadataIndexTemplateService.resolveAliases(List.of(templateMetadata)),
            ProjectMetadata.builder(randomUniqueProjectId()).build(),
            xContentRegistry(),
            searchExecutionContext,
            IndexNameExpressionResolver::resolveDateMathExpression,
            m -> false
        );

        Settings aggregatedIndexSettings = aggregateIndexSettings(
            ClusterState.builder(ClusterState.EMPTY_STATE).putProjectMetadata(ProjectMetadata.builder(projectId).build()).build(),
            request,
            templateMetadata.settings(),
            null,
            null,
            Settings.EMPTY,
            IndexScopedSettings.DEFAULT_SCOPED_SETTINGS,
            randomShardLimitService(),
            Collections.emptySet()
        );

        assertThat(resolvedAliases.get(0).getSearchRouting(), equalTo("fromRequest"));
        assertThat(aggregatedIndexSettings.get("key1"), equalTo("requestValue"));
        assertThat(parsedMappings, hasKey("_doc"));
        Map<String, Object> doc = (Map<String, Object>) parsedMappings.get("_doc");
        assertThat(doc, hasKey("properties"));
        Map<String, Object> mappingsProperties = (Map<String, Object>) doc.get("properties");
        assertThat(mappingsProperties, hasKey("test"));
        assertThat((Map<String, Object>) mappingsProperties.get("test"), hasValue("keyword"));
    }

    public void testStandaloneColumnarIndexKeepsSequenceNumbers() {
        assertFalse(
            "a standalone columnar index should keep sequence numbers so that it supports updates",
            IndexSettings.DISABLE_SEQUENCE_NUMBERS.get(aggregateColumnarSettings(null))
        );
    }

    public void testColumnarDataStreamBackingIndexDisablesSequenceNumbers() {
        assertTrue(
            "a columnar data-stream backing index disables sequence numbers by default",
            IndexSettings.DISABLE_SEQUENCE_NUMBERS.get(aggregateColumnarSettings("my-data-stream"))
        );
    }

    public void testColumnarDataStreamBackingIndexKeepsExplicitDisableSequenceNumbers() {
        // The injection only applies when the setting is absent, so an explicit request value must win.
        boolean explicit = randomBoolean();
        assertThat(
            "an explicit [index.disable_sequence_numbers] on a columnar data-stream backing index must be preserved, not overridden",
            IndexSettings.DISABLE_SEQUENCE_NUMBERS.get(aggregateColumnarSettings("my-data-stream", IndexVersion.current(), explicit)),
            equalTo(explicit)
        );
    }

    public void testStandaloneColumnarIndexKeepsExplicitDisableSequenceNumbers() {
        // The injection only fires for data streams, so an explicit value on a standalone columnar index is preserved untouched.
        boolean explicit = randomBoolean();
        assertThat(
            "an explicit [index.disable_sequence_numbers] on a standalone columnar index must be preserved",
            IndexSettings.DISABLE_SEQUENCE_NUMBERS.get(aggregateColumnarSettings(null, IndexVersion.current(), explicit)),
            equalTo(explicit)
        );
    }

    public void testStandaloneColumnarIndexBeforeGateDisablesSequenceNumbers() {
        // Below the gating version the override does not apply and a standalone columnar index disables sequence numbers. The lower bound
        // is where the columnar disable-by-default begins.
        IndexVersion beforeGate = IndexVersionUtils.randomVersionBetween(
            IndexVersions.DISABLE_SEQUENCE_NUMBERS,
            IndexVersionUtils.getPreviousVersion(IndexVersions.COLUMNAR_DISABLE_SEQUENCE_NUMBERS_DATA_STREAMS_ONLY)
        );
        assertTrue(
            "a standalone columnar index below the gating version disables sequence numbers",
            IndexSettings.DISABLE_SEQUENCE_NUMBERS.get(aggregateColumnarSettings(null, beforeGate, null))
        );
    }

    private Settings aggregateColumnarSettings(@Nullable String dataStreamName) {
        return aggregateColumnarSettings(dataStreamName, IndexVersion.current(), null);
    }

    private Settings aggregateColumnarSettings(
        @Nullable String dataStreamName,
        IndexVersion createdVersion,
        @Nullable Boolean explicitDisableSequenceNumbers
    ) {
        ClusterState clusterState = ClusterState.builder(ClusterState.EMPTY_STATE)
            .putProjectMetadata(ProjectMetadata.builder(projectId).build())
            .build();
        Settings.Builder indexSettings = Settings.builder()
            .put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
            .put(IndexMetadata.SETTING_VERSION_CREATED, createdVersion);
        if (explicitDisableSequenceNumbers != null) {
            indexSettings.put(IndexSettings.DISABLE_SEQUENCE_NUMBERS.getKey(), explicitDisableSequenceNumbers);
        }
        var request = new CreateIndexClusterStateUpdateRequest("create index", projectId, "idx", "idx").settings(indexSettings.build());
        if (dataStreamName != null) {
            request.dataStreamName(dataStreamName);
        }
        return aggregateIndexSettings(
            clusterState,
            request,
            Settings.EMPTY,
            null,
            null,
            Settings.EMPTY,
            IndexScopedSettings.DEFAULT_SCOPED_SETTINGS,
            randomShardLimitService(),
            Set.of(new IndexMode.IndexModeSettingsProvider())
        );
    }

    private static ClusterState clusterStateWithSettings(ProjectId projectId, Settings persistentSettings) {
        return ClusterState.builder(ClusterName.DEFAULT)
            .metadata(Metadata.builder().persistentSettings(persistentSettings).put(ProjectMetadata.builder(projectId)).build())
            .build();
    }

    private static CreateIndexClusterStateUpdateRequest createSystemIndexRequest(ProjectId projectId) {
        return new CreateIndexClusterStateUpdateRequest("create index", projectId, ".test", ".test").systemIndexDescriptor(
            SystemIndexDescriptorUtils.createUnmanaged(".test*", "test")
        );
    }

    public void testSystemIndexNumberOfReplicasFromNodeSettings() {
        Settings nodeSettings = Settings.builder().put(SystemIndices.NUMBER_OF_REPLICAS_SETTING.getKey(), 2).build();
        ClusterState clusterState = ClusterState.builder(ClusterState.EMPTY_STATE)
            .putProjectMetadata(ProjectMetadata.builder(projectId).build())
            .build();

        Settings result = aggregateIndexSettings(
            clusterState,
            createSystemIndexRequest(projectId),
            Settings.EMPTY,
            null,
            null,
            nodeSettings,
            IndexScopedSettings.DEFAULT_SCOPED_SETTINGS,
            randomShardLimitService(),
            Collections.emptySet()
        );

        assertThat(result.get(IndexMetadata.SETTING_NUMBER_OF_REPLICAS), equalTo("2"));
    }

    public void testSystemIndexClusterStateNumberOfReplicasOverridesNodeSettings() {
        Settings nodeSettings = Settings.builder().put(SystemIndices.NUMBER_OF_REPLICAS_SETTING.getKey(), 2).build();
        ClusterState clusterState = clusterStateWithSettings(
            projectId,
            Settings.builder().put(SystemIndices.NUMBER_OF_REPLICAS_SETTING.getKey(), 1).build()
        );

        Settings result = aggregateIndexSettings(
            clusterState,
            createSystemIndexRequest(projectId),
            Settings.EMPTY,
            null,
            null,
            nodeSettings,
            IndexScopedSettings.DEFAULT_SCOPED_SETTINGS,
            randomShardLimitService(),
            Collections.emptySet()
        );

        assertThat(result.get(IndexMetadata.SETTING_NUMBER_OF_REPLICAS), equalTo("1"));
    }

    public void testNonSystemIndexDoesNotUseSystemNumberOfReplicasSetting() {
        Settings nodeSettings = Settings.builder().put(SystemIndices.NUMBER_OF_REPLICAS_SETTING.getKey(), 5).build();
        ClusterState clusterState = ClusterState.builder(ClusterState.EMPTY_STATE)
            .putProjectMetadata(ProjectMetadata.builder(projectId).build())
            .build();

        Settings result = aggregateIndexSettings(
            clusterState,
            request, // non-system request
            Settings.EMPTY,
            null,
            null,
            nodeSettings,
            IndexScopedSettings.DEFAULT_SCOPED_SETTINGS,
            randomShardLimitService(),
            Collections.emptySet()
        );

        // Non-system indices should not pick up the system-index replica setting
        assertThat(result.get(IndexMetadata.SETTING_NUMBER_OF_REPLICAS), not(equalTo("5")));
    }

    public void testSystemIndexAutoExpandReplicasFromNodeSettings() {
        Settings nodeSettings = Settings.builder().put(SystemIndices.AUTO_EXPAND_REPLICAS_SETTING.getKey(), "0-2").build();
        ClusterState clusterState = ClusterState.builder(ClusterState.EMPTY_STATE)
            .putProjectMetadata(ProjectMetadata.builder(projectId).build())
            .build();

        Settings result = aggregateIndexSettings(
            clusterState,
            createSystemIndexRequest(projectId),
            Settings.EMPTY,
            null,
            null,
            nodeSettings,
            IndexScopedSettings.DEFAULT_SCOPED_SETTINGS,
            randomShardLimitService(),
            Collections.emptySet()
        );

        assertThat(result.get(IndexMetadata.SETTING_AUTO_EXPAND_REPLICAS), equalTo("0-2"));
    }

    public void testSystemIndexClusterStateAutoExpandReplicasOverridesNodeSettings() {
        Settings nodeSettings = Settings.builder().put(SystemIndices.AUTO_EXPAND_REPLICAS_SETTING.getKey(), "0-5").build();
        ClusterState clusterState = clusterStateWithSettings(
            projectId,
            Settings.builder().put(SystemIndices.AUTO_EXPAND_REPLICAS_SETTING.getKey(), "0-1").build()
        );

        Settings result = aggregateIndexSettings(
            clusterState,
            createSystemIndexRequest(projectId),
            Settings.EMPTY,
            null,
            null,
            nodeSettings,
            IndexScopedSettings.DEFAULT_SCOPED_SETTINGS,
            randomShardLimitService(),
            Collections.emptySet()
        );

        assertThat(result.get(IndexMetadata.SETTING_AUTO_EXPAND_REPLICAS), equalTo("0-1"));
    }

    public void testNonSystemIndexDoesNotUseSystemAutoExpandReplicasSetting() {
        Settings nodeSettings = Settings.builder().put(SystemIndices.AUTO_EXPAND_REPLICAS_SETTING.getKey(), "0-2").build();
        ClusterState clusterState = ClusterState.builder(ClusterState.EMPTY_STATE)
            .putProjectMetadata(ProjectMetadata.builder(projectId).build())
            .build();

        Settings result = aggregateIndexSettings(
            clusterState,
            request, // non-system request
            Settings.EMPTY,
            null,
            null,
            nodeSettings,
            IndexScopedSettings.DEFAULT_SCOPED_SETTINGS,
            randomShardLimitService(),
            Collections.emptySet()
        );

        // Non-system indices should not pick up the system-index auto_expand_replicas setting
        assertThat(result.get(IndexMetadata.SETTING_AUTO_EXPAND_REPLICAS), nullValue());
    }

    public void testSystemClusterSettingOverridesExplicitNumberOfReplicasInTemplate() {
        Settings nodeSettings = Settings.builder().put(SystemIndices.NUMBER_OF_REPLICAS_SETTING.getKey(), 2).build();
        ClusterState clusterState = ClusterState.builder(ClusterState.EMPTY_STATE)
            .putProjectMetadata(ProjectMetadata.builder(projectId).build())
            .build();
        // Template already specifies number_of_replicas explicitly, but the cluster/node system setting wins
        Settings templateSettings = Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 3).build();

        Settings result = aggregateIndexSettings(
            clusterState,
            createSystemIndexRequest(projectId),
            templateSettings,
            null,
            null,
            nodeSettings,
            IndexScopedSettings.DEFAULT_SCOPED_SETTINGS,
            randomShardLimitService(),
            Collections.emptySet()
        );

        assertThat(result.get(IndexMetadata.SETTING_NUMBER_OF_REPLICAS), equalTo("2"));
    }

    public void testSystemClusterSettingOverridesDescriptorAutoExpandOnNewIndex() {
        Settings nodeSettings = Settings.EMPTY;
        ClusterState clusterState = clusterStateWithSettings(
            projectId,
            Settings.builder().put(SystemIndices.AUTO_EXPAND_REPLICAS_SETTING.getKey(), "false").build()
        );
        // Simulates a managed descriptor that pre-fills auto_expand_replicas=0-1; cluster setting must win
        Settings templateSettings = Settings.builder().put(IndexMetadata.SETTING_AUTO_EXPAND_REPLICAS, "0-1").build();

        Settings result = aggregateIndexSettings(
            clusterState,
            createSystemIndexRequest(projectId),
            templateSettings,
            null,
            null,
            nodeSettings,
            IndexScopedSettings.DEFAULT_SCOPED_SETTINGS,
            randomShardLimitService(),
            Collections.emptySet()
        );

        assertThat(result.get(IndexMetadata.SETTING_AUTO_EXPAND_REPLICAS), equalTo("false"));
    }

    public void testDefaultSettings() {
        Settings aggregatedIndexSettings = aggregateIndexSettings(
            ClusterState.builder(ClusterState.EMPTY_STATE).putProjectMetadata(ProjectMetadata.builder(projectId).build()).build(),
            request,
            Settings.EMPTY,
            null,
            null,
            Settings.EMPTY,
            IndexScopedSettings.DEFAULT_SCOPED_SETTINGS,
            randomShardLimitService(),
            Collections.emptySet()
        );

        assertThat(aggregatedIndexSettings.get(SETTING_NUMBER_OF_SHARDS), equalTo("1"));
    }

    public void testSettingsFromClusterState() {
        Settings aggregatedIndexSettings = aggregateIndexSettings(
            ClusterState.builder(ClusterState.EMPTY_STATE).putProjectMetadata(ProjectMetadata.builder(projectId).build()).build(),
            request,
            Settings.EMPTY,
            null,
            null,
            Settings.builder().put(SETTING_NUMBER_OF_SHARDS, 15).build(),
            IndexScopedSettings.DEFAULT_SCOPED_SETTINGS,
            randomShardLimitService(),
            Collections.emptySet()
        );

        assertThat(aggregatedIndexSettings.get(SETTING_NUMBER_OF_SHARDS), equalTo("15"));
    }

    public void testTemplateOrder() throws Exception {
        List<IndexTemplateMetadata> templates = new ArrayList<>(3);
        templates.add(
            addMatchingTemplate(
                builder -> builder.order(3)
                    .settings(Settings.builder().put(SETTING_NUMBER_OF_SHARDS, 12))
                    .putAlias(AliasMetadata.builder("alias1").writeIndex(true).searchRouting("3").build())
            )
        );
        templates.add(
            addMatchingTemplate(
                builder -> builder.order(2)
                    .settings(Settings.builder().put(SETTING_NUMBER_OF_SHARDS, 11))
                    .putAlias(AliasMetadata.builder("alias1").searchRouting("2").build())
            )
        );
        templates.add(
            addMatchingTemplate(
                builder -> builder.order(1)
                    .settings(Settings.builder().put(SETTING_NUMBER_OF_SHARDS, 10))
                    .putAlias(AliasMetadata.builder("alias1").searchRouting("1").build())
            )
        );

        Settings aggregatedIndexSettings = aggregateIndexSettings(
            ClusterState.builder(ClusterState.EMPTY_STATE).putProjectMetadata(ProjectMetadata.builder(projectId).build()).build(),
            request,
            MetadataIndexTemplateService.resolveSettings(templates),
            null,
            null,
            Settings.EMPTY,
            IndexScopedSettings.DEFAULT_SCOPED_SETTINGS,
            randomShardLimitService(),
            Collections.emptySet()
        );
        List<AliasMetadata> resolvedAliases = resolveAndValidateAliases(
            request.index(),
            request.aliases(),
            MetadataIndexTemplateService.resolveAliases(templates),
            ProjectMetadata.builder(randomUniqueProjectId()).build(),
            xContentRegistry(),
            searchExecutionContext,
            IndexNameExpressionResolver::resolveDateMathExpression,
            m -> false
        );

        assertThat(aggregatedIndexSettings.get(SETTING_NUMBER_OF_SHARDS), equalTo("12"));
        AliasMetadata alias = resolvedAliases.get(0);
        assertThat(alias.getSearchRouting(), equalTo("3"));
        assertThat(alias.writeIndex(), is(true));
    }

    public void testResolvedAliasInTemplate() {
        List<IndexTemplateMetadata> templates = new ArrayList<>(3);
        templates.add(
            addMatchingTemplate(
                builder -> builder.order(3)
                    .settings(Settings.builder().put(SETTING_NUMBER_OF_SHARDS, 1))
                    .putAlias(AliasMetadata.builder("<jan-{2021-01-07||/M{yyyy-MM-dd}}>").build())
            )
        );
        templates.add(
            addMatchingTemplate(
                builder -> builder.order(2)
                    .settings(Settings.builder().put(SETTING_NUMBER_OF_SHARDS, 1))
                    .putAlias(AliasMetadata.builder("<feb-{2021-02-28||/M{yyyy-MM-dd}}>").build())
            )
        );
        templates.add(
            addMatchingTemplate(
                builder -> builder.order(1)
                    .settings(Settings.builder().put(SETTING_NUMBER_OF_SHARDS, 1))
                    .putAlias(AliasMetadata.builder("<mar-{2021-03-07||/M{yyyy-MM-dd}}>").build())
            )
        );

        List<AliasMetadata> resolvedAliases = resolveAndValidateAliases(
            request.index(),
            request.aliases(),
            MetadataIndexTemplateService.resolveAliases(templates),
            ProjectMetadata.builder(randomUniqueProjectId()).build(),
            xContentRegistry(),
            searchExecutionContext,
            IndexNameExpressionResolver::resolveDateMathExpression,
            m -> false
        );

        assertThat(resolvedAliases.get(0).alias(), equalTo("jan-2021-01-01"));
        assertThat(resolvedAliases.get(1).alias(), equalTo("feb-2021-02-01"));
        assertThat(resolvedAliases.get(2).alias(), equalTo("mar-2021-03-01"));
    }

    public void testAggregateIndexSettingsIgnoresTemplatesOnCreateFromSourceIndex() throws Exception {
        CompressedXContent templateMapping = createMapping("test", "text");

        IndexTemplateMetadata templateMetadata = addMatchingTemplate(
            builder -> builder.putAlias(AliasMetadata.builder("alias").searchRouting("fromTemplate").build())
                .putMapping("_doc", templateMapping)
                .settings(Settings.builder().put("templateSetting", "templateValue"))
        );

        request.settings(Settings.builder().put("requestSetting", "requestValue").build());
        request.resizeType(ResizeType.SPLIT);
        request.recoverFrom(new Index("sourceIndex", UUID.randomUUID().toString()));
        ClusterState clusterState = createClusterState("sourceIndex", 1, 0, Settings.builder().put("index.blocks.write", true).build());

        Settings aggregatedIndexSettings = aggregateIndexSettings(
            clusterState,
            request,
            templateMetadata.settings(),
            List.of(templateMetadata.getMappings()),
            clusterState.metadata().getProject(projectId).index("sourceIndex"),
            Settings.EMPTY,
            IndexScopedSettings.DEFAULT_SCOPED_SETTINGS,
            randomShardLimitService(),
            Collections.emptySet()
        );

        assertThat(aggregatedIndexSettings.get("templateSetting"), is(nullValue()));
        assertThat(aggregatedIndexSettings.get("requestSetting"), is("requestValue"));
    }

    public void testClusterStateCreateIndexThrowsWriteIndexValidationException() throws Exception {
        IndexMetadata existingWriteIndex = IndexMetadata.builder("test2")
            .settings(settings(IndexVersion.current()))
            .putAlias(AliasMetadata.builder("alias1").writeIndex(true).build())
            .numberOfShards(1)
            .numberOfReplicas(0)
            .build();
        ProjectId projectId = randomUniqueProjectId();
        ClusterState currentClusterState = ClusterState.builder(ClusterState.EMPTY_STATE)
            .putProjectMetadata(ProjectMetadata.builder(projectId).put(existingWriteIndex, false))
            .build();

        IndexMetadata newIndex = IndexMetadata.builder("test")
            .settings(settings(IndexVersion.current()))
            .numberOfShards(1)
            .numberOfReplicas(0)
            .putAlias(AliasMetadata.builder("alias1").writeIndex(true).build())
            .build();

        assertThat(
            expectThrows(
                IllegalStateException.class,
                () -> clusterStateCreateIndex(
                    currentClusterState,
                    projectId,
                    newIndex,
                    null,
                    null,
                    TestShardRoutingRoleStrategies.DEFAULT_ROLE_ONLY
                )
            ).getMessage(),
            startsWith("alias [alias1] has more than one write index [")
        );
    }

    public void testClusterStateCreateIndex() {
        ProjectId projectId = randomUniqueProjectId();
        ClusterState currentClusterState = ClusterState.builder(ClusterState.EMPTY_STATE)
            .putProjectMetadata(ProjectMetadata.builder(projectId))
            .build();

        IndexMetadata newIndexMetadata = IndexMetadata.builder("test")
            .settings(settings(IndexVersion.current()).put(SETTING_READ_ONLY, true))
            .numberOfShards(1)
            .numberOfReplicas(0)
            .putAlias(AliasMetadata.builder("alias1").writeIndex(true).build())
            .build();
        ClusterState updatedClusterState = clusterStateCreateIndex(
            currentClusterState,
            projectId,
            newIndexMetadata,
            null,
            null,
            TestShardRoutingRoleStrategies.DEFAULT_ROLE_ONLY
        );
        assertThat(
            updatedClusterState.blocks().getIndexBlockWithId(projectId, "test", INDEX_READ_ONLY_BLOCK.id()),
            is(INDEX_READ_ONLY_BLOCK)
        );
        assertThat(updatedClusterState.routingTable(projectId).index("test"), is(notNullValue()));

        assertThat(updatedClusterState.routingTable(projectId).allShards("test"), iterableWithSize(1));
        Metadata metadata = updatedClusterState.metadata();
        IndexAbstraction alias = metadata.getProject(projectId).getIndicesLookup().get("alias1");
        assertNotNull(alias);
        assertThat(alias.getType(), equalTo(IndexAbstraction.Type.ALIAS));
        Index index = metadata.getProject(projectId).index("test").getIndex();
        assertThat(alias.getIndices(), contains(index));
        assertThat(metadata.getProject(projectId).aliasedIndices("alias1"), contains(index));
    }

    public void testClusterStateCreateIndexWithMetadataTransaction() {
        ProjectId projectId = randomUniqueProjectId();
        ClusterState currentClusterState = ClusterState.builder(ClusterState.EMPTY_STATE)
            .putProjectMetadata(
                ProjectMetadata.builder(projectId)
                    .put(
                        IndexMetadata.builder("my-index")
                            .settings(settings(IndexVersion.current()).put(SETTING_READ_ONLY, true))
                            .numberOfShards(1)
                            .numberOfReplicas(0)
                    )

            )
            .build();

        IndexMetadata newIndexMetadata = IndexMetadata.builder("test")
            .settings(settings(IndexVersion.current()).put(SETTING_READ_ONLY, true))
            .numberOfShards(1)
            .numberOfReplicas(0)
            .putAlias(AliasMetadata.builder("alias1").writeIndex(true).build())
            .build();

        // adds alias from new index to existing index
        BiConsumer<ProjectMetadata.Builder, IndexMetadata> metadataTransformer = (builder, indexMetadata) -> {
            AliasMetadata newAlias = indexMetadata.getAliases().values().iterator().next();
            IndexMetadata myIndex = builder.get("my-index");
            builder.put(IndexMetadata.builder(myIndex).putAlias(AliasMetadata.builder(newAlias.getAlias()).build()));
        };

        ClusterState updatedClusterState = clusterStateCreateIndex(
            currentClusterState,
            projectId,
            newIndexMetadata,
            metadataTransformer,
            null,
            TestShardRoutingRoleStrategies.DEFAULT_ROLE_ONLY
        );
        assertTrue(
            updatedClusterState.metadata().getProject(projectId).findAllAliases(new String[] { "my-index" }).containsKey("my-index")
        );
        assertNotNull(updatedClusterState.metadata().getProject(projectId).findAllAliases(new String[] { "my-index" }).get("my-index"));
        assertNotNull(
            updatedClusterState.metadata().getProject(projectId).findAllAliases(new String[] { "my-index" }).get("my-index").get(0).alias(),
            equalTo("alias1")
        );
    }

    public void testParseMappingsWithTypedTemplateAndTypelessIndexMapping() throws Exception {
        IndexTemplateMetadata templateMetadata = addMatchingTemplate(builder -> {
            try {
                builder.putMapping("type", "{\"type\": {}}");
            } catch (IOException e) {
                ExceptionsHelper.reThrowIfNotNull(e);
            }
        });

        Map<String, Object> mappings = parseV1Mappings("{\"_doc\":{}}", List.of(templateMetadata.mappings()), xContentRegistry());
        assertThat(mappings, Matchers.hasKey(MapperService.SINGLE_MAPPING_NAME));
    }

    public void testParseMappingsWithTypedTemplate() throws Exception {
        IndexTemplateMetadata templateMetadata = addMatchingTemplate(builder -> {
            try {
                builder.putMapping("type", """
                    {"type":{"properties":{"field":{"type":"keyword"}}}}
                    """);
            } catch (IOException e) {
                ExceptionsHelper.reThrowIfNotNull(e);
            }
        });
        Map<String, Object> mappings = parseV1Mappings("", List.of(templateMetadata.mappings()), xContentRegistry());
        assertThat(mappings, Matchers.hasKey(MapperService.SINGLE_MAPPING_NAME));
    }

    public void testParseMappingsWithTypelessTemplate() throws Exception {
        IndexTemplateMetadata templateMetadata = addMatchingTemplate(builder -> {
            try {
                builder.putMapping(MapperService.SINGLE_MAPPING_NAME, "{\"_doc\": {}}");
            } catch (IOException e) {
                ExceptionsHelper.reThrowIfNotNull(e);
            }
        });
        Map<String, Object> mappings = parseV1Mappings("", List.of(templateMetadata.mappings()), xContentRegistry());
        assertThat(mappings, Matchers.hasKey(MapperService.SINGLE_MAPPING_NAME));
    }

    public void testBuildIndexMetadata() {
        IndexMetadata sourceIndexMetadata = IndexMetadata.builder("parent")
            .settings(Settings.builder().put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current()).build())
            .numberOfShards(1)
            .numberOfReplicas(0)
            .primaryTerm(0, 3L)
            .build();

        Settings indexSettings = indexSettings(IndexVersion.current(), 1, 0).build();
        List<AliasMetadata> aliases = List.of(AliasMetadata.builder("alias1").build());
        IndexMetadata indexMetadata = buildIndexMetadata(
            "test",
            aliases,
            () -> null,
            indexSettings,
            4,
            sourceIndexMetadata,
            false,
            Map.of(),
            TransportVersion.current()
        );

        assertThat(indexMetadata.getAliases().size(), is(1));
        assertThat(indexMetadata.getAliases().keySet().iterator().next(), is("alias1"));
        assertThat("The source index primary term must be used", indexMetadata.primaryTerm(0), is(3L));
        assertThat(indexMetadata.getTimestampRange(), equalTo(IndexLongFieldRange.NO_SHARDS));
        assertThat(indexMetadata.getEventIngestedRange(), equalTo(IndexLongFieldRange.NO_SHARDS));
        assertThat(indexMetadata.getTransportVersion(), equalTo(TransportVersion.current()));
    }

    public void testGetIndexNumberOfRoutingShardsWithNullSourceIndex() {
        Settings indexSettings = Settings.builder()
            .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
            .put(INDEX_NUMBER_OF_SHARDS_SETTING.getKey(), 3)
            .build();
        int targetRoutingNumberOfShards = getIndexNumberOfRoutingShards(indexSettings, null);
        assertThat(
            "When the target routing number of shards is not specified the expected value is the configured number of shards "
                + "multiplied by 2 at most ten times (ie. 3 * 2^8)",
            targetRoutingNumberOfShards,
            is(768)
        );
    }

    public void testGetIndexNumberOfRoutingShardsWhenExplicitlyConfigured() {
        Settings indexSettings = Settings.builder()
            .put(INDEX_NUMBER_OF_ROUTING_SHARDS_SETTING.getKey(), 9)
            .put(INDEX_NUMBER_OF_SHARDS_SETTING.getKey(), 3)
            .build();
        int targetRoutingNumberOfShards = getIndexNumberOfRoutingShards(indexSettings, null);
        assertThat(targetRoutingNumberOfShards, is(9));
        assertWarnings(
            "[index.number_of_routing_shards] setting was deprecated in Elasticsearch and will be removed in a future release. "
                + "See the deprecation documentation for the next major version."
        );
    }

    public void testGetIndexNumberOfRoutingShardsNullVsNotDefined() {
        int numberOfPrimaryShards = randomIntBetween(1, 16);
        Settings indexSettings = settings(IndexVersion.current()).put(INDEX_NUMBER_OF_ROUTING_SHARDS_SETTING.getKey(), (String) null)
            .put(INDEX_NUMBER_OF_SHARDS_SETTING.getKey(), numberOfPrimaryShards)
            .build();
        int targetRoutingNumberOfShardsWithNull = getIndexNumberOfRoutingShards(indexSettings, null);
        indexSettings = settings(IndexVersion.current()).put(INDEX_NUMBER_OF_SHARDS_SETTING.getKey(), numberOfPrimaryShards).build();
        int targetRoutingNumberOfShardsWithNotDefined = getIndexNumberOfRoutingShards(indexSettings, null);
        assertThat(targetRoutingNumberOfShardsWithNull, is(targetRoutingNumberOfShardsWithNotDefined));
    }

    public void testGetIndexNumberOfRoutingShardsNull() {
        Settings indexSettings = settings(IndexVersion.current()).put(INDEX_NUMBER_OF_ROUTING_SHARDS_SETTING.getKey(), (String) null)
            .put(INDEX_NUMBER_OF_SHARDS_SETTING.getKey(), 2)
            .build();
        int targetRoutingNumberOfShardsWithNull = getIndexNumberOfRoutingShards(indexSettings, null);
        assertThat(targetRoutingNumberOfShardsWithNull, is(1024));
    }

    public void testGetIndexNumberOfRoutingShardsYieldsSourceNumberOfShards() {
        Settings indexSettings = Settings.builder().put(INDEX_NUMBER_OF_SHARDS_SETTING.getKey(), 3).build();

        IndexMetadata sourceIndexMetadata = IndexMetadata.builder("parent")
            .settings(Settings.builder().put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current()).build())
            .numberOfShards(6)
            .numberOfReplicas(0)
            .build();

        int targetRoutingNumberOfShards = getIndexNumberOfRoutingShards(indexSettings, sourceIndexMetadata);
        assertThat(targetRoutingNumberOfShards, is(6));
    }

    private Optional<String> aggregatedTierPreference(Settings settings, boolean isDataStream) {
        Settings templateSettings = Settings.EMPTY;
        request.settings(Settings.EMPTY);

        if (randomBoolean()) {
            templateSettings = settings;
        } else {
            request.settings(settings);
        }

        if (isDataStream) {
            request.dataStreamName(randomAlphaOfLength(10));
        } else {
            request.dataStreamName(null);
        }
        Settings aggregatedIndexSettings = aggregateIndexSettings(
            ClusterState.builder(ClusterState.EMPTY_STATE).putProjectMetadata(ProjectMetadata.builder(projectId).build()).build(),
            request,
            templateSettings,
            null,
            null,
            Settings.EMPTY,
            IndexScopedSettings.DEFAULT_SCOPED_SETTINGS,
            randomShardLimitService(),
            Set.of(new DataTier.DefaultHotAllocationSettingProvider())
        );

        if (aggregatedIndexSettings.keySet().contains(DataTier.TIER_PREFERENCE)) {
            return Optional.of(aggregatedIndexSettings.get(DataTier.TIER_PREFERENCE));
        } else {
            return Optional.empty();
        }
    }

    public void testEnforceDefaultTierPreference() {
        Settings settings;
        Optional<String> tier;

        // empty settings gets the appropriate tier
        settings = Settings.EMPTY;
        tier = aggregatedTierPreference(settings, false);
        assertEquals(DataTier.DATA_CONTENT, tier.get());

        settings = Settings.EMPTY;
        tier = aggregatedTierPreference(settings, true);
        assertEquals(DataTier.DATA_HOT, tier.get());

        // an explicit tier is respected
        settings = Settings.builder().put(DataTier.TIER_PREFERENCE, DataTier.DATA_COLD).build();
        tier = aggregatedTierPreference(settings, randomBoolean());
        assertEquals(DataTier.DATA_COLD, tier.get());

        // any of the INDEX_ROUTING_.*_GROUP_PREFIX settings still result in a default
        String includeRoutingSetting = randomFrom(
            IndexMetadata.INDEX_ROUTING_REQUIRE_GROUP_PREFIX,
            IndexMetadata.INDEX_ROUTING_EXCLUDE_GROUP_PREFIX,
            IndexMetadata.INDEX_ROUTING_INCLUDE_GROUP_PREFIX
        ) + "." + randomAlphaOfLength(10);
        settings = Settings.builder().put(includeRoutingSetting, randomAlphaOfLength(10)).build();
        tier = aggregatedTierPreference(settings, false);
        assertEquals(DataTier.DATA_CONTENT, tier.get());

        // an explicit null gets the appropriate tier
        settings = Settings.builder().putNull(DataTier.TIER_PREFERENCE).build();
        tier = aggregatedTierPreference(settings, false);
        assertEquals(DataTier.DATA_CONTENT, tier.get());

        settings = Settings.builder().putNull(DataTier.TIER_PREFERENCE).build();
        tier = aggregatedTierPreference(settings, true);
        assertEquals(DataTier.DATA_HOT, tier.get());
    }

    public void testRejectWithSoftDeletesDisabled() {
        final IllegalArgumentException error = expectThrows(IllegalArgumentException.class, () -> {
            request = new CreateIndexClusterStateUpdateRequest("create index", projectId, "test", "test");
            request.settings(Settings.builder().put(INDEX_SOFT_DELETES_SETTING.getKey(), false).build());
            aggregateIndexSettings(
                ClusterState.builder(ClusterState.EMPTY_STATE).putProjectMetadata(ProjectMetadata.builder(projectId).build()).build(),
                request,
                Settings.EMPTY,
                null,
                null,
                Settings.EMPTY,
                IndexScopedSettings.DEFAULT_SCOPED_SETTINGS,
                randomShardLimitService(),
                Collections.emptySet()
            );
        });
        assertThat(
            error.getMessage(),
            equalTo(
                "Creating indices with soft-deletes disabled is no longer supported. "
                    + "Please do not specify a value for setting [index.soft_deletes.enabled]."
            )
        );
    }

    public void testValidateSliceRoutingPartitionSize() {
        int partitionSize = randomIntBetween(2, 4);
        Settings sliceWithPartition = sliceSettings(true, partitionSize);
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> MetadataCreateIndexService.validateSliceRoutingPartitionSize(sliceWithPartition, null)
        );
        assertThat(
            e.getMessage(),
            equalTo(
                "The setting [index.slice.enabled] is not supported together with [index.routing_partition_size=" + partitionSize + "]."
            )
        );
        // the existing index the new one is created from does not have the combination, so the new index introduces it
        expectThrows(
            IllegalArgumentException.class,
            () -> MetadataCreateIndexService.validateSliceRoutingPartitionSize(sliceWithPartition, sliceSettings(false, partitionSize))
        );

        // a routing partition size of 1 is no partition, and without slices any partition size is allowed
        MetadataCreateIndexService.validateSliceRoutingPartitionSize(sliceSettings(true, 1), null);
        MetadataCreateIndexService.validateSliceRoutingPartitionSize(sliceSettings(false, partitionSize), null);
        // an index created before the check may have both settings, and an index created from it keeps them, but not with another
        // routing partition size
        MetadataCreateIndexService.validateSliceRoutingPartitionSize(sliceWithPartition, sliceSettings(true, partitionSize));
        expectThrows(
            IllegalArgumentException.class,
            () -> MetadataCreateIndexService.validateSliceRoutingPartitionSize(sliceWithPartition, sliceSettings(true, partitionSize + 1))
        );
    }

    /**
     * The check runs on the settings the new index gets, so it sees slices and a routing partition size that come from different
     * sources, here a template and the request.
     */
    public void testRejectSliceWithRoutingPartitionSizeOnCreate() {
        request = new CreateIndexClusterStateUpdateRequest("create index", projectId, "test", "test");
        request.settings(
            Settings.builder().put(SETTING_NUMBER_OF_SHARDS, 3).put(IndexMetadata.INDEX_ROUTING_PARTITION_SIZE_SETTING.getKey(), 2).build()
        );
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> aggregateIndexSettings(
                ClusterState.builder(ClusterState.EMPTY_STATE).putProjectMetadata(ProjectMetadata.builder(projectId).build()).build(),
                request,
                Settings.builder().put(IndexSettings.SLICE_ENABLED.getKey(), true).build(),
                null,
                null,
                Settings.EMPTY,
                IndexScopedSettings.DEFAULT_SCOPED_SETTINGS,
                randomShardLimitService(),
                Collections.emptySet()
            )
        );
        assertThat(e.getMessage(), containsString("[index.slice.enabled] is not supported together with [index.routing_partition_size=2]"));
    }

    /**
     * A resize keeps the routing partition size of its source, so turning on slices for the target of a partitioned index is rejected.
     * A source created before the check may already combine the two, and its target keeps them rather than strand the source.
     */
    public void testResizeSliceWithRoutingPartitionSize() {
        // the source has no slices, and the resize request turns them on
        ClusterState state = createClusterState("source", 3, 0, resizeSourceSettings(false));
        request.resizeType(ResizeType.CLONE);
        request.recoverFrom(state.metadata().getProject(projectId).index("source").getIndex());
        request.settings(Settings.builder().put(SETTING_NUMBER_OF_SHARDS, 3).put(IndexSettings.SLICE_ENABLED.getKey(), true).build());
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> aggregateResizeSettings(state, request, "source"));
        assertThat(e.getMessage(), containsString("[index.slice.enabled] is not supported together with [index.routing_partition_size=2]"));

        // the source has both settings, and the target copies them
        ClusterState oldIndexState = createClusterState("source", 3, 0, resizeSourceSettings(true));
        request.settings(Settings.builder().put(SETTING_NUMBER_OF_SHARDS, 3).build());
        request.copySettings(true);
        Settings target = aggregateResizeSettings(oldIndexState, request, "source");
        assertThat(IndexMetadata.INDEX_ROUTING_PARTITION_SIZE_SETTING.get(target), equalTo(2));
        assertThat(IndexSettings.SLICE_ENABLED.get(target), is(true));
    }

    private Settings aggregateResizeSettings(ClusterState state, CreateIndexClusterStateUpdateRequest request, String source) {
        return aggregateIndexSettings(
            state,
            request,
            Settings.EMPTY,
            null,
            state.metadata().getProject(projectId).index(source),
            Settings.EMPTY,
            IndexScopedSettings.DEFAULT_SCOPED_SETTINGS,
            randomShardLimitService(),
            Collections.emptySet()
        );
    }

    private static Settings resizeSourceSettings(boolean sliceEnabled) {
        return Settings.builder().put(sliceSettings(sliceEnabled, 2)).put("index.blocks.write", true).build();
    }

    private static Settings sliceSettings(boolean sliceEnabled, int routingPartitionSize) {
        return Settings.builder()
            .put(SETTING_NUMBER_OF_SHARDS, 5)
            .put(IndexSettings.SLICE_ENABLED.getKey(), sliceEnabled)
            .put(IndexMetadata.INDEX_ROUTING_PARTITION_SIZE_SETTING.getKey(), routingPartitionSize)
            .build();
    }

    public void testRejectTranslogRetentionSettings() {
        request = new CreateIndexClusterStateUpdateRequest("create index", projectId, "test", "test");
        final Settings.Builder settings = Settings.builder();
        if (randomBoolean()) {
            settings.put(IndexSettings.INDEX_TRANSLOG_RETENTION_AGE_SETTING.getKey(), TimeValue.timeValueMillis(between(1, 120)));
        } else {
            settings.put(IndexSettings.INDEX_TRANSLOG_RETENTION_SIZE_SETTING.getKey(), between(1, 128) + "mb");
        }
        if (randomBoolean()) {
            settings.put(SETTING_VERSION_CREATED, IndexVersionUtils.randomVersionBetween(IndexVersions.V_8_0_0, IndexVersion.current()));
        }
        request.settings(settings.build());
        IllegalArgumentException error = expectThrows(
            IllegalArgumentException.class,
            () -> aggregateIndexSettings(
                ClusterState.builder(ClusterState.EMPTY_STATE).putProjectMetadata(ProjectMetadata.builder(projectId).build()).build(),
                request,
                Settings.EMPTY,
                null,
                null,
                Settings.EMPTY,
                IndexScopedSettings.DEFAULT_SCOPED_SETTINGS,
                randomShardLimitService(),
                Collections.emptySet()
            )
        );
        assertThat(
            error.getMessage(),
            equalTo(
                "Translog retention settings [index.translog.retention.age] "
                    + "and [index.translog.retention.size] are no longer supported. Please do not specify values for these settings"
            )
        );
    }

    public void testDeprecateTranslogRetentionSettings() {
        request = new CreateIndexClusterStateUpdateRequest("create index", projectId, "test", "test");
        final Settings.Builder settings = Settings.builder();
        if (randomBoolean()) {
            settings.put(IndexSettings.INDEX_TRANSLOG_RETENTION_AGE_SETTING.getKey(), TimeValue.timeValueMillis(between(1, 120)));
        } else {
            settings.put(IndexSettings.INDEX_TRANSLOG_RETENTION_SIZE_SETTING.getKey(), between(1, 128) + "mb");
        }
        settings.put(SETTING_VERSION_CREATED, IndexVersionUtils.randomPreviousCompatibleVersion(IndexVersions.V_8_0_0));
        request.settings(settings.build());
        aggregateIndexSettings(
            ClusterState.builder(ClusterState.EMPTY_STATE).putProjectMetadata(ProjectMetadata.builder(projectId).build()).build(),
            request,
            Settings.EMPTY,
            null,
            null,
            Settings.EMPTY,
            IndexScopedSettings.DEFAULT_SCOPED_SETTINGS,
            randomShardLimitService(),
            Collections.emptySet()
        );
        assertWarnings(
            "Translog retention settings [index.translog.retention.age] "
                + "and [index.translog.retention.size] are deprecated and effectively ignored. They will be removed in a future version."
        );
    }

    public void testDeprecateSimpleFS() {
        request = new CreateIndexClusterStateUpdateRequest("create index", projectId, "test", "test");
        final Settings.Builder settings = Settings.builder();
        settings.put(IndexModule.INDEX_STORE_TYPE_SETTING.getKey(), IndexModule.Type.SIMPLEFS.getSettingsKey());

        request.settings(settings.build());
        aggregateIndexSettings(
            ClusterState.builder(ClusterState.EMPTY_STATE).putProjectMetadata(ProjectMetadata.builder(projectId).build()).build(),
            request,
            Settings.EMPTY,
            null,
            null,
            Settings.EMPTY,
            IndexScopedSettings.DEFAULT_SCOPED_SETTINGS,
            randomShardLimitService(),
            Collections.emptySet()
        );
        assertWarnings(
            "[simplefs] is deprecated and will be removed in 8.0. Use [niofs] or other file systems instead. "
                + "Elasticsearch 7.15 or later uses [niofs] for the [simplefs] store type "
                + "as it offers superior or equivalent performance to [simplefs]."
        );
    }

    public void testClusterStateCreateIndexWithClusterBlockTransformer() {
        {
            var emptyClusterState = ClusterState.builder(ClusterState.EMPTY_STATE)
                .putProjectMetadata(ProjectMetadata.builder(projectId))
                .build();
            var updatedClusterState = clusterStateCreateIndex(
                emptyClusterState,
                projectId,
                IndexMetadata.builder("test")
                    .settings(settings(IndexVersion.current()))
                    .numberOfShards(1)
                    .numberOfReplicas(randomIntBetween(1, 3))
                    .build(),
                null,
                MetadataCreateIndexService.createClusterBlocksTransformerForIndexCreation(Settings.EMPTY),
                TestShardRoutingRoleStrategies.DEFAULT_ROLE_ONLY
            );
            assertThat(updatedClusterState.blocks().indices(projectId), is(anEmptyMap()));
            assertThat(updatedClusterState.blocks().hasIndexBlock(projectId, "test", IndexMetadata.INDEX_REFRESH_BLOCK), is(false));
            assertThat(updatedClusterState.routingTable(projectId).index("test"), is(notNullValue()));
        }
        {
            var minTransportVersion = TransportVersionUtils.randomCompatibleVersion();
            var emptyClusterState = ClusterState.builder(ClusterState.EMPTY_STATE)
                .putProjectMetadata(ProjectMetadata.builder(projectId))
                .nodes(DiscoveryNodes.builder().add(DiscoveryNodeUtils.create("_node_id")).build())
                .putCompatibilityVersions("_node_id", new CompatibilityVersions(minTransportVersion, Map.of()))
                .build();
            var settings = Settings.builder().put(DiscoveryNode.STATELESS_ENABLED_SETTING_NAME, true).build();
            int nbReplicas = randomIntBetween(0, 1);
            var updatedClusterState = clusterStateCreateIndex(
                emptyClusterState,
                projectId,
                IndexMetadata.builder("test")
                    .settings(settings(IndexVersion.current()))
                    .numberOfShards(1)
                    .numberOfReplicas(nbReplicas)
                    .build()
                    .withTimestampRanges(IndexLongFieldRange.UNKNOWN, IndexLongFieldRange.UNKNOWN),
                null,
                MetadataCreateIndexService.createClusterBlocksTransformerForIndexCreation(settings),
                TestShardRoutingRoleStrategies.DEFAULT_ROLE_ONLY
            );

            var expectRefreshBlock = 0 < nbReplicas;
            assertThat(updatedClusterState.blocks().indices(projectId), is(aMapWithSize(expectRefreshBlock ? 1 : 0)));
            assertThat(
                updatedClusterState.blocks().hasIndexBlock(projectId, "test", IndexMetadata.INDEX_REFRESH_BLOCK),
                is(expectRefreshBlock)
            );
            assertThat(updatedClusterState.routingTable(projectId).index("test"), is(notNullValue()));
        }
    }

    public void testCreateClusterBlocksTransformerForIndexCreation() {
        boolean isStateless = randomBoolean();

        var applier = MetadataCreateIndexService.createClusterBlocksTransformerForIndexCreation(
            Settings.builder().put(DiscoveryNode.STATELESS_ENABLED_SETTING_NAME, isStateless).build()
        );
        assertThat(applier, notNullValue());

        var blocks = ClusterBlocks.builder().blocks(ClusterState.EMPTY_STATE.blocks());
        applier.apply(
            blocks,
            projectId,
            IndexMetadata.builder("test")
                .settings(settings(IndexVersion.current()))
                .numberOfShards(1)
                .numberOfReplicas(randomIntBetween(1, 3))
                .build()
        );
        assertThat(blocks.hasIndexBlock(projectId, "test", IndexMetadata.INDEX_REFRESH_BLOCK), is(isStateless));
    }

    public void testSetPrivateSettingsFails() throws Exception {
        request.settings(Settings.builder().put(IndexMetadata.INDEX_DOWNSAMPLE_SOURCE_UUID.getKey(), "private_setting").build());

        IndicesService indicesService = mock(IndicesService.class);
        withTemporaryClusterService(((clusterService, threadPool) -> {
            MetadataCreateIndexService service = new MetadataCreateIndexService(
                Settings.EMPTY,
                clusterService,
                indicesService,
                null,
                createTestShardLimitService(randomIntBetween(1, 1000), clusterService),
                newEnvironment(),
                new IndexScopedSettings(Settings.EMPTY, IndexScopedSettings.BUILT_IN_INDEX_SETTINGS),
                threadPool,
                null,
                EmptySystemIndices.INSTANCE,
                true,
                IndexSettingProviders.EMPTY
            );

            IndexCreationException exception = assertThrows(
                IndexCreationException.class,
                () -> service.applyCreateIndexRequest(
                    clusterService.state(),
                    request,
                    false,
                    RerouteBehavior.PERFORM_REROUTE,
                    ActionListener.noop()
                )
            );
            assertThat(
                exception.getCause().getMessage(),
                containsString(
                    "private index setting [" + IndexMetadata.INDEX_DOWNSAMPLE_SOURCE_UUID.getKey() + "] can not be set explicitly"
                )
            );
        }));
    }

    public void testSetPrivateSettingsSucceedsWhenSystemProvided() throws Exception {
        request.settings(Settings.builder().put(IndexMetadata.INDEX_DOWNSAMPLE_SOURCE_UUID.getKey(), "private_setting").build());
        request.settingsSystemProvided(true);

        IndicesService indicesService = mock(IndicesService.class);
        withTemporaryClusterService(((clusterService, threadPool) -> {
            MetadataCreateIndexService service = new MetadataCreateIndexService(
                Settings.EMPTY,
                clusterService,
                indicesService,
                null,
                createTestShardLimitService(randomIntBetween(10, 1000), clusterService),
                newEnvironment(),
                new IndexScopedSettings(Settings.EMPTY, IndexScopedSettings.BUILT_IN_INDEX_SETTINGS),
                threadPool,
                null,
                EmptySystemIndices.INSTANCE,
                true,
                IndexSettingProviders.EMPTY
            );

            try {
                service.applyCreateIndexRequest(
                    clusterService.state(),
                    request,
                    false,
                    RerouteBehavior.PERFORM_REROUTE,
                    ActionListener.noop()
                );
            } catch (Exception e) {
                fail(e, "did not expect private setting to be rejected when system provided");
            }
        }));

        ArgumentCaptor<IndexMetadata> captor = ArgumentCaptor.forClass(IndexMetadata.class);
        verify(indicesService).withTempIndexService(captor.capture(), any());
        IndexMetadata indexMetadata = captor.getValue();
        assertThat(indexMetadata.getSettings().get(IndexMetadata.INDEX_DOWNSAMPLE_SOURCE_UUID.getKey()), equalTo("private_setting"));
    }

    public void testIndexSettingProviderPrivateSetting() throws Exception {
        IndicesService indicesService = mock(IndicesService.class);
        withTemporaryClusterService(((clusterService, threadPool) -> {
            MetadataCreateIndexService service = new MetadataCreateIndexService(
                Settings.EMPTY,
                clusterService,
                indicesService,
                null,
                createTestShardLimitService(randomIntBetween(10, 1000), clusterService),
                newEnvironment(),
                new IndexScopedSettings(Settings.EMPTY, IndexScopedSettings.BUILT_IN_INDEX_SETTINGS),
                threadPool,
                null,
                EmptySystemIndices.INSTANCE,
                true,
                IndexSettingProviders.of(
                    Set.of(IndexMetadata.INDEX_DOWNSAMPLE_SOURCE_NAME.getKey()),
                    (additionalSettings) -> additionalSettings.put(IndexMetadata.INDEX_DOWNSAMPLE_SOURCE_NAME.getKey(), "private_setting")
                )
            );

            try {
                service.applyCreateIndexRequest(
                    clusterService.state(),
                    request,
                    false,
                    RerouteBehavior.PERFORM_REROUTE,
                    ActionListener.noop()
                );
            } catch (Exception e) {
                fail(e, "did not expect private setting to be rejected when added via IndexSettingProvider");
            }
        }));

        ArgumentCaptor<IndexMetadata> captor = ArgumentCaptor.forClass(IndexMetadata.class);
        verify(indicesService).withTempIndexService(captor.capture(), any());
        IndexMetadata indexMetadata = captor.getValue();
        assertThat(indexMetadata.getSettings().get(IndexMetadata.INDEX_DOWNSAMPLE_SOURCE_NAME.getKey()), equalTo("private_setting"));
    }

    /**
     * When an index is created via a registry-installed (managed) composable template,
     * {@code IndexSettingProvider} must receive {@code registryInstalledTemplate=true}.
     * This verifies that {@code applyCreateIndexRequestWithV2Template} propagates the
     * matching template to the request before calling {@code aggregateIndexSettings}.
     */
    public void testRegistryInstalledTemplatePassedToProviderForManagedTemplate() throws Exception {
        ComposableIndexTemplate managedTemplate = ComposableIndexTemplate.builder()
            .indexPatterns(List.of("te*"))
            .registryInstalled(true)
            .build();

        boolean[] captured = new boolean[1];
        IndicesService indicesService = mock(IndicesService.class);
        withTemporaryClusterService((clusterService, threadPool) -> {
            ProjectMetadata projectMetadataWithTemplate = ProjectMetadata.builder(clusterService.state().metadata().getProject(projectId))
                .put("managed-template", managedTemplate)
                .build();
            ClusterState clusterState = ClusterState.builder(clusterService.state())
                .putProjectMetadata(projectMetadataWithTemplate)
                .build();

            MetadataCreateIndexService service = new MetadataCreateIndexService(
                Settings.EMPTY,
                clusterService,
                indicesService,
                null,
                createTestShardLimitService(randomIntBetween(2, 1000), clusterService),
                newEnvironment(),
                new IndexScopedSettings(Settings.EMPTY, IndexScopedSettings.BUILT_IN_INDEX_SETTINGS),
                threadPool,
                null,
                EmptySystemIndices.INSTANCE,
                true,
                new IndexSettingProviders(Set.of(new IndexSettingProvider() {
                    @Override
                    public void provideAdditionalSettings(
                        String indexName,
                        String dataStreamName,
                        IndexMode templateIndexMode,
                        boolean registryInstalledTemplate,
                        ProjectMetadata projectMetadata,
                        Instant resolvedAt,
                        Settings indexTemplateAndCreateRequestSettings,
                        List<CompressedXContent> combinedTemplateMappings,
                        IndexVersion indexVersion,
                        Settings.Builder additionalSettings
                    ) {
                        captured[0] = registryInstalledTemplate;
                    }

                    @Override
                    public Set<String> affectedSettings() {
                        return Set.of();
                    }
                }))
            );

            try {
                service.applyCreateIndexRequest(clusterState, request, false, RerouteBehavior.PERFORM_REROUTE, ActionListener.noop());
            } catch (Exception e) {
                fail(e, "unexpected exception creating index with managed template");
            }
        });

        assertThat("registry-installed template must pass registryInstalledTemplate=true", captured[0], is(true));
    }

    /**
     * When an index is created via a user-installed (non-managed) composable template,
     * {@code IndexSettingProvider} must receive {@code registryInstalledTemplate=false}.
     */
    public void testRegistryInstalledTemplateIsFalseForNonManagedTemplate() throws Exception {
        ComposableIndexTemplate nonManagedTemplate = ComposableIndexTemplate.builder().indexPatterns(List.of("te*")).build();

        boolean[] captured = new boolean[] { true };
        IndicesService indicesService = mock(IndicesService.class);
        withTemporaryClusterService((clusterService, threadPool) -> {
            ProjectMetadata projectMetadataWithTemplate = ProjectMetadata.builder(clusterService.state().metadata().getProject(projectId))
                .put("non-managed-template", nonManagedTemplate)
                .build();
            ClusterState clusterState = ClusterState.builder(clusterService.state())
                .putProjectMetadata(projectMetadataWithTemplate)
                .build();

            MetadataCreateIndexService service = new MetadataCreateIndexService(
                Settings.EMPTY,
                clusterService,
                indicesService,
                null,
                createTestShardLimitService(randomIntBetween(2, 1000), clusterService),
                newEnvironment(),
                new IndexScopedSettings(Settings.EMPTY, IndexScopedSettings.BUILT_IN_INDEX_SETTINGS),
                threadPool,
                null,
                EmptySystemIndices.INSTANCE,
                true,
                new IndexSettingProviders(Set.of(new IndexSettingProvider() {
                    @Override
                    public void provideAdditionalSettings(
                        String indexName,
                        String dataStreamName,
                        IndexMode templateIndexMode,
                        boolean registryInstalledTemplate,
                        ProjectMetadata projectMetadata,
                        Instant resolvedAt,
                        Settings indexTemplateAndCreateRequestSettings,
                        List<CompressedXContent> combinedTemplateMappings,
                        IndexVersion indexVersion,
                        Settings.Builder additionalSettings
                    ) {
                        captured[0] = registryInstalledTemplate;
                    }

                    @Override
                    public Set<String> affectedSettings() {
                        return Set.of();
                    }
                }))
            );

            try {
                service.applyCreateIndexRequest(clusterState, request, false, RerouteBehavior.PERFORM_REROUTE, ActionListener.noop());
            } catch (Exception e) {
                fail(e, "unexpected exception creating index with non-managed template");
            }
        });

        assertThat("user-installed template must pass registryInstalledTemplate=false", captured[0], is(false));
    }

    public void testBatchedIndexCreationAndReroute() {
        withTemporaryClusterService((clusterService, threadPool) -> {
            final var allocationService = mock(AllocationService.class);
            when(allocationService.reroute(any(ClusterState.class), any(String.class), any())).thenAnswer(returnsFirstArg());
            when(allocationService.getShardRoutingRoleStrategy()).thenReturn(TestShardRoutingRoleStrategies.DEFAULT_ROLE_ONLY);
            MetadataCreateIndexService service = new MetadataCreateIndexService(
                Settings.EMPTY,
                clusterService,
                mockIndicesService(),
                allocationService,
                createTestShardLimitService(randomIntBetween(10, 1000), clusterService),
                newEnvironment(),
                new IndexScopedSettings(Settings.EMPTY, IndexScopedSettings.BUILT_IN_INDEX_SETTINGS),
                threadPool,
                null,
                EmptySystemIndices.INSTANCE,
                false,
                IndexSettingProviders.EMPTY
            );

            final int taskCount = randomIntBetween(2, 5);
            final var validIndexNames = new ArrayList<String>();
            final var tasks = new ArrayList<MetadataCreateIndexService.CreateIndexClusterStateUpdateTask>(taskCount);
            for (int i = 0; i < taskCount; i++) {
                final String indexName;
                if (randomBoolean()) {
                    indexName = randomIndexName();
                    validIndexNames.add(indexName);
                } else {
                    // invalid index name
                    indexName = randomIdentifier("INVALID_BECAUSE_UPPER_CASE_");
                }
                tasks.add(
                    new MetadataCreateIndexService.CreateIndexClusterStateUpdateTask(
                        new CreateIndexClusterStateUpdateRequest("test", projectId, indexName, indexName),
                        TimeValue.THIRTY_SECONDS,
                        ActionListener.noop()
                    )
                );
            }
            final ClusterState initialState = clusterService.state();
            final ClusterState resultState;
            try {
                resultState = ClusterStateTaskExecutorUtils.executeHandlingResults(
                    clusterService.state(),
                    service.createIndexTaskExecutor,
                    tasks,
                    task -> {},
                    (task, e) -> assertThat(e, instanceOf(InvalidIndexNameException.class))
                );
            } catch (Exception e) {
                throw new AssertionError("Failed to test run cluster state update for batch index creation request", e);
            }
            if (validIndexNames.isEmpty()) {
                assertSame("cluster state should not change when all requests are invalid", resultState, initialState);
                verify(allocationService, never()).reroute(any(), any(), any());
            } else {
                final var stateIndices = resultState.metadata().getProject(projectId).indices().keySet();
                assertTrue(
                    "expected cluster state indices [" + stateIndices + "] to contain all [" + validIndexNames + "]",
                    stateIndices.containsAll(validIndexNames)
                );
                verify(allocationService, times(1)).reroute(any(), eq("create-index"), any());
            }
        });
    }

    private IndicesService mockIndicesService() {
        try {
            return DataStreamTestHelper.mockIndicesServices(MappingLookup.EMPTY);
        } catch (Exception e) {
            throw new AssertionError("failed to setup indicesService", e);
        }
    }

    private IndexTemplateMetadata addMatchingTemplate(Consumer<IndexTemplateMetadata.Builder> configurator) {
        IndexTemplateMetadata.Builder builder = templateMetadataBuilder("template1", "te*");
        configurator.accept(builder);
        return builder.build();
    }

    private IndexTemplateMetadata.Builder templateMetadataBuilder(String name, String pattern) {
        return IndexTemplateMetadata.builder(name).patterns(Collections.singletonList(pattern));
    }

    private CompressedXContent createMapping(String fieldName, String fieldType) {
        try {
            final String mapping = Strings.toString(
                XContentFactory.jsonBuilder()
                    .startObject()
                    .startObject("_doc")
                    .startObject("properties")
                    .startObject(fieldName)
                    .field("type", fieldType)
                    .endObject()
                    .endObject()
                    .endObject()
                    .endObject()
            );

            return new CompressedXContent(mapping);
        } catch (IOException e) {
            throw ExceptionsHelper.convertToRuntime(e);
        }
    }

    private ShardLimitValidator randomShardLimitService() {
        return createTestShardLimitService(randomIntBetween(10, 10000));
    }

    private void withTemporaryClusterService(BiConsumer<ClusterService, ThreadPool> consumer) {
        final ThreadPool threadPool = new TestThreadPool(getTestName());
        final ClusterService clusterService = ClusterServiceUtils.createClusterService(threadPool, projectId);
        try {
            consumer.accept(clusterService, threadPool);
        } finally {
            clusterService.stop();
            threadPool.shutdown();
        }
    }

    private void withTemporaryClusterService(
        BiConsumer<ClusterService, ThreadPool> consumer,
        Settings nodeSettings,
        Set<Setting<?>> settingSet
    ) {
        final ThreadPool threadPool = new TestThreadPool(getTestName());
        final ClusterService clusterService = ClusterServiceUtils.createClusterService(threadPool, projectId, nodeSettings, settingSet);
        try {
            consumer.accept(clusterService, threadPool);
        } finally {
            clusterService.stop();
            threadPool.shutdown();
        }
    }

    private List<String> validateShrinkIndex(ClusterState state, String sourceIndex, String targetIndexName, Settings targetIndexSettings) {
        return MetadataCreateIndexService.validateShrinkIndex(
            state.metadata().getProject(projectId),
            state.blocks(),
            state.routingTable(projectId),
            sourceIndex,
            targetIndexName,
            targetIndexSettings
        );
    }

    private void validateSplitIndex(ClusterState state, String sourceIndex, String targetIndexName, Settings targetIndexSettings) {
        MetadataCreateIndexService.validateSplitIndex(
            state.metadata().getProject(projectId),
            state.blocks(),
            sourceIndex,
            targetIndexName,
            targetIndexSettings
        );
    }

    private Settings aggregateIndexSettings(
        ClusterState state,
        CreateIndexClusterStateUpdateRequest request,
        Settings combinedTemplateSettings,
        List<CompressedXContent> combinedTemplateMappings,
        @Nullable IndexMetadata sourceMetadata,
        Settings settings,
        IndexScopedSettings indexScopedSettings,
        ShardLimitValidator shardLimitValidator,
        Set<IndexSettingProvider> indexSettingProviders
    ) {
        return MetadataCreateIndexService.aggregateIndexSettings(
            state.metadata(),
            state.getMetadata().getProject(projectId),
            state.nodes(),
            state.blocks(),
            state.routingTable(projectId),
            request,
            combinedTemplateSettings,
            combinedTemplateMappings,
            sourceMetadata,
            settings,
            indexScopedSettings,
            shardLimitValidator,
            indexSettingProviders
        );
    }
}
