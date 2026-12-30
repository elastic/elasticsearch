/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.indices;

import org.apache.lucene.search.Query;
import org.apache.lucene.search.similarities.BM25Similarity;
import org.apache.lucene.search.similarities.Similarity;
import org.apache.lucene.store.AlreadyClosedException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.admin.indices.stats.CommonStatsFlags;
import org.elasticsearch.action.admin.indices.stats.IndexShardStats;
import org.elasticsearch.action.support.ActiveShardCount;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.cluster.ClusterName;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.ProjectState;
import org.elasticsearch.cluster.metadata.AliasMetadata;
import org.elasticsearch.cluster.metadata.DataStreamTestHelper;
import org.elasticsearch.cluster.metadata.IndexGraveyard;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.IndexNameExpressionResolver.ResolvedExpression;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.UUIDs;
import org.elasticsearch.common.io.FileSystemUtils;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.TaskLoadAttribution;
import org.elasticsearch.core.FixForMultiProject;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.env.NodeEnvironment;
import org.elasticsearch.env.ShardLockObtainFailedException;
import org.elasticsearch.gateway.GatewayMetaState;
import org.elasticsearch.gateway.LocalAllocateDangledIndices;
import org.elasticsearch.gateway.MetaStateWriterUtils;
import org.elasticsearch.health.node.selection.HealthNodeTaskExecutor;
import org.elasticsearch.index.ActionLoggingFields;
import org.elasticsearch.index.ActionLoggingFieldsContext;
import org.elasticsearch.index.ActionLoggingFieldsProvider;
import org.elasticsearch.index.CompositeIndexEventListener;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexModule;
import org.elasticsearch.index.IndexService;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.index.analysis.AnalysisRegistry;
import org.elasticsearch.index.engine.Engine;
import org.elasticsearch.index.engine.EngineConfig;
import org.elasticsearch.index.engine.EngineFactory;
import org.elasticsearch.index.engine.InternalEngine;
import org.elasticsearch.index.engine.InternalEngineFactory;
import org.elasticsearch.index.mapper.DocumentMapper;
import org.elasticsearch.index.mapper.DocumentParserContext;
import org.elasticsearch.index.mapper.FieldMapper;
import org.elasticsearch.index.mapper.IndexType;
import org.elasticsearch.index.mapper.KeywordFieldMapper;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.Mapper;
import org.elasticsearch.index.mapper.MapperBuilderContext;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.ValueFetcher;
import org.elasticsearch.index.query.BoolQueryBuilder;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.index.recovery.RecoveryStats;
import org.elasticsearch.index.search.stats.CoordinatorSearchLoad;
import org.elasticsearch.index.shard.IllegalIndexShardStateException;
import org.elasticsearch.index.shard.IndexEventListener;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.shard.IndexShardState;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.index.shard.ShardPath;
import org.elasticsearch.index.similarity.NonNegativeScoresSimilarity;
import org.elasticsearch.indices.IndicesService.ShardDeletionCheckResult;
import org.elasticsearch.indices.cluster.IndexRemovalReason;
import org.elasticsearch.indices.recovery.CompositeRecoverySchedulingListener;
import org.elasticsearch.indices.recovery.DataNodeRecoveryThrottlingSettings;
import org.elasticsearch.indices.recovery.TestRecoverySchedulingListener;
import org.elasticsearch.plugins.EnginePlugin;
import org.elasticsearch.plugins.MapperPlugin;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.search.internal.AliasFilter;
import org.elasticsearch.test.ESSingleNodeTestCase;
import org.elasticsearch.test.IndexSettingsModule;
import org.elasticsearch.test.InternalSettingsPlugin;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.elasticsearch.action.support.WriteRequest.RefreshPolicy.IMMEDIATE;
import static org.elasticsearch.cluster.metadata.DataStreamTestHelper.createBackingIndex;
import static org.elasticsearch.cluster.metadata.IndexMetadata.SETTING_INDEX_UUID;
import static org.elasticsearch.cluster.metadata.IndexNameExpressionResolverTests.indexBuilder;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertHitCount;
import static org.hamcrest.Matchers.arrayContainingInAnyOrder;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.emptyArray;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasToString;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.matchesRegex;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class IndicesServiceTests extends ESSingleNodeTestCase {

    public IndicesService getIndicesService() {
        return getInstanceFromNode(IndicesService.class);
    }

    public NodeEnvironment getNodeEnvironment() {
        return getInstanceFromNode(NodeEnvironment.class);
    }

    @Override
    protected Collection<Class<? extends Plugin>> getPlugins() {
        return Stream.concat(
            super.getPlugins().stream(),
            Stream.of(TestPlugin.class, FooEnginePlugin.class, BarEnginePlugin.class, InternalSettingsPlugin.class)
        ).toList();
    }

    public static class FooEnginePlugin extends Plugin implements EnginePlugin {

        static class FooEngineFactory implements EngineFactory {

            @Override
            public Engine newReadWriteEngine(final EngineConfig config) {
                return new InternalEngine(config);
            }

        }

        private static final Setting<Boolean> FOO_INDEX_SETTING = Setting.boolSetting(
            "index.foo_index",
            false,
            Setting.Property.IndexScope
        );

        @Override
        public List<Setting<?>> getSettings() {
            return Collections.singletonList(FOO_INDEX_SETTING);
        }

        @Override
        public Optional<EngineFactory> getEngineFactory(final IndexSettings indexSettings) {
            if (FOO_INDEX_SETTING.get(indexSettings.getSettings())) {
                return Optional.of(new FooEngineFactory());
            } else {
                return Optional.empty();
            }
        }

    }

    public static class BarEnginePlugin extends Plugin implements EnginePlugin {

        static class BarEngineFactory implements EngineFactory {

            @Override
            public Engine newReadWriteEngine(final EngineConfig config) {
                return new InternalEngine(config);
            }

        }

        private static final Setting<Boolean> BAR_INDEX_SETTING = Setting.boolSetting(
            "index.bar_index",
            false,
            Setting.Property.IndexScope
        );

        @Override
        public List<Setting<?>> getSettings() {
            return Collections.singletonList(BAR_INDEX_SETTING);
        }

        @Override
        public Optional<EngineFactory> getEngineFactory(final IndexSettings indexSettings) {
            if (BAR_INDEX_SETTING.get(indexSettings.getSettings())) {
                return Optional.of(new BarEngineFactory());
            } else {
                return Optional.empty();
            }
        }

    }

    static class DeprecatedParameterMapper extends FieldMapper {

        static final String CONTENT_TYPE = "deprecated-param-mapper";

        private DeprecatedParameterMapper(String simpleName, MappedFieldType mappedFieldType, BuilderParams builderParams) {
            super(simpleName, mappedFieldType, builderParams);
        }

        @Override
        protected void parseCreateField(DocumentParserContext context) {}

        @Override
        protected String contentType() {
            return CONTENT_TYPE;
        }

        static class TypeBuilder extends FieldMapper.Builder {

            private final Parameter<String> deprecatedParam = Parameter.stringParam("deprecated_field", true, null)
                .acceptsNull()
                .deprecated();

            TypeBuilder(String name) {
                super(name);
            }

            @Override
            protected Parameter<?>[] getParameters() {
                return new Parameter<?>[] { deprecatedParam };
            }

            @Override
            public String contentType() {
                return CONTENT_TYPE;
            }

            @Override
            public FieldMapper build(MapperBuilderContext context) {
                return new DeprecatedParameterMapper(
                    leafName(),
                    new DeprecatedParameterFieldType(context.buildFullName(leafName()), deprecatedParam.getValue()),
                    builderParams(this, context)
                );
            }
        }

        static class DeprecatedParameterFieldType extends MappedFieldType {

            private final String deprecatedField;

            DeprecatedParameterFieldType(String name, String deprecatedField) {
                super(name, IndexType.NONE, false, Map.of());
                this.deprecatedField = deprecatedField;
            }

            @Override
            public ValueFetcher valueFetcher(SearchExecutionContext context, String format) {
                return ValueFetcher.EMPTY;
            }

            @Override
            public String typeName() {
                return CONTENT_TYPE;
            }

            @Override
            public Query termQuery(Object value, SearchExecutionContext context) {
                throw new UnsupportedOperationException();
            }
        }
    }

    public static class TestPlugin extends Plugin implements MapperPlugin {

        private static final List<IndexEventListener> indexEventListeners = new CopyOnWriteArrayList<>();

        public TestPlugin() {}

        static void addIndexEventListener(IndexEventListener listener) {
            indexEventListeners.add(listener);
        }

        static void removeIndexEventListener(IndexEventListener listener) {
            indexEventListeners.remove(listener);
        }

        @Override
        public Map<String, Mapper.TypeParser> getMappers() {
            return Map.of(
                "fake-mapper",
                KeywordFieldMapper.PARSER,
                DeprecatedParameterMapper.CONTENT_TYPE,
                new FieldMapper.TypeParser((name, parserContext) -> new DeprecatedParameterMapper.TypeBuilder(name))
            );
        }

        @Override
        public void onIndexModule(IndexModule indexModule) {
            super.onIndexModule(indexModule);
            indexModule.addSimilarity("fake-similarity", (settings, indexCreatedVersion, scriptService) -> new BM25Similarity());
            indexModule.addIndexEventListener(new IndexEventListener() {
                @Override
                public void beforeIndexShardRecovery(IndexShard indexShard, IndexSettings indexSettings, ActionListener<Void> listener) {
                    // CompositeIndexEventListener already does `List.copyOf(listeners)` in its constructor
                    new CompositeIndexEventListener(indexSettings, indexEventListeners).beforeIndexShardRecovery(
                        indexShard,
                        indexSettings,
                        listener
                    );
                }
            });
        }
    }

    public static class TestActionActionLoggingFieldsProvider implements ActionLoggingFieldsProvider {
        private static Map<String, String> fields = Map.of();

        static void setFields(Map<String, String> fields) {
            TestActionActionLoggingFieldsProvider.fields = fields;
        }

        @Override
        public ActionLoggingFields create(ActionLoggingFieldsContext context) {
            return new ActionLoggingFields(context) {
                @Override
                public Map<String, String> logFields() {
                    return fields;
                }
            };
        }
    }

    public static class TestAnotherActionActionLoggingFieldsProvider implements ActionLoggingFieldsProvider {

        private static Map<String, String> fields = Map.of();

        static void setFields(Map<String, String> fields) {
            TestAnotherActionActionLoggingFieldsProvider.fields = fields;
        }

        @Override
        public ActionLoggingFields create(ActionLoggingFieldsContext context) {
            return new ActionLoggingFields(context) {
                @Override
                public Map<String, String> logFields() {
                    return fields;
                }
            };
        }
    }

    @Override
    protected boolean resetNodeAfterTest() {
        return true;
    }

    @Override
    protected Settings nodeSettings() {
        // Disable the health node selection so the task assignment does not interfere with the cluster state during the test
        return Settings.builder().put(HealthNodeTaskExecutor.ENABLED_SETTING.getKey(), false).build();
    }

    public void testCanDeleteShardContent() {
        IndicesService indicesService = getIndicesService();
        IndexMetadata meta = IndexMetadata.builder("test")
            .settings(settings(IndexVersion.current()))
            .numberOfShards(1)
            .numberOfReplicas(1)
            .build();
        IndexSettings indexSettings = IndexSettingsModule.newIndexSettings("test", meta.getSettings());
        ShardId shardId = new ShardId(meta.getIndex(), 0);
        assertEquals(
            "no shard location",
            indicesService.canDeleteShardContent(shardId, indexSettings),
            ShardDeletionCheckResult.NO_FOLDER_FOUND
        );
        IndexService test = createIndex("test");
        shardId = new ShardId(test.index(), 0);
        assertTrue(test.hasShard(0));
        assertEquals(
            "shard is allocated",
            indicesService.canDeleteShardContent(shardId, test.getIndexSettings()),
            ShardDeletionCheckResult.STILL_ALLOCATED
        );
        test.removeShard(0, "boom", EsExecutors.DIRECT_EXECUTOR_SERVICE, () -> {});
        assertEquals(
            "shard is removed",
            indicesService.canDeleteShardContent(shardId, test.getIndexSettings()),
            ShardDeletionCheckResult.FOLDER_FOUND_CAN_DELETE
        );
        ShardId notAllocated = new ShardId(test.index(), 100);
        assertEquals(
            "shard that was never on this node should NOT be deletable",
            indicesService.canDeleteShardContent(notAllocated, test.getIndexSettings()),
            ShardDeletionCheckResult.NO_FOLDER_FOUND
        );
    }

    /**
     * A search that completes after its index was deleted charges it back. The next cluster state update drops it, as it is in no
     * metadata.
     */
    public void testCoordinatorLoadOfAnIndexThatIsGoneIsPruned() {
        IndicesService indicesService = getIndicesService();
        Index existing = createIndex("existing", indexSettings(1, 0).build()).index();
        Index gone = new Index("gone", "_na_");
        indicesService.coordinatorSearchLoad()
            .charge(existing, TimeUnit.SECONDS.toNanos(1), TimeUnit.SECONDS.toNanos(1), System.nanoTime());
        indicesService.coordinatorSearchLoad().charge(gone, TimeUnit.SECONDS.toNanos(1), TimeUnit.SECONDS.toNanos(1), System.nanoTime());
        assertThat(indicesService.coordinatorSearchLoad().stats().keySet(), equalTo(Set.of(existing, gone)));
        CommonStatsFlags search = new CommonStatsFlags(CommonStatsFlags.Flag.Search, CommonStatsFlags.Flag.CoordinatorLoad);
        assertThat(
            "not reported while the cluster state does not have it",
            IndicesService.statsByIndex(indicesService, indicesService.coordinatorSearchLoad(), search).keySet(),
            equalTo(Set.of(existing))
        );

        createIndex("other", indexSettings(1, 0).build());
        assertThat(indicesService.coordinatorSearchLoad().stats().keySet(), equalTo(Set.of(existing)));
    }

    /**
     * The search load of a task is charged to the shards on the node by how much their total grew since the previous task, so
     * that a shard is not charged again for results it returned before. Without growth it goes the same way as the previous task,
     * and equally until a total grows.
     */
    public void testSearchLoadByGrowth() {
        IndicesService indicesService = getIndicesService();
        IndexService indexService = createIndex("test", indexSettings(2, 0).build());
        ShardId first = indexService.getShard(0).shardId();
        ShardId second = indexService.getShard(1).shardId();
        ShardId missing = new ShardId("missing", "_na_", 0);
        Map<ShardId, Long> totals = new HashMap<>();
        TaskLoadAttribution.Target target = indicesService.searchLoad(List.of(first, second, missing), id -> totals.getOrDefault(id, 0L));

        target.charge(100, 100, System.nanoTime());
        assertSearchLoad(indexService, 50, 50);
        target.charge(100, 100, System.nanoTime());
        assertSearchLoad(indexService, 100, 100);

        // the totals are read when the task completes
        totals.put(first, 3L);
        totals.put(second, 1L);
        totals.put(missing, 10L);
        target.charge(100, 100, System.nanoTime());
        assertSearchLoad(indexService, 175, 125);

        // only the second shard returned more results
        totals.put(second, 5L);
        target.charge(100, 100, System.nanoTime());
        assertSearchLoad(indexService, 175, 225);

        // no shard returned more results, as for the rest of the previous task
        target.charge(80, 80, System.nanoTime());
        assertSearchLoad(indexService, 175, 305);
    }

    private static void assertSearchLoad(IndexService indexService, long first, long second) {
        assertEquals(first, indexService.getShard(0).shardSearchStats().totalSearchLoadNanos());
        assertEquals(second, indexService.getShard(1).shardSearchStats().totalSearchLoadNanos());
    }

    public void testHasShardPredicate() {
        IndicesService indicesService = getIndicesService();
        var hasShardPredicate = indicesService.hasShardPredicate();
        ShardId unknownIndexShard = new ShardId("nonexistent", UUIDs.randomBase64UUID(), 0);
        assertFalse(hasShardPredicate.test(unknownIndexShard));

        IndexService test = createIndex("test");
        ShardId openShard = new ShardId(test.index(), 0);
        assertTrue(hasShardPredicate.test(openShard));

        ShardId missingShard = new ShardId(test.index(), 100);
        assertFalse(hasShardPredicate.test(missingShard));

        final PlainActionFuture<Void> shardRemoved = new PlainActionFuture<>();
        test.removeShard(0, "boom", EsExecutors.DIRECT_EXECUTOR_SERVICE, () -> shardRemoved.onResponse(null));
        shardRemoved.actionGet();
        assertFalse(hasShardPredicate.test(openShard));
    }

    public void testDeleteIndexStore() throws Exception {
        IndicesService indicesService = getIndicesService();
        IndexService test = createIndex("test");
        ClusterService clusterService = getInstanceFromNode(ClusterService.class);
        IndexMetadata firstMetadata = clusterService.state().metadata().getProject().index("test");
        assertTrue(test.hasShard(0));
        ShardPath firstPath = ShardPath.loadShardPath(
            logger,
            getNodeEnvironment(),
            new ShardId(test.index(), 0),
            test.getIndexSettings().customDataPath()
        );

        expectThrows(IllegalStateException.class, () -> indicesService.deleteIndexStore("boom", firstMetadata, randomReason()));
        assertTrue(firstPath.exists());

        GatewayMetaState gwMetaState = getInstanceFromNode(GatewayMetaState.class);
        Metadata meta = gwMetaState.getMetadata();
        assertNotNull(meta);
        assertNotNull(meta.getProject().index("test"));
        assertAcked(client().admin().indices().prepareDelete("test"));
        awaitIndexShardCloseAsyncTasks();

        assertFalse(firstPath.exists());

        meta = gwMetaState.getMetadata();
        assertNotNull(meta);
        assertNull(meta.getProject().index("test"));

        test = createIndex("test");
        prepareIndex("test").setId("1").setSource("field", "value").setRefreshPolicy(IMMEDIATE).get();
        client().admin().indices().prepareFlush("test").get();
        assertHitCount(client().prepareSearch("test"), 1);
        IndexMetadata secondMetadata = clusterService.state().metadata().getProject().index("test");
        assertAcked(client().admin().indices().prepareClose("test"));
        ShardPath secondPath = ShardPath.loadShardPath(
            logger,
            getNodeEnvironment(),
            new ShardId(test.index(), 0),
            test.getIndexSettings().customDataPath()
        );
        assertTrue(secondPath.exists());

        expectThrows(IllegalStateException.class, () -> indicesService.deleteIndexStore("boom", secondMetadata, randomReason()));
        assertTrue(secondPath.exists());

        assertAcked(client().admin().indices().prepareOpen("test"));
        ensureGreen("test");
    }

    public void testPendingTasks() throws Exception {
        final IndexService indexService = createIndex("test");
        final Index index = indexService.index();
        final IndexSettings indexSettings = indexService.getIndexSettings();

        final IndexShard indexShard = indexService.getShardOrNull(0);
        assertNotNull(indexShard);
        assertTrue(indexShard.routingEntry().started());

        final ShardPath shardPath = indexShard.shardPath();
        assertEquals(
            ShardPath.loadShardPath(logger, getNodeEnvironment(), indexShard.shardId(), indexSettings.customDataPath()),
            shardPath
        );

        final IndicesService indicesService = getIndicesService();
        expectThrows(
            ShardLockObtainFailedException.class,
            () -> indicesService.processPendingDeletes(index, indexSettings, TimeValue.timeValueMillis(0))
        );
        assertTrue(shardPath.exists());

        int numPending = 1;
        if (randomBoolean()) {
            indicesService.addPendingDelete(indexShard.shardId(), indexSettings, randomReason());
        } else {
            if (randomBoolean()) {
                numPending++;
                indicesService.addPendingDelete(indexShard.shardId(), indexSettings, randomReason());
            }
            indicesService.addPendingDelete(index, indexSettings, randomReason());
        }

        assertAcked(client().admin().indices().prepareClose("test"));
        assertTrue(shardPath.exists());
        ensureGreen("test");

        assertEquals(indicesService.numPendingDeletes(index), numPending);
        assertTrue(indicesService.hasUncompletedPendingDeletes());

        expectThrows(
            ShardLockObtainFailedException.class,
            () -> indicesService.processPendingDeletes(index, indexSettings, TimeValue.timeValueMillis(0))
        );

        assertEquals(indicesService.numPendingDeletes(index), numPending);
        assertTrue(indicesService.hasUncompletedPendingDeletes());

        final boolean hasBogus = randomBoolean();
        if (hasBogus) {
            indicesService.addPendingDelete(new ShardId(index, 0), indexSettings, randomReason());
            indicesService.addPendingDelete(new ShardId(index, 1), indexSettings, randomReason());
            indicesService.addPendingDelete(new ShardId("bogus", "_na_", 1), indexSettings, randomReason());
            assertEquals(indicesService.numPendingDeletes(index), numPending + 2);
            assertTrue(indicesService.hasUncompletedPendingDeletes());
        }

        assertAcked(client().admin().indices().prepareDelete("test"));
        assertBusy(() -> {
            try {
                indicesService.processPendingDeletes(index, indexSettings, TimeValue.timeValueMillis(0));
                assertEquals(indicesService.numPendingDeletes(index), 0);
            } catch (final Exception e) {
                fail(e.getMessage());
            }
        });
        assertBusy(() -> {
            assertThat(indicesService.hasUncompletedPendingDeletes(), equalTo(hasBogus)); // "bogus" index has not been removed
            assertFalse(shardPath.exists());
        });
    }

    public void testVerifyIfIndexContentDeleted() throws Exception {
        final Index index = new Index("test", UUIDs.randomBase64UUID());
        final IndicesService indicesService = getIndicesService();
        final NodeEnvironment nodeEnv = getNodeEnvironment();

        final ClusterService clusterService = getInstanceFromNode(ClusterService.class);
        final Settings idxSettings = Settings.builder()
            .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
            .put(SETTING_INDEX_UUID, index.getUUID())
            .build();
        final IndexMetadata indexMetadata = new IndexMetadata.Builder(index.getName()).settings(idxSettings)
            .numberOfShards(1)
            .numberOfReplicas(0)
            .build();

        MetaStateWriterUtils.writeIndex(nodeEnv, "test index being created", indexMetadata);
        final Metadata current = clusterService.state().metadata();
        final ProjectMetadata updatedProject = ProjectMetadata.builder(current.getProject(ProjectId.DEFAULT))
            .put(indexMetadata, true)
            .build();
        final Metadata metadata = Metadata.builder(current).put(updatedProject).build();
        final ClusterState csWithIndex = new ClusterState.Builder(clusterService.state()).metadata(metadata).build();
        try {
            indicesService.verifyIndexIsDeleted(index, csWithIndex);
            fail("Should not be able to delete index contents when the index is part of the cluster state.");
        } catch (IllegalStateException e) {
            assertThat(e.getMessage(), containsString("Cannot delete index"));
        }

        final ClusterState withoutIndex = new ClusterState.Builder(csWithIndex).metadata(
            Metadata.builder(csWithIndex.metadata()).remove(index.getName())
        ).build();
        indicesService.verifyIndexIsDeleted(index, withoutIndex);
        assertFalse("index files should be deleted", FileSystemUtils.exists(nodeEnv.indexPaths(index)));
    }

    public void testDanglingIndicesWithAliasConflict() throws Exception {
        final String indexName = "test-idx1";
        final String alias = "test-alias";
        final ClusterService clusterService = getInstanceFromNode(ClusterService.class);
        createIndex(indexName);

        // create the alias for the index
        client().admin().indices().prepareAliases(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT).addAlias(indexName, alias).get();
        final ClusterState originalState = clusterService.state();

        // try to import a dangling index with the same name as the alias, it should fail
        final LocalAllocateDangledIndices dangling = getInstanceFromNode(LocalAllocateDangledIndices.class);
        final Settings idxSettings = Settings.builder()
            .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
            .put(SETTING_INDEX_UUID, UUIDs.randomBase64UUID())
            .build();
        final IndexMetadata indexMetadata = new IndexMetadata.Builder(alias).settings(idxSettings)
            .numberOfShards(1)
            .numberOfReplicas(0)
            .build();
        CountDownLatch latch = new CountDownLatch(1);
        dangling.allocateDangled(Arrays.asList(indexMetadata), ActionListener.running(latch::countDown));
        latch.await();
        assertThat(clusterService.state(), equalTo(originalState));

        // remove the alias
        client().admin().indices().prepareAliases(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT).removeAlias(indexName, alias).get();

        // now try importing a dangling index with the same name as the alias, it should succeed.
        latch = new CountDownLatch(1);
        dangling.allocateDangled(Arrays.asList(indexMetadata), ActionListener.running(latch::countDown));
        latch.await();
        assertThat(clusterService.state(), not(originalState));
        assertNotNull(clusterService.state().getMetadata().getProject().index(alias));
    }

    public void testDanglingIndicesWithLaterVersion() throws Exception {
        final String indexNameLater = "test-idxnewer";
        final ClusterService clusterService = getInstanceFromNode(ClusterService.class);
        final ClusterState originalState = clusterService.state();

        // import an index with minor version incremented by one over cluster master version, it should be ignored
        final LocalAllocateDangledIndices dangling = getInstanceFromNode(LocalAllocateDangledIndices.class);
        final Settings idxSettingsLater = Settings.builder()
            .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.fromId(IndexVersion.current().id() + 10000))
            .put(SETTING_INDEX_UUID, UUIDs.randomBase64UUID())
            .build();
        final IndexMetadata indexMetadataLater = new IndexMetadata.Builder(indexNameLater).settings(idxSettingsLater)
            .numberOfShards(1)
            .numberOfReplicas(0)
            .build();
        CountDownLatch latch = new CountDownLatch(1);
        dangling.allocateDangled(Arrays.asList(indexMetadataLater), ActionListener.running(latch::countDown));
        latch.await();
        assertThat(clusterService.state(), equalTo(originalState));
    }

    /**
     * This test checks an edge case where, if a node had an index (lets call it A with UUID 1), then
     * deleted it (so a tombstone entry for A will exist in the cluster state), then created
     * a new index A with UUID 2, then shutdown, when the node comes back online, it will look at the
     * tombstones for deletions, and it should proceed with trying to delete A with UUID 1 and not
     * throw any errors that the index still exists in the cluster state.  This is a case of ensuring
     * that tombstones that have the same name as current valid indices don't cause confusion by
     * trying to delete an index that exists.
     * See https://github.com/elastic/elasticsearch/issues/18054
     */
    public void testIndexAndTombstoneWithSameNameOnStartup() throws Exception {
        final String indexName = "test";
        final Index index = new Index(indexName, UUIDs.randomBase64UUID());
        final IndicesService indicesService = getIndicesService();
        final Settings idxSettings = Settings.builder()
            .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
            .put(SETTING_INDEX_UUID, index.getUUID())
            .build();
        final IndexMetadata indexMetadata = new IndexMetadata.Builder(index.getName()).settings(idxSettings)
            .numberOfShards(1)
            .numberOfReplicas(0)
            .build();
        final Index tombstonedIndex = new Index(indexName, UUIDs.randomBase64UUID());
        final IndexGraveyard graveyard = IndexGraveyard.builder().addTombstone(tombstonedIndex).build();
        @FixForMultiProject // Use random project-id
        final var project = ProjectMetadata.builder(ProjectId.DEFAULT).put(indexMetadata, true).indexGraveyard(graveyard).build();
        final ClusterState clusterState = new ClusterState.Builder(new ClusterName("testCluster")).putProjectMetadata(project).build();
        // if all goes well, this won't throw an exception, otherwise, it will throw an IllegalStateException
        indicesService.verifyIndexIsDeleted(tombstonedIndex, clusterState);
    }

    /**
     * Tests that teh {@link MapperService} created by {@link IndicesService#createIndexMapperServiceForValidation(IndexMetadata)} contains
     * custom types and similarities registered by plugins
     */
    public void testStandAloneMapperServiceWithPlugins() throws IOException {
        final String indexName = "test";
        final Index index = new Index(indexName, UUIDs.randomBase64UUID());
        final IndicesService indicesService = getIndicesService();
        final Settings idxSettings = Settings.builder()
            .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
            .put(SETTING_INDEX_UUID, index.getUUID())
            .put(IndexModule.SIMILARITY_SETTINGS_PREFIX + ".test.type", "fake-similarity")
            .build();
        final IndexMetadata indexMetadata = new IndexMetadata.Builder(index.getName()).settings(idxSettings)
            .numberOfShards(1)
            .numberOfReplicas(0)
            .build();
        MapperService mapperService = indicesService.createIndexMapperServiceForValidation(indexMetadata);
        assertNotNull(mapperService.parserContext().typeParser("fake-mapper"));
        Similarity sim = mapperService.parserContext().getSimilarity("test").get();
        assertThat(sim, instanceOf(NonNegativeScoresSimilarity.class));
        sim = ((NonNegativeScoresSimilarity) sim).getDelegate();
        assertThat(sim, instanceOf(BM25Similarity.class));
    }

    /**
     * The coordination work charged to an index is reported with that index only when asked for, and the work that no index took only
     * in the node total. The total is the sum of both either way.
     */
    public void testNodeStatsReportCoordinatorLoadPerIndexOnlyWhenAskedFor() {
        IndicesService indicesService = getInstanceFromNode(IndicesService.class);
        CoordinatorSearchLoad coordinatorLoad = indicesService.coordinatorSearchLoad();
        Index index = createIndex("coordinated", indexSettings(1, 0).build()).index();
        long now = System.nanoTime();
        coordinatorLoad.charge(index, TimeUnit.SECONDS.toNanos(3), TimeUnit.SECONDS.toNanos(2), now);
        coordinatorLoad.chargeUnattributed(TimeUnit.SECONDS.toNanos(1), TimeUnit.SECONDS.toNanos(1), now);

        NodeIndicesStats asked = indicesService.stats(
            new CommonStatsFlags(CommonStatsFlags.Flag.Search, CommonStatsFlags.Flag.CoordinatorLoad),
            false
        );
        double indexLoad = asked.getStatsByIndex().get(index).search.getTotal().getCoordinatorLoadRate();
        assertThat(indexLoad, greaterThan(0.0));
        assertThat(asked.getSearch().getTotal().getCoordinatorLoadRate(), greaterThan(indexLoad));

        NodeIndicesStats notAsked = indicesService.stats(new CommonStatsFlags(CommonStatsFlags.Flag.Search), false);
        assertThat(notAsked.getStatsByIndex().isEmpty(), equalTo(true));
        assertThat(notAsked.getSearch().getTotal().getCoordinatorLoadRate(), greaterThan(indexLoad));
    }

    public void testStatsByShardDoesNotDieFromExpectedExceptions() {
        final int shardCount = randomIntBetween(2, 5);
        final int failedShardId = randomIntBetween(0, shardCount - 1);

        final Index index = new Index("test-index", "abc123");
        // the shard that is going to fail
        final ShardId shardId = new ShardId(index, failedShardId);

        final List<IndexShard> shards = new ArrayList<>(shardCount);
        final List<IndexShardStats> shardStats = new ArrayList<>(shardCount - 1);

        final IndexShardState state = randomFrom(IndexShardState.values());
        final String message = "TEST - expected";

        final RuntimeException expectedException = randomFrom(
            new IllegalIndexShardStateException(shardId, state, message),
            new AlreadyClosedException(message)
        );

        // this allows us to control the indices that exist
        final IndicesService mockIndicesService = mock(IndicesService.class);
        final IndexService indexService = mock(IndexService.class);

        // generate fake shards and their responses
        for (int i = 0; i < shardCount; ++i) {
            final IndexShard shard = mock(IndexShard.class);

            shards.add(shard);

            if (failedShardId != i) {
                final IndexShardStats successfulShardStats = mock(IndexShardStats.class);

                shardStats.add(successfulShardStats);

                when(mockIndicesService.indexShardStats(eq(mockIndicesService), eq(shard), eq(CommonStatsFlags.ALL), any())).thenReturn(
                    successfulShardStats
                );
            } else {
                when(mockIndicesService.indexShardStats(eq(mockIndicesService), eq(shard), eq(CommonStatsFlags.ALL), any())).thenThrow(
                    expectedException
                );
            }
        }

        when(mockIndicesService.iterator()).thenAnswer(invocation -> Collections.singleton(indexService).iterator());
        when(indexService.iterator()).thenAnswer(unused -> shards.iterator());
        when(indexService.index()).thenReturn(index);

        // real one, which has a logger defined
        final IndicesService indicesService = getIndicesService();

        final Map<Index, List<IndexShardStats>> indexStats = IndicesService.statsByShard(mockIndicesService, CommonStatsFlags.ALL);

        assertThat(indexStats.isEmpty(), equalTo(false));
        assertThat("index not defined", indexStats.containsKey(index), equalTo(true));
        assertThat("unexpected shard stats", indexStats.get(index), equalTo(shardStats));
    }

    public void testGetEngineFactory() throws IOException {
        final IndicesService indicesService = getIndicesService();

        final Boolean[] values = new Boolean[] { true, false, null };
        for (final Boolean value : values) {
            final String indexName = "foo-" + value;
            final Index index = new Index(indexName, UUIDs.randomBase64UUID());
            final Settings.Builder builder = Settings.builder()
                .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
                .put(SETTING_INDEX_UUID, index.getUUID());
            if (value != null) {
                builder.put(FooEnginePlugin.FOO_INDEX_SETTING.getKey(), value);
            }

            final IndexMetadata indexMetadata = new IndexMetadata.Builder(index.getName()).settings(builder.build())
                .numberOfShards(1)
                .numberOfReplicas(0)
                .build();
            final IndexService indexService = indicesService.createIndex(indexMetadata, Collections.emptyList(), false);
            if (value != null && value) {
                assertThat(indexService.getEngineFactory(), instanceOf(FooEnginePlugin.FooEngineFactory.class));
            } else {
                assertThat(indexService.getEngineFactory(), instanceOf(InternalEngineFactory.class));
            }
        }
    }

    public void testConflictingEngineFactories() {
        final String indexName = "foobar";
        final Index index = new Index(indexName, UUIDs.randomBase64UUID());
        final Settings settings = Settings.builder()
            .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
            .put(SETTING_INDEX_UUID, index.getUUID())
            .put(FooEnginePlugin.FOO_INDEX_SETTING.getKey(), true)
            .put(BarEnginePlugin.BAR_INDEX_SETTING.getKey(), true)
            .build();
        final IndexMetadata indexMetadata = new IndexMetadata.Builder(index.getName()).settings(settings)
            .numberOfShards(1)
            .numberOfReplicas(0)
            .build();

        final IndicesService indicesService = getIndicesService();
        final IllegalStateException e = expectThrows(
            IllegalStateException.class,
            () -> indicesService.createIndex(indexMetadata, Collections.emptyList(), false)
        );
        final String pattern =
            ".*multiple engine factories provided for \\[foobar/.*\\]: \\[.*FooEngineFactory\\],\\[.*BarEngineFactory\\].*";
        assertThat(e, hasToString(matchesRegex(pattern)));
    }

    public void testBuildAliasFilter() {
        var indicesService = getIndicesService();
        final ProjectId projectId = randomProjectIdOrDefault();
        final ProjectMetadata.Builder projBuilder = ProjectMetadata.builder(projectId)
            .put(
                indexBuilder("test-0").state(IndexMetadata.State.OPEN)
                    .putAlias(AliasMetadata.builder("test-alias-0").filter(Strings.toString(QueryBuilders.termQuery("foo", "bar"))))
                    .putAlias(AliasMetadata.builder("test-alias-1").filter(Strings.toString(QueryBuilders.termQuery("foo", "baz"))))
                    .putAlias(AliasMetadata.builder("test-alias-non-filtering"))
            )
            .put(
                indexBuilder("test-1").state(IndexMetadata.State.OPEN)
                    .putAlias(AliasMetadata.builder("test-alias-0").filter(Strings.toString(QueryBuilders.termQuery("foo", "bar"))))
                    .putAlias(AliasMetadata.builder("test-alias-1").filter(Strings.toString(QueryBuilders.termQuery("foo", "bax"))))
                    .putAlias(AliasMetadata.builder("test-alias-non-filtering"))
            );
        final ClusterState clusterState = ClusterState.builder(new ClusterName("_name")).putProjectMetadata(projBuilder).build();
        final ProjectState projectState = clusterState.projectState(projectId);
        {
            AliasFilter result = indicesService.buildAliasFilter(projectState, "test-0", resolvedExpressions("test-alias-0"));
            assertThat(result.getAliases(), arrayContainingInAnyOrder("test-alias-0"));
            assertThat(result.getQueryBuilder(), equalTo(QueryBuilders.termQuery("foo", "bar")));
        }
        {
            AliasFilter result = indicesService.buildAliasFilter(projectState, "test-1", resolvedExpressions("test-alias-0"));
            assertThat(result.getAliases(), arrayContainingInAnyOrder("test-alias-0"));
            assertThat(result.getQueryBuilder(), equalTo(QueryBuilders.termQuery("foo", "bar")));
        }
        {
            AliasFilter result = indicesService.buildAliasFilter(projectState, "test-0", resolvedExpressions("test-alias-1"));
            assertThat(result.getAliases(), arrayContainingInAnyOrder("test-alias-1"));
            assertThat(result.getQueryBuilder(), equalTo(QueryBuilders.termQuery("foo", "baz")));
        }
        {
            AliasFilter result = indicesService.buildAliasFilter(projectState, "test-1", resolvedExpressions("test-alias-1"));
            assertThat(result.getAliases(), arrayContainingInAnyOrder("test-alias-1"));
            assertThat(result.getQueryBuilder(), equalTo(QueryBuilders.termQuery("foo", "bax")));
        }
        {
            AliasFilter result = indicesService.buildAliasFilter(
                projectState,
                "test-0",
                resolvedExpressions("test-alias-0", "test-alias-1")
            );
            assertThat(result.getAliases(), arrayContainingInAnyOrder("test-alias-0", "test-alias-1"));
            BoolQueryBuilder filter = (BoolQueryBuilder) result.getQueryBuilder();
            assertThat(filter.filter(), empty());
            assertThat(filter.must(), empty());
            assertThat(filter.mustNot(), empty());
            assertThat(filter.should(), containsInAnyOrder(QueryBuilders.termQuery("foo", "baz"), QueryBuilders.termQuery("foo", "bar")));
        }
        {
            AliasFilter result = indicesService.buildAliasFilter(
                projectState,
                "test-1",
                resolvedExpressions("test-alias-0", "test-alias-1")
            );
            assertThat(result.getAliases(), arrayContainingInAnyOrder("test-alias-0", "test-alias-1"));
            BoolQueryBuilder filter = (BoolQueryBuilder) result.getQueryBuilder();
            assertThat(filter.filter(), empty());
            assertThat(filter.must(), empty());
            assertThat(filter.mustNot(), empty());
            assertThat(filter.should(), containsInAnyOrder(QueryBuilders.termQuery("foo", "bax"), QueryBuilders.termQuery("foo", "bar")));
        }
        {
            AliasFilter result = indicesService.buildAliasFilter(
                projectState,
                "test-0",
                resolvedExpressions("test-alias-0", "test-alias-1", "test-alias-non-filtering")
            );
            assertThat(result.getAliases(), emptyArray());
            assertThat(result.getQueryBuilder(), nullValue());
        }
        {
            AliasFilter result = indicesService.buildAliasFilter(
                projectState,
                "test-1",
                resolvedExpressions("test-alias-0", "test-alias-1", "test-alias-non-filtering")
            );
            assertThat(result.getAliases(), emptyArray());
            assertThat(result.getQueryBuilder(), nullValue());
        }
    }

    public void testBuildAliasFilterDataStreamAliases() {
        var indicesService = getIndicesService();

        final String dataStreamName1 = "logs-foobar";
        final String dataStreamName2 = "logs-foobaz";
        IndexMetadata backingIndex1 = createBackingIndex(dataStreamName1, 1).build();
        IndexMetadata backingIndex2 = createBackingIndex(dataStreamName2, 1).build();
        final ProjectId projectId = randomProjectIdOrDefault();
        final ProjectMetadata.Builder projBuilder = ProjectMetadata.builder(projectId)
            .put(backingIndex1, false)
            .put(backingIndex2, false)
            .put(DataStreamTestHelper.newInstance(dataStreamName1, List.of(backingIndex1.getIndex())))
            .put(DataStreamTestHelper.newInstance(dataStreamName2, List.of(backingIndex2.getIndex())));
        projBuilder.put("logs_foo", dataStreamName1, null, Strings.toString(QueryBuilders.termQuery("foo", "bar")));
        projBuilder.put("logs_foo", dataStreamName2, null, Strings.toString(QueryBuilders.termQuery("foo", "baz")));
        projBuilder.put("logs", dataStreamName1, null, Strings.toString(QueryBuilders.termQuery("foo", "baz")));
        projBuilder.put("logs", dataStreamName2, null, Strings.toString(QueryBuilders.termQuery("foo", "bax")));
        projBuilder.put("logs_bar", dataStreamName1, null, null);
        ClusterState clusterState = ClusterState.builder(new ClusterName("_name")).putProjectMetadata(projBuilder).build();
        ProjectState projectState = clusterState.projectState(projectId);
        {
            String index = backingIndex1.getIndex().getName();
            AliasFilter result = indicesService.buildAliasFilter(projectState, index, resolvedExpressions("logs_foo"));
            assertThat(result.getAliases(), arrayContainingInAnyOrder("logs_foo"));
            assertThat(result.getQueryBuilder(), equalTo(QueryBuilders.termQuery("foo", "bar")));
        }
        {
            String index = backingIndex2.getIndex().getName();
            AliasFilter result = indicesService.buildAliasFilter(projectState, index, resolvedExpressions("logs_foo"));
            assertThat(result.getAliases(), arrayContainingInAnyOrder("logs_foo"));
            assertThat(result.getQueryBuilder(), equalTo(QueryBuilders.termQuery("foo", "baz")));
        }
        {
            String index = backingIndex1.getIndex().getName();
            AliasFilter result = indicesService.buildAliasFilter(projectState, index, resolvedExpressions("logs_foo", "logs"));
            assertThat(result.getAliases(), arrayContainingInAnyOrder("logs_foo", "logs"));
            BoolQueryBuilder filter = (BoolQueryBuilder) result.getQueryBuilder();
            assertThat(filter.filter(), empty());
            assertThat(filter.must(), empty());
            assertThat(filter.mustNot(), empty());
            assertThat(filter.should(), containsInAnyOrder(QueryBuilders.termQuery("foo", "baz"), QueryBuilders.termQuery("foo", "bar")));
        }
        {
            String index = backingIndex2.getIndex().getName();
            AliasFilter result = indicesService.buildAliasFilter(projectState, index, resolvedExpressions("logs_foo", "logs"));
            assertThat(result.getAliases(), arrayContainingInAnyOrder("logs_foo", "logs"));
            BoolQueryBuilder filter = (BoolQueryBuilder) result.getQueryBuilder();
            assertThat(filter.filter(), empty());
            assertThat(filter.must(), empty());
            assertThat(filter.mustNot(), empty());
            assertThat(filter.should(), containsInAnyOrder(QueryBuilders.termQuery("foo", "baz"), QueryBuilders.termQuery("foo", "bax")));
        }
        {
            // querying an unfiltered and a filtered alias for the same data stream should drop the filters
            String index = backingIndex1.getIndex().getName();
            AliasFilter result = indicesService.buildAliasFilter(projectState, index, resolvedExpressions("logs_foo", "logs", "logs_bar"));
            assertThat(result, is(AliasFilter.EMPTY));
        }
        {
            // similarly, querying the data stream name and a filtered alias should drop the filter
            String index = backingIndex1.getIndex().getName();
            AliasFilter result = indicesService.buildAliasFilter(projectState, index, resolvedExpressions("logs", dataStreamName1));
            assertThat(result, is(AliasFilter.EMPTY));
        }
    }

    public void testLoadLoggingFieldsProvider() {
        TestActionActionLoggingFieldsProvider.setFields(Map.of("key1", "value1"));
        TestAnotherActionActionLoggingFieldsProvider.setFields(Map.of("key2", "value2"));

        var indicesService = getIndicesService();
        ActionLoggingFieldsProvider fieldProvider = indicesService.loggingFieldsProvider;
        ActionLoggingFields fields = fieldProvider.create(new ActionLoggingFieldsContext());

        // The map of fields from the two providers are merged to a single map of fields
        assertEquals(Map.of("key1", "value1", "key2", "value2"), fields.logFields());

        TestActionActionLoggingFieldsProvider.setFields(Map.of("key1", "value1"));
        TestAnotherActionActionLoggingFieldsProvider.setFields(Map.of("key1", "value2"));

        // There is an overlap of field names, since this isn't deterministic and probably a
        // programming error (two providers provide the same field) throw an exception
        assertThrows(IllegalStateException.class, fields::logFields);

        TestActionActionLoggingFieldsProvider.setFields(Map.of("key1", "value1"));
        TestAnotherActionActionLoggingFieldsProvider.setFields(Map.of());

        // One provider has no fields
        assertEquals(Map.of("key1", "value1"), fields.logFields());

        TestActionActionLoggingFieldsProvider.setFields(Map.of());
        TestAnotherActionActionLoggingFieldsProvider.setFields(Map.of());

        // Both providers have no fields
        assertEquals(Map.of(), fields.logFields());
    }

    public void testWithTempIndexServiceHandlesExistingIndex() throws Exception {
        // This test makes sure that we can run withTempIndexService even if the index already exists
        IndicesService indicesService = getIndicesService();
        IndexMetadata indexMetadata = new IndexMetadata.Builder("test").settings(
            indexSettings(randomIntBetween(1, 5), randomIntBetween(0, 5)).put("index.version.created", IndexVersions.V_8_10_0)
                .put(SETTING_INDEX_UUID, randomUUID())
        ).build();
        IndexService createdIndexService = indicesService.createIndex(indexMetadata, List.of(), true);
        indicesService.withTempIndexService(indexMetadata, indexService -> {
            assertNotEquals(createdIndexService, indexService);
            assertEquals(createdIndexService.index(), indexService.index());
            return null;
        });
    }

    /**
     * Tests that the mapper service created for validation reuses the existing document mapper from the index service (if present).
     */
    public void testMapperServiceForValidationReusesExistingDocumentMapper() throws IOException {
        IndicesService indicesService = getIndicesService();

        IndexMetadata initialIndexMetadata = IndexMetadata.builder("test")
            .settings(indexSettings(IndexVersion.current(), randomUUID(), 1, 0))
            .build();
        IndexService indexService = indicesService.createIndex(initialIndexMetadata, List.of(), randomBoolean());

        IndexMetadata newIndexMetadata = IndexMetadata.builder(initialIndexMetadata)
            .mappingVersion(initialIndexMetadata.getMappingVersion() + 1)
            .putMapping("""
                {
                  "_doc":{
                    "properties": {
                      "@timestamp": {
                        "type": "date"
                      }
                    }
                  }
                }""")
            .build();
        indexService.updateMapping(initialIndexMetadata, newIndexMetadata);

        assertNotNull(indexService.mapperService());
        DocumentMapper existingDocumentMapper = indexService.mapperService().documentMapper();
        assertNotNull(existingDocumentMapper);
        // Create the mapper service with the same index metadata that we used to update the mapping to ensure the document mapper is reused
        DocumentMapper temporaryDocumentMapper = indicesService.createIndexMapperServiceForValidation(newIndexMetadata).documentMapper();
        assertNotNull(temporaryDocumentMapper);
        assertSame(existingDocumentMapper, temporaryDocumentMapper);
    }

    /**
     * Tests that we only reuse the existing document mapper from the index service if the mapping is unchanged.
     */
    public void testMapperServiceForValidationChecksMapping() throws IOException {
        IndicesService indicesService = getIndicesService();

        IndexMetadata initialIndexMetadata = IndexMetadata.builder("test")
            .settings(indexSettings(IndexVersion.current(), randomUUID(), 1, 0))
            .build();
        IndexService indexService = indicesService.createIndex(initialIndexMetadata, List.of(), randomBoolean());

        IndexMetadata newIndexMetadata = IndexMetadata.builder(initialIndexMetadata)
            .mappingVersion(initialIndexMetadata.getMappingVersion() + 1)
            .putMapping("""
                {
                  "_doc":{
                    "properties": {
                      "@timestamp": {
                        "type": "date"
                      }
                    }
                  }
                }""")
            .build();
        indexService.updateMapping(initialIndexMetadata, newIndexMetadata);

        assertNotNull(indexService.mapperService());
        DocumentMapper existingDocumentMapper = indexService.mapperService().documentMapper();
        assertNotNull(existingDocumentMapper);
        // Create the mapper service with the initial index metadata to ensure the document mapper is NOT reused as the mapping is different
        DocumentMapper temporaryDocumentMapper = indicesService.createIndexMapperServiceForValidation(initialIndexMetadata)
            .documentMapper();
        assertNull(temporaryDocumentMapper);
    }

    /**
     * Tests that deprecations warnings do not leak when the mapping is updated
     */
    public void testDeprecationsWarningsDoNotEscape() throws IOException {
        IndicesService indicesService = getIndicesService();
        IndexMetadata initialIndexMetadata = IndexMetadata.builder("test")
            .settings(indexSettings(IndexVersion.current(), randomUUID(), 1, 0))
            .build();
        IndexService indexService = indicesService.createIndex(initialIndexMetadata, List.of(), randomBoolean());

        IndexMetadata newIndexMetadata = IndexMetadata.builder(initialIndexMetadata)
            .mappingVersion(initialIndexMetadata.getMappingVersion() + 1)
            .putMapping("""
                {
                  "_doc":{
                    "properties": {
                      "my-field": {
                        "type": "deprecated-param-mapper",
                        "deprecated_field": "someValue"
                      }
                    }
                  }
                }""")
            .build();
        indexService.updateMapping(initialIndexMetadata, newIndexMetadata);
        // This test sets two thread contexts to the HeaderWarning class, the thread context of the ESTestCase and the
        // thread pool one, consequently the deprecation warning is added to both. The production code will only have
        // the thread pool context, so we test the isolation of this context only.
        final List<String> warnings = indexService.getThreadPool().getThreadContext().getResponseHeaders().get("Warning");
        if (warnings != null) {
            assertThat(
                warnings,
                not(contains(containsString("Parameter [deprecated_field] is deprecated and will be removed in a future version")))
            );
        }
        // For the test's thread context we just handle the expected warning.
        assertWarnings("Parameter [deprecated_field] is deprecated and will be removed in a future version");
    }

    /**
     * Verifies that {@link IndicesService#createShard} grabs a store reference, kept until the recovery
     * listener completes.
     */
    public void testStartRecoveryGrabsRefOnStore() throws Exception {
        final var recovering = new CountDownLatch(1);
        final var proceedRecovering = new CountDownLatch(1);
        final IndexEventListener indexListener = new IndexEventListener() {
            @Override
            public void beforeIndexShardRecovery(IndexShard indexShard, IndexSettings indexSettings, ActionListener<Void> listener) {
                recovering.countDown();
                safeAwait(proceedRecovering);
                listener.onResponse(null);
            }
        };
        TestPlugin.addIndexEventListener(indexListener);
        try {
            final String indexName = randomIndexName();
            assertAcked(
                indicesAdmin().prepareCreate(indexName).setSettings(indexSettings(1, 0)).setWaitForActiveShards(ActiveShardCount.NONE)
            );
            safeAwait(recovering);

            final IndexShard shard = getIndicesService().indexServiceSafe(resolveIndex(indexName)).getShard(0);
            assertThat(shard.state(), equalTo(IndexShardState.RECOVERING));

            // Delete cannot finish while recovery holds the store ref, so do not wait on the delete
            // until after we unblock recovery.
            final var deleteFuture = indicesAdmin().prepareDelete(indexName).execute();
            assertBusy(() -> {
                assertTrue(shard.store().isClosing());
                assertTrue("recovery must retain a store ref until the recovery listener completes", shard.store().hasReferences());
            });
            proceedRecovering.countDown();
            assertAcked(deleteFuture.actionGet());
        } finally {
            proceedRecovering.countDown();
            TestPlugin.removeIndexEventListener(indexListener);
        }
    }

    /**
     * Verifies the {@link IndicesService#createShard} fast path when the store is already closed before the
     * recovery task runs: {@code tryIncRef} fails, recovery aborts, and the listener must not {@code decRef}
     * a store reference that was never taken.
     */
    public void testTryIncRecoveryFastPath() throws Exception {
        updateClusterSettings(
            Settings.builder()
                .put(DataNodeRecoveryThrottlingSettings.INDICES_RECOVERY_MAX_CONCURRENT_INCOMING_RECOVERIES_SETTING.getKey(), 1)
                .build()
        );
        final String blockingIndex = randomIndexName();
        final String closedIndex = randomIndexName();

        final var blocked = new CountDownLatch(1);
        final var proceedBlocked = new CountDownLatch(1);
        final var blockingListener = new IndexEventListener() {
            @Override
            public void beforeIndexShardRecovery(IndexShard indexShard, IndexSettings indexSettings, ActionListener<Void> listener) {
                if (indexShard.shardId().getIndexName().equals(blockingIndex)) {
                    blocked.countDown();
                    safeAwait(proceedBlocked);
                }
                listener.onResponse(null);
            }
        };
        TestPlugin.addIndexEventListener(blockingListener);
        try {
            assertAcked(
                indicesAdmin().prepareCreate(blockingIndex).setSettings(indexSettings(1, 0)).setWaitForActiveShards(ActiveShardCount.NONE)
            );
            safeAwait(blocked);

            assertAcked(
                indicesAdmin().prepareCreate(closedIndex).setSettings(indexSettings(1, 0)).setWaitForActiveShards(ActiveShardCount.NONE)
            );
            final IndexService closedIndexService = getIndicesService().indexServiceSafe(resolveIndex(closedIndex));
            final IndexShard closedShard = closedIndexService.getShard(0);
            awaitRecoveryStats(closedShard, stats -> stats.currentFromStoreQueued() == 1);
            assertThat(closedShard.state(), equalTo(IndexShardState.CREATED));

            final var store = closedShard.store();
            final PlainActionFuture<Void> shardRemoved = new PlainActionFuture<>();
            closedIndexService.removeShard(
                0,
                "close before recovery starts",
                EsExecutors.DIRECT_EXECUTOR_SERVICE,
                () -> shardRemoved.onResponse(null)
            );
            shardRemoved.actionGet();
            assertThat(closedShard.state(), equalTo(IndexShardState.CLOSED));
            assertFalse(store.hasReferences());

            // Free the blocked recovery's slot so the queued task runs against the closed store.
            proceedBlocked.countDown();

            // releaseStoreRefIfHeld must not decRef (would assert invalid decRef).
            awaitRecoveryStats(closedShard, RecoveryStats::noCurrentRecoveries);
        } finally {
            proceedBlocked.countDown();
            TestPlugin.removeIndexEventListener(blockingListener);
            assertAcked(indicesAdmin().prepareDelete(blockingIndex, closedIndex));
            updateClusterSettings(
                Settings.builder()
                    .putNull(DataNodeRecoveryThrottlingSettings.INDICES_RECOVERY_MAX_CONCURRENT_INCOMING_RECOVERIES_SETTING.getKey())
                    .build()
            );
        }
    }

    /**
     * Waits until {@code predicate} is satisfied for {@code shard}'s recovery stats, re-checking on every
     * recovery scheduling event (same idea as {@code awaitRecoveryCountStats} in integ tests).
     */
    private void awaitRecoveryStats(IndexShard shard, Predicate<RecoveryStats> predicate) {
        final var conditionLatch = new CountDownLatch(1);
        final var success = new AtomicBoolean();
        final var schedulingListeners = getInstanceFromNode(CompositeRecoverySchedulingListener.class);
        final var listener = new TestRecoverySchedulingListener() {
            @Override
            public void onRecoverySchedulingChange() {
                if (success.get()) {
                    return;
                }
                if (predicate.test(shard.recoveryStats())) {
                    conditionLatch.countDown();
                    success.set(true);
                }
            }
        };
        schedulingListeners.addListener(listener);
        try {
            listener.onRecoverySchedulingChange();
            safeAwait(conditionLatch);
        } finally {
            schedulingListeners.removeListener(listener);
        }
    }

    private Set<ResolvedExpression> resolvedExpressions(String... expressions) {
        return Arrays.stream(expressions).map(ResolvedExpression::new).collect(Collectors.toSet());
    }

    private IndexRemovalReason randomReason() {
        return randomFrom(IndexRemovalReason.values());
    }

    /** A closed index has no mapper service and so no analyzers; the leak check must skip it. */
    public void testLeakedAnalyzerReferencesSkipsClosedIndex() throws Exception {
        createIndex("test");
        assertAcked(indicesAdmin().prepareClose("test"));
        ensureGreen("test");
        assertNull(getIndicesService().indexServiceSafe(resolveIndex("test")).mapperService());
        assertNoLeakedAnalyzerReferences();
    }

    /** A validation {@link MapperService} counts as a leak until it is closed. */
    public void testLeakedAnalyzerReferencesCountsUnclosedMapperService() throws Exception {
        assumeTrue("references are only held when analyzers are shared", AnalysisRegistry.SHARED_ANALYZERS_FEATURE_FLAG.isEnabled());
        IndicesService indicesService = getIndicesService();
        IndexService indexService = createIndex("test");
        assertNoLeakedAnalyzerReferences();
        MapperService mapperService = indicesService.createIndexMapperServiceForValidation(indexService.getMetadata());
        try {
            assertBusy(() -> assertThat(indicesService.leakedAnalyzerReferences().orElse(0), greaterThan(0L)));
        } finally {
            mapperService.close();
        }
        assertNoLeakedAnalyzerReferences();
    }
}
