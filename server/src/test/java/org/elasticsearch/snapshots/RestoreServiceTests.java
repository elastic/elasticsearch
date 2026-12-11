/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.snapshots;

import org.apache.lucene.index.CorruptIndexException;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.admin.cluster.snapshots.restore.RestoreSnapshotRequest;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.cluster.ClusterName;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.RestoreInProgress;
import org.elasticsearch.cluster.TestShardRoutingRoleStrategies;
import org.elasticsearch.cluster.metadata.DataStream;
import org.elasticsearch.cluster.metadata.DataStreamAlias;
import org.elasticsearch.cluster.metadata.DataStreamTestHelper;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.IndexMetadataVerifier;
import org.elasticsearch.cluster.metadata.IndexReshardingMetadata;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.metadata.MetadataCreateIndexService;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.metadata.RepositoryMetadata;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.routing.IndexRoutingTable;
import org.elasticsearch.cluster.routing.RecoverySource;
import org.elasticsearch.cluster.routing.RecoverySource.SnapshotRecoverySource;
import org.elasticsearch.cluster.routing.RoutingTable;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.routing.ShardRoutingState;
import org.elasticsearch.cluster.routing.TestShardRouting;
import org.elasticsearch.cluster.routing.UnassignedInfo;
import org.elasticsearch.cluster.routing.allocation.AllocationService;
import org.elasticsearch.cluster.routing.allocation.decider.MaxRetryAllocationDecider;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.UUIDs;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.SecureString;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.Maps;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.iterable.Iterables;
import org.elasticsearch.core.Assertions;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.features.FeatureService;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.indices.EmptySystemIndices;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.indices.ShardLimitValidator;
import org.elasticsearch.indices.SystemIndexDescriptorUtils;
import org.elasticsearch.indices.SystemIndices;
import org.elasticsearch.indices.recovery.RecoveryFeatures;
import org.elasticsearch.plugins.internal.RestoreProjectCustomUpdater;
import org.elasticsearch.repositories.IndexId;
import org.elasticsearch.repositories.RepositoriesService;
import org.elasticsearch.repositories.Repository;
import org.elasticsearch.repositories.RepositoryData;
import org.elasticsearch.repositories.blobstore.BlobStoreRepository;
import org.elasticsearch.reservedstate.service.FileSettingsService;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.telemetry.InstrumentType;
import org.elasticsearch.telemetry.Measurement;
import org.elasticsearch.telemetry.RecordingMeterRegistry;
import org.elasticsearch.test.ClusterServiceUtils;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.TestProjectCustomMetadata;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;

import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiFunction;
import java.util.stream.Stream;

import static org.elasticsearch.core.Strings.format;
import static org.hamcrest.Matchers.anEmptyMap;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.endsWith;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.sameInstance;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

public class RestoreServiceTests extends ESTestCase {

    /**
     * Test that {@link RestoreService#warnIfIndexTemplateMissing(Map, Set, SnapshotInfo)} does not warn for system
     * datastreams.
     */
    public void testWarnIfIndexTemplateMissingSkipsSystemDataStreams() throws Exception {
        String dataStreamName = ".test-system-data-stream";
        String backingIndexName = DataStream.getDefaultBackingIndexName(dataStreamName, 1);
        List<Index> indices = List.of(new Index(backingIndexName, randomUUID()));

        var dataStream = DataStream.builder(dataStreamName, indices).setSystem(true).setHidden(true).build();
        var dataStreamsToRestore = Map.of(dataStreamName, dataStream);
        var templatePatterns = Set.of("matches_none");
        var snapshotInfo = createSnapshotInfo(
            new Snapshot(randomProjectIdOrDefault(), "repository", new SnapshotId("name", "uuid")),
            Boolean.FALSE
        );

        RestoreService.warnIfIndexTemplateMissing(dataStreamsToRestore, templatePatterns, snapshotInfo);

        ensureNoWarnings();
    }

    /**
     * Test that {@link RestoreService#warnIfIndexTemplateMissing(Map, Set, SnapshotInfo)} warns for non-system datastreams.
     */
    public void testWarnIfIndexTemplateMissing() throws Exception {
        String dataStreamName = ".test-system-data-stream";
        String backingIndexName = DataStream.getDefaultBackingIndexName(dataStreamName, 1);
        List<Index> indices = List.of(new Index(backingIndexName, randomUUID()));

        var dataStream = DataStream.builder(dataStreamName, indices).build();
        var dataStreamsToRestore = Map.of(dataStreamName, dataStream);
        var templatePatterns = Set.of("matches_none");
        var snapshotInfo = createSnapshotInfo(
            new Snapshot(randomProjectIdOrDefault(), "repository", new SnapshotId("name", "uuid")),
            Boolean.FALSE
        );

        RestoreService.warnIfIndexTemplateMissing(dataStreamsToRestore, templatePatterns, snapshotInfo);

        assertWarnings(
            format(
                "Snapshot [%s] contains data stream [%s] but custer does not have a matching index template. This will cause"
                    + " rollover to fail until a matching index template is created",
                snapshotInfo.snapshot(),
                dataStreamName
            )
        );
    }

    public void testKeepAliasesOfReplacedDataStreams() {
        final ProjectMetadata withoutAliases = DataStreamTestHelper.getProjectWithDataStreams(
            List.of(Tuple.tuple("replaced", 1), Tuple.tuple("other", 1)),
            List.of()
        );
        final ProjectMetadata.Builder beforeBuilder = ProjectMetadata.builder(withoutAliases);
        beforeBuilder.put("shared-alias", "replaced", true, "{\"term\":{\"field\":\"value\"}}");
        beforeBuilder.put("shared-alias", "other", false, null);
        beforeBuilder.put("alias-of-other", "other", true, null);
        final ProjectMetadata before = beforeBuilder.build();
        // what the restore has when it runs: the data streams are there, and none is in an alias
        final ProjectMetadata.Builder restored = ProjectMetadata.builder(withoutAliases);

        RestoreService.keepAliasesOfReplacedDataStreams(before, List.of(restoreTarget(withoutAliases, "replaced")), restored);

        final Map<String, DataStreamAlias> aliases = restored.build().dataStreamAliases();
        assertThat("only the aliases that the replaced data stream was in", aliases.keySet(), contains("shared-alias"));
        final DataStreamAlias alias = aliases.get("shared-alias");
        assertThat("not the other data streams of the alias", alias.getDataStreams(), contains("replaced"));
        assertEquals("replaced", alias.getWriteDataStream());
        assertEquals(before.dataStreamAliases().get("shared-alias").getFilter("replaced").string(), alias.getFilter("replaced").string());
    }

    public void testKeepAliasesOfReplacedDataStreamsWithoutFilterOrWriteFlag() {
        final ProjectMetadata withoutAliases = DataStreamTestHelper.getProjectWithDataStreams(
            List.of(Tuple.tuple("replaced", 1), Tuple.tuple("other", 1)),
            List.of()
        );
        final ProjectMetadata.Builder beforeBuilder = ProjectMetadata.builder(withoutAliases);
        beforeBuilder.put("alias", "replaced", false, null);
        beforeBuilder.put("alias", "other", true, null);
        final ProjectMetadata.Builder restored = ProjectMetadata.builder(withoutAliases);

        RestoreService.keepAliasesOfReplacedDataStreams(
            beforeBuilder.build(),
            List.of(restoreTarget(withoutAliases, "replaced")),
            restored
        );

        final DataStreamAlias alias = restored.build().dataStreamAliases().get("alias");
        assertThat(alias.getDataStreams(), contains("replaced"));
        assertNull(alias.getWriteDataStream());
        assertNull(alias.getFilter("replaced"));
    }

    public void testKeepAliasesOfReplacedDataStreamsDoesNothingWithoutReplacedDataStreams() {
        final ProjectMetadata withoutAliases = DataStreamTestHelper.getProjectWithDataStreams(
            List.of(Tuple.tuple("data-stream", 1)),
            List.of()
        );
        final ProjectMetadata.Builder beforeBuilder = ProjectMetadata.builder(withoutAliases);
        beforeBuilder.put("alias", "data-stream", true, null);
        final ProjectMetadata.Builder restored = ProjectMetadata.builder(withoutAliases);

        RestoreService.keepAliasesOfReplacedDataStreams(beforeBuilder.build(), List.of(), restored);

        assertThat(restored.build().dataStreamAliases().keySet(), empty());
    }

    /** A restore of the data stream over the one of the same name, which has the same backing indices here. */
    private static RestoreService.DataStreamRestoreTarget restoreTarget(ProjectMetadata project, String dataStreamName) {
        final DataStream dataStream = project.dataStreams().get(dataStreamName);
        final Map<String, RestoreService.DataStreamRestoreTarget.SnapshotIndex> snapshotIndices = new HashMap<>();
        for (Index index : Stream.concat(dataStream.getIndices().stream(), dataStream.getFailureIndices().stream()).toList()) {
            snapshotIndices.put(
                index.getName(),
                new RestoreService.DataStreamRestoreTarget.SnapshotIndex(new IndexId(index.getName(), randomUUID()), project.index(index))
            );
        }
        return new RestoreService.DataStreamRestoreTarget(dataStream, dataStream, snapshotIndices);
    }

    public void testUpdateDataStream() {
        long now = System.currentTimeMillis();
        String dataStreamName = "data-stream-1";
        String backingIndexName = DataStream.getDefaultBackingIndexName(dataStreamName, 1);
        List<Index> indices = List.of(new Index(backingIndexName, randomUUID()));
        String failureIndexName = DataStream.getDefaultFailureStoreName(dataStreamName, 1, now);
        List<Index> failureIndices = List.of(new Index(failureIndexName, randomUUID()));

        DataStream dataStream = DataStreamTestHelper.newInstance(dataStreamName, indices, failureIndices);

        ProjectMetadata.Builder metadata = mock(ProjectMetadata.Builder.class);

        IndexMetadata backingIndexMetadata = mock(IndexMetadata.class);
        when(metadata.get(eq(backingIndexName))).thenReturn(backingIndexMetadata);
        Index updatedBackingIndex = new Index(backingIndexName, randomUUID());
        when(backingIndexMetadata.getIndex()).thenReturn(updatedBackingIndex);

        IndexMetadata failureIndexMetadata = mock(IndexMetadata.class);
        when(metadata.get(eq(failureIndexName))).thenReturn(failureIndexMetadata);
        Index updatedFailureIndex = new Index(failureIndexName, randomUUID());
        when(failureIndexMetadata.getIndex()).thenReturn(updatedFailureIndex);

        RestoreSnapshotRequest request = new RestoreSnapshotRequest(TEST_REQUEST_TIMEOUT);

        DataStream updateDataStream = RestoreService.updateDataStream(dataStream, metadata, request);

        assertEquals(dataStreamName, updateDataStream.getName());
        assertEquals(List.of(updatedBackingIndex), updateDataStream.getIndices());
        assertEquals(List.of(updatedFailureIndex), updateDataStream.getFailureIndices());
    }

    public void testUpdateDataStreamRename() {
        long now = System.currentTimeMillis();
        String dataStreamName = "data-stream-1";
        String renamedDataStreamName = "data-stream-2";
        String backingIndexName = DataStream.getDefaultBackingIndexName(dataStreamName, 1);
        String renamedBackingIndexName = DataStream.getDefaultBackingIndexName(renamedDataStreamName, 1);
        List<Index> indices = List.of(new Index(backingIndexName, randomUUID()));

        String failureIndexName = DataStream.getDefaultFailureStoreName(dataStreamName, 1, now);
        String renamedFailureIndexName = DataStream.getDefaultFailureStoreName(renamedDataStreamName, 1, now);
        List<Index> failureIndices = List.of(new Index(failureIndexName, randomUUID()));

        DataStream dataStream = DataStreamTestHelper.newInstance(dataStreamName, indices, failureIndices);

        ProjectMetadata.Builder metadata = mock(ProjectMetadata.Builder.class);

        IndexMetadata backingIndexMetadata = mock(IndexMetadata.class);
        when(metadata.get(eq(renamedBackingIndexName))).thenReturn(backingIndexMetadata);
        Index renamedBackingIndex = new Index(renamedBackingIndexName, randomUUID());
        when(backingIndexMetadata.getIndex()).thenReturn(renamedBackingIndex);

        IndexMetadata failureIndexMetadata = mock(IndexMetadata.class);
        when(metadata.get(eq(renamedFailureIndexName))).thenReturn(failureIndexMetadata);
        Index renamedFailureIndex = new Index(renamedFailureIndexName, randomUUID());
        when(failureIndexMetadata.getIndex()).thenReturn(renamedFailureIndex);

        RestoreSnapshotRequest request = new RestoreSnapshotRequest(TEST_REQUEST_TIMEOUT).renamePattern("data-stream-1")
            .renameReplacement("data-stream-2");

        DataStream renamedDataStream = RestoreService.updateDataStream(dataStream, metadata, request);

        assertEquals(renamedDataStreamName, renamedDataStream.getName());
        assertEquals(List.of(renamedBackingIndex), renamedDataStream.getIndices());
        assertEquals(List.of(renamedFailureIndex), renamedDataStream.getFailureIndices());
    }

    public void testRestoreDataStreamMatchingSystemIndexPatternFails() {
        List<DataStream> dataStreams = Stream.of(".my-system-idx-a", ".my-system-idx-b", "data-stream-1")
            .map(name -> DataStreamTestHelper.newInstance(name, List.of(new Index(DataStream.getDefaultBackingIndexName(name, 1), "uuid"))))
            .toList();
        Snapshot snapshot = new Snapshot(randomProjectIdOrDefault(), "repository", new SnapshotId("name", "uuid"));

        SnapshotRestoreException e = expectThrows(
            SnapshotRestoreException.class,
            () -> RestoreService.ensureNoDataStreamMatchesSystemIndexPattern(
                dataStreams,
                new RestoreSnapshotRequest(TEST_REQUEST_TIMEOUT),
                systemIndicesWithPattern(".my-system-idx*"),
                snapshot
            )
        );
        assertThat(
            e.getMessage(),
            containsString(
                "cannot restore data streams matching system index patterns: [.my-system-idx-a] matches [.my-system-idx*], "
                    + "[.my-system-idx-b] matches [.my-system-idx*]; rename or exclude them"
            )
        );
    }

    public void testRenameDataStreamIntoSystemIndexPatternFails() {
        DataStream dataStream = DataStreamTestHelper.newInstance(
            "data-stream-1",
            List.of(new Index(DataStream.getDefaultBackingIndexName("data-stream-1", 1), randomUUID()))
        );
        Snapshot snapshot = new Snapshot(randomProjectIdOrDefault(), "repository", new SnapshotId("name", "uuid"));
        RestoreSnapshotRequest request = new RestoreSnapshotRequest(TEST_REQUEST_TIMEOUT).renamePattern("data-stream-1")
            .renameReplacement(".my-system-idx-ds");

        SnapshotRestoreException e = expectThrows(
            SnapshotRestoreException.class,
            () -> RestoreService.ensureNoDataStreamMatchesSystemIndexPattern(
                List.of(dataStream),
                request,
                systemIndicesWithPattern(".my-system-idx*"),
                snapshot
            )
        );
        assertThat(e.getMessage(), containsString("[data-stream-1] as [.my-system-idx-ds] matches [.my-system-idx*]"));
    }

    private static SystemIndices systemIndicesWithPattern(String indexPattern) {
        return new SystemIndices(
            List.of(
                new SystemIndices.Feature(
                    "test-feature",
                    "a test feature",
                    List.of(SystemIndexDescriptorUtils.createUnmanaged(indexPattern, "test"))
                )
            )
        );
    }

    public void testPrefixNotChanged() {
        long now = System.currentTimeMillis();
        String dataStreamName = "ds-000001";
        String renamedDataStreamName = "ds2-000001";
        String backingIndexName = DataStream.getDefaultBackingIndexName(dataStreamName, 1);
        String renamedBackingIndexName = DataStream.getDefaultBackingIndexName(renamedDataStreamName, 1);
        List<Index> indices = Collections.singletonList(new Index(backingIndexName, randomUUID()));

        String failureIndexName = DataStream.getDefaultFailureStoreName(dataStreamName, 1, now);
        String renamedFailureIndexName = DataStream.getDefaultFailureStoreName(renamedDataStreamName, 1, now);
        List<Index> failureIndices = Collections.singletonList(new Index(failureIndexName, randomUUID()));

        DataStream dataStream = DataStreamTestHelper.newInstance(dataStreamName, indices, failureIndices);

        ProjectMetadata.Builder metadata = mock(ProjectMetadata.Builder.class);

        IndexMetadata indexMetadata = mock(IndexMetadata.class);
        when(metadata.get(eq(renamedBackingIndexName))).thenReturn(indexMetadata);
        Index renamedIndex = new Index(renamedBackingIndexName, randomUUID());
        when(indexMetadata.getIndex()).thenReturn(renamedIndex);

        IndexMetadata failureIndexMetadata = mock(IndexMetadata.class);
        when(metadata.get(eq(renamedFailureIndexName))).thenReturn(failureIndexMetadata);
        Index renamedFailureIndex = new Index(renamedFailureIndexName, randomUUID());
        when(failureIndexMetadata.getIndex()).thenReturn(renamedFailureIndex);

        RestoreSnapshotRequest request = new RestoreSnapshotRequest(TEST_REQUEST_TIMEOUT).renamePattern("ds-").renameReplacement("ds2-");

        DataStream renamedDataStream = RestoreService.updateDataStream(dataStream, metadata, request);

        assertEquals(renamedDataStreamName, renamedDataStream.getName());
        assertEquals(List.of(renamedIndex), renamedDataStream.getIndices());
        assertEquals(List.of(renamedFailureIndex), renamedDataStream.getFailureIndices());

        request = new RestoreSnapshotRequest(TEST_REQUEST_TIMEOUT).renamePattern("ds-000001").renameReplacement("ds2-000001");

        renamedDataStream = RestoreService.updateDataStream(dataStream, metadata, request);

        assertEquals(renamedDataStreamName, renamedDataStream.getName());
        assertEquals(List.of(renamedIndex), renamedDataStream.getIndices());
        assertEquals(List.of(renamedFailureIndex), renamedDataStream.getFailureIndices());
    }

    public void testRefreshRepositoryUuidsDoesNothingIfDisabled() {
        final RepositoriesService repositoriesService = mock(RepositoriesService.class);
        final AtomicBoolean called = new AtomicBoolean();
        RestoreService.refreshRepositoryUuids(
            false,
            randomProjectIdOrDefault(),
            repositoriesService,
            () -> assertTrue(called.compareAndSet(false, true)),
            EsExecutors.DIRECT_EXECUTOR_SERVICE
        );
        assertTrue(called.get());
        verifyNoMoreInteractions(repositoriesService);
    }

    public void testRefreshRepositoryUuidsRefreshesAsNeeded() {
        final int repositoryCount = between(1, 5);
        final Map<String, Repository> repositories = Maps.newMapWithExpectedSize(repositoryCount);
        final Set<String> pendingRefreshes = new HashSet<>();
        final List<Runnable> finalAssertions = new ArrayList<>();
        while (repositories.size() < repositoryCount) {
            final String repositoryName = randomAlphaOfLength(10);
            switch (between(1, 3)) {
                case 1 -> {
                    final Repository notBlobStoreRepo = mock(Repository.class);
                    repositories.put(repositoryName, notBlobStoreRepo);
                    finalAssertions.add(() -> verifyNoMoreInteractions(notBlobStoreRepo));
                }
                case 2 -> {
                    final Repository freshBlobStoreRepo = mock(BlobStoreRepository.class);
                    repositories.put(repositoryName, freshBlobStoreRepo);
                    when(freshBlobStoreRepo.getMetadata()).thenReturn(
                        new RepositoryMetadata(repositoryName, randomAlphaOfLength(3), Settings.EMPTY).withUuid(UUIDs.randomBase64UUID())
                    );
                    doThrow(new AssertionError("repo UUID already known")).when(freshBlobStoreRepo).getRepositoryData(any(), any());
                }
                case 3 -> {
                    final Repository staleBlobStoreRepo = mock(BlobStoreRepository.class);
                    repositories.put(repositoryName, staleBlobStoreRepo);
                    pendingRefreshes.add(repositoryName);
                    when(staleBlobStoreRepo.getMetadata()).thenReturn(
                        new RepositoryMetadata(repositoryName, randomAlphaOfLength(3), Settings.EMPTY)
                    );
                    doAnswer(invocationOnMock -> {
                        assertTrue(pendingRefreshes.remove(repositoryName));
                        final ActionListener<RepositoryData> repositoryDataListener = invocationOnMock.getArgument(1);
                        if (randomBoolean()) {
                            repositoryDataListener.onResponse(null);
                        } else {
                            repositoryDataListener.onFailure(new Exception("simulated"));
                        }
                        return null;
                    }).when(staleBlobStoreRepo).getRepositoryData(any(), any());
                }
            }
        }

        final ProjectId projectId = randomProjectIdOrDefault();
        final RepositoriesService repositoriesService = mock(RepositoriesService.class);
        when(repositoriesService.getProjectRepositories(eq(projectId))).thenReturn(repositories);
        final AtomicBoolean completed = new AtomicBoolean();
        RestoreService.refreshRepositoryUuids(
            true,
            projectId,
            repositoriesService,
            () -> assertTrue(completed.compareAndSet(false, true)),
            EsExecutors.DIRECT_EXECUTOR_SERVICE
        );
        assertTrue(completed.get());
        assertThat(pendingRefreshes, empty());
        finalAssertions.forEach(Runnable::run);
    }

    public void testNotAllowToRestoreGlobalStateFromSnapshotWithoutOne() {

        var request = new RestoreSnapshotRequest(TEST_REQUEST_TIMEOUT).includeGlobalState(true);
        var repository = new RepositoryMetadata("name", "type", Settings.EMPTY);
        final ProjectId projectId = randomProjectIdOrDefault();
        var snapshot = new Snapshot(projectId, "repository", new SnapshotId("name", "uuid"));

        var snapshotInfo = createSnapshotInfo(snapshot, Boolean.FALSE);

        var exception = expectThrows(
            SnapshotRestoreException.class,
            () -> RestoreService.validateSnapshotRestorable(request, repository, snapshotInfo, List.of())
        );
        assertThat(
            exception.getMessage(),
            equalTo("[" + projectId + ":name:name/uuid] cannot restore global state since the snapshot was created without global state")
        );
    }

    public void testSafeRenameIndex() {
        // Test normal rename
        String result = RestoreService.safeRenameIndex("test-index", "test", "prod");
        assertEquals("prod-index", result);

        // Test pattern that creates too-long name (255×255 case)
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> RestoreService.safeRenameIndex("b".repeat(255), "b", "aa")
        );
        assertThat(e.getMessage(), containsString("exceed"));

        // Test back-reference
        result = RestoreService.safeRenameIndex("test-123", "(test)-(\\d+)", "$1_$2");
        assertEquals("test_123", result);

        // Test back-reference that would be too long
        e = expectThrows(IllegalArgumentException.class, () -> RestoreService.safeRenameIndex("a".repeat(200), "(a+)", "$1$1"));
        assertThat(e.getMessage(), containsString("exceed"));

        // Test no match - returns original
        result = RestoreService.safeRenameIndex("test", "xyz", "replacement");
        assertEquals("test", result);

        // Test exactly at limit (255 chars)
        result = RestoreService.safeRenameIndex("b".repeat(255), "b+", "a".repeat(255));
        assertEquals("a".repeat(255), result);

        // Test empty replacement
        result = RestoreService.safeRenameIndex("test-index", "test-", "");
        assertEquals("index", result);

        // Test multiple matches accumulating
        result = RestoreService.safeRenameIndex("a-b-c", "-", "_");
        assertEquals("a_b_c", result);
    }

    // ---- isRestoringShardFromSnapshot predicate tests --------------------------------------------------

    /**
     * Bundles the objects needed to exercise {@link RestoreService#isRestoringShardFromSnapshot} with all six correlation
     * conditions satisfied. Individual tests override specific parts to verify each failing condition.
     */
    private record RestoreTestState(ShardRouting primary, RestoreInProgress restoreInProgress, Snapshot snapshot) {}

    /**
     * Builds a {@link RestoreTestState} in which every predicate condition holds: the primary is
     * {@code INITIALIZING} with a {@link SnapshotRecoverySource}, a matching {@link RestoreInProgress}
     * entry exists, the source snapshot matches, the exact {@link ShardId} is present, and the shard's
     * restore status is {@link RestoreInProgress.State#STARTED} (not completed).
     */
    private static RestoreTestState buildRestoreTestState() {
        return buildRestoreTestState(/* reportShardRestoring= */false);
    }

    private static RestoreTestState buildRestoreTestState(boolean reportShardRestoring) {
        String restoreUuid = randomUUID();
        String repoName = randomIdentifier();
        String indexName = randomIdentifier();
        String indexUuid = randomUUID();
        String nodeId = randomUUID();

        Snapshot snapshot = new Snapshot(randomProjectIdOrDefault(), repoName, new SnapshotId(randomIdentifier(), randomUUID()));
        ShardId shardId = new ShardId(indexName, indexUuid, 0);

        ShardRouting primary = TestShardRouting.shardRoutingBuilder(shardId, nodeId, true, ShardRoutingState.INITIALIZING)
            .withRecoverySource(
                new SnapshotRecoverySource(restoreUuid, snapshot, IndexVersion.current(), new IndexId(indexName, indexUuid))
            )
            .build();

        RestoreInProgress restoreInProgress = new RestoreInProgress.Builder().add(
            new RestoreInProgress.Entry(
                restoreUuid,
                snapshot,
                RestoreInProgress.State.STARTED,
                false,
                List.of(indexName),
                Map.of(shardId, new RestoreInProgress.ShardRestoreStatus(nodeId)),
                reportShardRestoring
            )
        ).build();

        return new RestoreTestState(primary, restoreInProgress, snapshot);
    }

    private static ClusterState clusterStateOf(RestoreTestState s) {
        return clusterStateOf(s.restoreInProgress(), IndexRoutingTable.builder(s.primary().index()).addShard(s.primary()));
    }

    private static ClusterState clusterStateOf(RestoreInProgress restoreInProgress, IndexRoutingTable.Builder... indices) {
        RoutingTable.Builder routingTable = RoutingTable.builder();
        for (IndexRoutingTable.Builder index : indices) {
            routingTable.add(index);
        }
        return ClusterState.builder(ClusterName.DEFAULT)
            .routingTable(routingTable.build())
            .putCustom(RestoreInProgress.TYPE, restoreInProgress)
            .build();
    }

    private static void assertReportsRestore(ShardRestoringException e, RestoreTestState s, String restoreUuid) {
        assertNotNull(e);
        assertThat(e.recoveryId(), equalTo(restoreUuid));
        assertThat(e.getMetadata("es.index"), equalTo(List.of(s.primary().shardId().getIndexName())));
    }

    /**
     * A restore whose caller asked for its shards to be reported yields a {@link ShardRestoringException} that names the index and
     * carries the restore UUID as its recovery ID, both by shard and by index.
     */
    public void testReportableRestoreException_reportingRestore_returnsException() {
        var s = buildRestoreTestState(/* reportShardRestoring= */true);
        var state = clusterStateOf(s);
        String restoreUuid = ((SnapshotRecoverySource) s.primary().recoverySource()).restoreUUID();

        assertReportsRestore(RestoreService.reportableRestoreException(ProjectId.DEFAULT, s.primary().shardId(), state), s, restoreUuid);
        assertReportsRestore(RestoreService.reportableRestoreException(ProjectId.DEFAULT, s.primary().index(), state), s, restoreUuid);
    }

    /**
     * A restore whose caller did not ask for its shards to be reported yields {@code null} even though the shard is demonstrably
     * mid-restore, so callers keep the generic shard-unavailable errors.
     */
    public void testReportableRestoreException_nonReportingRestore_returnsNull() {
        var s = buildRestoreTestState(/* reportShardRestoring= */false);
        var state = clusterStateOf(s);
        assertTrue(RestoreService.isRestoringShardFromSnapshot(s.restoreInProgress(), s.primary()));

        assertNull(RestoreService.reportableRestoreException(ProjectId.DEFAULT, s.primary().shardId(), state));
        assertNull(RestoreService.reportableRestoreException(ProjectId.DEFAULT, s.primary().index(), state));
    }

    /**
     * A primary that is still waiting to be allocated is being restored just as much as one that is initializing, so a restore that
     * reports its shards is reported for an {@code UNASSIGNED} primary too.
     */
    public void testReportableRestoreException_unassignedPrimary_returnsException() {
        var s = buildRestoreTestState(true);
        var unassigned = new RestoreTestState(
            TestShardRouting.shardRoutingBuilder(s.primary().shardId(), null, true, ShardRoutingState.UNASSIGNED)
                .withRecoverySource(s.primary().recoverySource())
                .withUnassignedInfo(new UnassignedInfo(UnassignedInfo.Reason.INDEX_CREATED, "test"))
                .build(),
            s.restoreInProgress(),
            s.snapshot()
        );
        var state = clusterStateOf(unassigned);
        String restoreUuid = ((SnapshotRecoverySource) unassigned.primary().recoverySource()).restoreUUID();

        assertReportsRestore(
            RestoreService.reportableRestoreException(ProjectId.DEFAULT, unassigned.primary().shardId(), state),
            unassigned,
            restoreUuid
        );
        assertReportsRestore(
            RestoreService.reportableRestoreException(ProjectId.DEFAULT, unassigned.primary().index(), state),
            unassigned,
            restoreUuid
        );
    }

    /**
     * An index that was deleted and recreated under the same name is a different index, so a restore of the old one must not be
     * reported for the new one.
     */
    public void testReportableRestoreException_sameNameDifferentIndexUuid_returnsNull() {
        var s = buildRestoreTestState(true);
        var state = clusterStateOf(s);
        var recreated = new Index(s.primary().index().getName(), randomUUID());

        assertNull(RestoreService.reportableRestoreException(ProjectId.DEFAULT, new ShardId(recreated, 0), state));
        assertNull(RestoreService.reportableRestoreException(ProjectId.DEFAULT, recreated, state));
    }

    /**
     * A shard number the index does not have is not being restored, and looking it up must not fail.
     */
    public void testReportableRestoreException_unknownShardNumber_returnsNull() {
        var s = buildRestoreTestState(true);
        var state = clusterStateOf(s);

        assertNull(
            RestoreService.reportableRestoreException(ProjectId.DEFAULT, new ShardId(s.primary().index(), randomIntBetween(1, 10)), state)
        );
    }

    /**
     * The shards of one index can each be in a different state, and only the shard that a reporting restore is still restoring is
     * reported. Shard 0 failed in the restore: it stays unassigned with its snapshot recovery source but the restore is no longer working
     * on it. Shard 1 is still being restored. Shard 2 has already started. Shard 3 is unavailable for a reason unrelated to the restore.
     * The shard-level lookup is exact, while the index-level lookup reports the index because one of its primaries is being restored.
     */
    public void testReportableRestoreException_shardsInDifferentStates_reportsOnlyTheShardStillBeingRestored() {
        var s = buildRestoreTestState(true);
        var index = s.primary().index();
        var restoreUuid = ((SnapshotRecoverySource) s.primary().recoverySource()).restoreUUID();
        var failedShard = new ShardId(index, 0);
        var restoringShard = new ShardId(index, 1);
        var startedShard = new ShardId(index, 2);
        var unrelatedShard = new ShardId(index, 3);
        var entry = s.restoreInProgress().get(restoreUuid);
        var running = new RestoreInProgress.Builder().add(
            new RestoreInProgress.Entry(
                entry.uuid(),
                entry.snapshot(),
                RestoreInProgress.State.STARTED,
                entry.quiet(),
                entry.indices(),
                Map.of(
                    failedShard,
                    new RestoreInProgress.ShardRestoreStatus(null, RestoreInProgress.State.FAILURE, "shard could not be allocated"),
                    restoringShard,
                    new RestoreInProgress.ShardRestoreStatus(s.primary().currentNodeId())
                ),
                true
            )
        ).build();
        var failedPrimary = TestShardRouting.shardRoutingBuilder(failedShard, null, true, ShardRoutingState.UNASSIGNED)
            .withRecoverySource(s.primary().recoverySource())
            .withUnassignedInfo(new UnassignedInfo(UnassignedInfo.Reason.INDEX_CREATED, "test"))
            .build();
        var restoringPrimary = TestShardRouting.shardRoutingBuilder(
            restoringShard,
            s.primary().currentNodeId(),
            true,
            ShardRoutingState.INITIALIZING
        ).withRecoverySource(s.primary().recoverySource()).build();
        var startedPrimary = TestShardRouting.shardRoutingBuilder(startedShard, randomUUID(), true, ShardRoutingState.STARTED).build();
        var unrelatedPrimary = TestShardRouting.shardRoutingBuilder(unrelatedShard, null, true, ShardRoutingState.UNASSIGNED)
            .withRecoverySource(RecoverySource.EmptyStoreRecoverySource.INSTANCE)
            .withUnassignedInfo(new UnassignedInfo(UnassignedInfo.Reason.INDEX_CREATED, "test"))
            .build();
        var state = clusterStateOf(
            running,
            IndexRoutingTable.builder(index)
                .addShard(failedPrimary)
                .addShard(restoringPrimary)
                .addShard(startedPrimary)
                .addShard(unrelatedPrimary)
        );

        assertNull(RestoreService.reportableRestoreException(ProjectId.DEFAULT, failedShard, state));
        assertReportsRestore(RestoreService.reportableRestoreException(ProjectId.DEFAULT, restoringShard, state), s, restoreUuid);
        assertNull(RestoreService.reportableRestoreException(ProjectId.DEFAULT, startedShard, state));
        assertNull(RestoreService.reportableRestoreException(ProjectId.DEFAULT, unrelatedShard, state));
        assertReportsRestore(RestoreService.reportableRestoreException(ProjectId.DEFAULT, index, state), s, restoreUuid);
    }

    /**
     * Whether a shard is reported depends on the flag of the restore that is restoring that shard, not on any other restore that
     * happens to be in the cluster state.
     */
    public void testReportableRestoreException_twoRestores_usesTheFlagOfTheMatchingRestore() {
        var notReporting = buildRestoreTestState(false);
        var reporting = buildRestoreTestState(true);
        var restoreInProgressBuilder = new RestoreInProgress.Builder(notReporting.restoreInProgress());
        reporting.restoreInProgress().forEach(restoreInProgressBuilder::add);
        var state = clusterStateOf(
            restoreInProgressBuilder.build(),
            IndexRoutingTable.builder(notReporting.primary().index()).addShard(notReporting.primary()),
            IndexRoutingTable.builder(reporting.primary().index()).addShard(reporting.primary())
        );

        assertNull(RestoreService.reportableRestoreException(ProjectId.DEFAULT, notReporting.primary().shardId(), state));
        assertNull(RestoreService.reportableRestoreException(ProjectId.DEFAULT, notReporting.primary().index(), state));
        assertReportsRestore(
            RestoreService.reportableRestoreException(ProjectId.DEFAULT, reporting.primary().shardId(), state),
            reporting,
            ((SnapshotRecoverySource) reporting.primary().recoverySource()).restoreUUID()
        );
        assertReportsRestore(
            RestoreService.reportableRestoreException(ProjectId.DEFAULT, reporting.primary().index(), state),
            reporting,
            ((SnapshotRecoverySource) reporting.primary().recoverySource()).restoreUUID()
        );
    }

    /**
     * Deleting an index rebuilds the entries of restores that cover it. The rebuilt entry must keep the flag the restore's caller chose,
     * or a flagged restore would stop reporting its shards as soon as one of its indices was deleted.
     */
    public void testUpdateRestoreStateWithDeletedIndices_preservesReportShardRestoring() {
        var s = buildRestoreTestState(true);
        String restoreUuid = ((SnapshotRecoverySource) s.primary().recoverySource()).restoreUUID();

        RestoreInProgress updated = RestoreService.updateRestoreStateWithDeletedIndices(
            s.restoreInProgress(),
            Set.of(s.primary().shardId().getIndex())
        );

        RestoreInProgress.Entry entry = updated.get(restoreUuid);
        assertThat("the entry was rebuilt", entry.shards().get(s.primary().shardId()).state(), equalTo(RestoreInProgress.State.FAILURE));
        assertTrue(entry.reportShardRestoring());
    }

    /**
     * A shard of a restore starting rebuilds the restore's entry in the same cluster state update as the routing change. The rebuilt entry
     * must keep the flag the restore's caller chose, or a flagged restore would stop reporting its shards as soon as its first shard
     * changed state.
     */
    public void testRestoreInProgressUpdater_shardStarted_preservesReportShardRestoring() {
        var s = buildRestoreTestState(true);
        String restoreUuid = ((SnapshotRecoverySource) s.primary().recoverySource()).restoreUUID();

        var updater = new RestoreService.RestoreInProgressUpdater();
        updater.shardStarted(s.primary(), s.primary().moveToStarted(ShardRouting.UNAVAILABLE_EXPECTED_SHARD_SIZE));
        RestoreInProgress updated = updater.applyChanges(s.restoreInProgress());

        RestoreInProgress.Entry entry = updated.get(restoreUuid);
        assertThat("the entry was rebuilt", entry.shards().get(s.primary().shardId()).state(), equalTo(RestoreInProgress.State.SUCCESS));
        assertTrue(entry.reportShardRestoring());
    }

    /**
     * Each way a shard's restore can fail while the restore is running records why, so that failures can be counted by reason.
     */
    public void testFailedShardRecordsFailureReason() {
        var s = buildRestoreTestState(randomBoolean());
        var shardId = s.primary().shardId();
        String restoreUuid = ((SnapshotRecoverySource) s.primary().recoverySource()).restoreUUID();

        RestoreInProgress deleted = RestoreService.updateRestoreStateWithDeletedIndices(s.restoreInProgress(), Set.of(shardId.getIndex()));
        assertFailureReason(deleted.get(restoreUuid), shardId, RestoreInProgress.ShardRestoreFailureReason.INDEX_DELETED);

        var corrupted = new RestoreService.RestoreInProgressUpdater();
        corrupted.shardFailed(
            s.primary(),
            new UnassignedInfo(
                UnassignedInfo.Reason.ALLOCATION_FAILED,
                "failed to recover",
                new ElasticsearchException("recovery failed", new CorruptIndexException("checksum mismatch", "resource")),
                1,
                System.nanoTime(),
                System.currentTimeMillis(),
                false,
                UnassignedInfo.AllocationStatus.NO_ATTEMPT,
                Set.of(),
                null
            )
        );
        assertFailureReason(
            corrupted.applyChanges(s.restoreInProgress()).get(restoreUuid),
            shardId,
            RestoreInProgress.ShardRestoreFailureReason.CORRUPTION
        );

        var noEligibleNode = new RestoreService.RestoreInProgressUpdater();
        noEligibleNode.unassignedInfoUpdated(
            s.primary(),
            new UnassignedInfo(
                UnassignedInfo.Reason.NEW_INDEX_RESTORED,
                "restoring",
                null,
                0,
                System.nanoTime(),
                System.currentTimeMillis(),
                false,
                UnassignedInfo.AllocationStatus.DECIDERS_NO,
                Set.of(),
                null
            )
        );
        assertFailureReason(
            noEligibleNode.applyChanges(s.restoreInProgress()).get(restoreUuid),
            shardId,
            RestoreInProgress.ShardRestoreFailureReason.NO_ELIGIBLE_NODE
        );

        var sourceChanged = new RestoreService.RestoreInProgressUpdater();
        sourceChanged.shardInitialized(
            s.primary(),
            TestShardRouting.shardRoutingBuilder(shardId, s.primary().currentNodeId(), true, ShardRoutingState.INITIALIZING)
                .withRecoverySource(RecoverySource.EmptyStoreRecoverySource.INSTANCE)
                .build()
        );
        assertFailureReason(
            sourceChanged.applyChanges(s.restoreInProgress()).get(restoreUuid),
            shardId,
            RestoreInProgress.ShardRestoreFailureReason.RECOVERY_SOURCE_CHANGED
        );
    }

    /**
     * When a shard's last allowed attempt fails with corruption, the same allocation then finds that every node refuses the shard,
     * because its retries are used up. The shard is recorded as corrupt, not as having no eligible node.
     */
    public void testCorruptionIsNotOverwrittenByNoEligibleNodeInTheSameAllocation() {
        var s = buildRestoreTestState(randomBoolean());
        var shardId = s.primary().shardId();
        String restoreUuid = ((SnapshotRecoverySource) s.primary().recoverySource()).restoreUUID();
        final int maxRetries = MaxRetryAllocationDecider.SETTING_ALLOCATION_MAX_RETRY.getDefault(Settings.EMPTY);

        var updater = new RestoreService.RestoreInProgressUpdater();
        final UnassignedInfo lastAttemptFailed = new UnassignedInfo(
            UnassignedInfo.Reason.ALLOCATION_FAILED,
            "failed to recover",
            new ElasticsearchException("recovery failed", new CorruptIndexException("checksum mismatch", "resource")),
            maxRetries,
            System.nanoTime(),
            System.currentTimeMillis(),
            false,
            UnassignedInfo.AllocationStatus.NO_ATTEMPT,
            Set.of(),
            null
        );
        updater.shardFailed(s.primary(), lastAttemptFailed);
        updater.unassignedInfoUpdated(
            s.primary(),
            new UnassignedInfo(
                lastAttemptFailed.reason(),
                lastAttemptFailed.message(),
                lastAttemptFailed.failure(),
                maxRetries,
                lastAttemptFailed.unassignedTimeNanos(),
                lastAttemptFailed.unassignedTimeMillis(),
                false,
                UnassignedInfo.AllocationStatus.DECIDERS_NO,
                Set.of(),
                null
            )
        );
        assertFailureReason(
            updater.applyChanges(s.restoreInProgress()).get(restoreUuid),
            shardId,
            RestoreInProgress.ShardRestoreFailureReason.CORRUPTION
        );
    }

    private static void assertFailureReason(
        RestoreInProgress.Entry entry,
        ShardId shardId,
        RestoreInProgress.ShardRestoreFailureReason expectedReason
    ) {
        RestoreInProgress.ShardRestoreStatus status = entry.shards().get(shardId);
        assertThat(status.state(), equalTo(RestoreInProgress.State.FAILURE));
        assertThat(status.failureReason(), equalTo(expectedReason));
    }

    /**
     * Only shards whose restore has not completed block a new restore of the same index, so a restore that failed for a shard can still
     * have its entry in the cluster state when a restarted restore with a new UUID begins. Both entries then list the shard. The answer has
     * to follow the restore the shard's routing points at, not whichever entry happens to cover the shard.
     */
    public void testReportableRestoreException_restoreRestartedWithNewUuid_followsTheRoutingsRestore() {
        for (boolean restartedRestoreReports : new boolean[] { true, false }) {
            var restarted = buildRestoreTestState(restartedRestoreReports);
            var shardId = restarted.primary().shardId();
            var earlierRestore = new RestoreInProgress.Entry(
                randomUUID(),
                restarted.snapshot(),
                RestoreInProgress.State.FAILURE,
                false,
                List.of(shardId.getIndexName()),
                Map.of(shardId, new RestoreInProgress.ShardRestoreStatus(null, RestoreInProgress.State.FAILURE, "restore failed")),
                restartedRestoreReports == false
            );
            var restoreInProgress = new RestoreInProgress.Builder(restarted.restoreInProgress()).add(earlierRestore).build();
            var state = clusterStateOf(new RestoreTestState(restarted.primary(), restoreInProgress, restarted.snapshot()));
            var restartedUuid = ((SnapshotRecoverySource) restarted.primary().recoverySource()).restoreUUID();

            if (restartedRestoreReports) {
                assertReportsRestore(
                    RestoreService.reportableRestoreException(ProjectId.DEFAULT, shardId, state),
                    restarted,
                    restartedUuid
                );
                assertReportsRestore(
                    RestoreService.reportableRestoreException(ProjectId.DEFAULT, restarted.primary().index(), state),
                    restarted,
                    restartedUuid
                );
            } else {
                assertNull(RestoreService.reportableRestoreException(ProjectId.DEFAULT, shardId, state));
                assertNull(RestoreService.reportableRestoreException(ProjectId.DEFAULT, restarted.primary().index(), state));
            }
        }
    }

    /**
     * A cluster state with no {@link RestoreInProgress} custom at all, as after a master failover, reports nothing. The case of an entry
     * missing from an existing custom is covered by the {@code isRestoringShardFromSnapshot} tests.
     */
    public void testReportableRestoreException_noRestoreInProgressCustom_returnsNull() {
        var s = buildRestoreTestState(true);
        var state = ClusterState.builder(ClusterName.DEFAULT)
            .routingTable(RoutingTable.builder().add(IndexRoutingTable.builder(s.primary().index()).addShard(s.primary())).build())
            .build();

        assertNull(RestoreService.reportableRestoreException(ProjectId.DEFAULT, s.primary().shardId(), state));
    }

    /**
     * With several restores reporting their shards at once, each shard is reported with the UUID of the restore that is restoring it.
     */
    public void testReportableRestoreException_twoReportingRestores_eachReportsItsOwnUuid() {
        var first = buildRestoreTestState(true);
        var second = buildRestoreTestState(true);
        var restoreInProgressBuilder = new RestoreInProgress.Builder(first.restoreInProgress());
        second.restoreInProgress().forEach(restoreInProgressBuilder::add);
        var state = clusterStateOf(
            restoreInProgressBuilder.build(),
            IndexRoutingTable.builder(first.primary().index()).addShard(first.primary()),
            IndexRoutingTable.builder(second.primary().index()).addShard(second.primary())
        );
        var firstUuid = ((SnapshotRecoverySource) first.primary().recoverySource()).restoreUUID();
        var secondUuid = ((SnapshotRecoverySource) second.primary().recoverySource()).restoreUUID();
        assertThat(firstUuid, not(equalTo(secondUuid)));

        assertReportsRestore(
            RestoreService.reportableRestoreException(ProjectId.DEFAULT, first.primary().shardId(), state),
            first,
            firstUuid
        );
        assertReportsRestore(
            RestoreService.reportableRestoreException(ProjectId.DEFAULT, first.primary().index(), state),
            first,
            firstUuid
        );
        assertReportsRestore(
            RestoreService.reportableRestoreException(ProjectId.DEFAULT, second.primary().shardId(), state),
            second,
            secondUuid
        );
        assertReportsRestore(
            RestoreService.reportableRestoreException(ProjectId.DEFAULT, second.primary().index(), state),
            second,
            secondUuid
        );
    }

    /**
     * With several projects in the cluster state, each lookup reads only the routing table of the project it is given, so a shard is
     * reported under its own project and is not seen from another one. The deprecated {@code ClusterState#routingTable()} would throw here.
     */
    public void testReportableRestoreException_multipleProjects_readsOnlyTheRequestedProjectsRoutingTable() {
        var inFirstProject = buildRestoreTestState(true);
        var inSecondProject = buildRestoreTestState(true);
        var firstProject = randomUniqueProjectId();
        var secondProject = randomUniqueProjectId();
        var restoreInProgressBuilder = new RestoreInProgress.Builder(inFirstProject.restoreInProgress());
        inSecondProject.restoreInProgress().forEach(restoreInProgressBuilder::add);
        // a cluster state needs metadata for exactly the projects that have a routing table
        var metadata = Metadata.builder()
            .removeProject(ProjectId.DEFAULT)
            .put(ProjectMetadata.builder(firstProject))
            .put(ProjectMetadata.builder(secondProject))
            .build();
        var state = ClusterState.builder(ClusterName.DEFAULT)
            .metadata(metadata)
            .putRoutingTable(
                firstProject,
                RoutingTable.builder()
                    .add(IndexRoutingTable.builder(inFirstProject.primary().index()).addShard(inFirstProject.primary()))
                    .build()
            )
            .putRoutingTable(
                secondProject,
                RoutingTable.builder()
                    .add(IndexRoutingTable.builder(inSecondProject.primary().index()).addShard(inSecondProject.primary()))
                    .build()
            )
            .putCustom(RestoreInProgress.TYPE, restoreInProgressBuilder.build())
            .build();
        var firstUuid = ((SnapshotRecoverySource) inFirstProject.primary().recoverySource()).restoreUUID();
        var secondUuid = ((SnapshotRecoverySource) inSecondProject.primary().recoverySource()).restoreUUID();

        assertReportsRestore(
            RestoreService.reportableRestoreException(firstProject, inFirstProject.primary().shardId(), state),
            inFirstProject,
            firstUuid
        );
        assertReportsRestore(
            RestoreService.reportableRestoreException(firstProject, inFirstProject.primary().index(), state),
            inFirstProject,
            firstUuid
        );
        assertReportsRestore(
            RestoreService.reportableRestoreException(secondProject, inSecondProject.primary().shardId(), state),
            inSecondProject,
            secondUuid
        );
        assertReportsRestore(
            RestoreService.reportableRestoreException(secondProject, inSecondProject.primary().index(), state),
            inSecondProject,
            secondUuid
        );

        // the other project's shards are not in this project's routing table
        assertNull(RestoreService.reportableRestoreException(firstProject, inSecondProject.primary().shardId(), state));
        assertNull(RestoreService.reportableRestoreException(firstProject, inSecondProject.primary().index(), state));
        assertNull(RestoreService.reportableRestoreException(secondProject, inFirstProject.primary().shardId(), state));
        assertNull(RestoreService.reportableRestoreException(secondProject, inFirstProject.primary().index(), state));
    }

    /**
     * Baseline: all six conditions met, restore status {@code STARTED} — predicate must return {@code true}.
     */
    public void testIsRestoringShard_allConditionsMet_returnsTrue() {
        var s = buildRestoreTestState();
        assertTrue(RestoreService.isRestoringShardFromSnapshot(s.restoreInProgress(), s.primary()));
    }

    /**
     * Condition 1: recovery source is not a {@link SnapshotRecoverySource} — must return {@code false}.
     * Covers peer recovery, empty-store, and existing-store allocations.
     */
    public void testIsRestoringShard_nonSnapshotRecoverySource_returnsFalse() {
        var s = buildRestoreTestState();
        ShardRouting peerRecovery = TestShardRouting.shardRoutingBuilder(
            s.primary().shardId(),
            s.primary().currentNodeId(),
            true,
            ShardRoutingState.INITIALIZING
        ).withRecoverySource(RecoverySource.PeerRecoverySource.INSTANCE).build();

        assertFalse(RestoreService.isRestoringShardFromSnapshot(s.restoreInProgress(), peerRecovery));
    }

    /**
     * Condition 2: {@code restoreUUID} is {@link SnapshotRecoverySource#NO_API_RESTORE_UUID} — must return {@code false}.
     * This sentinel marks searchable-snapshot allocations, which must not be treated as API-level restores.
     */
    public void testIsRestoringShard_noApiRestoreUuid_returnsFalse() {
        var s = buildRestoreTestState();
        ShardId shardId = s.primary().shardId();
        ShardRouting noApiRouting = TestShardRouting.shardRoutingBuilder(
            shardId,
            s.primary().currentNodeId(),
            true,
            ShardRoutingState.INITIALIZING
        )
            .withRecoverySource(
                new SnapshotRecoverySource(
                    SnapshotRecoverySource.NO_API_RESTORE_UUID,
                    s.snapshot(),
                    IndexVersion.current(),
                    new IndexId(shardId.getIndexName(), randomUUID())
                )
            )
            .build();

        assertFalse(RestoreService.isRestoringShardFromSnapshot(s.restoreInProgress(), noApiRouting));
    }

    /**
     * Condition 3: UUID present in the routing's recovery source has no matching entry in {@link RestoreInProgress}
     * (stale routing) — must return {@code false}.
     */
    public void testIsRestoringShard_staleUuid_returnsFalse() {
        var s = buildRestoreTestState();
        // EMPTY has no entries at all, so the UUID lookup returns null
        assertFalse(RestoreService.isRestoringShardFromSnapshot(RestoreInProgress.EMPTY, s.primary()));
    }

    /**
     * Condition 3 (variant): {@link RestoreInProgress} has an active entry, but it is keyed under a different
     * UUID than the one in the shard's routing recovery source — UUID lookup still returns {@code null}, so
     * the predicate must return {@code false}.
     */
    public void testIsRestoringShard_staleUuidWithOtherEntry_returnsFalse() {
        var s = buildRestoreTestState();
        String otherUuid = randomUUID();
        ShardId otherShardId = new ShardId(randomIdentifier(), randomUUID(), 0);
        Snapshot otherSnapshot = new Snapshot(
            randomProjectIdOrDefault(),
            randomIdentifier(),
            new SnapshotId(randomIdentifier(), randomUUID())
        );

        RestoreInProgress unrelatedRestoreInProgress = new RestoreInProgress.Builder().add(
            new RestoreInProgress.Entry(
                otherUuid,
                otherSnapshot,
                RestoreInProgress.State.STARTED,
                false,
                List.of(otherShardId.getIndexName()),
                Map.of(otherShardId, new RestoreInProgress.ShardRestoreStatus(randomUUID()))
            )
        ).build();

        assertFalse(RestoreService.isRestoringShardFromSnapshot(unrelatedRestoreInProgress, s.primary()));
    }

    /**
     * Condition 4: an entry exists for the UUID but its {@link Snapshot} differs from the routing's recovery source
     * (mismatched correlation state). With assertions enabled this throws {@link AssertionError}; in production
     * (assertions disabled) it logs ERROR and returns {@code false}.
     */
    public void testIsRestoringShard_snapshotMismatch() {
        var s = buildRestoreTestState();
        SnapshotRecoverySource source = (SnapshotRecoverySource) s.primary().recoverySource();
        ShardId shardId = s.primary().shardId();

        Snapshot differentSnapshot = new Snapshot(
            randomProjectIdOrDefault(),
            randomIdentifier(),
            new SnapshotId(randomIdentifier(), randomUUID())
        );
        RestoreInProgress mismatchedRestore = new RestoreInProgress.Builder().add(
            new RestoreInProgress.Entry(
                source.restoreUUID(),
                differentSnapshot,
                RestoreInProgress.State.STARTED,
                false,
                List.of(shardId.getIndexName()),
                Map.of(shardId, new RestoreInProgress.ShardRestoreStatus(s.primary().currentNodeId()))
            )
        ).build();

        if (Assertions.ENABLED) {
            assertThrows(AssertionError.class, () -> RestoreService.isRestoringShardFromSnapshot(mismatchedRestore, s.primary()));
        } else {
            assertFalse(RestoreService.isRestoringShardFromSnapshot(mismatchedRestore, s.primary()));
        }
    }

    /**
     * Condition 5: entry has the right UUID and snapshot but does not contain this exact {@link ShardId}
     * (entry covers a subset of shards) — must return {@code false}.
     */
    public void testIsRestoringShard_shardIdAbsent_returnsFalse() {
        var s = buildRestoreTestState();
        SnapshotRecoverySource source = (SnapshotRecoverySource) s.primary().recoverySource();
        ShardId shardId = s.primary().shardId();

        ShardId otherShardId = new ShardId(shardId.getIndexName(), shardId.getIndex().getUUID(), shardId.id() + 1);
        RestoreInProgress noShardRestore = new RestoreInProgress.Builder().add(
            new RestoreInProgress.Entry(
                source.restoreUUID(),
                s.snapshot(),
                RestoreInProgress.State.STARTED,
                false,
                List.of(shardId.getIndexName()),
                Map.of(otherShardId, new RestoreInProgress.ShardRestoreStatus(s.primary().currentNodeId()))
            )
        ).build();

        assertFalse(RestoreService.isRestoringShardFromSnapshot(noShardRestore, s.primary()));
    }

    /**
     * Condition 6: shard restore status is {@link RestoreInProgress.State#SUCCESS} (completed) — must return {@code false}.
     */
    public void testIsRestoringShard_restoreStatusSuccess_returnsFalse() {
        var s = buildRestoreTestState();
        SnapshotRecoverySource source = (SnapshotRecoverySource) s.primary().recoverySource();
        ShardId shardId = s.primary().shardId();

        RestoreInProgress completedRestore = new RestoreInProgress.Builder().add(
            new RestoreInProgress.Entry(
                source.restoreUUID(),
                s.snapshot(),
                RestoreInProgress.State.SUCCESS,
                false,
                List.of(shardId.getIndexName()),
                Map.of(shardId, new RestoreInProgress.ShardRestoreStatus(s.primary().currentNodeId(), RestoreInProgress.State.SUCCESS))
            )
        ).build();

        assertFalse(RestoreService.isRestoringShardFromSnapshot(completedRestore, s.primary()));
    }

    /**
     * Condition 6 variant: shard restore status is {@link RestoreInProgress.State#FAILURE} — must return {@code false}.
     * This case is real: {@link RestoreService} seeds {@code ignoreShards} entries with {@code State.FAILURE}
     * from the outset, so a live entry can carry already-completed shard statuses.
     */
    public void testIsRestoringShard_restoreStatusFailure_returnsFalse() {
        var s = buildRestoreTestState();
        SnapshotRecoverySource source = (SnapshotRecoverySource) s.primary().recoverySource();
        ShardId shardId = s.primary().shardId();

        RestoreInProgress failedRestore = new RestoreInProgress.Builder().add(
            new RestoreInProgress.Entry(
                source.restoreUUID(),
                s.snapshot(),
                RestoreInProgress.State.FAILURE,
                false,
                List.of(shardId.getIndexName()),
                Map.of(shardId, new RestoreInProgress.ShardRestoreStatus(s.primary().currentNodeId(), RestoreInProgress.State.FAILURE))
            )
        ).build();

        assertFalse(RestoreService.isRestoringShardFromSnapshot(failedRestore, s.primary()));
    }

    /**
     * Condition 6 variant: the restore's overall state is still {@link RestoreInProgress.State#STARTED} (other shards remain
     * in progress), but the specific shard under evaluation has already reached {@link RestoreInProgress.State#FAILURE}.
     * The predicate must return {@code false} based on the individual shard status, bypassing the early-exit on entry state.
     */
    public void testIsRestoringShard_shardStatusFailureRestoreStarted_returnsFalse() {
        var s = buildRestoreTestState();
        SnapshotRecoverySource source = (SnapshotRecoverySource) s.primary().recoverySource();
        ShardId shardId = s.primary().shardId();
        ShardId otherShardId = new ShardId(shardId.getIndexName(), shardId.getIndex().getUUID(), shardId.id() + 1);

        RestoreInProgress partiallyCompleteRestore = new RestoreInProgress.Builder().add(
            new RestoreInProgress.Entry(
                source.restoreUUID(),
                s.snapshot(),
                RestoreInProgress.State.STARTED,
                false,
                List.of(shardId.getIndexName()),
                Map.of(
                    shardId,
                    new RestoreInProgress.ShardRestoreStatus(s.primary().currentNodeId(), RestoreInProgress.State.FAILURE),
                    otherShardId,
                    new RestoreInProgress.ShardRestoreStatus(s.primary().currentNodeId(), RestoreInProgress.State.STARTED)
                )
            )
        ).build();

        assertFalse(RestoreService.isRestoringShardFromSnapshot(partiallyCompleteRestore, s.primary()));
    }

    /**
     * Condition 6 variant: the entry's overall state is still {@link RestoreInProgress.State#STARTED} (other shards remain
     * in progress), but the specific shard under evaluation has already reached {@link RestoreInProgress.State#SUCCESS}.
     * The predicate must return {@code false} based on the individual shard status.
     */
    public void testIsRestoringShard_shardStatusSuccessRestoreStarted_returnsFalse() {
        var s = buildRestoreTestState();
        SnapshotRecoverySource source = (SnapshotRecoverySource) s.primary().recoverySource();
        ShardId shardId = s.primary().shardId();
        ShardId otherShardId = new ShardId(shardId.getIndexName(), shardId.getIndex().getUUID(), shardId.id() + 1);

        RestoreInProgress partiallyCompleteRestore = new RestoreInProgress.Builder().add(
            new RestoreInProgress.Entry(
                source.restoreUUID(),
                s.snapshot(),
                RestoreInProgress.State.STARTED,
                false,
                List.of(shardId.getIndexName()),
                Map.of(
                    shardId,
                    new RestoreInProgress.ShardRestoreStatus(s.primary().currentNodeId(), RestoreInProgress.State.SUCCESS),
                    otherShardId,
                    new RestoreInProgress.ShardRestoreStatus(s.primary().currentNodeId(), RestoreInProgress.State.STARTED)
                )
            )
        ).build();

        assertFalse(RestoreService.isRestoringShardFromSnapshot(partiallyCompleteRestore, s.primary()));
    }

    /**
     * All conditions met with restore status {@link RestoreInProgress.State#INIT} — shard is initialising
     * before data transfer begins — predicate must return {@code true}.
     */
    public void testIsRestoringShard_shardStatusInit_returnsTrue() {
        var s = buildRestoreTestState();
        SnapshotRecoverySource source = (SnapshotRecoverySource) s.primary().recoverySource();
        ShardId shardId = s.primary().shardId();

        RestoreInProgress initRestore = new RestoreInProgress.Builder().add(
            new RestoreInProgress.Entry(
                source.restoreUUID(),
                s.snapshot(),
                RestoreInProgress.State.INIT,
                false,
                List.of(shardId.getIndexName()),
                Map.of(shardId, new RestoreInProgress.ShardRestoreStatus(s.primary().currentNodeId(), RestoreInProgress.State.INIT))
            )
        ).build();

        assertTrue(RestoreService.isRestoringShardFromSnapshot(initRestore, s.primary()));
    }

    // ---- hook setter and executeRestoreCleanup tests -----------------

    /** Builds a minimal mocked {@link RestoreService} so instance methods can be exercised without a full cluster. */
    private RestoreService createMinimalRestoreService() {
        return createMinimalRestoreService(RestoreProjectCustomUpdater.NOOP);
    }

    private RestoreService createMinimalRestoreService(RestoreProjectCustomUpdater customUpdater) {
        return createMinimalRestoreService(customUpdater, RestoreMetrics.NOOP);
    }

    private RestoreService createMinimalRestoreService(RestoreProjectCustomUpdater customUpdater, RestoreMetrics restoreMetrics) {
        ClusterService clusterService = mock(ClusterService.class);
        when(clusterService.getSettings()).thenReturn(Settings.EMPTY);
        when(clusterService.getClusterSettings()).thenReturn(
            new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS)
        );
        ThreadPool threadPool = mock(ThreadPool.class);
        when(threadPool.executor(ThreadPool.Names.SNAPSHOT_META)).thenReturn(EsExecutors.DIRECT_EXECUTOR_SERVICE);
        return new RestoreService(
            clusterService,
            mock(RepositoriesService.class),
            mock(AllocationService.class),
            mock(MetadataCreateIndexService.class),
            mock(IndexMetadataVerifier.class),
            mock(ShardLimitValidator.class),
            mock(SystemIndices.class),
            mock(IndicesService.class),
            mock(FileSettingsService.class),
            threadPool,
            false,
            IndexMetadataRestoreTransformer.NoOpRestoreTransformer.getInstance(),
            mock(FeatureService.class),
            customUpdater,
            restoreMetrics,
            SnapshotGlobalStateTransformer.NOOP
        );
    }

    /** Builds a {@link ClusterState} that contains one completed {@link RestoreInProgress} entry. */
    private static ClusterState stateWithCompletedRestore() {
        String nodeId = randomUUID();
        ShardId shardId = new ShardId(randomIdentifier(), randomUUID(), 0);
        Snapshot snapshot = new Snapshot(randomProjectIdOrDefault(), randomIdentifier(), new SnapshotId(randomIdentifier(), randomUUID()));
        RestoreInProgress rip = new RestoreInProgress.Builder().add(
            new RestoreInProgress.Entry(
                UUIDs.randomBase64UUID(),
                snapshot,
                RestoreInProgress.State.SUCCESS,
                false,
                List.of(shardId.getIndexName()),
                Map.of(shardId, new RestoreInProgress.ShardRestoreStatus(nodeId, RestoreInProgress.State.SUCCESS))
            )
        ).build();
        return withProject(snapshot.getProjectId(), ClusterState.builder(ClusterState.EMPTY_STATE).putCustom(RestoreInProgress.TYPE, rip))
            .build();
    }

    /** Adds the project, if it is not there already, which is where an updater maintains its custom. */
    private static ClusterState.Builder withProject(ProjectId projectId, ClusterState.Builder builder) {
        final ClusterState base = builder.build();
        return base.metadata().projects().containsKey(projectId)
            ? ClusterState.builder(base)
            : ClusterState.builder(base).putProjectMetadata(ProjectMetadata.builder(projectId));
    }

    /** Builds a {@link ClusterState} that contains one still-active {@link RestoreInProgress} entry. */
    private static ClusterState stateWithActiveRestore() {
        String nodeId = randomUUID();
        ShardId shardId = new ShardId(randomIdentifier(), randomUUID(), 0);
        Snapshot snapshot = new Snapshot(randomProjectIdOrDefault(), randomIdentifier(), new SnapshotId(randomIdentifier(), randomUUID()));
        RestoreInProgress rip = new RestoreInProgress.Builder().add(
            new RestoreInProgress.Entry(
                UUIDs.randomBase64UUID(),
                snapshot,
                RestoreInProgress.State.STARTED,
                false,
                List.of(shardId.getIndexName()),
                Map.of(shardId, new RestoreInProgress.ShardRestoreStatus(nodeId))
            )
        ).build();
        return ClusterState.builder(ClusterState.EMPTY_STATE).putCustom(RestoreInProgress.TYPE, rip).build();
    }

    private static final String CUSTOM_TYPE = "test_restore_custom";

    /** The custom that the updaters in these tests maintain: it records the order in which restores were seen. */
    private static class SeenRestores extends TestProjectCustomMetadata {
        SeenRestores(String data) {
            super(data);
        }

        @Override
        public String getWriteableName() {
            return CUSTOM_TYPE;
        }

        @Override
        public TransportVersion getMinimalSupportedVersion() {
            return TransportVersion.current();
        }

        @Override
        public EnumSet<Metadata.XContentContext> context() {
            return Metadata.ALL_CONTEXTS;
        }
    }

    @FunctionalInterface
    private interface CompletionFunction {
        Metadata.ProjectCustom apply(RestoreInProgress.Entry entry, ProjectMetadata project, Metadata.ProjectCustom current);
    }

    /** Builds an updater that applies {@code onCompleted} on completion and leaves the custom as it is on initialization. */
    private static RestoreProjectCustomUpdater completionUpdater(CompletionFunction onCompleted) {
        return new RestoreProjectCustomUpdater() {
            @Override
            public String projectCustomType() {
                return CUSTOM_TYPE;
            }

            @Override
            public Metadata.ProjectCustom onRestoreCompleted(
                RestoreInProgress.Entry entry,
                ProjectMetadata project,
                Metadata.ProjectCustom current
            ) {
                return onCompleted.apply(entry, project, current);
            }
        };
    }

    public void testSetCustomUpdaterCannotBeNull() {
        expectThrows(NullPointerException.class, () -> createMinimalRestoreService(null));
    }

    public void testRestoreSnapshotRejectsInvalidRestoreUUID() {
        RestoreService service = createMinimalRestoreService();
        RestoreSnapshotRequest request = new RestoreSnapshotRequest(TEST_REQUEST_TIMEOUT);
        expectThrows(
            IllegalArgumentException.class,
            () -> service.restoreSnapshot(
                randomProjectIdOrDefault(),
                request,
                SnapshotRecoverySource.NO_API_RESTORE_UUID,
                ActionListener.noop(),
                (clusterState, builder) -> {}
            )
        );
        expectThrows(
            NullPointerException.class,
            () -> service.restoreSnapshot(randomProjectIdOrDefault(), request, null, ActionListener.noop(), (clusterState, builder) -> {})
        );
    }

    public void testOnRestoreCompletedCalledForCompletedEntry() {
        AtomicInteger callCount = new AtomicInteger(0);
        RestoreService service = createMinimalRestoreService(completionUpdater((entry, project, current) -> {
            callCount.incrementAndGet();
            return current;
        }));

        ClusterState result = service.executeRestoreCleanup(stateWithCompletedRestore());

        assertEquals(1, callCount.get());
        assertTrue(RestoreInProgress.get(result).isEmpty());
    }

    public void testOnRestoreCompletedNotCalledForActiveEntry() {
        AtomicInteger callCount = new AtomicInteger(0);
        RestoreService service = createMinimalRestoreService(completionUpdater((entry, project, current) -> {
            callCount.incrementAndGet();
            return current;
        }));

        ClusterState input = stateWithActiveRestore();
        ClusterState result = service.executeRestoreCleanup(input);

        assertEquals(0, callCount.get());
        assertSame(input, result);
    }

    public void testDefaultNoopUpdaterPreservesClusterState() {
        RestoreService service = createMinimalRestoreService();

        ClusterState withActive = stateWithActiveRestore();
        assertSame(withActive, service.executeRestoreCleanup(withActive));

        ClusterState withCompleted = stateWithCompletedRestore();
        ClusterState cleaned = service.executeRestoreCleanup(withCompleted);
        assertTrue(RestoreInProgress.get(cleaned).isEmpty());
        // Nothing was maintained, so no project was rebuilt.
        assertSame(withCompleted.metadata(), cleaned.metadata());
    }

    /**
     * Cleaning up completed restores leaves the other entries as they are, so a restore that is still running keeps asking for its shards
     * to be reported.
     */
    public void testExecuteRestoreCleanup_keepsReportShardRestoringOfTheEntriesItLeaves() {
        var running = buildRestoreTestState(true);
        var runningUuid = ((SnapshotRecoverySource) running.primary().recoverySource()).restoreUUID();
        var completedShard = new ShardId(randomIdentifier(), randomUUID(), 0);
        var completed = new RestoreInProgress.Entry(
            randomUUID(),
            running.snapshot(),
            RestoreInProgress.State.SUCCESS,
            false,
            List.of(completedShard.getIndexName()),
            Map.of(completedShard, new RestoreInProgress.ShardRestoreStatus(randomUUID(), RestoreInProgress.State.SUCCESS)),
            randomBoolean()
        );
        var restoreInProgress = new RestoreInProgress.Builder(running.restoreInProgress()).add(completed).build();
        var state = ClusterState.builder(ClusterState.EMPTY_STATE).putCustom(RestoreInProgress.TYPE, restoreInProgress).build();

        var cleaned = RestoreInProgress.get(createMinimalRestoreService().executeRestoreCleanup(state));

        assertThat("only the completed entry is removed", Iterables.size(cleaned), equalTo(1L));
        assertTrue(cleaned.get(runningUuid).reportShardRestoring());
    }

    public void testOnRestoreCompletedReceivesEntryAndProjectAndItsResultIsPublished() {
        List<RestoreInProgress.Entry> capturedEntries = new ArrayList<>();
        List<ProjectId> capturedProjects = new ArrayList<>();
        RestoreService service = createMinimalRestoreService(completionUpdater((entry, project, current) -> {
            capturedEntries.add(entry);
            capturedProjects.add(project.id());
            assertNull(current);
            return new SeenRestores(entry.uuid());
        }));

        ClusterState input = stateWithCompletedRestore();
        RestoreInProgress.Entry expectedEntry = RestoreInProgress.get(input).iterator().next();

        ClusterState result = service.executeRestoreCleanup(input);

        assertEquals(List.of(expectedEntry), capturedEntries);
        assertEquals(List.of(expectedEntry.snapshot().getProjectId()), capturedProjects);
        assertEquals(
            new SeenRestores(expectedEntry.uuid()),
            result.metadata().getProject(expectedEntry.snapshot().getProjectId()).custom(CUSTOM_TYPE)
        );
        assertTrue(RestoreInProgress.get(result).isEmpty());
    }

    /** Several entries of one project are completed in one update, and each is given what the ones before it made. */
    public void testCompletionsOfOneProjectInOnePassSeeEachOthersCustom() {
        final ProjectId projectId = randomProjectIdOrDefault();
        final var builder = new RestoreInProgress.Builder();
        final List<String> uuids = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            final ShardId shardId = new ShardId(randomIdentifier(), randomUUID(), 0);
            final String uuid = UUIDs.randomBase64UUID();
            uuids.add(uuid);
            builder.add(
                new RestoreInProgress.Entry(
                    uuid,
                    new Snapshot(projectId, randomIdentifier(), new SnapshotId(randomIdentifier(), randomUUID())),
                    RestoreInProgress.State.SUCCESS,
                    false,
                    List.of(shardId.getIndexName()),
                    Map.of(shardId, new RestoreInProgress.ShardRestoreStatus(randomUUID(), RestoreInProgress.State.SUCCESS))
                )
            );
        }
        final var input = withProject(
            projectId,
            ClusterState.builder(ClusterState.EMPTY_STATE).putCustom(RestoreInProgress.TYPE, builder.build())
        ).build();
        final RestoreService service = createMinimalRestoreService(
            completionUpdater(
                (entry, project, current) -> new SeenRestores(
                    (current == null ? "" : ((SeenRestores) current).getData() + ",") + entry.uuid()
                )
            )
        );

        final ClusterState result = service.executeRestoreCleanup(input);

        final var seen = (SeenRestores) result.metadata().getProject(projectId).custom(CUSTOM_TYPE);
        assertEquals(Set.copyOf(uuids), Set.of(seen.getData().split(",")));
        assertEquals(3, seen.getData().split(",").length);
        assertTrue(RestoreInProgress.get(result).isEmpty());
    }

    /** Only the project whose custom changed is replaced: the others are the same instances afterwards. */
    public void testOnlyTheProjectWhoseCustomChangedIsReplaced() {
        final ProjectId updatedProject = randomUniqueProjectId();
        final ProjectId otherProject = randomUniqueProjectId();
        final ShardId shardId = new ShardId(randomIdentifier(), randomUUID(), 0);
        final var rip = new RestoreInProgress.Builder().add(
            new RestoreInProgress.Entry(
                UUIDs.randomBase64UUID(),
                new Snapshot(updatedProject, randomIdentifier(), new SnapshotId(randomIdentifier(), randomUUID())),
                RestoreInProgress.State.SUCCESS,
                false,
                List.of(shardId.getIndexName()),
                Map.of(shardId, new RestoreInProgress.ShardRestoreStatus(randomUUID(), RestoreInProgress.State.SUCCESS))
            )
        ).build();
        final ClusterState input = ClusterState.builder(ClusterState.EMPTY_STATE)
            .putProjectMetadata(ProjectMetadata.builder(updatedProject))
            .putProjectMetadata(ProjectMetadata.builder(otherProject))
            .putCustom(RestoreInProgress.TYPE, rip)
            .build();
        RestoreService service = createMinimalRestoreService(
            completionUpdater((entry, project, current) -> new SeenRestores(entry.uuid()))
        );

        final ClusterState result = service.executeRestoreCleanup(input);

        assertNotNull(result.metadata().getProject(updatedProject).custom(CUSTOM_TYPE));
        assertSame(input.metadata().getProject(otherProject), result.metadata().getProject(otherProject));
    }

    /** Returning {@code null} leaves the project's custom as it is, including when it has none. */
    public void testAnUpdaterThatReturnsNullLeavesTheCustomAlone() {
        RestoreService service = createMinimalRestoreService(completionUpdater((entry, project, current) -> null));

        ClusterState input = stateWithCompletedRestore();
        ClusterState result = service.executeRestoreCleanup(input);

        final ProjectId projectId = RestoreInProgress.get(input).iterator().next().snapshot().getProjectId();
        assertNull(result.metadata().getProject(projectId).custom(CUSTOM_TYPE));
        assertTrue(RestoreInProgress.get(result).isEmpty());
    }

    /** What the updater sees of the project is what the cluster state has, so it is given no custom for a project that has none. */
    public void testAnUpdaterIsNotCalledForARestoreOfAProjectThatIsGone() {
        AtomicInteger callCount = new AtomicInteger(0);
        RestoreService service = createMinimalRestoreService(completionUpdater((entry, project, current) -> {
            callCount.incrementAndGet();
            return current;
        }));
        final ProjectId missing = randomUniqueProjectId();
        final ShardId shardId = new ShardId(randomIdentifier(), randomUUID(), 0);
        final var rip = new RestoreInProgress.Builder().add(
            new RestoreInProgress.Entry(
                UUIDs.randomBase64UUID(),
                new Snapshot(missing, randomIdentifier(), new SnapshotId(randomIdentifier(), randomUUID())),
                RestoreInProgress.State.SUCCESS,
                false,
                List.of(shardId.getIndexName()),
                Map.of(shardId, new RestoreInProgress.ShardRestoreStatus(randomUUID(), RestoreInProgress.State.SUCCESS))
            )
        ).build();

        ClusterState result = service.executeRestoreCleanup(
            ClusterState.builder(ClusterState.EMPTY_STATE).putCustom(RestoreInProgress.TYPE, rip).build()
        );

        assertEquals(0, callCount.get());
        assertTrue(RestoreInProgress.get(result).isEmpty());
    }

    /**
     * Verifies the retry contract documented on {@link RestoreProjectCustomUpdater#onRestoreCompleted}: when
     * the updater throws, the entry is retained in cluster state and the updater is called again on the
     * next cleanup pass.
     */
    public void testOnRestoreCompletedRetriedAfterException() {

        AtomicInteger callCount = new AtomicInteger(0);
        RuntimeException boom = new RuntimeException("transient failure");
        RestoreService service = createMinimalRestoreService(completionUpdater((entry, project, current) -> {
            if (callCount.incrementAndGet() == 1) {
                throw boom;
            }
            return current;
        }));

        ClusterState input = stateWithCompletedRestore();

        // First pass: updater throws — entry must be retained.
        ClusterState afterFirst = service.executeRestoreCleanup(input);
        assertEquals(1, callCount.get());
        assertFalse("entry must be retained after updater exception", RestoreInProgress.get(afterFirst).isEmpty());

        // Second pass: updater succeeds — entry must be removed.
        ClusterState afterSecond = service.executeRestoreCleanup(afterFirst);
        assertEquals(2, callCount.get());
        assertTrue("entry must be removed after successful updater call", RestoreInProgress.get(afterSecond).isEmpty());
    }

    // ---- applyRestoreInitializedListener tests --------------------------------

    /** Builds a single {@link RestoreInProgress.Entry} for use in initialization tests. */
    private static RestoreInProgress.Entry buildRestoreEntry() {
        String nodeId = randomUUID();
        ShardId shardId = new ShardId(randomIdentifier(), randomUUID(), 0);
        Snapshot snapshot = new Snapshot(randomProjectIdOrDefault(), randomIdentifier(), new SnapshotId(randomIdentifier(), randomUUID()));
        return new RestoreInProgress.Entry(
            UUIDs.randomBase64UUID(),
            snapshot,
            RestoreInProgress.State.INIT,
            false,
            List.of(shardId.getIndexName()),
            Map.of(shardId, new RestoreInProgress.ShardRestoreStatus(nodeId))
        );
    }

    private static RestoreProjectCustomUpdater initializationUpdater(
        BiFunction<RestoreInProgress.Entry, Metadata.ProjectCustom, Metadata.ProjectCustom> onInitialized
    ) {
        return new RestoreProjectCustomUpdater() {
            @Override
            public String projectCustomType() {
                return CUSTOM_TYPE;
            }

            @Override
            public Metadata.ProjectCustom onRestoreInitialized(RestoreInProgress.Entry entry, Metadata.ProjectCustom current) {
                return onInitialized.apply(entry, current);
            }
        };
    }

    public void testApplyRestoreInitializedUpdaterPutsTheCustomIntoTheProject() {
        AtomicInteger callCount = new AtomicInteger(0);
        RestoreService service = createMinimalRestoreService(initializationUpdater((entry, current) -> {
            callCount.incrementAndGet();
            assertEquals(new SeenRestores("before"), current);
            return new SeenRestores("after");
        }));

        final var project = ProjectMetadata.builder(randomProjectIdOrDefault()).putCustom(CUSTOM_TYPE, new SeenRestores("before"));
        service.applyRestoreInitializedUpdater(buildRestoreEntry(), project);

        assertEquals(1, callCount.get());
        assertEquals(new SeenRestores("after"), project.getCustom(CUSTOM_TYPE));
    }

    public void testApplyRestoreInitializedUpdaterIsGivenNoCustomWhenTheProjectHasNone() {
        RestoreService service = createMinimalRestoreService(initializationUpdater((entry, current) -> {
            assertNull(current);
            return new SeenRestores("first");
        }));

        final var project = ProjectMetadata.builder(randomProjectIdOrDefault());
        service.applyRestoreInitializedUpdater(buildRestoreEntry(), project);

        assertEquals(new SeenRestores("first"), project.getCustom(CUSTOM_TYPE));
    }

    public void testApplyRestoreInitializedUpdaterSkipsUpdaterWhenEntryNull() {
        AtomicInteger callCount = new AtomicInteger(0);
        RestoreService service = createMinimalRestoreService(initializationUpdater((entry, current) -> {
            callCount.incrementAndGet();
            return current;
        }));

        final var project = ProjectMetadata.builder(randomProjectIdOrDefault());
        service.applyRestoreInitializedUpdater(null, project);

        assertEquals(0, callCount.get());
        assertNull(project.getCustom(CUSTOM_TYPE));
    }

    public void testApplyRestoreInitializedUpdaterDoesNothingWhenNothingIsMaintained() {
        final var project = ProjectMetadata.builder(randomProjectIdOrDefault());
        createMinimalRestoreService().applyRestoreInitializedUpdater(buildRestoreEntry(), project);
        assertNull(project.getCustom(CUSTOM_TYPE));
    }

    /** An updater that throws rejects the restore, because the update that installs it fails. */
    public void testApplyRestoreInitializedUpdaterPropagatesAnException() {
        RestoreService service = createMinimalRestoreService(initializationUpdater((entry, current) -> {
            throw new IllegalStateException("not now");
        }));
        expectThrows(
            IllegalStateException.class,
            () -> service.applyRestoreInitializedUpdater(buildRestoreEntry(), ProjectMetadata.builder(randomProjectIdOrDefault()))
        );
    }

    public void testApplyRestoreCompletedUpdaterRecordsTheResultForTheProject() {
        final var project = ProjectMetadata.builder(randomProjectIdOrDefault()).putCustom(CUSTOM_TYPE, new SeenRestores("before")).build();
        RestoreService service = createMinimalRestoreService(completionUpdater((entry, p, current) -> {
            assertSame(project, p);
            assertEquals(new SeenRestores("before"), current);
            return new SeenRestores("after");
        }));

        final Map<ProjectId, Metadata.ProjectCustom> updated = new HashMap<>();
        service.applyRestoreCompletedUpdater(buildRestoreEntry(), project, updated);

        assertEquals(Map.of(project.id(), new SeenRestores("after")), updated);
    }

    public void testApplyRestoreCompletedUpdaterPrefersACustomAnEarlierEntryChanged() {
        final var project = ProjectMetadata.builder(randomProjectIdOrDefault()).putCustom(CUSTOM_TYPE, new SeenRestores("stored")).build();
        RestoreService service = createMinimalRestoreService(completionUpdater((entry, p, current) -> {
            assertEquals(new SeenRestores("earlier"), current);
            return new SeenRestores("later");
        }));

        final Map<ProjectId, Metadata.ProjectCustom> updated = new HashMap<>(Map.of(project.id(), new SeenRestores("earlier")));
        service.applyRestoreCompletedUpdater(buildRestoreEntry(), project, updated);

        assertEquals(Map.of(project.id(), new SeenRestores("later")), updated);
    }

    /** Returning null means no change, so what an earlier entry of the same cleanup staged for the project must survive. */
    public void testApplyRestoreCompletedUpdaterLeavesTheMapAloneWhenTheUpdaterReturnsNull() {
        final var project = ProjectMetadata.builder(randomProjectIdOrDefault()).build();
        RestoreService service = createMinimalRestoreService(completionUpdater((entry, p, current) -> null));

        final Map<ProjectId, Metadata.ProjectCustom> empty = new HashMap<>();
        service.applyRestoreCompletedUpdater(buildRestoreEntry(), project, empty);
        assertThat(empty, anEmptyMap());

        final Map<ProjectId, Metadata.ProjectCustom> staged = new HashMap<>(Map.of(project.id(), new SeenRestores("earlier")));
        service.applyRestoreCompletedUpdater(buildRestoreEntry(), project, staged);
        assertEquals(Map.of(project.id(), new SeenRestores("earlier")), staged);
    }

    public void testApplyRestoreCompletedUpdaterSkipsAProjectThatIsGone() {
        AtomicInteger callCount = new AtomicInteger(0);
        RestoreService service = createMinimalRestoreService(completionUpdater((entry, p, current) -> {
            callCount.incrementAndGet();
            return new SeenRestores("x");
        }));

        final Map<ProjectId, Metadata.ProjectCustom> updated = new HashMap<>();
        service.applyRestoreCompletedUpdater(buildRestoreEntry(), null, updated);

        assertEquals(0, callCount.get());
        assertThat(updated, anEmptyMap());
    }

    public void testApplyRestoreCompletedUpdaterDoesNothingWhenNothingIsMaintained() {
        final var project = ProjectMetadata.builder(randomProjectIdOrDefault()).build();
        final Map<ProjectId, Metadata.ProjectCustom> updated = new HashMap<>();
        createMinimalRestoreService().applyRestoreCompletedUpdater(buildRestoreEntry(), project, updated);
        assertThat(updated, anEmptyMap());
    }

    /** The cleanup relies on this to retain the entry and retry. */
    public void testApplyRestoreCompletedUpdaterPropagatesAnException() {
        final var project = ProjectMetadata.builder(randomProjectIdOrDefault()).build();
        RestoreService service = createMinimalRestoreService(completionUpdater((entry, p, current) -> {
            throw new IllegalStateException("not now");
        }));
        expectThrows(
            IllegalStateException.class,
            () -> service.applyRestoreCompletedUpdater(buildRestoreEntry(), project, new HashMap<>())
        );
    }

    public void testRestoreWithDifferentShardCountsRequiresNodeSupport() {
        final FeatureService features = mock(FeatureService.class);
        final var snapshot = new Snapshot(ProjectId.DEFAULT, "repo", new SnapshotId("snapshot", randomUUID()));
        expectThrows(
            SnapshotRestoreException.class,
            () -> RestoreService.ensureClusterSupportsRestoreWithDifferentShardCounts(features, ClusterState.EMPTY_STATE, snapshot)
        );
        when(features.clusterHasFeature(ClusterState.EMPTY_STATE, RecoveryFeatures.RESTORE_WITH_DIFFERENT_SHARD_COUNTS)).thenReturn(true);
        RestoreService.ensureClusterSupportsRestoreWithDifferentShardCounts(features, ClusterState.EMPTY_STATE, snapshot);
    }

    public void testRestoreWithDifferentShardCountsPreservesPrimaryTermFloor() {
        final IndexMetadata current = IndexMetadata.builder("target")
            .settings(indexSettings(IndexVersion.current(), 4, 0).put(IndexMetadata.SETTING_INDEX_UUID, randomUUID()))
            .primaryTerm(0, 3)
            .primaryTerm(1, 5)
            .primaryTerm(2, 7)
            .primaryTerm(3, 100)
            .build();
        final IndexMetadata smallSnapshot = IndexMetadata.builder("source")
            .settings(indexSettings(IndexVersion.current(), 2, 0))
            .primaryTerm(0, 1)
            .primaryTerm(1, 2)
            .build();
        final IndexMetadata shrunk = RestoreService.restoreOverExistingIndex(smallSnapshot, current).build();
        assertEquals(current.getIndex(), shrunk.getIndex());
        assertEquals(2, shrunk.getNumberOfShards());
        assertEquals(100, shrunk.primaryTerm(0));
        assertEquals(100, shrunk.primaryTerm(1));
        final IndexMetadata largeSnapshot = IndexMetadata.builder("source")
            .settings(indexSettings(IndexVersion.current(), 4, 0))
            .primaryTerm(0, 1)
            .primaryTerm(1, 2)
            .primaryTerm(2, 3)
            .primaryTerm(3, 4)
            .build();
        final IndexMetadata expanded = RestoreService.restoreOverExistingIndex(largeSnapshot, shrunk).build();
        assertEquals(current.getIndex(), expanded.getIndex());
        assertEquals(4, expanded.getNumberOfShards());
        for (int shard = 0; shard < 4; shard++) {
            assertEquals(100, expanded.primaryTerm(shard));
        }
        assertNotEquals(
            shrunk.getSettings().get(IndexMetadata.SETTING_HISTORY_UUID),
            expanded.getSettings().get(IndexMetadata.SETTING_HISTORY_UUID)
        );
    }

    /**
     * A snapshot never captures an index's resharding metadata (shard snapshots fail while resharding is in progress, and
     * {@code BlobStoreRepository#adjustIndexMetadataIfNeeded} strips it at finalize time otherwise), so restoring over an
     * index that is being resharded must discard the current resharding metadata rather than carry it forward.
     */
    public void testRestoreOverExistingIndexDiscardsReshardingMetadata() {
        final IndexMetadata current = IndexMetadata.builder("target")
            .settings(indexSettings(IndexVersion.current(), 4, 0).put(IndexMetadata.SETTING_INDEX_UUID, randomUUID()))
            .reshardingMetadata(IndexReshardingMetadata.newSplitByMultiple(2, 2))
            .build();
        final IndexMetadata snapshotIndexMetadata = IndexMetadata.builder("source")
            .settings(indexSettings(IndexVersion.current(), 2, 0))
            .build();
        final IndexMetadata restored = RestoreService.restoreOverExistingIndex(snapshotIndexMetadata, current).build();
        assertEquals(2, restored.getNumberOfShards());
        assertNull(restored.getReshardingMetadata());
    }

    // ---- restore-over-open-index guard tests ---------------------------------------------

    /**
     * A restore over an open index must refuse to publish the transition until every node in the cluster supports
     * {@link RecoveryFeatures#RESTORE_OVER_OPEN_INDEX_RECREATES_INDEX_SERVICE}, since a node without it cannot safely recreate the
     * {@code IndexService} for the resulting open-to-open history-UUID change.
     */
    public void testRestoreOverOpenIndexRejectsWhenNodeFeatureMissing() {
        final FeatureService featureService = mock(FeatureService.class);
        when(featureService.clusterHasFeature(any(), eq(RecoveryFeatures.RESTORE_OVER_OPEN_INDEX_RECREATES_INDEX_SERVICE))).thenReturn(
            false
        );
        final Snapshot snapshot = new Snapshot(ProjectId.DEFAULT, "test-repo", new SnapshotId("test-snap", randomUUID()));

        final SnapshotRestoreException e = expectThrows(
            SnapshotRestoreException.class,
            () -> RestoreService.ensureClusterSupportsRestoreOverOpenIndex(featureService, ClusterState.EMPTY_STATE, snapshot)
        );
        assertThat(e.getMessage(), containsString("not every node"));
    }

    /**
     * The caller resolves the exact destination {@link Index} (name and UUID) before submitting the restore, precisely so that an index
     * deleted and recreated under the same name is never silently adopted as the destination: the exact-identity check must reject a
     * resolved identity that no longer matches the index now present under that name.
     */
    public void testRestoreOverOpenIndexRejectsExactIdentityMismatch() {
        final IndexMetadata currentIndexMetadata = IndexMetadata.builder("test-idx")
            .settings(indexSettings(IndexVersion.current(), 1, 0))
            .build();
        final Snapshot snapshot = new Snapshot(ProjectId.DEFAULT, "test-repo", new SnapshotId("test-snap", randomUUID()));
        // same name, different UUID: the identity the caller resolved is stale relative to the index now present
        final Index staleIndex = new Index(currentIndexMetadata.getIndex().getName(), UUIDs.randomBase64UUID());

        final SnapshotRestoreException e = expectThrows(
            SnapshotRestoreException.class,
            () -> RestoreService.validateExistingOpenIndexForRestore(
                snapshot,
                ClusterState.EMPTY_STATE,
                ProjectId.DEFAULT,
                currentIndexMetadata,
                staleIndex,
                false
            )
        );
        assertThat(e.getMessage(), containsString("no longer exists in the cluster state"));
    }

    /**
     * The caller resolves the destination as open, but it can be closed by a concurrent operation before this cluster-state update is
     * published (closing keeps the same index UUID, so the exact-identity check still passes). The open-index restore path assumes an
     * open-to-open transition, so it must reject a destination that is no longer open rather than proceed, and this is enforced at runtime
     * (not merely asserted) so the guarantee holds in production where assertions are disabled.
     */
    public void testRestoreOverOpenIndexRejectsIndexThatIsNoLongerOpen() {
        final IndexMetadata closedIndexMetadata = IndexMetadata.builder("test-idx")
            .settings(indexSettings(IndexVersion.current(), 1, 0))
            .state(IndexMetadata.State.CLOSE)
            .build();
        final Snapshot snapshot = new Snapshot(ProjectId.DEFAULT, "test-repo", new SnapshotId("test-snap", randomUUID()));

        final SnapshotRestoreException e = expectThrows(
            SnapshotRestoreException.class,
            () -> RestoreService.validateExistingOpenIndexForRestore(
                snapshot,
                ClusterState.EMPTY_STATE,
                ProjectId.DEFAULT,
                closedIndexMetadata,
                closedIndexMetadata.getIndex(),
                false
            )
        );
        assertThat(e.getMessage(), containsString("no longer open"));
    }

    private static SnapshotInfo createSnapshotInfo(Snapshot snapshot, Boolean includeGlobalState) {
        var shards = randomIntBetween(0, 100);
        return new SnapshotInfo(
            snapshot,
            List.of(),
            List.of(),
            List.of(),
            randomAlphaOfLengthBetween(10, 100),
            IndexVersion.current(),
            randomNonNegativeLong(),
            randomNonNegativeLong(),
            shards,
            shards,
            List.of(),
            includeGlobalState,
            Map.of(),
            SnapshotState.SUCCESS,
            Map.of()
        );
    }

    /**
     * Tests that calling restoreSnapshotOverOpenIndices a second time with the same restoreUUID is a no-op.
     */
    public void testRestoreOverOpenIndicesIdempotentRetryIsANoOp() throws Exception {
        final String restoreUUID = UUIDs.randomBase64UUID();
        final RecordingMeterRegistry meterRegistry = new RecordingMeterRegistry();
        withOpenIndexRestoreHarness(new RestoreMetrics(meterRegistry, m -> {}, m -> {}, m -> {}, m -> {}, m -> {}), fixture -> {
            PlainActionFuture<RestoreService.RestoreCompletionResponse> first = new PlainActionFuture<>();
            fixture.restoreService()
                .restoreSnapshotOverOpenIndices(
                    ProjectId.DEFAULT,
                    fixture.snapshot(),
                    fixture.snapshotInfo(),
                    TEST_REQUEST_TIMEOUT,
                    restoreUUID,
                    List.of(fixture.target()),
                    first
                );
            first.actionGet(TimeValue.timeValueSeconds(10));

            final ClusterState afterFirstCall = fixture.clusterService().state();
            final String historyUuidAfterFirstCall = historyUuid(afterFirstCall, fixture.index().getName());
            assertThat(historyUuidAfterFirstCall, notNullValue());
            assertThat(Iterables.size(RestoreInProgress.get(afterFirstCall)), equalTo(1L));

            PlainActionFuture<RestoreService.RestoreCompletionResponse> second = new PlainActionFuture<>();
            fixture.restoreService()
                .restoreSnapshotOverOpenIndices(
                    ProjectId.DEFAULT,
                    fixture.snapshot(),
                    fixture.snapshotInfo(),
                    TEST_REQUEST_TIMEOUT,
                    restoreUUID,
                    List.of(fixture.target()),
                    second
                );
            second.actionGet(TimeValue.timeValueSeconds(10));

            final ClusterState afterSecondCall = fixture.clusterService().state();
            assertThat(historyUuid(afterSecondCall, fixture.index().getName()), equalTo(historyUuidAfterFirstCall));
            assertThat(Iterables.size(RestoreInProgress.get(afterSecondCall)), equalTo(1L));

            // the restore was started once, once its entry was published, and the retry did not start it again
            final List<Measurement> started = meterRegistry.getRecorder()
                .getMeasurements(InstrumentType.LONG_COUNTER, RestoreMetrics.RESTORES_STARTED_TOTAL);
            assertThat(started.size(), equalTo(1));
            assertThat(started.getFirst().getLong(), equalTo(1L));
            assertThat(started.getFirst().attributes(), equalTo(Map.of(RestoreMetrics.REPORT_SHARD_RESTORING_ATTRIBUTE, false)));
        });
    }

    /**
     * A restore is recorded as completed once the published cleanup removes its completed entry. A restore still in progress, and a
     * completed one kept for the next cleanup because recording its completion failed, are not recorded.
     */
    public void testRecordRemovedRestores() {
        final RecordingMeterRegistry meterRegistry = new RecordingMeterRegistry();
        final RestoreService service = createMinimalRestoreService(
            RestoreProjectCustomUpdater.NOOP,
            new RestoreMetrics(meterRegistry, m -> {}, m -> {}, m -> {}, m -> {}, m -> {})
        );
        final boolean reportShardRestoring = randomBoolean();
        final RestoreInProgress.Entry removed = restoreEntryWithOneShard(RestoreInProgress.State.SUCCESS, reportShardRestoring);
        final RestoreInProgress.Entry retained = restoreEntryWithOneShard(RestoreInProgress.State.FAILURE, randomBoolean());
        final RestoreInProgress.Entry inProgress = restoreEntryWithOneShard(RestoreInProgress.State.STARTED, randomBoolean());
        final ClusterState oldState = ClusterState.builder(ClusterName.DEFAULT)
            .putCustom(RestoreInProgress.TYPE, new RestoreInProgress.Builder().add(removed).add(retained).add(inProgress).build())
            .build();
        final ClusterState newState = ClusterState.builder(oldState)
            .putCustom(RestoreInProgress.TYPE, new RestoreInProgress.Builder().add(retained).add(inProgress).build())
            .build();

        service.recordRemovedRestores(oldState, newState);

        final List<Measurement> completed = meterRegistry.getRecorder()
            .getMeasurements(InstrumentType.LONG_COUNTER, RestoreMetrics.RESTORES_COMPLETED_TOTAL);
        assertThat(completed.size(), equalTo(1));
        assertThat(
            completed.getFirst().attributes(),
            equalTo(
                Map.of(RestoreMetrics.REPORT_SHARD_RESTORING_ATTRIBUTE, reportShardRestoring, RestoreMetrics.OUTCOME_ATTRIBUTE, "success")
            )
        );
        final List<Measurement> shards = meterRegistry.getRecorder()
            .getMeasurements(InstrumentType.LONG_HISTOGRAM, RestoreMetrics.RESTORES_SHARDS_HISTOGRAM);
        assertThat(shards.size(), equalTo(1));
        assertThat(shards.getFirst().getLong(), equalTo(1L));
    }

    /** A restore entry with one shard, which has succeeded or failed to match a completed {@code state}, or is still restoring. */
    private static RestoreInProgress.Entry restoreEntryWithOneShard(RestoreInProgress.State state, boolean reportShardRestoring) {
        final ShardId shardId = new ShardId(randomIdentifier(), randomUUID(), 0);
        return new RestoreInProgress.Entry(
            randomUUID(),
            new Snapshot(ProjectId.DEFAULT, randomIdentifier(), new SnapshotId(randomIdentifier(), randomUUID())),
            state,
            false,
            List.of(shardId.getIndexName()),
            Map.of(
                shardId,
                state.completed()
                    ? new RestoreInProgress.ShardRestoreStatus(randomIdentifier(), state)
                    : new RestoreInProgress.ShardRestoreStatus(randomIdentifier())
            ),
            reportShardRestoring
        );
    }

    /**
     * This test shows that {@link RestoreService#restoreSnapshotOverOpenIndices} is not idempotent across completed restores. It protects
     * against two in-flight restores at the same time only.It holds only while the first restore's {@link RestoreInProgress} entry exists.
     * That entry is transient ({@code removeCompletedRestoresFromClusterState} removes it once the restore completes). And because
     * restoring over an open index preserves the destination's index UUID, the exact-identity check still passes on a retry after the entry
     * is gone. So a same-{@code restoreUUID} retry is <em>not</em> deduplicated once cleaned up. It starts a fresh restore and creates a
     * new history UUID. Guaranteeing at-most-once across the full lifecycle is the caller's responsibility (see
     * {@link RestoreService#restoreSnapshotOverOpenIndices}).
     */
    public void testRestoreOverOpenIndicesRetryAfterCompletionIsNotDeduplicated() throws Exception {
        final String restoreUUID = UUIDs.randomBase64UUID();
        withOpenIndexRestoreHarness(fixture -> {
            PlainActionFuture<RestoreService.RestoreCompletionResponse> first = new PlainActionFuture<>();
            fixture.restoreService()
                .restoreSnapshotOverOpenIndices(
                    ProjectId.DEFAULT,
                    fixture.snapshot(),
                    fixture.snapshotInfo(),
                    TEST_REQUEST_TIMEOUT,
                    restoreUUID,
                    List.of(fixture.target()),
                    first
                );
            first.actionGet(TimeValue.timeValueSeconds(10));

            final ClusterState afterFirstCall = fixture.clusterService().state();
            final String historyUuidAfterFirstCall = historyUuid(afterFirstCall, fixture.index().getName());
            assertThat(historyUuidAfterFirstCall, notNullValue());
            assertThat(Iterables.size(RestoreInProgress.get(afterFirstCall)), equalTo(1L));

            // Simulate the completed-restore cleanup that removeCompletedRestoresFromClusterState() performs once the restore finishes. The
            // harness's restore never truly completes (routing is mocked), so strip the entry directly to reach the post-cleanup state.
            ClusterServiceUtils.setState(
                fixture.clusterService(),
                ClusterState.builder(afterFirstCall).putCustom(RestoreInProgress.TYPE, RestoreInProgress.EMPTY).build()
            );
            assertThat(Iterables.size(RestoreInProgress.get(fixture.clusterService().state())), equalTo(0L));

            PlainActionFuture<RestoreService.RestoreCompletionResponse> second = new PlainActionFuture<>();
            fixture.restoreService()
                .restoreSnapshotOverOpenIndices(
                    ProjectId.DEFAULT,
                    fixture.snapshot(),
                    fixture.snapshotInfo(),
                    TEST_REQUEST_TIMEOUT,
                    restoreUUID,
                    List.of(fixture.target()),
                    second
                );
            second.actionGet(TimeValue.timeValueSeconds(10));

            // The retry was not deduplicated: a fresh restore was initialized, minting a new history UUID and installing a new entry.
            final ClusterState afterRetry = fixture.clusterService().state();
            assertThat(historyUuid(afterRetry, fixture.index().getName()), not(equalTo(historyUuidAfterFirstCall)));
            assertThat(Iterables.size(RestoreInProgress.get(afterRetry)), equalTo(1L));
        });
    }

    /**
     * A retry with the same restore UUID while the first restore's entry still exists applies nothing, so it cannot change the flag the
     * first call set, whichever way the retry asks.
     */
    public void testRestoreOverOpenIndicesRetryWithOppositeFlagKeepsTheFirstCallsFlag() throws Exception {
        for (boolean firstCallReports : new boolean[] { true, false }) {
            final String restoreUUID = UUIDs.randomBase64UUID();
            withOpenIndexRestoreHarness(fixture -> {
                restoreOverOpenIndices(fixture, restoreUUID, firstCallReports);
                restoreOverOpenIndices(fixture, restoreUUID, firstCallReports == false);

                final RestoreInProgress restoreInProgress = RestoreInProgress.get(fixture.clusterService().state());
                assertThat(Iterables.size(restoreInProgress), equalTo(1L));
                assertThat(restoreInProgress.get(restoreUUID).reportShardRestoring(), equalTo(firstCallReports));
            });
        }
    }

    /**
     * The flag lives only on the restore's entry. Once that entry is gone, for example because it was lost in a master failover, a
     * resubmission with the same restore UUID starts a fresh restore whose flag is the one the new call passes, not the one the earlier
     * restore had. A caller that wants its shards reported has to pass the flag every time it submits.
     */
    public void testRestoreOverOpenIndicesAfterTheEntryIsGoneTheNewCallsFlagApplies() throws Exception {
        for (boolean firstCallReports : new boolean[] { true, false }) {
            final String restoreUUID = UUIDs.randomBase64UUID();
            withOpenIndexRestoreHarness(fixture -> {
                restoreOverOpenIndices(fixture, restoreUUID, firstCallReports);

                // As in testRestoreOverOpenIndicesRetryAfterCompletionIsNotDeduplicated, strip the entry to reach the state after cleanup.
                ClusterServiceUtils.setState(
                    fixture.clusterService(),
                    ClusterState.builder(fixture.clusterService().state())
                        .putCustom(RestoreInProgress.TYPE, RestoreInProgress.EMPTY)
                        .build()
                );
                restoreOverOpenIndices(fixture, restoreUUID, firstCallReports == false);

                final RestoreInProgress restoreInProgress = RestoreInProgress.get(fixture.clusterService().state());
                assertThat(Iterables.size(restoreInProgress), equalTo(1L));
                assertThat(restoreInProgress.get(restoreUUID).reportShardRestoring(), equalTo(firstCallReports == false));
            });
        }
    }

    /**
     * An empty {@code targets} list is a caller error for this internal entry point. It is rejected up front rather than submitting a
     * restore that does nothing, which was probably not the user's intention.
     */
    public void testRestoreOverOpenIndicesRejectsEmptyTargets() throws Exception {
        withOpenIndexRestoreHarness(fixture -> {
            final IllegalArgumentException e = expectThrows(
                IllegalArgumentException.class,
                () -> fixture.restoreService()
                    .restoreSnapshotOverOpenIndices(
                        ProjectId.DEFAULT,
                        fixture.snapshot(),
                        fixture.snapshotInfo(),
                        TEST_REQUEST_TIMEOUT,
                        UUIDs.randomBase64UUID(),
                        List.of(),
                        ActionListener.noop()
                    )
            );
            assertThat(e.getMessage(), equalTo("targets must not be empty"));
            assertThat(
                "a rejected call must not initialize a restore",
                Iterables.size(RestoreInProgress.get(fixture.clusterService().state())),
                equalTo(0L)
            );
        });
    }

    /**
     * A restore whose snapshot names a project that does not exist in the cluster state is rejected when the cluster-state update runs,
     * surfacing the failure through the listener rather than mutating anything.
     */
    public void testRestoreOverOpenIndicesRejectsMissingProject() throws Exception {
        withOpenIndexRestoreHarness(fixture -> {
            final ProjectId missingProject = ProjectId.fromId("does-not-exist");
            final Snapshot snapshotInMissingProject = new Snapshot(
                missingProject,
                fixture.snapshot().getRepository(),
                fixture.snapshot().getSnapshotId()
            );
            final PlainActionFuture<RestoreService.RestoreCompletionResponse> future = new PlainActionFuture<>();
            fixture.restoreService()
                .restoreSnapshotOverOpenIndices(
                    missingProject,
                    snapshotInMissingProject,
                    fixture.snapshotInfo(),
                    TEST_REQUEST_TIMEOUT,
                    UUIDs.randomBase64UUID(),
                    List.of(fixture.target()),
                    future
                );
            final SnapshotRestoreException e = expectThrows(
                SnapshotRestoreException.class,
                () -> future.actionGet(TimeValue.timeValueSeconds(10))
            );
            assertThat(e.getMessage(), containsString("project [" + missingProject + "] does not exist"));
            assertThat(
                "a rejected restore must not initialize an entry",
                Iterables.size(RestoreInProgress.get(fixture.clusterService().state())),
                equalTo(0L)
            );
        });
    }

    private static String historyUuid(ClusterState state, String indexName) {
        return state.metadata().getProject(ProjectId.DEFAULT).index(indexName).getSettings().get(IndexMetadata.SETTING_HISTORY_UUID);
    }

    private record OpenIndexRestoreFixture(
        RestoreService restoreService,
        ClusterService clusterService,
        Index index,
        Snapshot snapshot,
        SnapshotInfo snapshotInfo,
        IndexId snapshotIndexId,
        IndexMetadata snapshotIndexMetadata
    ) {
        RestoreService.OpenIndexRestoreTarget target() {
            return target(index);
        }

        RestoreService.OpenIndexRestoreTarget target(Index destinationIndex) {
            return new RestoreService.OpenIndexRestoreTarget(destinationIndex, snapshotIndexId, snapshotIndexMetadata);
        }
    }

    private interface OpenIndexRestoreTestBody {
        void run(OpenIndexRestoreFixture fixture) throws Exception;
    }

    private static void restoreOverOpenIndices(OpenIndexRestoreFixture fixture, String restoreUUID, boolean reportShardRestoring) {
        final PlainActionFuture<RestoreService.RestoreCompletionResponse> future = new PlainActionFuture<>();
        fixture.restoreService()
            .restoreSnapshotOverOpenIndices(
                ProjectId.DEFAULT,
                fixture.snapshot(),
                fixture.snapshotInfo(),
                TEST_REQUEST_TIMEOUT,
                restoreUUID,
                reportShardRestoring,
                List.of(fixture.target()),
                future
            );
        future.actionGet(TimeValue.timeValueSeconds(10));
    }

    /**
     * Builds a real, single-node {@link ClusterService} (via {@link ClusterServiceUtils}) with one open index, and a {@link RestoreService}
     * wired to it. Dependencies that the open-index restore validation path never reaches (index creation, mapping/version verification
     * beyond a pass-through, shard limits, system indices, file settings) are mocked or stubbed with no-ops. Constructing the real
     * equivalents would require an unrelated mapper/x-content registry setup this test does not exercise.
     */
    private void withOpenIndexRestoreHarness(OpenIndexRestoreTestBody body) throws Exception {
        withOpenIndexRestoreHarness(RestoreMetrics.NOOP, body);
    }

    private void withOpenIndexRestoreHarness(RestoreMetrics restoreMetrics, OpenIndexRestoreTestBody body) throws Exception {
        final ThreadPool threadPool = new TestThreadPool(getTestName());
        try (ClusterService clusterService = ClusterServiceUtils.createClusterService(threadPool)) {
            final ClusterState initial = clusterService.state();
            final DiscoveryNode localNode = initial.nodes().getLocalNode();

            final IndexMetadata indexMetadata = IndexMetadata.builder("test-idx")
                .settings(indexSettings(IndexVersion.current(), 1, 0))
                .build();
            final Index index = indexMetadata.getIndex();

            final IndexRoutingTable.Builder indexRoutingTable = IndexRoutingTable.builder(index);
            indexRoutingTable.addShard(
                TestShardRouting.newShardRouting(new ShardId(index, 0), localNode.getId(), true, ShardRoutingState.STARTED)
            );

            final ClusterState state = ClusterState.builder(initial)
                .putProjectMetadata(ProjectMetadata.builder(initial.metadata().getProject(ProjectId.DEFAULT)).put(indexMetadata, true))
                .putRoutingTable(
                    ProjectId.DEFAULT,
                    RoutingTable.builder(TestShardRoutingRoleStrategies.DEFAULT_ROLE_ONLY, initial.routingTable(ProjectId.DEFAULT))
                        .add(indexRoutingTable)
                        .build()
                )
                .build();
            ClusterServiceUtils.setState(clusterService, state);

            final RepositoriesService repositoriesService = mock(RepositoriesService.class);
            when(repositoriesService.getPreRestoreVersionChecks()).thenReturn(List.of());

            final AllocationService allocationService = mock(AllocationService.class);
            when(allocationService.getShardRoutingRoleStrategy()).thenReturn(TestShardRoutingRoleStrategies.DEFAULT_ROLE_ONLY);
            when(allocationService.reroute(any(), any(), any())).thenAnswer(invocation -> {
                ActionListener<Void> rerouteListener = invocation.getArgument(2);
                rerouteListener.onResponse(null);
                return invocation.getArgument(0);
            });

            final IndexMetadataVerifier indexMetadataVerifier = mock(IndexMetadataVerifier.class);
            when(indexMetadataVerifier.verifyIndexMetadata(any(), any(), any())).thenAnswer(invocation -> invocation.getArgument(0));

            // the open-index restore path checks this feature at publish time; the harness exercises the happy path, so advertise support
            final FeatureService featureService = mock(FeatureService.class);
            when(featureService.clusterHasFeature(any(), eq(RecoveryFeatures.RESTORE_OVER_OPEN_INDEX_RECREATES_INDEX_SERVICE))).thenReturn(
                true
            );

            final RestoreService restoreService = new RestoreService(
                clusterService,
                repositoriesService,
                allocationService,
                mock(MetadataCreateIndexService.class),
                indexMetadataVerifier,
                mock(ShardLimitValidator.class),
                EmptySystemIndices.INSTANCE,
                mock(IndicesService.class),
                mock(FileSettingsService.class),
                threadPool,
                false,
                IndexMetadataRestoreTransformer.NoOpRestoreTransformer.getInstance(),
                featureService,
                RestoreProjectCustomUpdater.NOOP,
                restoreMetrics,
                SnapshotGlobalStateTransformer.NOOP
            );

            final Snapshot snapshot = new Snapshot(ProjectId.DEFAULT, "test-repo", new SnapshotId("test-snap", randomUUID()));
            final SnapshotInfo snapshotInfo = createSnapshotInfo(snapshot, Boolean.FALSE);
            final IndexId snapshotIndexId = new IndexId(index.getName(), randomUUID());

            body.run(
                new OpenIndexRestoreFixture(restoreService, clusterService, index, snapshot, snapshotInfo, snapshotIndexId, indexMetadata)
            );
        } finally {
            terminate(threadPool);
        }
    }

    /**
     * This tests that a restore over an open index that is being resharded is accepted. Restoring discards the index's resharding
     * metadata along with everything else in {@link RestoreService#restoreOverExistingIndex}, and
     * {@code IndicesClusterStateService#isRestoreHistoryUuidTransition} already tears down and recreates every shard of the index as
     * part of any open-index restore, which safely unwinds the in-progress split too.
     */
    public void testRestoreOverOpenIndexAllowsReshardingIndex() {
        final IndexMetadata currentIndexMetadata = IndexMetadata.builder("test-idx")
            .settings(indexSettings(IndexVersion.current(), 2, 0))
            .reshardingMetadata(IndexReshardingMetadata.newSplitByMultiple(2, 2))
            .build();
        final Index index = currentIndexMetadata.getIndex();
        final ClusterState state = ClusterState.builder(ClusterState.EMPTY_STATE)
            .putProjectMetadata(ProjectMetadata.builder(ProjectId.DEFAULT).put(currentIndexMetadata, false))
            .build();
        final Snapshot snapshot = new Snapshot(ProjectId.DEFAULT, "test-repo", new SnapshotId("test-snap", randomUUID()));

        // Does not throw, even though the index is actively being resharded.
        RestoreService.validateExistingOpenIndexForRestore(snapshot, state, ProjectId.DEFAULT, currentIndexMetadata, index, false);
    }

    public void testRestoreEncryptedDataWithoutEncryptedDataInSnapshot() {
        assumeTrue("encrypted_data needs the feature flag", SnapshotEncryptedData.FEATURE_FLAG.isEnabled());
        final Metadata metadata = Metadata.builder().build();
        final SnapshotInfo snapshotInfo = snapshotInfoWithEncryptedData(randomBoolean() ? SnapshotEncryptedData.TYPE_NONE : null);
        final SnapshotEncryptedData encryptedData = randomBoolean()
            ? new SnapshotEncryptedData(SnapshotEncryptedData.TYPE_NONE, null, null)
            : null;

        assertThat(
            RestoreService.restoreEncryptedData(failingTransformer(), ProjectId.DEFAULT, snapshotInfo, encryptedData, metadata).metadata(),
            sameInstance(metadata)
        );

        assertThat(
            RestoreService.restoreEncryptedData(failingTransformer(), ProjectId.DEFAULT, snapshotInfo, passwordEncryptedData(), metadata)
                .metadata(),
            sameInstance(metadata)
        );
        assertWarnings("snapshot [" + snapshotInfo.snapshot() + "] contains no encrypted data, ignoring [encrypted_data]");
    }

    public void testRestoreEncryptedDataRequiresEncryptedData() {
        assumeTrue("encrypted_data needs the feature flag", SnapshotEncryptedData.FEATURE_FLAG.isEnabled());
        final IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> RestoreService.restoreEncryptedData(
                failingTransformer(),
                ProjectId.DEFAULT,
                snapshotInfoWithEncryptedData(SnapshotEncryptedData.TYPE_PASSWORD),
                null,
                Metadata.builder().build()
            )
        );
        assertThat(e.getMessage(), containsString("contains encrypted data under password_id [pw-1]"));
    }

    public void testRestoreEncryptedDataEncryptionFailureNamesSnapshot() {
        assumeTrue("encrypted_data needs the feature flag", SnapshotEncryptedData.FEATURE_FLAG.isEnabled());
        final ElasticsearchStatusException cause = new ElasticsearchStatusException(
            "encryption unavailable",
            randomFrom(RestStatus.SERVICE_UNAVAILABLE, RestStatus.BAD_REQUEST, RestStatus.INTERNAL_SERVER_ERROR)
        );
        final ElasticsearchStatusException e = expectThrows(
            ElasticsearchStatusException.class,
            () -> RestoreService.restoreEncryptedData(
                throwingTransformer(cause),
                ProjectId.DEFAULT,
                snapshotInfoWithEncryptedData(SnapshotEncryptedData.TYPE_PASSWORD),
                passwordEncryptedData(),
                Metadata.builder().build()
            )
        );
        assertThat(e.status(), equalTo(cause.status()));
        assertThat(e.getMessage(), containsString("cannot restore the encrypted data in snapshot ["));
        assertThat(e.getMessage(), containsString(":repo:snap/"));
        assertThat(e.getMessage(), endsWith("(use [encrypted_data.type] [none] to skip it): encryption unavailable"));
        assertThat(e.getCause(), sameInstance(cause));
    }

    public void testRestoreEncryptedDataInvalidArgumentNamesSnapshot() {
        assumeTrue("encrypted_data needs the feature flag", SnapshotEncryptedData.FEATURE_FLAG.isEnabled());
        final IllegalArgumentException cause = new IllegalArgumentException(
            randomFrom("the encrypted_data password is incorrect", "unsupported serialization version [255]")
        );
        final SnapshotInfo snapshotInfo = snapshotInfoWithEncryptedData(SnapshotEncryptedData.TYPE_PASSWORD);
        final IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> RestoreService.restoreEncryptedData(
                throwingTransformer(cause),
                ProjectId.DEFAULT,
                snapshotInfo,
                passwordEncryptedData(),
                Metadata.builder().build()
            )
        );
        assertThat(
            e.getMessage(),
            equalTo(
                "cannot restore the encrypted data in snapshot ["
                    + snapshotInfo.snapshot()
                    + "] under password_id [pw-1]: "
                    + cause.getMessage()
                    + " (use [encrypted_data.type] [none] to skip it)"
            )
        );
        assertThat(e.getCause(), sameInstance(cause));
    }

    public void testRestoreEncryptedDataValidatorFailureNamesSnapshot() {
        assumeTrue("encrypted_data needs the feature flag", SnapshotEncryptedData.FEATURE_FLAG.isEnabled());
        final ElasticsearchStatusException cause = new ElasticsearchStatusException("key was rotated", RestStatus.SERVICE_UNAVAILABLE);
        final Metadata metadata = Metadata.builder().build();
        final SnapshotGlobalStateTransformer transformer = new SnapshotGlobalStateTransformer() {
            @Override
            public RestoreTransformation transformForRestore(ProjectId projectId, Metadata metadata, SecureString password) {
                return new RestoreTransformation(metadata, state -> { throw cause; });
            }
        };
        final SnapshotGlobalStateTransformer.RestoreTransformation transformation = RestoreService.restoreEncryptedData(
            transformer,
            ProjectId.DEFAULT,
            snapshotInfoWithEncryptedData(SnapshotEncryptedData.TYPE_PASSWORD),
            passwordEncryptedData(),
            metadata
        );
        assertThat(transformation.metadata(), sameInstance(metadata));

        final ElasticsearchStatusException e = expectThrows(
            ElasticsearchStatusException.class,
            () -> transformation.validator().accept(ClusterState.EMPTY_STATE)
        );
        assertThat(e.status(), equalTo(RestStatus.SERVICE_UNAVAILABLE));
        assertThat(e.getMessage(), containsString("cannot restore the encrypted data in snapshot ["));
        assertThat(e.getMessage(), containsString(":repo:snap/"));
        assertThat(e.getMessage(), endsWith("]: key was rotated"));
        assertThat(e.getCause(), sameInstance(cause));
    }

    private static SnapshotInfo snapshotInfoWithEncryptedData(String encryptedDataType) {
        return new SnapshotInfo(
            new Snapshot(ProjectId.DEFAULT, "repo", new SnapshotId("snap", UUIDs.randomBase64UUID())),
            List.of(),
            List.of(),
            List.of(),
            null,
            1L,
            0,
            List.of(),
            true,
            Map.of(),
            0L,
            Map.of(),
            encryptedDataType,
            SnapshotEncryptedData.TYPE_PASSWORD.equals(encryptedDataType) ? "pw-1" : null
        );
    }

    private static SnapshotEncryptedData passwordEncryptedData() {
        return new SnapshotEncryptedData(
            SnapshotEncryptedData.TYPE_PASSWORD,
            new SecureString("correct-horse-battery".toCharArray()),
            null
        );
    }

    private static SnapshotGlobalStateTransformer failingTransformer() {
        return new SnapshotGlobalStateTransformer() {
            @Override
            public RestoreTransformation transformForRestore(ProjectId projectId, Metadata metadata, SecureString password) {
                throw new AssertionError("must not be called");
            }
        };
    }

    private static SnapshotGlobalStateTransformer throwingTransformer(RuntimeException e) {
        return new SnapshotGlobalStateTransformer() {
            @Override
            public RestoreTransformation transformForRestore(ProjectId projectId, Metadata metadata, SecureString password) {
                throw e;
            }
        };
    }
}
