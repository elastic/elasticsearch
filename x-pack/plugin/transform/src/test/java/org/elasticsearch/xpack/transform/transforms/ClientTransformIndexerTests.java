/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.transform.transforms;

import org.apache.lucene.search.TotalHits;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ElasticsearchSecurityException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.LatchedActionListener;
import org.elasticsearch.action.search.ClosePointInTimeRequest;
import org.elasticsearch.action.search.ClosePointInTimeResponse;
import org.elasticsearch.action.search.OpenPointInTimeRequest;
import org.elasticsearch.action.search.OpenPointInTimeResponse;
import org.elasticsearch.action.search.SearchContextMissingNodesException;
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.action.support.ActionTestUtils;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.client.internal.ParentTaskAssigningClient;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.block.ClusterBlockLevel;
import org.elasticsearch.cluster.block.ClusterBlocks;
import org.elasticsearch.cluster.metadata.IndexNameExpressionResolver;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.CompositeBytesReference;
import org.elasticsearch.common.settings.SecureString;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.search.SearchContextMissingException;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.SearchHits;
import org.elasticsearch.search.builder.PointInTimeBuilder;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.search.crossproject.CrossProjectModeDecider;
import org.elasticsearch.search.internal.ShardSearchContextId;
import org.elasticsearch.search.profile.SearchProfileResults;
import org.elasticsearch.search.suggest.Suggest;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.client.NoOpClient;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.ActionNotFoundTransportException;
import org.elasticsearch.xpack.core.indexing.IndexerState;
import org.elasticsearch.xpack.core.security.cloud.CloudCredential;
import org.elasticsearch.xpack.core.security.cloud.CloudCredentialManager;
import org.elasticsearch.xpack.core.security.cloud.PersistedCloudCredential;
import org.elasticsearch.xpack.core.transform.TransformMetadata;
import org.elasticsearch.xpack.core.transform.action.ValidateTransformAction;
import org.elasticsearch.xpack.core.transform.transforms.QueryConfig;
import org.elasticsearch.xpack.core.transform.transforms.SettingsConfig;
import org.elasticsearch.xpack.core.transform.transforms.SourceConfig;
import org.elasticsearch.xpack.core.transform.transforms.TransformCheckpoint;
import org.elasticsearch.xpack.core.transform.transforms.TransformConfig;
import org.elasticsearch.xpack.core.transform.transforms.TransformConfigTests;
import org.elasticsearch.xpack.core.transform.transforms.TransformEffectiveSettings;
import org.elasticsearch.xpack.core.transform.transforms.TransformIndexerPosition;
import org.elasticsearch.xpack.core.transform.transforms.TransformIndexerStats;
import org.elasticsearch.xpack.core.transform.transforms.TransformProgress;
import org.elasticsearch.xpack.core.transform.transforms.TransformTaskState;
import org.elasticsearch.xpack.core.transform.transforms.persistence.TransformInternalIndexConstants;
import org.elasticsearch.xpack.transform.TransformExtension;
import org.elasticsearch.xpack.transform.TransformNode;
import org.elasticsearch.xpack.transform.TransformServices;
import org.elasticsearch.xpack.transform.action.TransformCloudCredentialManager;
import org.elasticsearch.xpack.transform.checkpoint.CheckpointProvider;
import org.elasticsearch.xpack.transform.checkpoint.TransformCheckpointService;
import org.elasticsearch.xpack.transform.notifications.TransformAuditor;
import org.elasticsearch.xpack.transform.persistence.IndexBasedTransformConfigManager;
import org.elasticsearch.xpack.transform.persistence.SeqNoPrimaryTermAndIndex;
import org.elasticsearch.xpack.transform.transforms.scheduling.TransformScheduler;

import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.stream.IntStream;

import static org.elasticsearch.common.bytes.BytesReferenceTestUtils.equalBytes;
import static org.elasticsearch.xpack.core.security.cloud.CloudCredentialTestUtils.randomPersistedCloudCredential;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class ClientTransformIndexerTests extends ESTestCase {

    public void testAuditOnFinishFrequency() {
        ClientTransformIndexer indexer = createTestIndexer();
        List<Boolean> shouldAudit = IntStream.range(0, 100_000).boxed().map(indexer::shouldAuditOnFinish).toList();

        // Audit every checkpoint for the first 10
        assertTrue(shouldAudit.get(0));
        assertTrue(shouldAudit.get(1));
        assertTrue(shouldAudit.get(10));

        // Then audit every 10 while < 100
        assertFalse(shouldAudit.get(11));
        assertTrue(shouldAudit.get(20));
        assertFalse(shouldAudit.get(29));
        assertTrue(shouldAudit.get(30));
        assertFalse(shouldAudit.get(99));

        // Then audit every 100 < 1000
        assertTrue(shouldAudit.get(100));
        assertFalse(shouldAudit.get(109));
        assertFalse(shouldAudit.get(110));
        assertFalse(shouldAudit.get(199));

        // Then audit every 1000 for the rest of time
        assertFalse(shouldAudit.get(1999));
        assertFalse(shouldAudit.get(2199));
        assertTrue(shouldAudit.get(3000));
        assertTrue(shouldAudit.get(10_000));
        assertFalse(shouldAudit.get(10_999));
        assertTrue(shouldAudit.get(11_000));
        assertFalse(shouldAudit.get(11_001));
        assertFalse(shouldAudit.get(11_999));
    }

    public void testDoSearchGivenNoIndices() {
        ClientTransformIndexer indexer = createTestIndexer();
        SearchRequest searchRequest = new SearchRequest(new String[0]);
        Tuple<String, SearchRequest> namedSearchRequest = new Tuple<>("test", searchRequest);
        indexer.doSearch(
            namedSearchRequest,
            // A search of zero indices should return null rather than attempt to search all indices
            ActionTestUtils.assertNoFailureListener(ESTestCase::assertNull)
        );
    }

    public void testPitInjection() throws InterruptedException {
        // pit must be enabled, otherwise take a random config
        TransformConfig config = new TransformConfig.Builder(TransformConfigTests.randomTransformConfig()).setSettings(
            new SettingsConfig.Builder().setUsePit(true).build()
        ).build();

        try (var threadPool = createThreadPool()) {
            final var client = new PitMockClient(threadPool, true);
            MockClientTransformIndexer indexer = createMockIndexerForPitTest(client, config);

            this.<SearchResponse>assertAsync(listener -> indexer.doNextSearch(0, listener), response -> {
                assertThat(response.pointInTimeId(), equalBytes(new BytesArray("the_pit_id+")));
            });

            assertEquals(1L, client.getPitContextCounter());

            indexer.afterFinishOrFailure();
            assertEquals(0L, client.getPitContextCounter());

            // check its not called again
            indexer.onStop();
            assertEquals(0L, client.getPitContextCounter());

            this.<SearchResponse>assertAsync(listener -> indexer.doNextSearch(0, listener), response -> {
                assertThat(response.pointInTimeId(), equalBytes(new BytesArray("the_pit_id+")));
            });

            this.<SearchResponse>assertAsync(listener -> indexer.doNextSearch(0, listener), response -> {
                assertThat(response.pointInTimeId(), equalBytes(new BytesArray("the_pit_id++")));
            });

            this.<SearchResponse>assertAsync(listener -> indexer.doNextSearch(0, listener), response -> {
                assertThat(response.pointInTimeId(), equalBytes(new BytesArray("the_pit_id+++")));
            });

            assertEquals(1L, client.getPitContextCounter());

            indexer.onStop();
            assertEquals(0L, client.getPitContextCounter());

            this.<SearchResponse>assertAsync(listener -> indexer.doNextSearch(0, listener), response -> {
                assertThat(response.pointInTimeId(), equalBytes(new BytesArray("the_pit_id+")));
            });

            var paceCounter = new AtomicInteger(0);
            client.addBeforeCloseListener(() -> assertThat(paceCounter.getAndIncrement(), equalTo(0)));
            indexer.closePointInTime(() -> assertThat(paceCounter.getAndIncrement(), equalTo(1)));
            assertThat(paceCounter.get(), equalTo(2));
            assertEquals(0L, client.getPitContextCounter());

            this.<SearchResponse>assertAsync(listener -> indexer.doNextSearch(0, listener), response -> {
                assertThat(response.pointInTimeId(), equalBytes(new BytesArray("the_pit_id+")));
            });

            this.<SearchResponse>assertAsync(listener -> indexer.doNextSearch(0, listener), response -> {
                assertThat(response.pointInTimeId(), equalBytes(new BytesArray("the_pit_id++")));
            });

            this.<SearchResponse>assertAsync(listener -> indexer.doNextSearch(0, listener), response -> {
                assertThat(response.pointInTimeId(), equalBytes(new BytesArray("the_pit_id+++")));
            });

            assertEquals(1L, client.getPitContextCounter());

            // throws search context missing:
            this.<SearchResponse>assertAsync(
                listener -> indexer.doNextSearch(0, listener),
                response -> { assertNull(response.pointInTimeId()); }
            );
        }
    }

    public void testPitClosedOnAbort() throws InterruptedException {
        TransformConfig config = new TransformConfig.Builder(TransformConfigTests.randomTransformConfig()).setSettings(
            new SettingsConfig.Builder().setUsePit(true).build()
        ).build();

        try (var threadPool = createThreadPool()) {
            final var client = new PitMockClient(threadPool, true);
            MockClientTransformIndexer indexer = createMockIndexerForPitTest(client, config);

            this.<SearchResponse>assertAsync(listener -> indexer.doNextSearch(0, listener), response -> {
                assertThat(response.pointInTimeId(), equalBytes(new BytesArray("the_pit_id+")));
            });

            assertEquals(1L, client.getPitContextCounter());

            indexer.onAbort();
            assertEquals(0L, client.getPitContextCounter());

            // calling onAbort again should be a no-op
            indexer.onAbort();
            assertEquals(0L, client.getPitContextCounter());
        }
    }

    public void testPitInjectionIfPitNotSupported() throws InterruptedException {
        // pit must be enabled, otherwise take a random config
        TransformConfig config = new TransformConfig.Builder(TransformConfigTests.randomTransformConfig()).setSettings(
            new SettingsConfig.Builder().setUsePit(true).build()
        ).build();

        try (var threadPool = createThreadPool()) {
            final var client = new PitMockClient(threadPool, false);
            MockClientTransformIndexer indexer = createMockIndexerForPitTest(client, config);

            this.<SearchResponse>assertAsync(
                listener -> indexer.doNextSearch(0, listener),
                response -> { assertNull(response.pointInTimeId()); }
            );

            assertEquals(0L, client.getPitContextCounter());

            indexer.afterFinishOrFailure();
            assertEquals(0L, client.getPitContextCounter());

            // check its not called again
            indexer.onStop();
            assertEquals(0L, client.getPitContextCounter());

            this.<SearchResponse>assertAsync(
                listener -> indexer.doNextSearch(0, listener),
                response -> { assertNull(response.pointInTimeId()); }
            );

            this.<SearchResponse>assertAsync(
                listener -> indexer.doNextSearch(0, listener),
                response -> { assertNull(response.pointInTimeId()); }
            );

            this.<SearchResponse>assertAsync(
                listener -> indexer.doNextSearch(0, listener),
                response -> { assertNull(response.pointInTimeId()); }
            );

            assertEquals(0L, client.getPitContextCounter());

            indexer.onStop();
            assertEquals(0L, client.getPitContextCounter());
        }
    }

    public void testDoMaybeRefreshCloudTokenSameIdIsNoop() throws InterruptedException {
        var config = new TransformConfig.Builder(TransformConfigTests.randomTransformConfig()).setCredentialId("k1").build();
        var sameConfig = new TransformConfig.Builder(config).build();
        try (var threadPool = createThreadPool()) {
            var client = new PitMockClient(threadPool, false);
            var configManager = mock(IndexBasedTransformConfigManager.class);
            var cloudCredentialManager = mock(TransformCloudCredentialManager.class);
            var services = new TransformServices(
                configManager,
                mock(TransformCheckpointService.class),
                mock(TransformAuditor.class),
                new TransformScheduler(Clock.systemUTC(), mock(ThreadPool.class), Settings.EMPTY, TimeValue.ZERO),
                mock(TransformNode.class),
                mock(CrossProjectModeDecider.class),
                projectId -> false,
                mock(ProjectResolver.class),
                cloudCredentialManager,
                Clock.systemUTC()
            );

            var indexer = createIndexer(services, client, config);

            this.<Void>assertAsync(listener -> indexer.doMaybeRefreshCloudToken(config, sameConfig, listener), v -> {
                verify(configManager, never()).getTransformCloudCredentialByTokenId(any(), anyBoolean(), any());
                verify(cloudCredentialManager, never()).revokeAndClose(any(), any());
            });
        }
    }

    @SuppressWarnings("unchecked")
    public void testDoMaybeRefreshCloudTokenSwapAndRevoke() throws InterruptedException {
        var prior = new TransformConfig.Builder(TransformConfigTests.randomTransformConfig()).setCredentialId("k1").build();
        var next = new TransformConfig.Builder(prior).setCredentialId("k2").build();
        try (var threadPool = createThreadPool()) {
            var client = new PitMockClient(threadPool, false);
            var configManager = mock(IndexBasedTransformConfigManager.class);
            var freshlyLoaded = randomPersistedCloudCredential("k2");
            doAnswer(invocation -> {
                ActionListener<PersistedCloudCredential> l = invocation.getArgument(2);
                l.onResponse(freshlyLoaded);
                return null;
            }).when(configManager).getTransformCloudCredentialByTokenId(eq("k2"), anyBoolean(), any());

            var cloudCredentialManager = mock(TransformCloudCredentialManager.class);
            var services = new TransformServices(
                configManager,
                mock(TransformCheckpointService.class),
                mock(TransformAuditor.class),
                new TransformScheduler(Clock.systemUTC(), mock(ThreadPool.class), Settings.EMPTY, TimeValue.ZERO),
                mock(TransformNode.class),
                mock(CrossProjectModeDecider.class),
                projectId -> false,
                mock(ProjectResolver.class),
                cloudCredentialManager,
                Clock.systemUTC()
            );

            var context = mock(TransformContext.class);
            var displaced = randomPersistedCloudCredential("k1");
            when(context.replacePersistedCredential(eq(freshlyLoaded))).thenReturn(displaced);

            var indexer = new MockClientTransformIndexer(
                mock(ThreadPool.class),
                mock(ClusterService.class),
                mock(IndexNameExpressionResolver.class),
                mockTransformExtensionWithNoopCloudCreds(),
                services,
                mock(CheckpointProvider.class),
                new AtomicReference<>(IndexerState.STOPPED),
                null,
                new ParentTaskAssigningClient(client, new TaskId("dummy-node:123456")),
                mock(TransformIndexerStats.class),
                prior,
                null,
                new TransformCheckpoint(
                    "transform",
                    Instant.now().toEpochMilli(),
                    0L,
                    Collections.emptyMap(),
                    Instant.now().toEpochMilli()
                ),
                new TransformCheckpoint(
                    "transform",
                    Instant.now().toEpochMilli(),
                    2L,
                    Collections.emptyMap(),
                    Instant.now().toEpochMilli()
                ),
                new SeqNoPrimaryTermAndIndex(1, 1, TransformInternalIndexConstants.LATEST_INDEX_NAME),
                context,
                false
            );

            this.<Void>assertAsync(listener -> indexer.doMaybeRefreshCloudToken(prior, next, listener), v -> {
                verify(context).replacePersistedCredential(eq(freshlyLoaded));
                verify(cloudCredentialManager).revokeCloseAndDelete(eq(prior.getId()), eq(displaced));
            });
        }
    }

    /**
     * Runtime validation must run the source "test query" under the transform's stored cloud credential; otherwise a
     * cross-project source is rejected with FORBIDDEN. Assert {@code validate()} attaches the context credential to the
     * request (so {@link org.elasticsearch.xpack.transform.action.TransportValidateTransformAction} wraps the client and
     * enables cross-project resolution), converts it via the non-closing {@code toCloudCredential}, and never routes
     * through {@code cloudCredentialFromPersisted} (which would close the shared context credential).
     */
    public void testValidateAttachesStoredCloudCredential() throws InterruptedException {
        var config = new TransformConfig.Builder(TransformConfigTests.randomTransformConfig()).setCredentialId("k1").build();
        try (var threadPool = createThreadPool()) {
            var innerClient = mock(Client.class);
            when(innerClient.threadPool()).thenReturn(threadPool);
            var dispatched = new AtomicReference<ValidateTransformAction.Request>();
            doAnswer(invocation -> {
                dispatched.set(invocation.getArgument(1));
                ActionListener<ValidateTransformAction.Response> l = invocation.getArgument(2);
                l.onResponse(new ValidateTransformAction.Response(Collections.emptyMap()));
                return null;
            }).when(innerClient).execute(eq(ValidateTransformAction.INSTANCE), any(), any());

            var transformCloudCredentialManager = mock(TransformCloudCredentialManager.class);
            var services = new TransformServices(
                mock(IndexBasedTransformConfigManager.class),
                mock(TransformCheckpointService.class),
                mock(TransformAuditor.class),
                new TransformScheduler(Clock.systemUTC(), mock(ThreadPool.class), Settings.EMPTY, TimeValue.ZERO),
                mock(TransformNode.class),
                mock(CrossProjectModeDecider.class),
                projectId -> false,
                mock(ProjectResolver.class),
                transformCloudCredentialManager,
                Clock.systemUTC()
            );

            var stored = randomPersistedCloudCredential("k1");
            var context = mock(TransformContext.class);
            when(context.getPersistedCloudCredential()).thenReturn(stored);

            var converted = new CloudCredential(new SecureString("internal-api-key".toCharArray()));
            var coreCredentialManager = mock(CloudCredentialManager.class);
            when(coreCredentialManager.toCloudCredential(stored)).thenReturn(converted);
            var transformExtension = mock(TransformExtension.class);
            when(transformExtension.getCloudCredentialManager()).thenReturn(coreCredentialManager);

            var indexer = new MockClientTransformIndexer(
                mock(ThreadPool.class),
                mock(ClusterService.class),
                mock(IndexNameExpressionResolver.class),
                transformExtension,
                services,
                mock(CheckpointProvider.class),
                new AtomicReference<>(IndexerState.STOPPED),
                null,
                new ParentTaskAssigningClient(innerClient, new TaskId("dummy-node:123456")),
                mock(TransformIndexerStats.class),
                config,
                null,
                TransformCheckpoint.EMPTY,
                TransformCheckpoint.EMPTY,
                new SeqNoPrimaryTermAndIndex(1, 1, TransformInternalIndexConstants.LATEST_INDEX_NAME),
                context,
                false
            );

            this.<ValidateTransformAction.Response>assertAsync(indexer::validate, response -> {
                assertThat(dispatched.get().cloudCredential(), sameInstance(converted));
                verify(coreCredentialManager).toCloudCredential(stored);
                verify(transformCloudCredentialManager, never()).cloudCredentialFromPersisted(any());
            });
        }
    }

    /**
     * When the transform has no stored cloud credential (feature off / never minted), {@code validate()} must not attempt
     * a conversion and must send a credential-less request, which {@code TransportValidateTransformAction} treats as
     * local-only.
     */
    public void testValidateWithoutStoredCredentialSendsNoCredential() throws InterruptedException {
        var config = TransformConfigTests.randomTransformConfig();
        try (var threadPool = createThreadPool()) {
            var innerClient = mock(Client.class);
            when(innerClient.threadPool()).thenReturn(threadPool);
            var dispatched = new AtomicReference<ValidateTransformAction.Request>();
            doAnswer(invocation -> {
                dispatched.set(invocation.getArgument(1));
                ActionListener<ValidateTransformAction.Response> l = invocation.getArgument(2);
                l.onResponse(new ValidateTransformAction.Response(Collections.emptyMap()));
                return null;
            }).when(innerClient).execute(eq(ValidateTransformAction.INSTANCE), any(), any());

            var services = new TransformServices(
                mock(IndexBasedTransformConfigManager.class),
                mock(TransformCheckpointService.class),
                mock(TransformAuditor.class),
                new TransformScheduler(Clock.systemUTC(), mock(ThreadPool.class), Settings.EMPTY, TimeValue.ZERO),
                mock(TransformNode.class),
                mock(CrossProjectModeDecider.class),
                projectId -> false,
                mock(ProjectResolver.class),
                mock(TransformCloudCredentialManager.class),
                Clock.systemUTC()
            );

            var context = mock(TransformContext.class);
            when(context.getPersistedCloudCredential()).thenReturn(null);

            var coreCredentialManager = mock(CloudCredentialManager.class);
            var transformExtension = mock(TransformExtension.class);
            when(transformExtension.getCloudCredentialManager()).thenReturn(coreCredentialManager);

            var indexer = new MockClientTransformIndexer(
                mock(ThreadPool.class),
                mock(ClusterService.class),
                mock(IndexNameExpressionResolver.class),
                transformExtension,
                services,
                mock(CheckpointProvider.class),
                new AtomicReference<>(IndexerState.STOPPED),
                null,
                new ParentTaskAssigningClient(innerClient, new TaskId("dummy-node:123456")),
                mock(TransformIndexerStats.class),
                config,
                null,
                TransformCheckpoint.EMPTY,
                TransformCheckpoint.EMPTY,
                new SeqNoPrimaryTermAndIndex(1, 1, TransformInternalIndexConstants.LATEST_INDEX_NAME),
                context,
                false
            );

            this.<ValidateTransformAction.Response>assertAsync(indexer::validate, response -> {
                assertThat(dispatched.get().cloudCredential(), nullValue());
                verify(coreCredentialManager, never()).toCloudCredential(any());
            });
        }
    }

    public void testDoMaybeRefreshCloudTokenClearsWhenNewIdNull() throws InterruptedException {
        var prior = new TransformConfig.Builder(TransformConfigTests.randomTransformConfig()).setCredentialId("k1").build();
        var next = new TransformConfig.Builder(prior).setCredentialId(null).build();
        try (var threadPool = createThreadPool()) {
            var client = new PitMockClient(threadPool, false);
            var configManager = mock(IndexBasedTransformConfigManager.class);
            var cloudCredentialManager = mock(TransformCloudCredentialManager.class);
            var services = new TransformServices(
                configManager,
                mock(TransformCheckpointService.class),
                mock(TransformAuditor.class),
                new TransformScheduler(Clock.systemUTC(), mock(ThreadPool.class), Settings.EMPTY, TimeValue.ZERO),
                mock(TransformNode.class),
                mock(CrossProjectModeDecider.class),
                projectId -> false,
                mock(ProjectResolver.class),
                cloudCredentialManager,
                Clock.systemUTC()
            );

            var context = mock(TransformContext.class);
            var displaced = randomPersistedCloudCredential("k1");
            when(context.replacePersistedCredential(eq(null))).thenReturn(displaced);

            var indexer = new MockClientTransformIndexer(
                mock(ThreadPool.class),
                mock(ClusterService.class),
                mock(IndexNameExpressionResolver.class),
                mockTransformExtensionWithNoopCloudCreds(),
                services,
                mock(CheckpointProvider.class),
                new AtomicReference<>(IndexerState.STOPPED),
                null,
                new ParentTaskAssigningClient(client, new TaskId("dummy-node:123456")),
                mock(TransformIndexerStats.class),
                prior,
                null,
                new TransformCheckpoint(
                    "transform",
                    Instant.now().toEpochMilli(),
                    0L,
                    Collections.emptyMap(),
                    Instant.now().toEpochMilli()
                ),
                new TransformCheckpoint(
                    "transform",
                    Instant.now().toEpochMilli(),
                    2L,
                    Collections.emptyMap(),
                    Instant.now().toEpochMilli()
                ),
                new SeqNoPrimaryTermAndIndex(1, 1, TransformInternalIndexConstants.LATEST_INDEX_NAME),
                context,
                false
            );

            this.<Void>assertAsync(listener -> indexer.doMaybeRefreshCloudToken(prior, next, listener), v -> {
                verify(context).replacePersistedCredential(eq(null));
                verify(cloudCredentialManager).revokeCloseAndDelete(eq(prior.getId()), eq(displaced));
                verify(configManager, never()).getTransformCloudCredentialByTokenId(any(), anyBoolean(), any());
            });
        }
    }

    public void testWrappedClientCachedUntilCredentialReferenceChanges() {
        var context = new TransformContext(TransformTaskState.STARTED, null, 0, mock(TransformContext.Listener.class));
        var first = randomPersistedCloudCredential("k1");
        context.setPersistedCloudCredential(first);

        var parentClient = mock(ParentTaskAssigningClient.class);
        var wrappedOnce = mock(Client.class);
        var wrappedTwice = mock(Client.class);
        var credentialManager = mock(CloudCredentialManager.class);
        when(credentialManager.wrapClient(eq(parentClient), eq(first))).thenReturn(wrappedOnce);

        var transformExtension = mock(TransformExtension.class);
        when(transformExtension.getCloudCredentialManager()).thenReturn(credentialManager);
        when(transformExtension.getTransformDestinationIndexSettings()).thenReturn(Settings.EMPTY);

        ThreadPool threadPool = mock(ThreadPool.class);
        when(threadPool.executor("generic")).thenReturn(mock(ExecutorService.class));

        var indexer = new ClientTransformIndexer(
            threadPool,
            mock(ClusterService.class),
            mock(IndexNameExpressionResolver.class),
            transformExtension,
            new TransformServices(
                mock(IndexBasedTransformConfigManager.class),
                mock(TransformCheckpointService.class),
                mock(TransformAuditor.class),
                new TransformScheduler(Clock.systemUTC(), mock(ThreadPool.class), Settings.EMPTY, TimeValue.ZERO),
                mock(TransformNode.class),
                mock(CrossProjectModeDecider.class),
                projectId -> false,
                mock(ProjectResolver.class),
                mock(TransformCloudCredentialManager.class),
                Clock.systemUTC()
            ),
            mock(CheckpointProvider.class),
            new AtomicReference<>(IndexerState.STOPPED),
            null,
            parentClient,
            mock(TransformIndexerStats.class),
            TransformConfigTests.randomTransformConfig(),
            null,
            new TransformCheckpoint("transform", Instant.now().toEpochMilli(), 0L, Collections.emptyMap(), Instant.now().toEpochMilli()),
            new TransformCheckpoint("transform", Instant.now().toEpochMilli(), 2L, Collections.emptyMap(), Instant.now().toEpochMilli()),
            new SeqNoPrimaryTermAndIndex(1, 1, TransformInternalIndexConstants.LATEST_INDEX_NAME),
            context,
            false
        );

        assertThat(indexer.wrappedClient(), sameInstance(wrappedOnce));
        assertThat(indexer.wrappedClient(), sameInstance(wrappedOnce));
        verify(credentialManager, times(1)).wrapClient(eq(parentClient), eq(first));

        var second = randomPersistedCloudCredential("k2");
        when(credentialManager.wrapClient(eq(parentClient), eq(second))).thenReturn(wrappedTwice);
        context.setPersistedCloudCredential(second);

        assertThat(indexer.wrappedClient(), sameInstance(wrappedTwice));
        verify(credentialManager, times(1)).wrapClient(eq(parentClient), eq(second));
        verify(credentialManager, times(2)).wrapClient(any(Client.class), any(PersistedCloudCredential.class));
    }

    public void testDoMaybeRefreshCloudTokenLoadFailurePropagates() throws InterruptedException {
        var prior = new TransformConfig.Builder(TransformConfigTests.randomTransformConfig()).setCredentialId("k1").build();
        var next = new TransformConfig.Builder(prior).setCredentialId("k2").build();
        try (var threadPool = createThreadPool()) {
            var client = new PitMockClient(threadPool, false);
            var configManager = mock(IndexBasedTransformConfigManager.class);
            var failure = new ElasticsearchException("kaboom");
            doAnswer(invocation -> {
                ActionListener<PersistedCloudCredential> l = invocation.getArgument(2);
                l.onFailure(failure);
                return null;
            }).when(configManager).getTransformCloudCredentialByTokenId(eq("k2"), anyBoolean(), any());

            var cloudCredentialManager = mock(TransformCloudCredentialManager.class);
            var services = new TransformServices(
                configManager,
                mock(TransformCheckpointService.class),
                mock(TransformAuditor.class),
                new TransformScheduler(Clock.systemUTC(), mock(ThreadPool.class), Settings.EMPTY, TimeValue.ZERO),
                mock(TransformNode.class),
                mock(CrossProjectModeDecider.class),
                projectId -> false,
                mock(ProjectResolver.class),
                cloudCredentialManager,
                Clock.systemUTC()
            );

            var indexer = createIndexer(services, client, prior);

            var caught = new AtomicReference<Exception>();
            var latch = new java.util.concurrent.CountDownLatch(1);
            indexer.doMaybeRefreshCloudToken(prior, next, ActionListener.wrap(v -> latch.countDown(), e -> {
                caught.set(e);
                latch.countDown();
            }));
            assertTrue(latch.await(10, java.util.concurrent.TimeUnit.SECONDS));
            assertThat(caught.get(), sameInstance(failure));
            verify(cloudCredentialManager, never()).revokeAndClose(any(), any());
        }
    }

    public void testDisablePit() throws InterruptedException {
        TransformConfig.Builder configBuilder = new TransformConfig.Builder(TransformConfigTests.randomTransformConfig());
        TransformConfig config = configBuilder.build();

        boolean pitEnabled = TransformEffectiveSettings.isPitDisabled(config.getSettings()) == false;

        try (var threadPool = createThreadPool()) {
            final var client = new PitMockClient(threadPool, true);
            var indexer = createIndexer(client, config);

            this.<SearchResponse>assertAsync(listener -> indexer.doNextSearch(0, listener), response -> {
                if (pitEnabled) {
                    assertThat(response.pointInTimeId(), equalBytes(new BytesArray("the_pit_id+")));
                } else {
                    assertNull(response.pointInTimeId());
                }
            });

            // reverse the setting
            indexer.applyNewSettings(new SettingsConfig.Builder().setUsePit(pitEnabled == false).build());

            this.<SearchResponse>assertAsync(listener -> indexer.doNextSearch(0, listener), response -> {
                if (pitEnabled) {
                    assertNull(response.pointInTimeId());
                } else {
                    assertThat(response.pointInTimeId(), equalBytes(new BytesArray("the_pit_id+")));
                }
            });
        }
    }

    public void testDisablePitWhenThereIsRemoteIndexInSource() throws InterruptedException {
        TransformConfig config = new TransformConfig.Builder(TransformConfigTests.randomTransformConfig())
            // Remote index is configured within source
            .setSource(new SourceConfig("remote-cluster:remote-index"))
            .build();

        try (var threadPool = createThreadPool()) {
            final var client = new PitMockClient(threadPool, true);
            MockClientTransformIndexer indexer = createIndexer(client, config);
            assertPitIsNeverUsed(indexer);
        }
    }

    private MockClientTransformIndexer createIndexer(Client client, TransformConfig config) {
        return createIndexer(
            new TransformServices(
                mock(IndexBasedTransformConfigManager.class),
                mock(TransformCheckpointService.class),
                mock(TransformAuditor.class),
                new TransformScheduler(Clock.systemUTC(), mock(ThreadPool.class), Settings.EMPTY, TimeValue.ZERO),
                mock(TransformNode.class),
                mock(CrossProjectModeDecider.class),
                projectId -> false,
                mock(ProjectResolver.class),
                mock(TransformCloudCredentialManager.class),
                Clock.systemUTC()
            ),
            client,
            config
        );
    }

    /**
     * ClientTransformIndexer reads transformExtension.getCloudCredentialManager() in its constructor;
     * wire a Noop so wrappedClient() doesn't NPE on tests that exercise outbound calls.
     */
    private static TransformExtension mockTransformExtensionWithNoopCloudCreds() {
        var transformExtension = mock(TransformExtension.class);
        when(transformExtension.getCloudCredentialManager()).thenReturn(new CloudCredentialManager.Noop());
        return transformExtension;
    }

    private MockClientTransformIndexer createIndexer(TransformServices services, Client client, TransformConfig config) {
        return new MockClientTransformIndexer(
            mock(ThreadPool.class),
            mock(ClusterService.class),
            mock(IndexNameExpressionResolver.class),
            mockTransformExtensionWithNoopCloudCreds(),
            services,
            mock(CheckpointProvider.class),
            new AtomicReference<>(IndexerState.STOPPED),
            null,
            new ParentTaskAssigningClient(client, new TaskId("dummy-node:123456")),
            mock(TransformIndexerStats.class),
            config,
            null,
            new TransformCheckpoint("transform", Instant.now().toEpochMilli(), 0L, Collections.emptyMap(), Instant.now().toEpochMilli()),
            new TransformCheckpoint("transform", Instant.now().toEpochMilli(), 2L, Collections.emptyMap(), Instant.now().toEpochMilli()),
            new SeqNoPrimaryTermAndIndex(1, 1, TransformInternalIndexConstants.LATEST_INDEX_NAME),
            mock(TransformContext.class),
            false
        );
    }

    private void assertPitIsNeverUsed(MockClientTransformIndexer indexer) throws InterruptedException {
        boolean pitEnabled = TransformEffectiveSettings.isPitDisabled(indexer.getConfig().getSettings()) == false;
        // we expect PIT *not* being used regardless the transform settings
        this.<SearchResponse>assertAsync(listener -> indexer.doNextSearch(0, listener), response -> assertNull(response.pointInTimeId()));

        // reverse the setting
        indexer.applyNewSettings(new SettingsConfig.Builder().setUsePit(pitEnabled == false).build());

        // Because remote index is configured within source, we expect PIT *not* being used regardless the transform settings
        this.<SearchResponse>assertAsync(listener -> indexer.doNextSearch(0, listener), response -> assertNull(response.pointInTimeId()));
    }

    public void testDisablePitWhenCrossProjectSearchIsEnabled() throws InterruptedException {
        assumeTrue("Only relevant if feature flag is enabled", TransformConfig.TRANSFORM_CROSS_PROJECT.isEnabled());
        var crossProjectModeDecider = mock(CrossProjectModeDecider.class);
        when(crossProjectModeDecider.crossProjectEnabled()).thenReturn(true);

        TransformConfig config = new TransformConfig.Builder(TransformConfigTests.randomTransformConfig()).setSource(
            new SourceConfig("remote-index")
        ).build();

        try (var threadPool = createThreadPool()) {
            final var client = new PitMockClient(threadPool, true);
            MockClientTransformIndexer indexer = createIndexer(
                new TransformServices(
                    mock(IndexBasedTransformConfigManager.class),
                    mock(TransformCheckpointService.class),
                    mock(TransformAuditor.class),
                    new TransformScheduler(Clock.systemUTC(), mock(ThreadPool.class), Settings.EMPTY, TimeValue.ZERO),
                    mock(TransformNode.class),
                    crossProjectModeDecider,
                    projectId -> true,
                    mock(ProjectResolver.class),
                    mock(TransformCloudCredentialManager.class),
                    Clock.systemUTC()
                ),
                client,
                config
            );

            assertPitIsNeverUsed(indexer);
        }
    }

    public void testDisablePitWhenCrossProjectEnabledEvenWithoutLinkedProjects() throws InterruptedException {
        assumeTrue("Only relevant if feature flag is enabled", TransformConfig.TRANSFORM_CROSS_PROJECT.isEnabled());
        var crossProjectModeDecider = mock(CrossProjectModeDecider.class);
        when(crossProjectModeDecider.crossProjectEnabled()).thenReturn(true);

        TransformConfig config = newPitEnabledConfigWithSource(new SourceConfig("local-index"));

        try (var threadPool = createThreadPool()) {
            final var client = new PitMockClient(threadPool, true);
            MockClientTransformIndexer indexer = createIndexer(
                new TransformServices(
                    mock(IndexBasedTransformConfigManager.class),
                    mock(TransformCheckpointService.class),
                    mock(TransformAuditor.class),
                    new TransformScheduler(Clock.systemUTC(), mock(ThreadPool.class), Settings.EMPTY, TimeValue.ZERO),
                    mock(TransformNode.class),
                    crossProjectModeDecider,
                    projectId -> false,
                    mock(ProjectResolver.class),
                    mock(TransformCloudCredentialManager.class),
                    Clock.systemUTC()
                ),
                client,
                config
            );

            assertPitIsNeverUsed(indexer);
        }
    }

    public void testPitIndexFilterOmittedWhenRuntimeMappingsPresent() throws InterruptedException {
        // Arrange: create a config with runtime_mappings and PIT enabled
        Map<String, Object> runtimeMappings = Map.of(
            "total_price_with_tax",
            Map.of("type", "double", "script", Map.of("source", "emit(1.0)"))
        );
        TransformConfig config = newPitEnabledConfigWithSource(
            new SourceConfig(new String[] { "source_index" }, QueryConfig.matchAll(), runtimeMappings, null)
        );

        try (var threadPool = createThreadPool()) {
            final var client = new PitMockClient(threadPool, true);
            MockClientTransformIndexer indexer = createMockIndexerForPitTest(client, config);

            // Act: trigger a search which opens a PIT
            this.<SearchResponse>assertAsync(
                listener -> indexer.doNextSearch(0, listener),
                response -> { assertNotNull(response.pointInTimeId()); }
            );

            // Assert: the PIT request should NOT have an indexFilter when runtime_mappings are present,
            // because OpenPointInTimeRequest does not support runtime_mappings and the query may reference runtime fields
            OpenPointInTimeRequest capturedPitRequest = client.getLastOpenPitRequest();
            assertNotNull("Expected a PIT open request to have been captured", capturedPitRequest);
            assertNull(
                "PIT indexFilter should be null when runtime_mappings are present, "
                    + "because OpenPointInTimeRequest does not support runtime_mappings",
                capturedPitRequest.indexFilter()
            );
        }
    }

    public void testPitIndexFilterSetWhenNoRuntimeMappings() throws InterruptedException {
        // Arrange: create a config WITHOUT runtime_mappings and PIT enabled
        TransformConfig config = newPitEnabledConfigWithSource(
            new SourceConfig(new String[] { "source_index" }, QueryConfig.matchAll(), Collections.emptyMap(), null)
        );

        try (var threadPool = createThreadPool()) {
            final var client = new PitMockClient(threadPool, true);
            MockClientTransformIndexer indexer = createMockIndexerForPitTest(client, config);

            // Act: trigger a search which opens a PIT
            this.<SearchResponse>assertAsync(
                listener -> indexer.doNextSearch(0, listener),
                response -> { assertNotNull(response.pointInTimeId()); }
            );

            // Assert: the PIT request SHOULD have an indexFilter when no runtime_mappings are present
            OpenPointInTimeRequest capturedPitRequest = client.getLastOpenPitRequest();
            assertNotNull("Expected a PIT open request to have been captured", capturedPitRequest);
            assertNotNull(
                "PIT indexFilter should be set when no runtime_mappings are present for performance optimization",
                capturedPitRequest.indexFilter()
            );
        }
    }

    public void testHandlePitIndexNotFound() throws InterruptedException {
        // simulate a deleted index due to ILM
        try (var threadPool = createThreadPool()) {
            final var client = new PitMockClient(threadPool, true);
            ClientTransformIndexer indexer = createTestIndexer(new ParentTaskAssigningClient(client, new TaskId("dummy-node:123456")));
            SearchRequest searchRequest = new SearchRequest("deleted-index").source(
                new SearchSourceBuilder().pointInTimeBuilder(new PointInTimeBuilder(new BytesArray("the_pit_id_on_deleted_index")))
            );
            Tuple<String, SearchRequest> namedSearchRequest = new Tuple<>("test-handle-pit-index-not-found", searchRequest);
            this.<SearchResponse>assertAsync(listener -> indexer.doSearch(namedSearchRequest, listener), response -> {
                // if the pit got deleted, we know it retried
                assertNull(response.pointInTimeId());
            });
        }

        // simulate a deleted index that is essential, search must fail (after a retry without pit)
        try (var threadPool = createThreadPool()) {
            final var client = new PitMockClient(threadPool, true);
            ClientTransformIndexer indexer = createTestIndexer(new ParentTaskAssigningClient(client, new TaskId("dummy-node:123456")));
            SearchRequest searchRequest = new SearchRequest("essential-deleted-index").source(
                new SearchSourceBuilder().pointInTimeBuilder(new PointInTimeBuilder(new BytesArray("the_pit_id_essential-deleted-index")))
            );
            Tuple<String, SearchRequest> namedSearchRequest = new Tuple<>("test-handle-pit-index-not-found", searchRequest);
            indexer.doSearch(namedSearchRequest, ActionListener.wrap(r -> fail("expected a failure, got response"), e -> {
                assertTrue(e instanceof IndexNotFoundException);
                assertEquals("no such index [essential-deleted-index]", e.getMessage());
            }));
        }
    }

    public void testHandlePitMissingNodes() throws InterruptedException {
        // simulate a pit that references nodes that have left the cluster, e.g. during a rolling restart
        try (var threadPool = createThreadPool()) {
            final var client = new PitMockClient(threadPool, true);
            ClientTransformIndexer indexer = createTestIndexer(new ParentTaskAssigningClient(client, new TaskId("dummy-node:123456")));
            SearchRequest searchRequest = new SearchRequest("source-index").source(
                new SearchSourceBuilder().pointInTimeBuilder(new PointInTimeBuilder(new BytesArray("the_pit_id_missing_nodes")))
            );
            Tuple<String, SearchRequest> namedSearchRequest = new Tuple<>("test-handle-pit-missing-nodes", searchRequest);
            this.<SearchResponse>assertAsync(listener -> indexer.doSearch(namedSearchRequest, listener), response -> {
                // the search succeeded without a pit, we know it retried
                assertNull(response.pointInTimeId());
            });
            assertNull(searchRequest.pointInTimeBuilder());
            // the pit is closed best effort, so that contexts on the nodes that are still available are released
            assertEquals(List.of("the_pit_id_missing_nodes"), client.getClosedPitIds());
        }
    }

    public void testHandlePitSecurityException() throws InterruptedException {
        // simulate a pit holding a backing index that ILM swapped out of the data stream, which is no longer authorized
        try (var threadPool = createThreadPool()) {
            final var client = new PitMockClient(threadPool, true);
            ClientTransformIndexer indexer = createTestIndexer(new ParentTaskAssigningClient(client, new TaskId("dummy-node:123456")));
            SearchRequest searchRequest = new SearchRequest("data-stream").source(
                new SearchSourceBuilder().pointInTimeBuilder(new PointInTimeBuilder(new BytesArray("the_pit_id_on_orphaned_index")))
            );
            Tuple<String, SearchRequest> namedSearchRequest = new Tuple<>("test-handle-pit-security-exception", searchRequest);
            this.<SearchResponse>assertAsync(listener -> indexer.doSearch(namedSearchRequest, listener), response -> {
                // if the pit got deleted, we know it retried
                assertNull(response.pointInTimeId());
            });
        }

        // simulate missing privileges on the source, search must fail (after a retry without pit)
        try (var threadPool = createThreadPool()) {
            final var client = new PitMockClient(threadPool, true);
            ClientTransformIndexer indexer = createTestIndexer(new ParentTaskAssigningClient(client, new TaskId("dummy-node:123456")));
            SearchRequest searchRequest = new SearchRequest("unauthorized-index").source(
                new SearchSourceBuilder().pointInTimeBuilder(new PointInTimeBuilder(new BytesArray("the_pit_id_unauthorized-index")))
            );
            Tuple<String, SearchRequest> namedSearchRequest = new Tuple<>("test-handle-pit-security-exception", searchRequest);
            var e = safeAwaitFailure(
                ElasticsearchSecurityException.class,
                SearchResponse.class,
                listener -> indexer.doSearch(namedSearchRequest, listener)
            );
            assertEquals("unauthorized for [unauthorized-index]", e.getMessage());
            assertNull(searchRequest.pointInTimeBuilder());
        }
    }

    public void testIndexBlocked() {
        var service = serviceWithBlockCheck(true);
        var context = new TransformContext(TransformTaskState.STARTED, "", 0, mock());

        var indexer = createTestIndexer(mock(), service, resolver(), context);
        context.setIsWaitingForIndexToUnblock(true);

        assertFalse(indexer.maybeTriggerAsyncJob(Instant.now().toEpochMilli()));
        assertTrue(context.isWaitingForIndexToUnblock());
    }

    public void testIndexUnblocked() {
        var service = serviceWithBlockCheck(false);
        // set state to failed so that TransformIndexer returns false
        var context = new TransformContext(TransformTaskState.FAILED, "", 0, mock());

        var indexer = createTestIndexer(mock(), service, resolver(), context);
        context.setIsWaitingForIndexToUnblock(true);

        assertFalse(indexer.maybeTriggerAsyncJob(Instant.now().toEpochMilli()));
        // ClientTransformIndexer's maybeTriggerAsyncJob should reset isWaitingForIndexToUnblock to false
        assertFalse(context.isWaitingForIndexToUnblock());
    }

    public void testUpgradeModeBlocksNonDefaultProjectIndexer() {
        // Verifies that the upgrade-mode guard in maybeTriggerAsyncJob correctly reads the project metadata
        // for a non-default project ID (not just ProjectId.DEFAULT). The fix in PR 5 replaced the deprecated
        // single-project isUpgradeMode(ClusterState) with isUpgradeMode(state.metadata().getProject(context.projectId())).
        var projectId = ProjectId.fromId("test-project-upgrade-mode");
        var projectMetadata = ProjectMetadata.builder(projectId)
            .putCustom(TransformMetadata.TYPE, new TransformMetadata.Builder().upgradeMode(true).build())
            .build();
        var metadata = Metadata.builder().put(projectMetadata).build();
        var clusterState = mock(ClusterState.class);
        when(clusterState.metadata()).thenReturn(metadata);
        var clusterService = mock(ClusterService.class);
        when(clusterService.state()).thenReturn(clusterState);

        var context = new TransformContext(TransformTaskState.STARTED, "", 0, null, mock(TransformContext.Listener.class), projectId);
        var indexer = createTestIndexer(null, clusterService, resolver(), context);

        assertFalse(
            "indexer whose project is in upgrade mode must not trigger",
            indexer.maybeTriggerAsyncJob(Instant.now().toEpochMilli())
        );
    }

    public void testProjectIdPropagatedToClientExecute() throws InterruptedException {
        String expectedProjectId = "test-project-for-search";
        TransformConfig config = new TransformConfig.Builder(TransformConfigTests.randomTransformConfig()).setSettings(
            new SettingsConfig.Builder().setUsePit(false).build()
        ).build();

        try (var threadPool = createThreadPool()) {
            AtomicReference<String> capturedProjectId = new AtomicReference<>();
            var client = new NoOpClient(threadPool) {
                @Override
                @SuppressWarnings("unchecked")
                protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                    ActionType<Response> action,
                    Request request,
                    ActionListener<Response> listener
                ) {
                    if (request instanceof SearchRequest) {
                        capturedProjectId.set(threadPool().getThreadContext().getHeader(Task.X_ELASTIC_PROJECT_ID_HTTP_HEADER));
                        ActionListener.respondAndRelease(
                            listener,
                            (Response) new SearchResponse(
                                new SearchHits(new SearchHit[0], new TotalHits(0L, TotalHits.Relation.EQUAL_TO), 0f),
                                null,
                                new Suggest(Collections.emptyList()),
                                false,
                                false,
                                new SearchProfileResults(Collections.emptyMap()),
                                1,
                                null,
                                1,
                                1,
                                0,
                                0,
                                List.of(),
                                SearchResponse.Clusters.EMPTY
                            )
                        );
                        return;
                    }
                    super.doExecute(action, request, listener);
                }
            };

            // Set up the indexer with a project ID in the thread context (simulating what maybeTriggerAsyncJob does)
            threadPool.getThreadContext().putHeader(Task.X_ELASTIC_PROJECT_ID_HTTP_HEADER, expectedProjectId);

            ProjectResolver multiProjectResolver = mock(ProjectResolver.class);
            when(multiProjectResolver.supportsMultipleProjects()).thenReturn(true);
            MockClientTransformIndexer indexer = new MockClientTransformIndexer(
                threadPool,
                mock(ClusterService.class),
                mock(IndexNameExpressionResolver.class),
                mockTransformExtensionWithNoopCloudCreds(),
                new TransformServices(
                    mock(IndexBasedTransformConfigManager.class),
                    mock(TransformCheckpointService.class),
                    mock(TransformAuditor.class),
                    new TransformScheduler(Clock.systemUTC(), mock(ThreadPool.class), Settings.EMPTY, TimeValue.ZERO),
                    mock(TransformNode.class),
                    mock(CrossProjectModeDecider.class),
                    projectId -> false,
                    multiProjectResolver,
                    mock(TransformCloudCredentialManager.class),
                    Clock.systemUTC()
                ),
                mock(CheckpointProvider.class),
                new AtomicReference<>(IndexerState.STOPPED),
                null,
                new ParentTaskAssigningClient(client, new TaskId("dummy-node:123456")),
                mock(TransformIndexerStats.class),
                config,
                null,
                new TransformCheckpoint(
                    "transform",
                    Instant.now().toEpochMilli(),
                    0L,
                    Collections.emptyMap(),
                    Instant.now().toEpochMilli()
                ),
                new TransformCheckpoint(
                    "transform",
                    Instant.now().toEpochMilli(),
                    2L,
                    Collections.emptyMap(),
                    Instant.now().toEpochMilli()
                ),
                new SeqNoPrimaryTermAndIndex(1, 1, TransformInternalIndexConstants.LATEST_INDEX_NAME),
                new TransformContext(
                    TransformTaskState.STARTED,
                    "",
                    0,
                    null,
                    mock(TransformContext.Listener.class),
                    ProjectId.fromId(expectedProjectId)
                ),
                false
            );

            this.<SearchResponse>assertAsync(listener -> indexer.doNextSearch(0, listener), response -> {
                assertEquals(
                    "Project ID should be present at client.execute() call inside ClientHelper.executeWithHeadersAsync",
                    expectedProjectId,
                    capturedProjectId.get()
                );
            });
        }
    }

    private ClusterService serviceWithBlockCheck(boolean checkResponse) {
        var clusterBlocks = mock(ClusterBlocks.class);
        when(clusterBlocks.indexBlocked(eq(ClusterBlockLevel.WRITE), anyString())).thenReturn(checkResponse);

        var project = spy(ProjectMetadata.builder(Metadata.DEFAULT_PROJECT_ID).build());
        when(project.custom(eq(TransformMetadata.TYPE))).thenReturn(TransformMetadata.EMPTY_METADATA);

        var metadata = Metadata.builder().put(project).build();
        var clusterState = mock(ClusterState.class);
        when(clusterState.blocks()).thenReturn(clusterBlocks);
        when(clusterState.metadata()).thenReturn(metadata);
        var clusterService = mock(ClusterService.class);
        when(clusterService.state()).thenReturn(clusterState);
        return clusterService;
    }

    private IndexNameExpressionResolver resolver() {
        var resolver = mock(IndexNameExpressionResolver.class);
        when(resolver.concreteWriteIndex(any(ProjectMetadata.class), any(), any(), anyBoolean(), anyBoolean())).thenAnswer(ans -> {
            Index destIndex = mock();
            when(destIndex.getName()).thenReturn(ans.getArgument(2));
            return destIndex;
        });
        when(resolver.concreteWriteIndex(any(ClusterState.class), any(), any(), anyBoolean(), anyBoolean())).thenAnswer(ans -> {
            Index destIndex = mock();
            when(destIndex.getName()).thenReturn(ans.getArgument(2));
            return destIndex;
        });
        return resolver;
    }

    private static TransformConfig newPitEnabledConfigWithSource(SourceConfig sourceConfig) {
        return new TransformConfig.Builder(TransformConfigTests.randomTransformConfig()).setSource(sourceConfig)
            .setSettings(new SettingsConfig.Builder().setUsePit(true).build())
            .build();
    }

    private MockClientTransformIndexer createMockIndexerForPitTest(PitMockClient client, TransformConfig config) {
        return new MockClientTransformIndexer(
            mock(ThreadPool.class),
            mock(ClusterService.class),
            mock(IndexNameExpressionResolver.class),
            mockTransformExtensionWithNoopCloudCreds(),
            new TransformServices(
                mock(IndexBasedTransformConfigManager.class),
                mock(TransformCheckpointService.class),
                mock(TransformAuditor.class),
                new TransformScheduler(Clock.systemUTC(), mock(ThreadPool.class), Settings.EMPTY, TimeValue.ZERO),
                mock(TransformNode.class),
                mock(CrossProjectModeDecider.class),
                projectId -> false,
                mock(ProjectResolver.class),
                mock(TransformCloudCredentialManager.class),
                Clock.systemUTC()
            ),
            mock(CheckpointProvider.class),
            new AtomicReference<>(IndexerState.STOPPED),
            null,
            new ParentTaskAssigningClient(client, new TaskId("dummy-node:123456")),
            mock(TransformIndexerStats.class),
            config,
            null,
            new TransformCheckpoint("transform", Instant.now().toEpochMilli(), 0L, Collections.emptyMap(), Instant.now().toEpochMilli()),
            new TransformCheckpoint("transform", Instant.now().toEpochMilli(), 2L, Collections.emptyMap(), Instant.now().toEpochMilli()),
            new SeqNoPrimaryTermAndIndex(1, 1, TransformInternalIndexConstants.LATEST_INDEX_NAME),
            mock(TransformContext.class),
            false
        );
    }

    private static class MockClientTransformIndexer extends ClientTransformIndexer {

        MockClientTransformIndexer(
            ThreadPool threadPool,
            ClusterService clusterService,
            IndexNameExpressionResolver indexNameExpressionResolver,
            TransformExtension transformExtension,
            TransformServices transformServices,
            CheckpointProvider checkpointProvider,
            AtomicReference<IndexerState> initialState,
            TransformIndexerPosition initialPosition,
            ParentTaskAssigningClient client,
            TransformIndexerStats initialStats,
            TransformConfig transformConfig,
            TransformProgress transformProgress,
            TransformCheckpoint lastCheckpoint,
            TransformCheckpoint nextCheckpoint,
            SeqNoPrimaryTermAndIndex seqNoPrimaryTermAndIndex,
            TransformContext context,
            boolean shouldStopAtCheckpoint
        ) {
            super(
                threadPool,
                clusterService,
                indexNameExpressionResolver,
                transformExtension,
                transformServices,
                checkpointProvider,
                initialState,
                initialPosition,
                client,
                initialStats,
                transformConfig,
                transformProgress,
                lastCheckpoint,
                nextCheckpoint,
                seqNoPrimaryTermAndIndex,
                context,
                shouldStopAtCheckpoint
            );
        }

        @Override
        protected Tuple<String, SearchRequest> buildSearchRequest() {
            return new Tuple<>("mock", new SearchRequest("source_index").source(new SearchSourceBuilder()));
        }
    }

    private static class PitMockClient extends NoOpClient {
        private final boolean pitSupported;
        private AtomicLong pitContextCounter = new AtomicLong();
        private List<Runnable> beforeCloseListeners = new ArrayList<>();
        private final AtomicReference<OpenPointInTimeRequest> lastOpenPitRequest = new AtomicReference<>();
        private final List<String> closedPitIds = new CopyOnWriteArrayList<>();

        PitMockClient(ThreadPool threadPool, boolean pitSupported) {
            super(threadPool);
            this.pitSupported = pitSupported;
        }

        public OpenPointInTimeRequest getLastOpenPitRequest() {
            return lastOpenPitRequest.get();
        }

        public void addBeforeCloseListener(Runnable listener) {
            this.beforeCloseListeners.add(listener);
        }

        public List<String> getClosedPitIds() {
            return closedPitIds;
        }

        public long getPitContextCounter() {
            return pitContextCounter.get();
        }

        @SuppressWarnings("unchecked")
        @Override
        protected <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
            ActionType<Response> action,
            Request request,
            ActionListener<Response> listener
        ) {
            if (request instanceof OpenPointInTimeRequest openPitRequest) {
                lastOpenPitRequest.set(openPitRequest);
                if (pitSupported) {
                    pitContextCounter.incrementAndGet();
                    OpenPointInTimeResponse response = new OpenPointInTimeResponse(
                        new BytesArray("the_pit_id"),
                        1,
                        1,
                        0,
                        0,
                        SearchResponse.Clusters.EMPTY
                    );
                    listener.onResponse((Response) response);
                } else {
                    listener.onFailure(new ActionNotFoundTransportException("_pit"));
                }
                return;
            } else if (request instanceof ClosePointInTimeRequest closePitRequest) {
                closedPitIds.add(closePitRequest.getId().utf8ToString());
                beforeCloseListeners.forEach(Runnable::run);
                ClosePointInTimeResponse response = new ClosePointInTimeResponse(true, 1);
                if ("the_pit_id_missing_nodes".equals(closePitRequest.getId().utf8ToString()) == false) {
                    assert pitContextCounter.get() > 0;
                    pitContextCounter.decrementAndGet();
                }
                listener.onResponse((Response) response);
                return;
            } else if (request instanceof SearchRequest searchRequest) {
                // if pit is used and deleted-index is given throw index not found
                if (searchRequest.pointInTimeBuilder() != null
                    && searchRequest.pointInTimeBuilder().getEncodedId().equals(new BytesArray("the_pit_id_on_deleted_index"))) {
                    listener.onFailure(new IndexNotFoundException("deleted-index"));
                    return;
                }

                if ((searchRequest.pointInTimeBuilder() != null
                    && searchRequest.pointInTimeBuilder().getEncodedId().equals(new BytesArray("the_pit_id_essential-deleted-index")))
                    || (searchRequest.indices().length > 0 && searchRequest.indices()[0].equals("essential-deleted-index"))) {
                    listener.onFailure(new IndexNotFoundException("essential-deleted-index"));
                    return;
                }

                if (searchRequest.pointInTimeBuilder() != null
                    && searchRequest.pointInTimeBuilder().getEncodedId().equals(new BytesArray("the_pit_id_missing_nodes"))) {
                    listener.onFailure(
                        new SearchContextMissingNodesException(SearchContextMissingNodesException.ContextType.PIT, Set.of("node-1"))
                    );
                    return;
                }

                if (searchRequest.pointInTimeBuilder() != null
                    && searchRequest.pointInTimeBuilder().getEncodedId().equals(new BytesArray("the_pit_id_on_orphaned_index"))) {
                    listener.onFailure(new ElasticsearchSecurityException("unauthorized for [orphaned-index]", RestStatus.FORBIDDEN));
                    return;
                }

                if ((searchRequest.pointInTimeBuilder() != null
                    && searchRequest.pointInTimeBuilder().getEncodedId().equals(new BytesArray("the_pit_id_unauthorized-index")))
                    || (searchRequest.indices().length > 0 && searchRequest.indices()[0].equals("unauthorized-index"))) {
                    listener.onFailure(new ElasticsearchSecurityException("unauthorized for [unauthorized-index]", RestStatus.FORBIDDEN));
                    return;
                }

                // throw search context missing for the 4th run
                if (searchRequest.pointInTimeBuilder() != null
                    && new BytesArray("the_pit_id+++").equals(searchRequest.pointInTimeBuilder().getEncodedId())) {
                    listener.onFailure(new SearchContextMissingException(new ShardSearchContextId("sc_missing", 42)));
                } else {
                    SearchHits searchHits = new SearchHits(
                        new SearchHit[] { new SearchHit(1) },
                        new TotalHits(1L, TotalHits.Relation.EQUAL_TO),
                        1.0f
                    );
                    // Simulate completely null aggs
                    SearchResponse searchResponse = new SearchResponse(
                        searchHits,
                        null,
                        new Suggest(Collections.emptyList()),
                        false,
                        false,
                        new SearchProfileResults(Collections.emptyMap()),
                        1,
                        null,
                        1,
                        1,
                        0,
                        0,
                        List.of(),
                        List.of(),
                        SearchResponse.Clusters.EMPTY,
                        // copy the pit from the request
                        searchRequest.pointInTimeBuilder() != null
                            ? CompositeBytesReference.of(searchRequest.pointInTimeBuilder().getEncodedId(), new BytesArray("+"))
                            : null,
                        null,
                        null
                    );
                    searchHits.decRef(); // transfer ownership to searchResponse
                    ActionListener.respondAndRelease(listener, (Response) searchResponse);
                }
                return;
            }
            super.doExecute(action, request, listener);
        }
    }

    private <T> void assertAsync(Consumer<ActionListener<T>> function, Consumer<T> furtherTests) throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(1);
        AtomicBoolean listenerCalled = new AtomicBoolean(false);

        LatchedActionListener<T> listener = new LatchedActionListener<>(ActionListener.wrap(r -> {
            assertTrue("listener called more than once", listenerCalled.compareAndSet(false, true));
            furtherTests.accept(r);
        }, e -> {
            assertTrue("listener called more than once", listenerCalled.compareAndSet(false, true));
            fail("got unexpected exception: " + e);
        }), latch);

        function.accept(listener);
        assertTrue("timed out after 5s", latch.await(5, TimeUnit.SECONDS));
    }

    private ClientTransformIndexer createTestIndexer() {
        return createTestIndexer(null);
    }

    private ClientTransformIndexer createTestIndexer(ParentTaskAssigningClient client) {
        return createTestIndexer(client, mock(), mock(), mock(TransformContext.class));
    }

    private ClientTransformIndexer createTestIndexer(
        ParentTaskAssigningClient client,
        ClusterService service,
        IndexNameExpressionResolver resolver,
        TransformContext context
    ) {
        ThreadPool threadPool = mock(ThreadPool.class);
        when(threadPool.executor("generic")).thenReturn(mock(ExecutorService.class));

        return new ClientTransformIndexer(
            mock(ThreadPool.class),
            service,
            resolver,
            mockTransformExtensionWithNoopCloudCreds(),
            new TransformServices(
                mock(IndexBasedTransformConfigManager.class),
                mock(TransformCheckpointService.class),
                mock(TransformAuditor.class),
                new TransformScheduler(Clock.systemUTC(), mock(ThreadPool.class), Settings.EMPTY, TimeValue.ZERO),
                mock(TransformNode.class),
                mock(CrossProjectModeDecider.class),
                projectId -> false,
                mock(ProjectResolver.class),
                mock(TransformCloudCredentialManager.class),
                Clock.systemUTC()
            ),
            mock(CheckpointProvider.class),
            new AtomicReference<>(IndexerState.STOPPED),
            null,
            client == null ? mock(ParentTaskAssigningClient.class) : client,
            mock(TransformIndexerStats.class),
            TransformConfigTests.randomTransformConfig(),
            null,
            new TransformCheckpoint("transform", Instant.now().toEpochMilli(), 0L, Collections.emptyMap(), Instant.now().toEpochMilli()),
            new TransformCheckpoint("transform", Instant.now().toEpochMilli(), 2L, Collections.emptyMap(), Instant.now().toEpochMilli()),
            new SeqNoPrimaryTermAndIndex(1, 1, TransformInternalIndexConstants.LATEST_INDEX_NAME),
            context,
            false
        );
    }
}
