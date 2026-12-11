/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.repositories;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.ActionTestUtils;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.cluster.ClusterName;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.SnapshotDeletionsInProgress;
import org.elasticsearch.cluster.coordination.CoordinationMetadata;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.RepositoriesMetadata;
import org.elasticsearch.cluster.metadata.RepositoryMetadata;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.index.shard.RestoreOnlyRepository;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.index.store.Store;
import org.elasticsearch.indices.recovery.RecoveryState;
import org.elasticsearch.snapshots.SnapshotId;
import org.elasticsearch.test.ESTestCase;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executor;

/** Exercises the ordering and lifetime of claims independently of repository I/O. */
public class RepositoryDataMasterServiceCacheTests extends ESTestCase {
    private static final RepositoryMetadata REPOSITORY_METADATA = new RepositoryMetadata("repo", "test", Settings.EMPTY);

    private ClusterState currentState;
    private final RepositoryDataMasterServiceCache cache = new RepositoryDataMasterServiceCache(() -> currentState);
    private SubscribableListener<RepositoryData> load = new SubscribableListener<>();

    // Only data loading is relevant here; use the restore-only test repository to avoid unrelated snapshot/shard machinery.
    private final Repository repository = new RestoreOnlyRepository(ProjectId.DEFAULT, "unused") {
        @Override
        public RepositoryMetadata getMetadata() {
            return repositoryMetadata(currentState);
        }

        @Override
        public void getRepositoryData(Executor responseExecutor, ActionListener<RepositoryData> listener) {
            load.addListener(listener);
        }

        @Override
        public void restoreShard(
            Store store,
            SnapshotId snapshotId,
            IndexId indexId,
            ShardId shardId,
            RecoveryState recoveryState,
            ActionListener<Void> listener
        ) {
            throw new AssertionError("unexpected restore");
        }
    };

    private ClusterState state(long term, long safe, long pending) {
        return ClusterState.builder(ClusterName.DEFAULT)
            .metadata(
                Metadata.builder()
                    .coordinationMetadata(CoordinationMetadata.builder().term(term).build())
                    .putCustom(
                        RepositoriesMetadata.TYPE,
                        new RepositoriesMetadata(List.of(REPOSITORY_METADATA.withGeneration(safe, pending)))
                    )
            )
            .build();
    }

    private SubscribableListener<RepositoryDataMasterServiceCache.Reference> acquire(ClusterState state) {
        return acquire(repository, state);
    }

    private SubscribableListener<RepositoryDataMasterServiceCache.Reference> acquire(Repository sourceRepository, ClusterState state) {
        currentState = state;
        return SubscribableListener.newForked(l -> cache.acquire(sourceRepository, EsExecutors.DIRECT_EXECUTOR_SERVICE, l));
    }

    private static RepositoryMetadata repositoryMetadata(ClusterState state) {
        return RepositoriesMetadata.get(state.metadata().getProject(ProjectId.DEFAULT)).repository("repo");
    }

    private RepositoryData available(RepositoryDataMasterServiceCache.Reference reference, ClusterState state) {
        return reference.getIfAvailable(repositoryMetadata(state));
    }

    private void update(ClusterState state, RepositoryData data) {
        currentState = state;
        cache.update(new ProjectRepo(ProjectId.DEFAULT, "repo"), data);
    }

    @org.junit.After
    public void assertNoActiveCaches() {
        assertTrue(cache.isEmpty());
    }

    public void testIdleEvictionAndReleaseOnAnotherThread() throws Exception {
        final var initial = state(1, 0, 0);
        load.onResponse(RepositoryData.EMPTY.withGenId(0));
        assertTrue(cache.isEmpty());
        final var reference = safeAwait(acquire(initial));
        assertFalse(cache.isEmpty());
        Thread.ofPlatform().start(reference::close).join();
        assertTrue(cache.isEmpty());
        // No readers: neither the old value nor this update should be retained.
        update(state(1, 1, 1), RepositoryData.EMPTY.withGenId(1));
        final var reloaded = RepositoryData.EMPTY.withGenId(0);
        load = SubscribableListener.newSucceeded(reloaded);
        assertTrue(cache.isEmpty());
        try (var next = safeAwait(acquire(initial))) {
            assertSame(reloaded, available(next, initial));
        }
    }

    public void testPublicationsRefreshOnlyTheirRepository() {
        final var otherMetadata = new RepositoryMetadata("other-repo", "test", Settings.EMPTY).withGeneration(0, 0);
        final var otherRepository = new FilterRepository(repository) {
            @Override
            public RepositoryMetadata getMetadata() {
                return otherMetadata;
            }
        };
        final var initial = state(1, 0, 0);
        final var bothRepositories = ClusterState.builder(initial)
            .metadata(
                Metadata.builder(initial.metadata())
                    .putCustom(RepositoriesMetadata.TYPE, new RepositoriesMetadata(List.of(repositoryMetadata(initial), otherMetadata)))
            )
            .build();
        load.onResponse(RepositoryData.EMPTY.withGenId(0));
        try (var firstClaim = safeAwait(acquire(bothRepositories))) {
            final var otherData = RepositoryData.EMPTY.withGenId(0);
            load = SubscribableListener.newSucceeded(otherData);
            final var acquired = acquire(otherRepository, bothRepositories);
            try (var otherClaim = safeAwait(acquired)) {
                final var updated = ClusterState.builder(bothRepositories)
                    .metadata(
                        Metadata.builder(bothRepositories.metadata())
                            .putCustom(
                                RepositoriesMetadata.TYPE,
                                RepositoriesMetadata.get(bothRepositories.metadata().getProject()).withUpdatedGeneration("repo", 1, 1)
                            )
                    )
                    .build();
                final var published = RepositoryData.EMPTY.withGenId(1);
                update(updated, published);
                assertSame(published, available(firstClaim, updated));
                assertSame(otherData, otherClaim.getIfAvailable(otherMetadata));
            }
        }
    }

    public void testUpdatedDataBeforeDeletionRemovalPublishes() {
        final var initial = state(1, 0, 0);
        final var previousData = RepositoryData.EMPTY.withGenId(0);
        load.onResponse(previousData);
        try (var repositoryDataRef = safeAwait(acquire(initial))) {
            assertSame(previousData, available(repositoryDataRef, initial));
            final var published = stateAfterDeletionPublishesSafeGeneration();
            assertNull(available(repositoryDataRef, published));
            final var updatedData = RepositoryData.EMPTY.withGenId(1);
            update(published, updatedData);
            assertSame(updatedData, available(repositoryDataRef, published));
            load = SubscribableListener.newFailed(new RepositoryException("repo", "must use the active cache"));
            try (var queuedRepositoryDataRef = safeAwait(acquire(published))) {
                assertSame(updatedData, available(queuedRepositoryDataRef, published));
            }
        }
    }

    public void testWriteOvertakesQueuedReadersAndLateLoad() {
        final var initial = state(1, 0, 0);
        final var firstLoad = load;
        final var first = acquire(initial);
        load = new SubscribableListener<>();
        final var second = acquire(initial);
        firstLoad.onResponse(RepositoryData.EMPTY.withGenId(0));

        final var updatedState = state(1, 1, 1);
        final var updatedData = RepositoryData.EMPTY.withGenId(1);
        // The cluster applier can expose the new generation before the master's publication callback runs.
        try (var reference = safeAwait(first); var duringPublication = safeAwait(acquire(updatedState))) {
            // Reserving a pending generation does not replace the previous safe data.
            assertEquals(0, available(reference, state(1, 0, 1)).getGenId());
            update(updatedState, updatedData);
            load.onResponse(RepositoryData.EMPTY.withGenId(0));
            try (var secondReference = safeAwait(second)) {
                assertSame(updatedData, available(reference, updatedState));
                assertSame(updatedData, available(secondReference, updatedState));
                assertSame(updatedData, available(duringPublication, updatedState));
            }
        }
    }

    public void testPublicationRefreshesClaimsWhileLoadsArePending() {
        final var oldLoad = load;
        final var oldClaim = acquire(state(1, 0, 0));
        final var current = state(1, 1, 1);
        load = new SubscribableListener<>();
        final var newClaim = acquire(current);

        final var published = RepositoryData.EMPTY.withGenId(1);
        update(current, published);
        oldLoad.onResponse(RepositoryData.EMPTY.withGenId(0));
        load.onResponse(RepositoryData.EMPTY.withGenId(1));
        try (var old = safeAwait(oldClaim); var newer = safeAwait(newClaim)) {
            assertSame(published, available(old, current));
            assertSame(published, available(newer, current));
        }
    }

    public void testLastReleaseRacesAcquire() throws Exception {
        final var initial = state(1, 0, 0);
        load.onResponse(RepositoryData.EMPTY.withGenId(0));
        for (int i = 0; i < 30; i++) {
            final var oldRepositoryDataRef = safeAwait(acquire(initial));
            final var barrier = new CyclicBarrier(2);
            final var releasingThread = Thread.ofPlatform().start(() -> {
                safeAwait(barrier);
                oldRepositoryDataRef.close();
            });
            safeAwait(barrier);
            try (var repositoryDataRef = safeAwait(acquire(initial))) {
                releasingThread.join();
                assertFalse(cache.isEmpty());
                final var updatedData = RepositoryData.EMPTY.withGenId(1);
                update(state(1, 1, 1), updatedData);
                assertSame(updatedData, available(repositoryDataRef, state(1, 1, 1)));
            }
            assertTrue(cache.isEmpty());
        }
    }

    public void testFailureToLoadDoesNotPoisonCache() {
        final var initial = state(1, 0, 0);
        final var failed = acquire(initial);
        assertFalse(cache.isEmpty());
        final var failure = new RepositoryException("repo", "outage");
        load.onFailure(failure);
        assertTrue(failed.isDone());
        failed.addListener(ActionTestUtils.assertNoSuccessListener(e -> assertSame(failure, e)));
        assertTrue(cache.isEmpty());
        load = SubscribableListener.newSucceeded(RepositoryData.EMPTY.withGenId(0));
        try (var recovered = safeAwait(acquire(initial))) {
            assertEquals(0, available(recovered, initial).getGenId());
        }
    }

    public void testLoadFailureReleasesOnlyItsOwnClaim() {
        final var initial = state(1, 0, 0);
        final var failed = acquire(initial);
        update(initial, RepositoryData.EMPTY.withGenId(0));
        try (var repositoryDataRef = safeAwait(acquire(initial))) {
            final var failure = new RepositoryException("repo", "outage");
            load.onFailure(failure);
            assertTrue(failed.isDone());
            failed.addListener(ActionTestUtils.assertNoSuccessListener(e -> assertSame(failure, e)));
            assertFalse(cache.isEmpty());
            assertEquals(0, available(repositoryDataRef, initial).getGenId());
        }
    }

    public void testRepositorySettingsChangeRejectsStaleDataWithTheSameGeneration() {
        final var initial = state(1, 0, 0);
        final var data = RepositoryData.EMPTY.withGenId(0);
        load.onResponse(data);
        try (var queued = safeAwait(acquire(initial))) {
            final var replacementMetadata = repositoryMetadata(initial).withSettings(Settings.builder().put("changed", true).build());
            final var replacement = new FilterRepository(repository) {
                @Override
                public RepositoryMetadata getMetadata() {
                    return replacementMetadata;
                }
            };
            final var updated = ClusterState.builder(initial)
                .metadata(
                    Metadata.builder(initial.metadata())
                        .putCustom(RepositoriesMetadata.TYPE, new RepositoriesMetadata(List.of(replacementMetadata)))
                )
                .build();
            final var reloaded = RepositoryData.EMPTY.withGenId(0);
            load = SubscribableListener.newSucceeded(reloaded);
            try (var newClaim = safeAwait(acquire(replacement, updated))) {
                assertNull(available(newClaim, updated));
                assertNull(available(queued, updated));
                try (var retried = safeAwait(acquire(replacement, updated))) {
                    assertSame(reloaded, available(retried, updated));
                }
                assertSame(reloaded, available(queued, updated));
                assertSame(reloaded, available(newClaim, updated));
            }
        }
    }

    public void testClaimsSurviveReelectionWithoutAGenerationChange() {
        final var initial = state(1, 0, 0);
        final var current = state(3, 0, 0);
        final var data = RepositoryData.EMPTY.withGenId(0);
        load.onResponse(data);
        try (var original = safeAwait(acquire(initial))) {
            load = SubscribableListener.newFailed(new RepositoryException("repo", "must reuse the cached data"));
            try (var currentClaim = safeAwait(acquire(current))) {
                assertSame(data, available(original, current));
                assertSame(data, available(currentClaim, current));
            }
        }
    }

    public void testPublicationRefreshesClaimsAfterInvalidationInTheSameTerm() {
        final var initial = state(1, 0, 0);
        final var updated = state(1, 1, 1);
        load.onResponse(RepositoryData.EMPTY.withGenId(0));
        try (var first = safeAwait(acquire(initial)); var second = safeAwait(acquire(initial))) {
            assertNull(available(first, updated));
            assertNull(available(second, updated));
            final var published = RepositoryData.EMPTY.withGenId(1);
            update(updated, published);
            assertSame(published, available(first, updated));
            assertSame(published, available(second, updated));
        }
    }

    public void testPublicationOfDifferentGenerationIsIgnored() {
        final var current = state(3, 2, 2);
        final var data = RepositoryData.EMPTY.withGenId(2);
        load.onResponse(data);
        try (var reference = safeAwait(acquire(current))) {
            update(current, RepositoryData.EMPTY.withGenId(1));
            assertSame(data, available(reference, current));
            // A delayed callback can carry a higher generation after the current safe generation was reset.
            update(current, RepositoryData.EMPTY.withGenId(3));
            assertSame(data, available(reference, current));
        }
    }

    public void testFailoverDuringLoad() {
        final var initial = state(1, 0, 0);
        final var oldLoad = load;
        final var oldClaim = acquire(initial);
        final var current = state(3, 2, 2);
        load = new SubscribableListener<>();
        final var newClaim = acquire(current);
        oldLoad.onResponse(RepositoryData.EMPTY.withGenId(0));
        final var currentData = RepositoryData.EMPTY.withGenId(2);
        load.onResponse(currentData);
        try (var old = safeAwait(oldClaim); var newer = safeAwait(newClaim)) {
            // The old load filled the entry first, so the master rejects the stale data.
            assertNull(available(newer, current));
            assertNull(available(old, current));
            try (var retried = safeAwait(acquire(current))) {
                assertSame(currentData, available(retried, current));
            }
            assertSame(currentData, available(old, current));
            assertSame(currentData, available(newer, current));
        }
    }

    public void testOldClaimReleaseDoesNotRemoveCacheWithNewClaims() {
        load.onResponse(RepositoryData.EMPTY.withGenId(0));
        final var oldRepositoryDataRef = safeAwait(acquire(state(1, 0, 0)));
        final var current = state(3, 2, 2);
        assertNull(available(oldRepositoryDataRef, current));
        assertFalse(cache.isEmpty());
        load = SubscribableListener.newSucceeded(RepositoryData.EMPTY.withGenId(2));
        try (var repositoryDataRef = safeAwait(acquire(current))) {
            oldRepositoryDataRef.close();
            assertFalse(cache.isEmpty());
            final var updated = state(3, 3, 3);
            final var published = RepositoryData.EMPTY.withGenId(3);
            update(updated, published);
            assertSame(published, available(repositoryDataRef, updated));
        }
    }

    public void testUncleanStartMayLoadNewerThanSafeGeneration() {
        final var initial = state(1, 0, 1);
        load.onResponse(RepositoryData.EMPTY.withGenId(1));
        try (var reference = safeAwait(acquire(initial))) {
            assertEquals(1, available(reference, initial).getGenId());
        }
    }

    public void testPublicationWithDifferentUuidAndSameGenerationIsIgnored() {
        final var data = new RepositoryData(
            "current-repository",
            0,
            Map.of(),
            Map.of(),
            Map.of(),
            ShardGenerations.EMPTY,
            IndexMetaDataGenerations.EMPTY,
            "cluster"
        );
        final var base = state(3, 0, 0);
        final var current = ClusterState.builder(base)
            .metadata(
                Metadata.builder(base.metadata())
                    .putCustom(
                        RepositoriesMetadata.TYPE,
                        RepositoriesMetadata.get(base.metadata().getProject()).withUuid("repo", data.getUuid())
                    )
            )
            .build();
        load.onResponse(data);
        try (var reference = safeAwait(acquire(current))) {
            update(current, RepositoryData.EMPTY.withGenId(data.getGenId()));
            assertSame(data, available(reference, current));
            assertNull(reference.getIfAvailable(repositoryMetadata(current).withUuid("replacement-repository")));
        }

        final var replaced = ClusterState.builder(current)
            .metadata(
                Metadata.builder(current.metadata())
                    .putCustom(
                        RepositoriesMetadata.TYPE,
                        RepositoriesMetadata.get(current.metadata().getProject()).withUuid("repo", "replacement-repository")
                    )
            )
            .build();
        try (var reference = safeAwait(acquire(replaced))) {
            final var exception = expectThrows(RepositoryException.class, () -> available(reference, replaced));
            assertEquals(
                "[repo] repository data UUID [current-repository] differs from the cluster state UUID [replacement-repository]",
                exception.getMessage()
            );
            assertNull(available(reference, replaced));
        }
    }

    public void testLoadWithoutUuidValidation() {
        final var base = state(1, 2, 3);
        final var initial = ClusterState.builder(base)
            .metadata(
                Metadata.builder(base.metadata())
                    .putCustom(
                        RepositoriesMetadata.TYPE,
                        RepositoriesMetadata.get(base.metadata().getProject()).withUuid("repo", "original-repository")
                    )
            )
            .build();
        final var metadata = repositoryMetadata(initial);
        final var legacyData = RepositoryData.EMPTY.withGenId(2);
        load.onResponse(legacyData);
        try (var reference = safeAwait(acquire(initial))) {
            assertSame(legacyData, reference.getIfAvailable(metadata));
            assertNull(reference.getIfAvailable(metadata.withGeneration(3, 3)));
        }

        load = SubscribableListener.newSucceeded(RepositoryData.EMPTY);
        final var newRepository = state(1, RepositoryData.EMPTY_REPO_GEN, RepositoryData.EMPTY_REPO_GEN);
        try (var reference = safeAwait(acquire(newRepository))) {
            assertSame(RepositoryData.EMPTY, available(reference, newRepository));
            assertNull(reference.getIfAvailable(metadata));
        }
        try (var reference = safeAwait(acquire(initial))) {
            final var exception = expectThrows(RepositoryException.class, () -> reference.getIfAvailable(metadata));
            assertEquals(
                "[repo] repository is unexpectedly empty for cluster state UUID [original-repository] at safe generation [2]",
                exception.getMessage()
            );
            assertNull(reference.getIfAvailable(metadata));
        }
    }

    private ClusterState stateAfterDeletionPublishesSafeGeneration() {
        final var deletion = new SnapshotDeletionsInProgress.Entry(
            ProjectId.DEFAULT,
            "repo",
            List.of(new SnapshotId("snapshot", "uuid")),
            0,
            1,
            SnapshotDeletionsInProgress.State.STARTED
        );
        return ClusterState.builder(state(1, 1, 1))
            .putCustom(SnapshotDeletionsInProgress.TYPE, SnapshotDeletionsInProgress.of(List.of(deletion)))
            .build();
    }
}
