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
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.metadata.RepositoriesMetadata;
import org.elasticsearch.cluster.metadata.RepositoryMetadata;
import org.elasticsearch.cluster.service.MasterService;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.Executor;
import java.util.function.Supplier;

/// Shares the latest safe data for each repository between queued snapshot creation tasks, retaining it while tasks hold references.
/// Writes call [#update] on the master-service thread after publishing their safe generation.
/// Claims may outlive an election and use refreshed data that matches the current repository metadata.
/// This assumes a registered repository's backing storage is stable. Replacing it with another store that has the same UUID and
/// generation is indistinguishable from continued use of the original store. Legacy repositories may have no UUID to check.
/// The entries map guards acquisition, loading, and release on other threads. Data is only exposed on the master-service thread.
/// An entry stays in the map until all its claims close.
public final class RepositoryDataCache {

    /// Supplies the currently-applied cluster state.
    private final Supplier<ClusterState> currentStateSupplier;

    /// Guards map membership and claim counts, including releases on other threads. Never hold it during I/O or listener notification.
    private final Object mutex = new Object();

    /// Per-repository caches.
    private final Map<ProjectRepo, RepositoryEntry> entries = new HashMap<>();

    /// Uses the currently applied cluster state to validate repository metadata during acquisitions and publications.
    public RepositoryDataCache(Supplier<ClusterState> currentStateSupplier) {
        this.currentStateSupplier = currentStateSupplier;
    }

    /// Loads data while holding a claim, so a concurrent write can replace the loaded value before the claim is read.
    /// Load failures release the claim and are not cached, allowing subsequent requests to recover from repository outages.
    public void acquire(Repository repository, Executor executor, ActionListener<Reference> listener) {
        final var projectRepo = new ProjectRepo(repository.getProjectId(), repository.getMetadata().name());
        // Blob store repositories update their metadata before they update the generation used by getRepositoryData.
        final var repositoryMetadata = repositoryMetadata(currentStateSupplier.get(), projectRepo);
        if (repositoryMetadata == null) {
            listener.onFailure(new RepositoryMissingException(projectRepo.name()));
            return;
        }
        final Reference repositoryDataRef;
        final boolean cached;
        synchronized (mutex) {
            // Synchronized so a last release cannot remove an entry between finding it here and claiming it.
            final var entry = entries.computeIfAbsent(projectRepo, RepositoryEntry::new);
            entry.references += 1;
            repositoryDataRef = new Reference(entry);
            cached = entry.data != null && repositoryMetadata.generation() != RepositoryData.UNKNOWN_REPO_GEN;
        }
        if (cached) {
            listener.onResponse(repositoryDataRef);
            return;
        }
        ActionListener.run(listener.delegateResponse((l, e) -> {
            repositoryDataRef.close();
            l.onFailure(e);
        }), l -> repository.getRepositoryData(executor, l.delegateFailureAndWrap((ll, data) -> {
            synchronized (mutex) {
                // Loads only seed an empty entry. Thereafter, publication callbacks advance it.
                if (repositoryDataRef.entry.data == null) {
                    repositoryDataRef.entry.data = data;
                    // Also capture the safe generation observed before calling getRepositoryData(), which may differ from the loaded
                    // generation:
                    // - If we haven't even loaded RepositoryData yet so the safe generation is set to `UNKNOWN_REPO_GEN`. The load will
                    // initialize repository tracking.
                    // - If BlobStoreRepository.uncleanStart is set then we may find a later `index-N` blob than the safe one, leftover
                    // after an earlier write failed before updating the safe generation.
                    // - If this node completes a normal (non-cleanup) RepositoryData write concurrently, and update() hasn't run yet. But
                    // in that case update() will run before this entry's value is requested as both execute on the master thread.
                    // - If this node completes a cleanup RepositoryData write concurrently. We're ok with a retry for that, see #166848.
                    // - If some other node completes a RepositoryData write concurrently, and then this node is re-elected master and runs
                    // the requesting task. In general in that case a retry is required.
                    repositoryDataRef.entry.safeGeneration = repositoryMetadata.generation();
                }
            }
            ll.onResponse(repositoryDataRef);
        })));
    }

    /// Refreshes active claims if the publication still agrees with the currently applied repository metadata.
    public void update(ProjectRepo repository, RepositoryData data) {
        assert MasterService.assertMasterUpdateOrTestThread();
        synchronized (mutex) {
            final var entry = entries.get(repository);
            if (entry == null) {
                return;
            }
            final var metadata = repositoryMetadata(currentStateSupplier.get(), repository);
            if (metadata != null && metadata.generation() == data.getGenId() && metadata.uuid().equals(data.getUuid())) {
                entry.data = data;
                entry.safeGeneration = data.getGenId();
            }
        }
    }

    @Nullable
    private static RepositoryMetadata repositoryMetadata(ClusterState state, ProjectRepo repository) {
        final var project = state.metadata().projects().get(repository.projectId());
        return project == null ? null : RepositoriesMetadata.get(project).repository(repository.name());
    }

    /// For tests & assertions: reports whether every claim has been released.
    public boolean isEmpty() {
        synchronized (mutex) {
            return entries.isEmpty();
        }
    }

    private static class RepositoryEntry {
        final ProjectRepo repository;
        int references;
        RepositoryData data;
        long safeGeneration;

        RepositoryEntry(ProjectRepo repository) {
            this.repository = repository;
        }
    }

    /// A claim on fresh RepositoryData, readable on the master-service thread and releasable on any thread.
    public final class Reference implements Releasable {
        private final RepositoryEntry entry;
        private boolean closed;

        private Reference(RepositoryEntry entry) {
            this.entry = entry;
        }

        /// Returns data matching the current repository metadata, or `null` if the caller needs to retry.
        ///
        /// @throws RepositoryException if the loaded data conflicts with a known repository UUID in cluster state,
        /// including when the repository is unexpectedly empty
        @Nullable
        public RepositoryData getIfAvailable(RepositoryMetadata metadata) {
            assert MasterService.assertMasterUpdateOrTestThread();
            synchronized (mutex) {
                assert closed == false;
                final var data = entry.data;
                if (data == null) {
                    return null;
                }
                final var dataUuid = data.getUuid();
                final var metadataUuid = metadata.uuid();
                if (dataUuid.equals(metadataUuid) == false // ok: UUIDs match
                    && dataUuid.equals(RepositoryData.MISSING_UUID) == false // ok: a legacy index blob with no UUID
                    && metadataUuid.equals(RepositoryData.MISSING_UUID) == false // ok: UUID tracking not initialized
                ) {
                    entry.data = null;
                    throw new RepositoryException(
                        entry.repository.name(),
                        "repository data UUID [{}] differs from the cluster state UUID [{}]",
                        dataUuid,
                        metadataUuid
                    );
                }
                if (metadata.generation() != data.getGenId() // ok: generations match
                    && metadata.generation() != entry.safeGeneration // ok: entry.data is what getRepositoryData initially loaded
                ) {
                    entry.data = null;
                    return null;
                }
                // A stale empty result can predate the first write. Check the generation before treating it as unexpected.
                if (data.getGenId() == RepositoryData.EMPTY_REPO_GEN && metadataUuid.equals(RepositoryData.MISSING_UUID) == false) {
                    // Repository contents cleared but UUID still present in metadata. Seems bad. We talked about rejecting this in #48944
                    // but decided not to do so at the time. These days we can more reasonably just bail out here.
                    // #169783: Eschew lenience from BlobStoreRepository#getRepositoryData: we shouldn't quietly assume repo became empty!
                    entry.data = null;
                    throw new RepositoryException(
                        entry.repository.name(),
                        "repository is unexpectedly empty for cluster state UUID [{}] at safe generation [{}]",
                        metadataUuid,
                        metadata.generation()
                    );
                }
                return data;
            }
        }

        @Override
        public void close() {
            synchronized (mutex) {
                assert closed == false;
                closed = true;
                entry.references -= 1;
                if (entry.references == 0) {
                    final var removed = entries.remove(entry.repository);
                    assert removed == entry;
                    entry.data = null;
                }
            }
        }
    }
}
