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

/// Shares the latest safe [RepositoryData] for each repository between queued snapshot-related cluster-state update tasks, retaining it
/// while claims from those tasks remain live. Writes call [#update] on the master-service thread after publishing their safe generation.
/// Tasks' claims must only retrieve the cached value on the master-service thread, and generally do so while computing a cluster-state
/// update which depends on the current [RepositoryData].
///
/// Claims may remain live across an election and a repository re-registration (potentially changing settings) but will indicate the need
/// for a retry if the cached data doesn't match the current cluster state at use time. Claims will also fail the request if obvious bad
/// behaviour (UUID mismatch or vanishing contents) is observed.
///
/// This is different from the [RepositoryData] caching built into `BlobStoreRepository` in that here we are stricter about exposing a
/// known-safe generation, preferring to bail out and ask the caller to reload and try again if the safe generation isn't available. This
/// only works on the master thread because that ensures a strict ordering between reads and updates of the safe generation.
///
/// NB needs #165731 (for the write path) and #168440 (for the read-only path) to fully guarantee observing the safe generation in all
/// circumstances.
public final class RepositoryDataMasterServiceCache {

    /// Supplies the currently-applied cluster state.
    private final Supplier<ClusterState> currentStateSupplier;

    /// Guards map membership and claim counts, including releases on other threads. Never hold it during I/O or listener notification.
    private final Object mutex = new Object();

    /// Per-repository caches. Only contains entries with live claims.
    private final Map<ProjectRepo, RepositoryEntry> entries = new HashMap<>();

    /// Uses the currently applied cluster state to validate repository metadata during acquisitions and publications.
    public RepositoryDataMasterServiceCache(Supplier<ClusterState> currentStateSupplier) {
        this.currentStateSupplier = currentStateSupplier;
    }

    /// Loads data while holding a claim, so a concurrent write can replace the loaded value before the claim is read.
    /// Load failures release the claim and are not cached, allowing subsequent requests to recover from repository outages.
    public void acquire(Repository repository, Executor executor, ActionListener<Reference> listener) {

        // We must capture RepositoryMetadata both from the repository itself and from the ClusterState, because the repository instance may
        // already be stale. The one from the repository goes into the Entry to trigger a retry on repository instance replacement: we
        // cannot trust the result of `getRepositoryData` in that case, but the retry will pick up the new repository instance. The one from
        // the ClusterState is only used as the authoritative record of the safe generation: if the repository instance is stale then it may
        // not have the latest version.
        //
        // We do not attempt to detect or handle all cases where the user swaps the repository contents out from under us without changing
        // the repository registration. Such shenanigans are documented as forbidden, with potentially repository-corrupting consequences,
        // and that's enough.
        //
        // BUG: even if fresh the `BlobStoreRepository` updates its `metadata` and `latestKnownRepoGen` fields racily so its
        // `getRepositoryData` does not reliably expose the `RepositoryData` generation that its own metadata claims to be safe. Using the
        // last-applied state to track the safe generation mitigates this too.

        final var repositoryInstanceMetadata = repository.getMetadata();
        final var projectRepo = new ProjectRepo(repository.getProjectId(), repositoryInstanceMetadata.name());
        final var appliedRepositoryMetadata = repositoryMetadata(currentStateSupplier.get(), projectRepo);

        if (appliedRepositoryMetadata == null) {
            listener.onFailure(new RepositoryMissingException(projectRepo.name()));
            return;
        }
        final var appliedSafeGeneration = appliedRepositoryMetadata.generation();

        final Reference repositoryDataRef;
        final boolean cached;
        synchronized (mutex) {
            // Synchronized so a last release cannot remove an entry between finding it here and claiming it.
            final var entry = entries.computeIfAbsent(projectRepo, RepositoryEntry::new);
            entry.references += 1;
            repositoryDataRef = new Reference(entry);
            cached = entry.data != null && appliedSafeGeneration != RepositoryData.UNKNOWN_REPO_GEN;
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
                    repositoryDataRef.entry.dataRepositoryMetadata = repositoryInstanceMetadata;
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
                    repositoryDataRef.entry.safeGeneration = appliedSafeGeneration;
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
                entry.dataRepositoryMetadata = metadata;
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
        RepositoryMetadata dataRepositoryMetadata;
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
        /// @throws RepositoryException if the loaded data conflicts with a known repository UUID in cluster state, including when the
        /// repository is unexpectedly empty. Retrying is probably a bad idea in these cases, something has gone very awry in the
        /// surrounding environment, and the calling operation should probably give up before it makes things worse.
        @Nullable
        public RepositoryData getIfAvailable(RepositoryMetadata metadata) {
            assert MasterService.assertMasterUpdateOrTestThread();
            synchronized (mutex) {
                assert closed == false;
                final var data = entry.data;
                if (data == null) {
                    return null;
                }
                if (entry.dataRepositoryMetadata.equalsIgnoreGenerations(metadata) == false) {
                    // something important changed about the repository since we obtained the cached data, so we must retry.
                    entry.data = null;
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
                // A stale empty result can precede the first write. Check the generation before treating it as unexpected.
                if (data.getGenId() == RepositoryData.EMPTY_REPO_GEN && metadataUuid.equals(RepositoryData.MISSING_UUID) == false) {
                    // Repository contents cleared but UUID still present in metadata. Seems bad. We talked about rejecting this in #48944
                    // but decided not to do so at the time. These days we can more reasonably just bail out here.
                    // #169783: Eschew lenience from BlobStoreRepository#getRepositoryData: we shouldn't quietly accept repo became empty!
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
