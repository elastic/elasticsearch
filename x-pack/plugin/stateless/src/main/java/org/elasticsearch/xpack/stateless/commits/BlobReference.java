/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.commits;

import org.apache.lucene.index.IndexFileNames;
import org.apache.lucene.util.SetOnce;
import org.elasticsearch.common.util.set.Sets;
import org.elasticsearch.core.AbstractRefCounted;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.xpack.stateless.engine.PrimaryTermAndGeneration;

import java.util.Collection;
import java.util.Comparator;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BinaryOperator;
import java.util.function.Consumer;

import static org.elasticsearch.core.Strings.format;
import static org.elasticsearch.xpack.stateless.StatelessPlugin.MERGE_BLOBS_ENABLED;

/**
 * Tracks the local commits, readers, generational files and dependent blobs that keep an object-store blob alive.
 * When the last reference is released, the owning shard decides whether it can clean up the blob.
 */
final class BlobReference extends AbstractRefCounted {

    private static final Logger logger = LogManager.getLogger(BlobReference.class);

    /**
     * Orders blob references by the primary term of their blob, then by generation for BCC blobs (numerically, as blob names
     * embed unpadded generations), with other kinds of blobs last, and finally by blob name.
     */
    static final Comparator<BlobReference> BY_PRIMARY_TERM_AND_BLOB_NAME = Comparator.<BlobReference>comparingLong(
        blobReference -> blobReference.blob.primaryTerm()
    )
        .thenComparingLong(
            blobReference -> blobReference.blob instanceof BccBlob bccBlob ? bccBlob.termAndGeneration().generation() : Long.MAX_VALUE
        )
        .thenComparing(blobReference -> blobReference.blob.blobName());

    private final ShardId shardId;
    private final Blob blob;
    private final Consumer<BlobReference> onReleased;
    private final Set<PrimaryTermAndGeneration> includedCommitGenerations;
    // The files whose blob location belongs to this blob reference: they are removed from blobLocations when it is released
    private final Set<String> ownedFiles;
    private volatile Set<BlobReference> references;
    private final AtomicBoolean readersClosed = new AtomicBoolean();
    /**
     * Set to track the commits that are opened locally by Lucene.
     * <ol>
     *     <li>Initially created with all the includedCommitGenerations that represent the CCs stored in this BCC.</li>
     *     <li> When a commit included in this BCC is locally deleted by Lucene.
     *     {@link #removeLocalCommitRef(PrimaryTermAndGeneration)} is called and the deleted element is removed from the set.
     *     </li>
     *     <li>{@link #removeAllLocalCommitsRefs()} can be called concurrently when the index is deleted,
     *     therefore we should take into account that multiple threads can compete to mark this BCC as locally deleted.</li>
     *     <li> When localCommitsRef is empty, using getAndUpdate (since AtomicReference uses == for equality checks)
     *     set the reference to null.When the Thread is able to successfully do the CAS operation from Set.of() -> null we decRef
     *     this instance and the referenced instances.
     *     </li>
     * </ol>
     */
    private final AtomicReference<Set<PrimaryTermAndGeneration>> localCommitsRef;
    /**
     * Set of search node-ids using the commit. The lifecycle of entries is like this:
     * 1. Initially created at instantiation on recovery or commit created - with an empty set.
     * 2. Add to set of nodes before sending commit notification, when search shard registers during its initialization,
     *    and when an indexing shard relocates. Only these actions add to the set of node ids.
     * 3. Remove from set of nodes when receiving commit notification response.
     * 4. Remove from set of nodes when a new cluster state indicates a search shard is no longer allocated.
     * 5. When nodes is empty, using getAndUpdate to atomically set the reference to null.
     *    When successful this dec-refs the BlobReference's external reader ref-count.
     */
    private final AtomicReference<Set<String>> searchNodesRef;

    /**
     * For a merge blob, the BCC blob that was the first to reference it, or {@code null} while no BCC references it yet.
     * It is set once, when the blob reference of that BCC is created. For a BCC blob it is created already set to {@code null}, so that
     * trying to set it fails.
     */
    private final SetOnce<BccBlob> firstReferencingBcc;

    /**
     * Set to track the generational files that are stored in this blob and are opened locally by Lucene.
     * Generational files are copied to new blobs referencing it, but the index nodes use the first blob where they were stored
     * (this can be the blob where the file was included for the first time or the recovered blob after a recovery)
     * until the file is deleted by Lucene. Hence, this set only contains new generational files (not copied generational files) or
     * with all the generational files that belong to a recovered commit.
     */
    private final Set<String> trackedGenerationalFiles;
    /**
     * Reference that tracks the generational files that are not deleted yet
     * <ol>
     *     <li>Initially created with all the {@link #trackedGenerationalFiles} that represent
     *     the generational files must be tracked in this blob or {@code null} (the terminal state)
     *     when the blob does not contain any generational files.
     *     </li>
     *     <li> When a generational file included in this BCC is locally deleted by Lucene;
     *     {@link #removeGenerationalFileRef(String)} is called and the deleted generational file is removed from the set.
     *     </li>
     *     <li>{@link #removeAllGenerationalFilesRefs()} can be called concurrently when the index is deleted,
     *     therefore we should take into account that multiple threads can compete to mark
     *     generational files as locally deleted.</li>
     *     <li> When generationalFilesRef is empty, using getAndUpdate (since AtomicReference uses == for equality checks)
     *     set the reference to null.When the Thread is able to successfully do the CAS operation from Set.of() -> null we decRef
     *     this instance and the referenced instances.
     *     </li>
     * </ol>
     */
    private final AtomicReference<Set<String>> generationalFilesRef;

    BlobReference(
        ShardId shardId,
        Blob blob,
        Set<String> ownedFiles,
        Set<BlobReference> references,
        Set<PrimaryTermAndGeneration> includedCommitGenerations,
        Set<String> trackedGenerationalFiles,
        Set<String> searchNodes,
        Consumer<BlobReference> onReleased
    ) {
        this.shardId = shardId;
        this.onReleased = Objects.requireNonNull(onReleased);
        this.blob = Objects.requireNonNull(blob);
        this.ownedFiles = Set.copyOf(ownedFiles);
        this.references = references;
        this.includedCommitGenerations = Set.copyOf(includedCommitGenerations);
        this.localCommitsRef = new AtomicReference<>(Set.copyOf(includedCommitGenerations));
        this.trackedGenerationalFiles = Set.copyOf(trackedGenerationalFiles);
        searchNodesRef = new AtomicReference<>(searchNodes);
        if (blob instanceof MergeBlob) {
            assert assertMergeBlobEnabled();
            this.firstReferencingBcc = new SetOnce<>();
        } else {
            // already set, so that it cannot be set for a blob that is not a merge blob
            this.firstReferencingBcc = new SetOnce<>(null);
        }
        // we both decRef closedLocalReaders, closedExternalReaders and removeGenerationalFileRef,
        // hence the extra incRefs (in addition to the 1 ref given by AbstractRefCounted constructor)
        this.incRef();
        this.incRef();
        if (trackedGenerationalFiles.isEmpty() == false) {
            logger.trace(
                () -> format("%s blob reference for %s is tracking generational files %s", shardId, blob, trackedGenerationalFiles)
            );
            this.generationalFilesRef = new AtomicReference<>(this.trackedGenerationalFiles);
            this.incRef();
        } else {
            this.generationalFilesRef = new AtomicReference<>(null);
        }
        // incRef dependencies only once since we're only tracking dependencies for Lucene local deletions
        references.forEach(AbstractRefCounted::incRef);
        assert invariant();
    }

    /**
     * Checks that the code handling merge blobs is only used for a merge blob, and only when merge blobs are enabled.
     *
     * @return always {@code true}, so that it can be used in an {@code assert} statement
     */
    private boolean assertMergeBlobEnabled() {
        assert MERGE_BLOBS_ENABLED : "merge blobs are not enabled but got " + blob;
        assert blob instanceof MergeBlob : "expected a merge blob but got " + blob;
        return true;
    }

    /**
     * Checks the invariants of the blob reference. It only checks properties that hold at any time, even while other threads
     * concurrently change the state of the blob reference (each check reads a single field), and that do not depend on the
     * reference count, as it can be called after the blob reference is released.
     *
     * @return always {@code true}, so that it can be used in an {@code assert} statement
     */
    private boolean invariant() {
        switch (blob) {
            case MergeBlob mergeBlob -> {
                assert assertMergeBlobEnabled();
                // a merge blob does not reference any other blob and has no commits nor generational files of its own
                assert includedCommitGenerations.isEmpty() : this;
                assert trackedGenerationalFiles.isEmpty() : this;
                assert generationalFilesRef.get() == null : this;
                final var referencedBlobs = references; // null once released
                assert referencedBlobs == null || referencedBlobs.isEmpty() : this;
                // it stores the files of one merged segment, all in this blob
                assert ownedFiles.isEmpty() == false : this;
                assert ownedFiles.stream().map(IndexFileNames::parseSegmentName).distinct().count() == 1 : ownedFiles;
                // a BCC only references merge blobs of its own primary term or of a previous one
                final var firstBcc = firstReferencingBcc.get();
                assert firstBcc == null || firstBcc.primaryTerm() >= mergeBlob.primaryTerm() : this;
            }
            case BccBlob ignored -> {
                assert firstReferencingBcc.get() == null : this;
                final var localCommits = localCommitsRef.get();
                assert localCommits == null || includedCommitGenerations.containsAll(localCommits) : this;
            }
        }
        return true;
    }

    /**
     * @return the term and generation of the BCC blob.
     * @throws IllegalStateException if the blob is not a BCC blob, as other blobs (e.g. merge blobs) have no generation
     */
    @Deprecated(forRemoval = true)
    public PrimaryTermAndGeneration getPrimaryTermAndGeneration() {
        return switch (blob) {
            case BccBlob bccBlob -> bccBlob.termAndGeneration();
            case MergeBlob mergeBlob -> {
                assert assertMergeBlobEnabled();
                final var exception = new IllegalStateException("merge blob [" + mergeBlob + "] has no generation");
                assert false : exception;
                throw exception;
            }
        };
    }

    /**
     * Returns the term and generation of the BCC whose upload makes the files of this blob part of an uploaded commit, from which search
     * shards can read them:
     * <ul>
     *     <li>for a BCC blob, it is the BCC itself, so it is the same as {@link #getPrimaryTermAndGeneration()};</li>
     *     <li>for a merge blob, which has no generation of its own and is uploaded before any commit includes it, it is the first BCC
     *     that references it. Search shards only learn about the files of a merge blob through the commit notification of that BCC.</li>
     * </ul>
     * A merge blob that no BCC references yet is in no commit: search shards cannot reach it, so a commit notification must neither
     * retain nor release it, and this method returns {@code null}. Unlike {@link #getPrimaryTermAndGeneration()}, it can be called
     * for any kind of blob.
     *
     * @return the term and generation of the BCC whose upload exposes the blob to search shards, or {@code null} for a merge blob that no
     * BCC references yet
     */
    @Nullable
    PrimaryTermAndGeneration getPrimaryTermAndGenerationForUpload() {
        return switch (blob) {
            case BccBlob bccBlob -> bccBlob.termAndGeneration();
            case MergeBlob ignored -> {
                assert assertMergeBlobEnabled();
                final var firstBcc = firstReferencingBcc.get();
                yield firstBcc == null ? null : firstBcc.termAndGeneration();
            }
        };
    }

    Blob blob() {
        return blob;
    }

    Set<String> ownedFiles() {
        return ownedFiles;
    }

    Set<PrimaryTermAndGeneration> includedCommitGenerations() {
        return includedCommitGenerations;
    }

    /** Returns the registered search nodes, or {@code null} once external readers have been closed. */
    @Nullable
    Set<String> getSearchNodes() {
        return searchNodesRef.get();
    }

    /**
     * Records the first BCC that references this merge blob. It is called once, when the blob reference of that BCC is created.
     *
     * @throws SetOnce.AlreadySetException if a BCC was already recorded, or if the blob is not a merge blob
     */
    void setFirstReferencingBcc(BccBlob bccBlob) {
        assert assertMergeBlobEnabled();
        firstReferencingBcc.set(bccBlob);
        assert invariant();
    }

    /**
     * Releases the given search nodes of a merge blob once the prefetch request sent to them completed, successfully or not.
     * <p>
     * This never closes the external readers reference of the merge blob, even if no search node remains: the set of search nodes is
     * kept (possibly empty) so that search nodes can be registered again when a new commit notification that includes the merge blob
     * is sent. The external readers reference is closed when the uncommitted merge blob is released, see
     * {@link #releaseUncommittedMergeBlob()}.
     */
    void releaseSearchNodes(Set<String> searchNodes) {
        assert assertMergeBlobEnabled();
        updateSearchNodes(searchNodes, Sets::difference);
    }

    /**
     * Releases every reason to retain a merge blob that is not referenced by any commit, so that its resources are cleared. It must
     * only be called for a merge blob that no BCC references (anymore), such as the blob of an aborted merge.
     */
    void releaseUncommittedMergeBlob() {
        assert assertMergeBlobEnabled();
        assert firstReferencingBcc.get() == null : this;
        removeAllLocalCommitsRefs();
        closedLocalReaders();
        // No commit references an uncommitted merge blob, so search shards cannot read it whichever nodes are still registered
        // (for instance while a prefetch request is in flight): there is nothing to wait for before releasing the external readers.
        if (searchNodesRef.getAndSet(null) != null) {
            decRef();
        }
        assert invariant();
    }

    public void closedLocalReaders() {
        // be idempotent.
        if (readersClosed.compareAndSet(false, true)) {
            logger.trace(() -> format("%s closed local reader %s", shardId, blob));
            decRef();
        }
        assert invariant();
    }

    void removeAllGenerationalFilesRefs() {
        removeGenerationalFileRefsAndMaybeDecRef(trackedGenerationalFiles);
    }

    void removeGenerationalFileRef(String generationalFileName) {
        assert trackedGenerationalFiles.isEmpty() == false;
        removeGenerationalFileRefsAndMaybeDecRef(Set.of(generationalFileName));
    }

    private void removeGenerationalFileRefsAndMaybeDecRef(Set<String> deletedGenerationalFileNames) {
        var remainingGenerationalFileRefs = generationalFilesRef.accumulateAndGet(deletedGenerationalFileNames, (existing, update) -> {
            if (existing == null) {
                // null is the terminal state
                return null;
            }
            return Sets.difference(existing, deletedGenerationalFileNames);
        });
        if (remainingGenerationalFileRefs != null && remainingGenerationalFileRefs.isEmpty()) {
            var previousGenerationalFileRefs = generationalFilesRef.getAndUpdate(existing -> null);
            assert previousGenerationalFileRefs == null || previousGenerationalFileRefs.isEmpty();
            if (previousGenerationalFileRefs != null) {
                logger.trace(() -> format("%s all containing generational files deleted for %s", shardId, blob));
                decRef();
            }
        }
    }

    void removeAllLocalCommitsRefs() {
        removeLocalCommitRefsAndMaybeMarkAsLocallyDeleted(includedCommitGenerations);
    }

    void removeLocalCommitRef(PrimaryTermAndGeneration primaryTermAndGeneration) {
        removeLocalCommitRefsAndMaybeMarkAsLocallyDeleted(Set.of(primaryTermAndGeneration));
    }

    private void removeLocalCommitRefsAndMaybeMarkAsLocallyDeleted(Set<PrimaryTermAndGeneration> deletedCommits) {
        var remainingLocalCommits = localCommitsRef.accumulateAndGet(deletedCommits, (existing, update) -> {
            if (existing == null) {
                // null is the terminal state
                return null;
            }
            return Sets.difference(existing, deletedCommits);
        });

        if (remainingLocalCommits != null && remainingLocalCommits.isEmpty()) {
            var previousUsedLocalCommits = localCommitsRef.getAndUpdate(existing -> null);
            if (previousUsedLocalCommits != null && previousUsedLocalCommits.isEmpty()) {
                assert references != null : references;
                logger.trace(
                    () -> format(
                        "%s locally deleted %s, also releases %s",
                        shardId,
                        blob,
                        references.stream().sorted(BY_PRIMARY_TERM_AND_BLOB_NAME).map(BlobReference::blob).toList()
                    )
                );
                references.forEach(AbstractRefCounted::decRef);
                decRef();
                // We set references to null, in order to allow any closed referenced BlobReferences to be garbage collected.
                references = null;
            }
        }
    }

    /**
     * Decref the blob reference if it is no longer used by any search nodes and the latest notified generation is newer.
     * The blob reference may be removed and released if the decref releases the last refcount.
     */
    private void closedExternalReadersIfNoSearchNodesRemain(
        Set<String> remainingSearchNodes,
        long bccNotificationGeneration,
        Set<Blob> notificationGenerationReferencedBlobs
    ) {
        final var primaryTermAndGenerationForUpload = getPrimaryTermAndGenerationForUpload();
        if (primaryTermAndGenerationForUpload == null) {
            // A merge blob that no BCC references yet is in no commit: a commit notification must neither retain nor release it
            assert assertMergeBlobEnabled();
            return;
        }
        if (remainingSearchNodes != null && remainingSearchNodes.isEmpty()
        // only mark it closed for readers if it is not the newest commit, since we want a new search shard to be able to use at
        // least that commit (relevant only in case there are no search shards currently).
            && bccNotificationGeneration > primaryTermAndGenerationForUpload.generation()
            // This prevents closing the external readers reference for a blob when the notificationGeneration
            // commit uses files from a prior BCC reference, and no search nodes are available
            // (e.g., when all replicas are down due to a transient issue)
            && notificationGenerationReferencedBlobs.contains(blob) == false) {
            final Set<String> previousSearchNodes = searchNodesRef.getAndUpdate(existing -> {
                if (existing == null) {
                    // a concurrent thread already updated it to null. that's ok. assume the other thread handles it
                    return null;
                } else if (existing.isEmpty()) {
                    // This thread successfully updates it to null and must close the external readers afterwards
                    return null;
                } else {
                    // Some other thread updates the set to something else, that's ok. do nothing in this case
                    return existing;
                }
            });
            if (previousSearchNodes != null && previousSearchNodes.isEmpty()) {
                assert searchNodesRef.get() == null;
                logger.trace(() -> format("[%s] closing external readers [%s]", shardId, blob));
                decRef();
            }
        }
    }

    public boolean isExternalReadersClosed() {
        return searchNodesRef.get() == null;
    }

    /**
     * Add given nodeIds to the search nodes set unless the set is already a null, in which case a null is returned.
     * @param searchNodes The search nodeIds to be added as part of the search nodes tracking.
     * @return The unified set of search nodes after merging the given {@code searchNodes} or {@code null} if the
     * set of search nodes is already null. When it returns {@code null}, it means the reference for external readers
     * is already closed, see also {@link BlobReference#isExternalReadersClosed}.
     */
    @Nullable
    public Set<String> addSearchNodes(Set<String> searchNodes) {
        return updateSearchNodes(searchNodes, Sets::union);
    }

    /**
     * Remove the nodeIds from the search nodes set. It may mark the external readers to be closed if the result set is empty.
     */
    public void removeSearchNodes(
        Set<String> searchNodes,
        long bccNotificationGeneration,
        Set<Blob> notificationGenerationReferencedBlobs
    ) {
        Set<String> remainingSearchNodes = updateSearchNodes(searchNodes, Sets::difference);
        closedExternalReadersIfNoSearchNodesRemain(remainingSearchNodes, bccNotificationGeneration, notificationGenerationReferencedBlobs);
    }

    /**
     * Retain the nodeIds in the search nodes set. It may mark the external readers to be closed if the result set is empty.
     */
    public void retainSearchNodes(
        Set<String> searchNodes,
        long bccNotificationGeneration,
        Set<Blob> notificationGenerationReferencedBlobs
    ) {
        Set<String> remainingSearchNodes = updateSearchNodes(searchNodes, Sets::intersection);
        closedExternalReadersIfNoSearchNodesRemain(remainingSearchNodes, bccNotificationGeneration, notificationGenerationReferencedBlobs);
    }

    /**
     * Applies the updateFunc to (existing, searchNodes), updating the tracked list of search nodes using this blob.
     * @return the updated search node set reading from this blob/commit.
     */
    @Nullable
    private Set<String> updateSearchNodes(Set<String> searchNodes, BinaryOperator<Set<String>> updateFunc) {
        final var updatedSearchNodes = searchNodesRef.accumulateAndGet(searchNodes, (existing, update) -> {
            if (existing == null) {
                return null; // null is the final state that can no longer change
            }
            return updateFunc.apply(existing, update);
        });
        assert invariant();
        return updatedSearchNodes;
    }

    @Override
    protected void closeInternal() {
        onReleased.accept(this);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        BlobReference that = (BlobReference) o;
        return Objects.equals(blob, that.blob);
    }

    @Override
    public int hashCode() {
        return Objects.hash(blob);
    }

    @Override
    public String toString() {
        final Set<String> searchNodes = searchNodesRef.get();
        final boolean externalReaderClosed = searchNodes == null;
        return "BlobReference "
            + blob
            + " ["
            + localCommitsRef.get()
            + ","
            + readersClosed.get()
            + ","
            + externalReaderClosed
            + (externalReaderClosed ? "" : "=" + searchNodes)
            + ","
            + refCount()
            + "]";
    }

    /**
     * Explains everything that currently keeps this blob alive. The blob is deleted once its ref count drops to zero, and the
     * ref count is held by: the local Lucene commits stored in it (localCommitsRemaining), the local readers
     * (localReadersClosed), the search nodes (searchNodes, CLOSED once released), the generational files it tracks
     * (generationalFilesRemaining), and by the blobs that depend on it (referencedByBlobs).
     *
     * @param allBlobs all the blobs tracked for this shard, used to find the blobs depending on this one
     */
    String describeRetention(Collection<BlobReference> allBlobs) {
        final var localCommits = localCommitsRef.get();
        final var searchNodes = searchNodesRef.get();
        final var generationalFiles = generationalFilesRef.get();
        final var dependsOn = references;
        final var referencedBy = allBlobs.stream().filter(other -> other != this).filter(other -> {
            final var otherReferences = other.references;
            return otherReferences != null && otherReferences.contains(this);
        }).sorted(BY_PRIMARY_TERM_AND_BLOB_NAME).map(BlobReference::blob).toList();
        return format(
            "%s refCount=%s localCommitsRemaining=%s localReadersClosed=%s searchNodes=%s generationalFilesRemaining=%s "
                + "dependsOn=%s referencedByBlobs=%s",
            blob,
            refCount(),
            localCommits == null ? "RELEASED" : new TreeSet<>(localCommits),
            readersClosed.get(),
            searchNodes == null ? "CLOSED" : new TreeSet<>(searchNodes),
            generationalFiles == null ? "NONE" : new TreeSet<>(generationalFiles),
            dependsOn == null ? "RELEASED" : dependsOn.stream().sorted(BY_PRIMARY_TERM_AND_BLOB_NAME).map(BlobReference::blob).toList(),
            referencedBy
        );
    }
}
