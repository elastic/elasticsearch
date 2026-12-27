/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.commits;

import org.elasticsearch.core.AbstractRefCounted;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.xpack.stateless.engine.PrimaryTermAndGeneration;
import org.elasticsearch.xpack.stateless.utils.ReleasableSet;

import java.util.Collection;
import java.util.Comparator;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

import static org.elasticsearch.core.Strings.format;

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
     *     <li> When localCommitsRef is empty, it is released. The thread that successfully releases it
     *     (see {@link ReleasableSet#releaseIfEmpty()}) decRefs this instance and the referenced instances.
     *     </li>
     * </ol>
     */
    private final ReleasableSet<PrimaryTermAndGeneration> localCommitsRef;
    /**
     * Set of search node-ids using the commit. The lifecycle of entries is like this:
     * 1. Initially created at instantiation on recovery or commit created - with an empty set.
     * 2. Add to set of nodes before sending commit notification, when search shard registers during its initialization,
     *    and when an indexing shard relocates. Only these actions add to the set of node ids.
     * 3. Remove from set of nodes when receiving commit notification response.
     * 4. Remove from set of nodes when a new cluster state indicates a search shard is no longer allocated.
     * 5. When nodes is empty, the set is atomically released.
     *    When successful this dec-refs the BlobReference's external reader ref-count.
     */
    private final ReleasableSet<String> searchNodesRef;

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
     *     the generational files must be tracked in this blob or already released
     *     when the blob does not contain any generational files.
     *     </li>
     *     <li> When a generational file included in this BCC is locally deleted by Lucene;
     *     {@link #removeGenerationalFileRef(String)} is called and the deleted generational file is removed from the set.
     *     </li>
     *     <li>{@link #removeAllGenerationalFilesRefs()} can be called concurrently when the index is deleted,
     *     therefore we should take into account that multiple threads can compete to mark
     *     generational files as locally deleted.</li>
     *     <li> When generationalFilesRef is empty, it is released. The thread that successfully releases it
     *     (see {@link ReleasableSet#releaseIfEmpty()}) decRefs this instance.
     *     </li>
     * </ol>
     */
    private final ReleasableSet<String> generationalFilesRef;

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
        this.localCommitsRef = new ReleasableSet<>(includedCommitGenerations);
        this.trackedGenerationalFiles = Set.copyOf(trackedGenerationalFiles);
        searchNodesRef = new ReleasableSet<>(searchNodes);
        // we both decRef closedLocalReaders, closedExternalReaders and removeGenerationalFileRef,
        // hence the extra incRefs (in addition to the 1 ref given by AbstractRefCounted constructor)
        this.incRef();
        this.incRef();
        if (trackedGenerationalFiles.isEmpty() == false) {
            logger.trace(
                () -> format("%s blob reference for %s is tracking generational files %s", shardId, blob, trackedGenerationalFiles)
            );
            this.generationalFilesRef = new ReleasableSet<>(this.trackedGenerationalFiles);
            this.incRef();
        } else {
            this.generationalFilesRef = ReleasableSet.released();
        }
        // incRef dependencies only once since we're only tracking dependencies for Lucene local deletions
        references.forEach(AbstractRefCounted::incRef);
    }

    /**
     * @return the term and generation of the BCC blob.
     * @throws IllegalStateException if the blob is not a BCC blob, as other blobs (e.g. merge blobs) have no generation
     */
    public PrimaryTermAndGeneration getPrimaryTermAndGeneration() {
        return switch (blob) {
            case BccBlob bccBlob -> bccBlob.termAndGeneration();
            case MergeBlob mergeBlob -> {
                final var exception = new IllegalStateException("merge blob [" + mergeBlob + "] has no generation");
                assert false : exception;
                throw exception;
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

    public void closedLocalReaders() {
        // be idempotent.
        if (readersClosed.compareAndSet(false, true)) {
            logger.trace(() -> format("%s closed local reader %s", shardId, blob));
            decRef();
        }
    }

    void removeAllGenerationalFilesRefs() {
        removeGenerationalFileRefsAndMaybeDecRef(trackedGenerationalFiles);
    }

    void removeGenerationalFileRef(String generationalFileName) {
        assert trackedGenerationalFiles.isEmpty() == false;
        removeGenerationalFileRefsAndMaybeDecRef(Set.of(generationalFileName));
    }

    private void removeGenerationalFileRefsAndMaybeDecRef(Set<String> deletedGenerationalFileNames) {
        generationalFilesRef.removeAll(deletedGenerationalFileNames);
        if (generationalFilesRef.releaseIfEmpty()) {
            logger.trace(() -> format("%s all containing generational files deleted for %s", shardId, blob));
            decRef();
        }
    }

    void removeAllLocalCommitsRefs() {
        removeLocalCommitRefsAndMaybeMarkAsLocallyDeleted(includedCommitGenerations);
    }

    void removeLocalCommitRef(PrimaryTermAndGeneration primaryTermAndGeneration) {
        removeLocalCommitRefsAndMaybeMarkAsLocallyDeleted(Set.of(primaryTermAndGeneration));
    }

    private void removeLocalCommitRefsAndMaybeMarkAsLocallyDeleted(Set<PrimaryTermAndGeneration> deletedCommits) {
        localCommitsRef.removeAll(deletedCommits);
        if (localCommitsRef.releaseIfEmpty()) {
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

    /**
     * Decref the blob reference if it is no longer used by any search nodes and the latest notified generation is newer.
     * The blob reference may be removed and released if the decref releases the last refcount.
     */
    private void closedExternalReadersIfNoSearchNodesRemain(
        Set<String> remainingSearchNodes,
        long bccNotificationGeneration,
        Set<PrimaryTermAndGeneration> notificationGenerationBCCDependencies
    ) {
        if (remainingSearchNodes != null && remainingSearchNodes.isEmpty()
        // only mark it closed for readers if it is not the newest commit, since we want a new search shard to be able to use at
        // least that commit (relevant only in case there are no search shards currently).
            && bccNotificationGeneration > getPrimaryTermAndGeneration().generation()
            // This prevents closing the external readers reference for a blob when the notificationGeneration
            // commit uses files from a prior BCC reference, and no search nodes are available
            // (e.g., when all replicas are down due to a transient issue)
            && notificationGenerationBCCDependencies.contains(getPrimaryTermAndGeneration()) == false) {
            // If a concurrent thread already released the set, it handles the close. If some other thread added search nodes in the
            // meantime, nothing is released and that's ok.
            if (searchNodesRef.releaseIfEmpty()) {
                assert searchNodesRef.isReleased();
                logger.trace(() -> format("[%s] closing external readers [%s]", shardId, blob));
                decRef();
            }
        }
    }

    public boolean isExternalReadersClosed() {
        return searchNodesRef.isReleased();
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
        return searchNodesRef.addAll(searchNodes);
    }

    /**
     * Remove the nodeIds from the search nodes set. It may mark the external readers to be closed if the result set is empty.
     */
    public void removeSearchNodes(
        Set<String> searchNodes,
        long bccNotificationGeneration,
        Set<PrimaryTermAndGeneration> notificationGenerationDependencies
    ) {
        Set<String> remainingSearchNodes = searchNodesRef.removeAll(searchNodes);
        closedExternalReadersIfNoSearchNodesRemain(remainingSearchNodes, bccNotificationGeneration, notificationGenerationDependencies);
    }

    /**
     * Retain the nodeIds in the search nodes set. It may mark the external readers to be closed if the result set is empty.
     */
    public void retainSearchNodes(
        Set<String> searchNodes,
        long bccNotificationGeneration,
        Set<PrimaryTermAndGeneration> notificationGenerationBCCDependencies
    ) {
        Set<String> remainingSearchNodes = searchNodesRef.retainAll(searchNodes);
        closedExternalReadersIfNoSearchNodesRemain(remainingSearchNodes, bccNotificationGeneration, notificationGenerationBCCDependencies);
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
