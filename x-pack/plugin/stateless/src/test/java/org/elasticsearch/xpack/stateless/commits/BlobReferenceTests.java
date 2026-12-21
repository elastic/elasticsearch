/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.commits;

import org.apache.lucene.util.SetOnce;
import org.apache.lucene.util.StringHelper;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.stateless.engine.PrimaryTermAndGeneration;

import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.elasticsearch.xpack.stateless.StatelessPlugin.MERGE_BLOBS_ENABLED;
import static org.elasticsearch.xpack.stateless.commits.StatelessCompoundCommitTestUtils.randomShardId;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.nullValue;

public class BlobReferenceTests extends ESTestCase {

    public void testNotifiesShardWhenLastReaderReleasesBlob() {
        var generation = new PrimaryTermAndGeneration(1, 1);
        var released = new AtomicReference<BlobReference>();
        var reference = new BlobReference(
            randomShardId(),
            new BccBlob(generation),
            Set.of(),
            Set.of(),
            Set.of(generation),
            Set.of(),
            Set.of("search-node"),
            blobReference -> assertNull(released.getAndSet(blobReference))
        );

        reference.removeLocalCommitRef(generation);
        reference.removeSearchNodes(Set.of("search-node"), generation.generation() + 1, Set.of());
        assertNull(released.get());

        reference.closedLocalReaders();
        assertSame(reference, released.get());
        reference.closedLocalReaders();
    }

    public void testBccBlobIsReachableFromItsOwnGeneration() {
        var generation = new PrimaryTermAndGeneration(randomLongBetween(1, 5), randomLongBetween(1, 100));
        var reference = bccBlobReference(generation, Set.of("search-node"), new AtomicInteger());

        assertThat(reference.getPrimaryTermAndGenerationForUpload(), equalTo(generation));
        // merge blob only API
        expectThrows(AssertionError.class, () -> reference.setFirstReferencingBcc(new BccBlob(generation)));
        expectThrows(AssertionError.class, () -> reference.releaseSearchNodes(Set.of("search-node")));
        expectThrows(AssertionError.class, reference::releaseUncommittedMergeBlob);
    }

    /// A BCC blob is kept by search nodes that still use it, and is only released once a newer commit was notified to them.
    public void testBccBlobExternalReadersClosedOnlyOnceNotifiedGenerationIsNewerAndNotADependency() {
        var generation = new PrimaryTermAndGeneration(1, 5);
        var releases = new AtomicInteger();
        var reference = bccBlobReference(generation, Set.of("node-1", "node-2"), releases);
        reference.removeLocalCommitRef(generation);
        reference.closedLocalReaders();

        // some search nodes remain
        reference.removeSearchNodes(Set.of("node-1"), generation.generation() + 1, Set.of());
        assertThat(reference.getSearchNodes(), equalTo(Set.of("node-2")));
        assertThat(releases.get(), equalTo(0));

        // no search node remains but the notified generation is not newer than the blob
        reference.removeSearchNodes(Set.of("node-2"), generation.generation(), Set.of());
        assertThat(reference.getSearchNodes(), equalTo(Set.of()));
        assertThat(releases.get(), equalTo(0));

        // no search node remains but the notified commit still depends on the blob
        reference.retainSearchNodes(Set.of(), generation.generation() + 1, Set.of(new BccBlob(generation)));
        assertThat(reference.isExternalReadersClosed(), is(false));
        assertThat(releases.get(), equalTo(0));

        // the notified commit does not depend on the blob anymore
        reference.retainSearchNodes(Set.of(), generation.generation() + 1, Set.of());
        assertThat(reference.isExternalReadersClosed(), is(true));
        assertThat(releases.get(), equalTo(1));
    }

    public void testNewMergeBlobIsReferencedByNoBcc() {
        var searchNodes = randomSearchNodes();
        var reference = mergeBlobReference(searchNodes, new AtomicInteger());

        assertThat(reference.getPrimaryTermAndGenerationForUpload(), nullValue());
        assertThat(reference.getSearchNodes(), equalTo(searchNodes));
        assertThat(reference.hasReferences(), is(true));
    }

    public void testFirstBccToReferenceAMergeBlobMakesItReachable() {
        var reference = mergeBlobReference(randomSearchNodes(), new AtomicInteger());
        var bcc = new BccBlob(new PrimaryTermAndGeneration(randomLongBetween(1, 5), randomLongBetween(1, 100)));

        reference.setFirstReferencingBcc(bcc);

        assertThat(reference.getPrimaryTermAndGenerationForUpload(), equalTo(bcc.termAndGeneration()));
        // a merge blob can only be referenced once for the first time
        expectThrows(SetOnce.AlreadySetException.class, () -> reference.setFirstReferencingBcc(bcc));
    }

    /// When a BCC references the merge blob for the first time, the local commits reference of the merge blob (which is held until then
    /// as no commit includes it) is released, but local readers and search nodes still retain the blob.
    public void testMergeBlobIsRetainedByReadersAndSearchNodesOnceReferencedByABcc() {
        var searchNodes = randomSearchNodes();
        var releases = new AtomicInteger();
        var reference = mergeBlobReference(searchNodes, releases);

        reference.setFirstReferencingBcc(new BccBlob(new PrimaryTermAndGeneration(1, 1)));
        reference.removeAllLocalCommitsRefs();
        // idempotent
        reference.removeAllLocalCommitsRefs();

        assertThat(releases.get(), equalTo(0));
        assertThat(reference.hasReferences(), is(true));
        assertThat(reference.getSearchNodes(), equalTo(searchNodes));
    }

    public void testReleasingSearchNodesOfMergeBlobKeepsExternalReadersOpen() {
        var searchNodes = Set.of("node-1", "node-2", "node-3");
        var releases = new AtomicInteger();
        var reference = mergeBlobReference(searchNodes, releases);

        reference.releaseSearchNodes(Set.of("node-1"));
        assertThat(reference.getSearchNodes(), equalTo(Set.of("node-2", "node-3")));

        // all of them, the set is kept (empty) so that nodes can be registered again by a later notification
        reference.releaseSearchNodes(Set.of("node-2", "node-3", "unknown"));
        assertThat(reference.getSearchNodes(), equalTo(Set.of()));
        assertThat(reference.isExternalReadersClosed(), is(false));
        assertThat(reference.addSearchNodes(Set.of("node-4")), equalTo(Set.of("node-4")));

        assertThat(releases.get(), equalTo(0));
        assertThat(reference.hasReferences(), is(true));
    }

    /// A merge blob that no BCC references yet is in no commit: a commit notification must neither retain nor release it.
    public void testCommitNotificationsDoNotCloseExternalReadersOfPendingMergeBlob() {
        var releases = new AtomicInteger();
        var reference = mergeBlobReference(randomSearchNodes(), releases);
        reference.removeAllLocalCommitsRefs();
        reference.closedLocalReaders();

        reference.removeSearchNodes(reference.getSearchNodes(), 1_000L, Set.of());
        reference.retainSearchNodes(Set.of(), 1_000L, Set.of());

        assertThat(reference.getSearchNodes(), equalTo(Set.of()));
        assertThat(reference.isExternalReadersClosed(), is(false));
        assertThat(releases.get(), equalTo(0));
    }

    /// Like for a BCC, the external readers of a merge blob are only closed once no search node remains, the commit notification is for a
    /// BCC that is more recent than the first one that references the merge blob, and the notified commit does not reference it.
    public void testCommitNotificationsCloseExternalReadersOfMergeBlobReferencedByABcc() {
        var releases = new AtomicInteger();
        var reference = mergeBlobReference(Set.of("node-1", "node-2"), releases);
        var firstBcc = new BccBlob(new PrimaryTermAndGeneration(1, randomLongBetween(1, 100)));
        reference.setFirstReferencingBcc(firstBcc);
        reference.removeAllLocalCommitsRefs();
        reference.closedLocalReaders();
        final long generation = firstBcc.termAndGeneration().generation();

        // some search nodes remain
        reference.removeSearchNodes(Set.of("node-1"), generation + 1, Set.of());
        assertThat(reference.getSearchNodes(), equalTo(Set.of("node-2")));
        assertThat(reference.isExternalReadersClosed(), is(false));

        // no search node remains but the notified BCC is not more recent than the first BCC that references the merge blob
        reference.removeSearchNodes(Set.of("node-2"), generation, Set.of());
        assertThat(reference.getSearchNodes(), equalTo(Set.of()));
        assertThat(reference.isExternalReadersClosed(), is(false));

        // no search node remains but the notified commit still references the merge blob
        reference.retainSearchNodes(Set.of(), generation + 1, Set.of(reference.blob(), firstBcc));
        assertThat(reference.isExternalReadersClosed(), is(false));
        assertThat(releases.get(), equalTo(0));

        // the notified commit does not reference the merge blob anymore
        reference.retainSearchNodes(Set.of(), generation + 1, Set.of(new BccBlob(new PrimaryTermAndGeneration(1, generation + 1))));
        assertThat(reference.isExternalReadersClosed(), is(true));
        assertThat(releases.get(), equalTo(1));
        // search nodes cannot be registered anymore
        assertThat(reference.addSearchNodes(Set.of("node-3")), nullValue());
    }

    public void testReleaseUncommittedMergeBlob() {
        var releases = new AtomicInteger();
        var reference = mergeBlobReference(randomSearchNodes(), releases);

        reference.releaseUncommittedMergeBlob();

        assertThat(releases.get(), equalTo(1));
        assertThat(reference.hasReferences(), is(false));
        assertThat(reference.isExternalReadersClosed(), is(true));
        // searching nodes can no longer be registered once released
        assertThat(reference.addSearchNodes(Set.of("node")), nullValue());
    }

    /// The prefetch request can still be in flight (search nodes still registered) when the merge is aborted: the blob must be released
    /// anyway, and the late response of a search node must be harmless.
    public void testReleaseUncommittedMergeBlobWithSearchNodesStillRegisteredThenLateSearchNodeRemoval() {
        var releases = new AtomicInteger();
        var reference = mergeBlobReference(Set.of("node-1", "node-2"), releases);

        reference.releaseUncommittedMergeBlob();
        reference.removeSearchNodes(Set.of("node-1"), 1_000L, Set.of());

        assertThat(releases.get(), equalTo(1));
        assertThat(reference.getSearchNodes(), nullValue());
    }

    public void testReleaseUncommittedMergeBlobIsIdempotent() {
        var releases = new AtomicInteger();
        var reference = mergeBlobReference(Set.of(), releases);

        reference.releaseUncommittedMergeBlob();
        reference.releaseUncommittedMergeBlob();

        assertThat(releases.get(), equalTo(1));
    }

    public void testMergeBlobCannotBeReferencedByABccOfAnOlderPrimaryTerm() {
        var reference = new BlobReference(
            randomShardId(),
            randomMergeBlob(5L),
            Set.of("_0.cfs"),
            Set.of(),
            Set.of(),
            Set.of(),
            Set.of(),
            ignored -> {}
        );

        expectThrows(AssertionError.class, () -> reference.setFirstReferencingBcc(new BccBlob(new PrimaryTermAndGeneration(4, 1))));
    }

    public void testCannotReleaseAMergeBlobThatABccReferences() {
        var reference = mergeBlobReference(randomSearchNodes(), new AtomicInteger());
        reference.setFirstReferencingBcc(new BccBlob(new PrimaryTermAndGeneration(1, 1)));

        expectThrows(AssertionError.class, reference::releaseUncommittedMergeBlob);
    }

    public void testMergeBlobOwnsFilesOfASingleSegment() {
        expectThrows(AssertionError.class, () -> newMergeBlobReference(Set.of(), Set.of(), new AtomicInteger()));
        expectThrows(AssertionError.class, () -> newMergeBlobReference(Set.of("_0.cfs", "_1.cfs"), Set.of(), new AtomicInteger()));
    }

    public void testMergeBlobDoesNotHaveCommitsNorGenerationalFiles() {
        var generation = new PrimaryTermAndGeneration(1, 1);
        expectThrows(
            AssertionError.class,
            () -> new BlobReference(
                randomShardId(),
                randomMergeBlob(),
                Set.of("_0.cfs"),
                Set.of(),
                Set.of(generation),
                Set.of(),
                Set.of(),
                ignored -> {}
            )
        );
        expectThrows(
            AssertionError.class,
            () -> new BlobReference(
                randomShardId(),
                randomMergeBlob(),
                Set.of("_0.cfs"),
                Set.of(),
                Set.of(),
                Set.of("_0_1.fnm"),
                Set.of(),
                ignored -> {}
            )
        );
    }

    private static BlobReference bccBlobReference(PrimaryTermAndGeneration generation, Set<String> searchNodes, AtomicInteger releases) {
        return new BlobReference(
            randomShardId(),
            new BccBlob(generation),
            Set.of(),
            Set.of(),
            Set.of(generation),
            Set.of(),
            searchNodes,
            blobReference -> releases.incrementAndGet()
        );
    }

    private static BlobReference mergeBlobReference(Set<String> searchNodes, AtomicInteger releases) {
        return newMergeBlobReference(Set.of("_0.cfs", "_0.cfe", "_0.si"), searchNodes, releases);
    }

    private static BlobReference newMergeBlobReference(Set<String> files, Set<String> searchNodes, AtomicInteger releases) {
        return new BlobReference(
            randomShardId(),
            randomMergeBlob(),
            files,
            Set.of(),
            Set.of(),
            Set.of(),
            searchNodes,
            blobReference -> releases.incrementAndGet()
        );
    }

    /// A merge blob of the first primary term, so that a BCC of any primary term can reference it.
    private static MergeBlob randomMergeBlob() {
        return randomMergeBlob(1L);
    }

    private static MergeBlob randomMergeBlob(long primaryTerm) {
        assumeTrue("merge blobs are not enabled", MERGE_BLOBS_ENABLED);
        final byte[] segmentId = new byte[StringHelper.ID_LENGTH];
        random().nextBytes(segmentId);
        return new MergeBlob(MergeBlob.blobName(segmentId), primaryTerm);
    }

    private static Set<String> randomSearchNodes() {
        return Set.copyOf(randomList(0, 3, () -> randomAlphaOfLength(8)));
    }
}
