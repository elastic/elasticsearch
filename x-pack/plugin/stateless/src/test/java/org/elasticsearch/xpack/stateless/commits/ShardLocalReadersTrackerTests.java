/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.commits;

import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.util.StringHelper;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.stateless.engine.PrimaryTermAndGeneration;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.mockito.Mockito.mock;

public class ShardLocalReadersTrackerTests extends ESTestCase {

    private record Closed(long bccHoldingCommit, Set<Blob> remainingBlobs) {}

    public void testReaderReferencingMergeBlobsReportsTheMostRecentBcc() {
        final var closed = new ArrayList<Closed>();
        final var tracker = new ShardLocalReadersTracker((generation, remaining) -> closed.add(new Closed(generation, remaining)));

        final long term = randomLongBetween(1, 10);
        final var olderBcc = new BccBlob(new PrimaryTermAndGeneration(term, randomLongBetween(1, 100)));
        final var bccHoldingCommit = new BccBlob(new PrimaryTermAndGeneration(term, olderBcc.generation() + randomLongBetween(1, 100)));
        final var mergeBlobs = randomMergeBlobs(term, randomIntBetween(1, 3));

        // The commit is stored in the most recent BCC, the older BCC and the merge blobs only hold files reused by the commit.
        final Set<Blob> referenced = new java.util.HashSet<>(mergeBlobs);
        referenced.add(olderBcc);
        referenced.add(bccHoldingCommit);

        final var reader = mock(DirectoryReader.class);
        tracker.onLocalReaderOpened(reader, referenced);
        tracker.onLocalReaderClosed(reader);

        assertThat(closed.size(), equalTo(1));
        assertThat(closed.get(0).bccHoldingCommit(), equalTo(bccHoldingCommit.generation()));
        assertThat(closed.get(0).remainingBlobs(), empty());
        assertThat(tracker.getOpenReaders().isEmpty(), equalTo(true));
    }

    public void testRemainingBlobsIncludeMergeBlobsOfOtherOpenReaders() {
        final var closed = new ArrayList<Closed>();
        final var tracker = new ShardLocalReadersTracker((generation, remaining) -> closed.add(new Closed(generation, remaining)));

        final long term = randomLongBetween(1, 10);
        final var bcc1 = new BccBlob(new PrimaryTermAndGeneration(term, 1));
        final var bcc2 = new BccBlob(new PrimaryTermAndGeneration(term, 2));
        final var sharedMerge = randomMergeBlobs(term, 1).get(0);
        final var onlyInReader1 = randomValueOtherThan(sharedMerge, () -> randomMergeBlobs(term, 1).get(0));

        final var reader1 = mock(DirectoryReader.class);
        final var reader2 = mock(DirectoryReader.class);
        tracker.onLocalReaderOpened(reader1, Set.of(bcc1, sharedMerge, onlyInReader1));
        tracker.onLocalReaderOpened(reader2, Set.of(bcc2, sharedMerge));

        // Closing reader1 must keep reporting the merge blob (and the BCC) still referenced by reader2, but not the one only reader1 used
        tracker.onLocalReaderClosed(reader1);
        assertThat(closed.size(), equalTo(1));
        assertThat(closed.get(0).bccHoldingCommit(), equalTo(1L));
        assertThat(closed.get(0).remainingBlobs(), equalTo(Set.of(bcc2, sharedMerge)));

        tracker.onLocalReaderClosed(reader2);
        assertThat(closed.size(), equalTo(2));
        assertThat(closed.get(1).bccHoldingCommit(), equalTo(2L));
        assertThat(closed.get(1).remainingBlobs(), empty());
    }

    public void testReaderReferencingOnlyMergeBlobsFails() {
        final var tracker = new ShardLocalReadersTracker((generation, remaining) -> fail("should not be called"));
        final var reader = mock(DirectoryReader.class);
        tracker.onLocalReaderOpened(reader, Set.copyOf(randomMergeBlobs(randomLongBetween(1, 10), randomIntBetween(1, 3))));
        // A commit is always stored in a BCC, so a reader that does not reference any is a bug
        expectThrows(AssertionError.class, () -> tracker.onLocalReaderClosed(reader));
    }

    private static List<MergeBlob> randomMergeBlobs(long term, int count) {
        final var blobs = new ArrayList<MergeBlob>();
        for (int i = 0; i < count; i++) {
            blobs.add(new MergeBlob(MergeBlob.blobName(randomByteArrayOfLength(StringHelper.ID_LENGTH)), term));
        }
        return blobs;
    }
}
