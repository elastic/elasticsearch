/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.commits;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.stateless.engine.PrimaryTermAndGeneration;

import java.util.HashMap;
import java.util.Map;
import java.util.function.ToLongFunction;

import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.empty;

public class CompactingGenerationalFilesCopyPolicyTests extends ESTestCase {

    private static final long PRIMARY_TERM = 1L;

    public void testCopiesGenerationalFilesOfBlobsKeptAliveOnlyByThemWhenEnoughIsFreed() {
        final double ratio = randomDoubleBetween(0.01d, 4.0d, true);
        final var referencedFiles = new HashMap<String, BlobLocation>();
        final var blobLengths = new HashMap<PrimaryTermAndGeneration, Long>();

        // A blob still referenced through a segment file is never copied, regardless of how much of it is dead
        final var segmentBlob = bcc(2L);
        final long segmentBlobLiveDocs = addGenerationalFile(referencedFiles, "_0_1.liv", segmentBlob);
        referencedFiles.put("_0.cfs", location(segmentBlob, randomLongBetween(1L, 1_000_000L)));
        blobLengths.put(segmentBlob.termAndGeneration(), randomLongBetween(segmentBlobLiveDocs, segmentBlobLiveDocs + 1_000_000L));

        // A blob kept alive only by generational files is copied when its dead bytes are at least ratio times the live bytes
        final var compactedBlob = bcc(3L);
        final long compactedLive = addGenerationalFile(referencedFiles, "_1_1.liv", compactedBlob) + addGenerationalFile(
            referencedFiles,
            "_1_1_Lucene90_0.dvd",
            compactedBlob
        );
        final long enoughDeadBytes = (long) Math.ceil(ratio * compactedLive);
        blobLengths.put(
            compactedBlob.termAndGeneration(),
            compactedLive + randomLongBetween(enoughDeadBytes, enoughDeadBytes + 1_000_000L)
        );

        // ... and is not copied when fewer bytes would be freed
        final var retainedBlob = bcc(4L);
        final long retainedLive = addGenerationalFile(referencedFiles, "_2_3.liv", retainedBlob);
        final long notEnoughDeadBytes = (long) Math.ceil(ratio * retainedLive) - 1L;
        blobLengths.put(retainedBlob.termAndGeneration(), retainedLive + randomLongBetween(0L, notEnoughDeadBytes));

        // Files that are not in any older BCC blob do not matter
        referencedFiles.put(
            "_3.cfs",
            location(new MergeBlob(MergeBlob.blobName(randomByteArrayOfLength(16)), PRIMARY_TERM), randomLongBetween(1L, 1_000L))
        );

        final var policy = new CompactingGenerationalFilesCopyPolicy(ratio, blobLengths(blobLengths));
        assertThat(policy.filesToCopy(Map.copyOf(referencedFiles)), containsInAnyOrder("_1_1.liv", "_1_1_Lucene90_0.dvd"));
    }

    public void testCopiesGenerationalFilesOfBlobsOfUnknownLength() {
        final var referencedFiles = new HashMap<String, BlobLocation>();
        final var unknownBlob = bcc(2L);
        addGenerationalFile(referencedFiles, "_0_1.liv", unknownBlob);
        addGenerationalFile(referencedFiles, "_0_1.fnm", unknownBlob);
        final var knownBlob = bcc(3L);
        final long knownLive = addGenerationalFile(referencedFiles, "_1_1.liv", knownBlob);

        final var policy = new CompactingGenerationalFilesCopyPolicy(
            randomDoubleBetween(0.5d, 4.0d, true),
            blobLengths(Map.of(knownBlob.termAndGeneration(), knownLive)) // nothing dead in the known blob
        );
        assertThat(policy.filesToCopy(Map.copyOf(referencedFiles)), containsInAnyOrder("_0_1.liv", "_0_1.fnm"));
    }

    public void testRatioZeroCopiesWheneverOnlyGenerationalFilesReferenceTheBlob() {
        final var referencedFiles = new HashMap<String, BlobLocation>();
        final var blob = bcc(2L);
        final long live = addGenerationalFile(referencedFiles, "_0_1.liv", blob);

        final var blobLengths = blobLengths(Map.of(blob.termAndGeneration(), live));
        assertThat(
            new CompactingGenerationalFilesCopyPolicy(0.0d, blobLengths).filesToCopy(referencedFiles),
            containsInAnyOrder("_0_1.liv")
        );
        assertThat(
            new CompactingGenerationalFilesCopyPolicy(randomDoubleBetween(0.01d, 4.0d, true), blobLengths).filesToCopy(referencedFiles),
            empty()
        );
    }

    public void testNothingToCopyWithoutGenerationalFiles() {
        final var policy = new CompactingGenerationalFilesCopyPolicy(randomDoubleBetween(0.0d, 4.0d, true), blobLengths(Map.of()));
        assertThat(policy.filesToCopy(Map.of()), empty());
        assertThat(policy.filesToCopy(Map.of("_0.cfs", location(bcc(2L), 100L), "_1.si", location(bcc(3L), 10L))), empty());
    }

    private static long addGenerationalFile(Map<String, BlobLocation> referencedFiles, String fileName, BccBlob blob) {
        assert StatelessCompoundCommit.isGenerationalFile(fileName) : fileName;
        final long fileLength = randomLongBetween(1L, 1_000_000L);
        referencedFiles.put(fileName, location(blob, fileLength));
        return fileLength;
    }

    private static BccBlob bcc(long generation) {
        return new BccBlob(new PrimaryTermAndGeneration(PRIMARY_TERM, generation));
    }

    private static BlobLocation location(Blob blob, long fileLength) {
        return new BlobLocation(blob, randomLongBetween(0L, 1_000_000L), fileLength);
    }

    private static ToLongFunction<PrimaryTermAndGeneration> blobLengths(Map<PrimaryTermAndGeneration, Long> blobLengths) {
        return blob -> blobLengths.getOrDefault(blob, CompactingGenerationalFilesCopyPolicy.UNKNOWN_BLOB_LENGTH);
    }
}
