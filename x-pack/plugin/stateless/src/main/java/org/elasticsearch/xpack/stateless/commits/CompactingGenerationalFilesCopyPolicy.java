/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.commits;

import org.elasticsearch.xpack.stateless.engine.PrimaryTermAndGeneration;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.function.ToLongFunction;
import java.util.stream.Collectors;

/// Copies the generational files of a previously uploaded batched compound commit forward only when doing so lets enough of that blob
/// be freed.
///
/// A blob that the new commit references only through generational files is kept alive by those files alone: once they are copied into
/// the new blob, the next node to recover the shard reads them from there and the old blob can be deleted. Copying costs the bytes of
/// the generational files still in use (`live`), while the old blob also stores bytes the commit no longer references (`dead`): segments
/// that were merged away and generational files replaced by newer generations. The files are copied when `dead >= ratio * live`. A blob
/// that is skipped therefore holds less than `ratio * live` dead bytes, and every copy frees at least `live / ratio` bytes. Under a
/// workload that keeps updating doc values, a blob is compacted once enough of its generational files have been replaced instead of being
/// copied into every new blob.
///
/// A blob whose length is not known, as for the blobs found in the object store when a shard is recovered, is copied so that the first
/// upload after a recovery compacts them. A blob that the commit references through other files is never copied, as that would not
/// free it.
public final class CompactingGenerationalFilesCopyPolicy implements GenerationalFilesCopyPolicy {

    /// The length to return from the blob lengths function when the length of a blob is not known
    public static final long UNKNOWN_BLOB_LENGTH = -1L;

    private final double ratio;
    private final ToLongFunction<PrimaryTermAndGeneration> blobLengths;

    /// @param ratio       the minimum ratio between the bytes freed by copying the generational files of a blob and the bytes copied
    /// @param blobLengths resolves the length in bytes of an uploaded batched compound commit blob, or [#UNKNOWN_BLOB_LENGTH]
    public CompactingGenerationalFilesCopyPolicy(double ratio, ToLongFunction<PrimaryTermAndGeneration> blobLengths) {
        assert ratio >= 0.0 : ratio;
        this.ratio = ratio;
        this.blobLengths = blobLengths;
    }

    @Override
    public Set<String> filesToCopy(Map<String, BlobLocation> referencedFiles) {
        final var referencedBlobs = new HashMap<PrimaryTermAndGeneration, ReferencedBlob>();
        for (var entry : referencedFiles.entrySet()) {
            // Merge blobs store segments only, so they are never kept alive by generational files
            if (entry.getValue().blob() instanceof BccBlob bccBlob) {
                var referencedBlob = referencedBlobs.computeIfAbsent(bccBlob.termAndGeneration(), ignored -> new ReferencedBlob());
                if (StatelessCompoundCommit.isGenerationalFile(entry.getKey())) {
                    referencedBlob.liveGenerationalBytes += entry.getValue().fileLength();
                } else {
                    referencedBlob.referencedThroughOtherFiles = true;
                }
            }
        }
        final var blobsToCompact = new HashSet<PrimaryTermAndGeneration>();
        referencedBlobs.forEach((blob, referencedBlob) -> {
            if (referencedBlob.referencedThroughOtherFiles) {
                return;
            }
            final long blobLength = blobLengths.applyAsLong(blob);
            final long deadBytes = blobLength - referencedBlob.liveGenerationalBytes;
            if (blobLength == UNKNOWN_BLOB_LENGTH || deadBytes >= ratio * referencedBlob.liveGenerationalBytes) {
                blobsToCompact.add(blob);
            }
        });
        if (blobsToCompact.isEmpty()) {
            return Set.of();
        }
        return referencedFiles.entrySet()
            .stream()
            .filter(
                entry -> StatelessCompoundCommit.isGenerationalFile(entry.getKey())
                    && entry.getValue().blob() instanceof BccBlob bccBlob
                    && blobsToCompact.contains(bccBlob.termAndGeneration())
            )
            .map(Map.Entry::getKey)
            .collect(Collectors.toUnmodifiableSet());
    }

    private static final class ReferencedBlob {
        private long liveGenerationalBytes;
        private boolean referencedThroughOtherFiles;
    }
}
