/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.commits;

import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Decides which generational files (see {@link StatelessCompoundCommit#isGenerationalFile(String)}) of the first compound commit of a
 * {@link VirtualBatchedCompoundCommit} are copied into the new batched compound commit, instead of being referenced from the blobs that
 * already store them.
 * <p>
 * Copying a generational file forward lets a node that later recovers the commit read the file from the new batched compound commit, so
 * that the blob storing the original copy can be deleted once nothing else references it. Not copying it saves the write amplification
 * of rewriting live generational files into every batched compound commit, at the cost of keeping the blob storing the original copy
 * alive for as long as the file is live.
 */
@FunctionalInterface
public interface GenerationalFilesCopyPolicy {

    /**
     * Copies every generational file forward, so that all generational files of a commit are stored in its own batched compound commit.
     */
    GenerationalFilesCopyPolicy COPY_ALL = referencedFiles -> referencedFiles.keySet()
        .stream()
        .filter(StatelessCompoundCommit::isGenerationalFile)
        .collect(Collectors.toUnmodifiableSet());

    /**
     * Selects the generational files to copy into the new batched compound commit.
     *
     * @param referencedFiles the files of the commit that are stored in previously uploaded blobs, with their current locations
     * @return the generational files among {@code referencedFiles} that must be copied into the new batched compound commit
     */
    Set<String> filesToCopy(Map<String, BlobLocation> referencedFiles);
}
