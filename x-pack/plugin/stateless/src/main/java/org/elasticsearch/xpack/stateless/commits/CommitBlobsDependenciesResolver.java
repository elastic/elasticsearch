/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.commits;

import java.util.Set;

public interface CommitBlobsDependenciesResolver {
    /**
     * Resolves the blobs referenced by a specific commit for the given generation, i.e. the blobs that hold the files of the commit,
     * including the blob that contains the commit itself.
     *
     * @param generation the generation to resolve
     * @return the set of {@link Blob}s the specified commit depends on.
     * It can return an empty set if the shard is closed or relocated as it's not expected to upload blobs from that point on,
     * otherwise it's guaranteed to return a non-empty set since the {@code generation} must be contained in at least one blob.
     */
    Set<Blob> resolveReferencedBlobsForCommit(long generation);
}
