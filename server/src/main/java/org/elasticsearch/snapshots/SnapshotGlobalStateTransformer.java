/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.snapshots;

import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.common.settings.SecureString;
import org.elasticsearch.core.Nullable;

import java.util.function.Consumer;

/**
 * SPI hook that lets a plugin transform the global metadata written into a snapshot, and back when it is restored, e.g. to re-wrap or
 * drop encrypted project data. At most one implementation may be installed.
 */
public interface SnapshotGlobalStateTransformer {

    SnapshotGlobalStateTransformer NOOP = new SnapshotGlobalStateTransformer() {};

    /**
     * Called on the SNAPSHOT thread pool during finalization, before the global-metadata blob is written.
     *
     * @param password the snapshot password, or {@code null} to exclude the encrypted data
     * @return the metadata to write, or the same instance if unchanged
     */
    default Metadata transformForSnapshot(ProjectId projectId, Metadata metadata, @Nullable SecureString password) {
        return metadata;
    }

    /**
     * Reverses {@link #transformForSnapshot} on the master, before the snapshot's global metadata is restored.
     *
     * @param password the snapshot password, or {@code null} to drop the encrypted data
     * @throws IllegalArgumentException if the password is wrong or the data is malformed
     * @throws org.elasticsearch.ElasticsearchException if this cluster's encryption is unavailable; {@code SERVICE_UNAVAILABLE} if a retry
     *         can succeed, otherwise the status of a condition an operator must fix
     */
    default RestoreTransformation transformForRestore(ProjectId projectId, Metadata metadata, @Nullable SecureString password) {
        return RestoreTransformation.unchanged(metadata);
    }

    /**
     * The result of {@link #transformForRestore}.
     *
     * @param metadata  the metadata to restore, or the same instance if unchanged
     * @param validator run on the cluster state thread with the state the metadata is about to be applied to, since the transformation
     *                  ran against an earlier one. Throws an {@link org.elasticsearch.ElasticsearchException} with
     *                  {@code SERVICE_UNAVAILABLE} if the metadata can no longer be applied and the restore has to be retried.
     */
    record RestoreTransformation(Metadata metadata, Consumer<ClusterState> validator) {
        public static RestoreTransformation unchanged(Metadata metadata) {
            return new RestoreTransformation(metadata, state -> {});
        }
    }

    /**
     * Returns {@code true} if the project contains data this transformer would re-wrap or exclude.
     */
    default boolean containsEncryptedData(ProjectId projectId, Metadata metadata) {
        return false;
    }
}
