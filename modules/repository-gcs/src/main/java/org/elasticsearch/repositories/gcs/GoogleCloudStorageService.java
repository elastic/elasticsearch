/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.repositories.gcs;

import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.Nullable;

import java.io.IOException;
import java.util.Map;

public class GoogleCloudStorageService {

    private final GoogleCloudStorageClientsManager clientsManager;

    private final boolean isServerless;

    public GoogleCloudStorageService(Settings nodeSettings, GoogleCloudStorageClientsManager clientsManager) {
        this.isServerless = DiscoveryNode.isStateless(nodeSettings);
        this.clientsManager = clientsManager;
    }

    public boolean isServerless() {
        return isServerless;
    }

    /**
     * Refreshes the client settings and clears the client cache. Subsequent calls to
     * {@code GoogleCloudStorageService#client} will return new clients constructed
     * using the parameter settings. Note this method is for clients in non-MP setup
     * or cluster clients in MP setup. Project clients in MP setup are refreshed differently
     * via cluster applier, see {@link GoogleCloudStorageClientsManager#applyClusterState}.
     *
     * @param clientsSettings the new settings used for building clients for subsequent requests
     */
    public void refreshAndClearCache(Map<String, GoogleCloudStorageClientSettings> clientsSettings) {
        clientsManager.refreshAndClearCacheForClusterClients(clientsSettings);
    }

    /**
     * Attempts to retrieve a client from the cache. If the client does not exist it
     * will be created from the latest settings and will populate the cache. The
     * returned instance should not be cached by the calling code. Instead, for each
     * use, the (possibly updated) instance should be requested by calling this
     * method.
     *
     * @param projectId project for this repository. It is null if the repository is at cluster level in MP setup.
     * @param clientName name of the client settings used to create the client
     * @param repositoryName name of the repository that would use the client
     * @return a cached client storage instance that can be used to manage objects
     *         (blobs)
     */
    public MeteredStorage client(
        @Nullable final ProjectId projectId,
        final String clientName,
        final String repositoryName,
        final GcsRepositoryStatsCollector statsCollector
    ) throws IOException {
        return clientsManager.client(projectId, clientName, repositoryName, statsCollector);
    }

    GoogleCloudStorageClientSettings clientSettings(@Nullable ProjectId projectId, final String clientName) {
        return clientsManager.clientSettings(projectId, clientName);
    }

    /**
     * Close the repository client associated with the given project and repository.
     *
     * @param projectId project for the repository. It is null if the repository is at cluster level in MP setup.
     * @param repositoryName name of the repository for which the client is closed
     */
    void closeRepositoryClients(@Nullable final ProjectId projectId, String repositoryName) {
        clientsManager.closeRepositoryClients(projectId, repositoryName);
    }

    // package-private for tests
    GoogleCloudStorageClientsManager getClientsManager() {
        return clientsManager;
    }
}
