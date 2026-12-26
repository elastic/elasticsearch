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
import org.elasticsearch.cluster.project.TestProjectResolvers;
import org.elasticsearch.common.settings.MockSecureSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.DeterministicTaskQueue;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.test.ClusterServiceUtils;
import org.elasticsearch.test.ESTestCase;
import org.junit.After;
import org.junit.Before;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;

public class GoogleCloudStorageServiceTests extends ESTestCase {
    private GoogleCloudStorageClientsManager clientsManager;
    private GoogleCloudStorageService storageService;

    @Before
    public void createStorageService() {
        var clusterService = ClusterServiceUtils.createClusterService(new DeterministicTaskQueue().getThreadPool());
        clientsManager = new GoogleCloudStorageClientsManager(
            clusterService,
            new GoogleCloudStorageClientBuilder(),
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            TestProjectResolvers.DEFAULT_PROJECT_ONLY.supportsMultipleProjects()
        );
        storageService = new GoogleCloudStorageService(clusterService.getSettings(), clientsManager);
    }

    @After
    public void teardown() {
        clientsManager.close();
    }

    public void testReinitClientSettings() throws Exception {
        final MockSecureSettings secureSettings1 = new MockSecureSettings();
        secureSettings1.setFile("gcs.client.gcs1.credentials_file", serviceAccountFileContent("project_gcs11"));
        secureSettings1.setFile("gcs.client.gcs2.credentials_file", serviceAccountFileContent("project_gcs12"));
        final Settings settings1 = Settings.builder().setSecureSettings(secureSettings1).build();

        final MockSecureSettings secureSettings2 = new MockSecureSettings();
        secureSettings2.setFile("gcs.client.gcs1.credentials_file", serviceAccountFileContent("project_gcs21"));
        secureSettings2.setFile("gcs.client.gcs3.credentials_file", serviceAccountFileContent("project_gcs23"));
        final Settings settings2 = Settings.builder().setSecureSettings(secureSettings2).build();

        storageService.refreshAndClearCache(GoogleCloudStorageClientSettings.load(settings1));
        var statsCollector = new GcsRepositoryStatsCollector();

        final var client11 = storageService.client(projectIdForClusterClient(), "gcs1", "repo1", statsCollector);
        assertThat(client11.storage().getOptions().getProjectId(), equalTo("project_gcs11"));
        final var client12 = storageService.client(projectIdForClusterClient(), "gcs2", "repo2", statsCollector);
        assertThat(client12.storage().getOptions().getProjectId(), equalTo("project_gcs12"));
        // client 3 is missing
        final IllegalArgumentException e1 = expectThrows(
            IllegalArgumentException.class,
            () -> storageService.client(projectIdForClusterClient(), "gcs3", "repo3", statsCollector)
        );
        assertThat(e1.getMessage(), containsString("Unknown client name [gcs3]."));

        // update client settings
        storageService.refreshAndClearCache(GoogleCloudStorageClientSettings.load(settings2));

        // old client 1 not changed
        assertThat(client11.storage().getOptions().getProjectId(), equalTo("project_gcs11"));
        // new client 1 is changed
        final var client21 = storageService.client(projectIdForClusterClient(), "gcs1", "repo1", statsCollector);
        assertThat(client21.storage().getOptions().getProjectId(), equalTo("project_gcs21"));
        // old client 2 not changed
        assertThat(client12.storage().getOptions().getProjectId(), equalTo("project_gcs12"));
        // new client2 is gone
        final IllegalArgumentException e2 = expectThrows(
            IllegalArgumentException.class,
            () -> storageService.client(projectIdForClusterClient(), "gcs2", "repo2", statsCollector)
        );
        assertThat(e2.getMessage(), containsString("Unknown client name [gcs2]."));
        // client 3 emerged
        final var client23 = storageService.client(projectIdForClusterClient(), "gcs3", "repo3", statsCollector);
        assertThat(client23.storage().getOptions().getProjectId(), equalTo("project_gcs23"));

        IOUtils.close(client11, client12, client21, client23);
    }

    public void testClientsAreNotSharedAcrossRepositories() throws Exception {
        final MockSecureSettings secureSettings1 = new MockSecureSettings();
        secureSettings1.setFile("gcs.client.gcs1.credentials_file", serviceAccountFileContent("test_project"));
        final Settings settings = Settings.builder().setSecureSettings(secureSettings1).build();

        storageService.refreshAndClearCache(GoogleCloudStorageClientSettings.load(settings));

        final StorageReference repo1Client = storageService.client(
            projectIdForClusterClient(),
            "gcs1",
            "repo1",
            new GcsRepositoryStatsCollector()
        );
        final StorageReference repo2Client = storageService.client(
            projectIdForClusterClient(),
            "gcs1",
            "repo2",
            new GcsRepositoryStatsCollector()
        );
        final StorageReference repo1ClientSecondInstance = storageService.client(
            projectIdForClusterClient(),
            "gcs1",
            "repo1",
            new GcsRepositoryStatsCollector()
        );

        assertNotSame(repo1Client.storage(), repo2Client.storage());
        assertSame(repo1Client.storage(), repo1ClientSecondInstance.storage());

        IOUtils.close(repo1Client, repo2Client, repo1ClientSecondInstance);
    }

    private byte[] serviceAccountFileContent(String projectId) throws Exception {
        return GoogleCloudStorageTestUtilities.serviceAccountFileContent(projectId, null);
    }

    private ProjectId projectIdForClusterClient() {
        return randomBoolean() ? ProjectId.DEFAULT : null;
    }
}
