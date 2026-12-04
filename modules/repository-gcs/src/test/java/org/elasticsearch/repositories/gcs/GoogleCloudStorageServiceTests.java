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
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.settings.MockSecureSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.DeterministicTaskQueue;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.test.ClusterServiceUtils;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.XContentBuilder;

import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.util.Base64;
import java.util.UUID;

import static org.elasticsearch.xcontent.XContentFactory.jsonBuilder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class GoogleCloudStorageServiceTests extends ESTestCase {

    public void testReinitClientSettings() throws Exception {
        final MockSecureSettings secureSettings1 = new MockSecureSettings();
        secureSettings1.setFile("gcs.client.gcs1.credentials_file", serviceAccountFileContent("project_gcs11"));
        secureSettings1.setFile("gcs.client.gcs2.credentials_file", serviceAccountFileContent("project_gcs12"));
        final Settings settings1 = Settings.builder().setSecureSettings(secureSettings1).build();
        final MockSecureSettings secureSettings2 = new MockSecureSettings();
        secureSettings2.setFile("gcs.client.gcs1.credentials_file", serviceAccountFileContent("project_gcs21"));
        secureSettings2.setFile("gcs.client.gcs3.credentials_file", serviceAccountFileContent("project_gcs23"));
        final Settings settings2 = Settings.builder().setSecureSettings(secureSettings2).build();
        final var pluginServices = mock(Plugin.PluginServices.class);
        when(pluginServices.clusterService()).thenReturn(
            ClusterServiceUtils.createClusterService(new DeterministicTaskQueue().getThreadPool())
        );
        when(pluginServices.projectResolver()).thenReturn(TestProjectResolvers.DEFAULT_PROJECT_ONLY);
        try (GoogleCloudStoragePlugin plugin = new GoogleCloudStoragePlugin(settings1)) {
            plugin.createComponents(pluginServices);
            final GoogleCloudStorageService storageService = plugin.storageService.get();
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
            plugin.reload(settings2);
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
    }

    public void testClientsAreNotSharedAcrossRepositories() throws Exception {
        final MockSecureSettings secureSettings1 = new MockSecureSettings();
        secureSettings1.setFile("gcs.client.gcs1.credentials_file", serviceAccountFileContent("test_project"));
        final Settings settings = Settings.builder().setSecureSettings(secureSettings1).build();
        final var pluginServices = mock(Plugin.PluginServices.class);
        when(pluginServices.clusterService()).thenReturn(
            ClusterServiceUtils.createClusterService(new DeterministicTaskQueue().getThreadPool())
        );
        when(pluginServices.projectResolver()).thenReturn(TestProjectResolvers.DEFAULT_PROJECT_ONLY);
        try (GoogleCloudStoragePlugin plugin = new GoogleCloudStoragePlugin(settings)) {
            plugin.createComponents(pluginServices);
            final GoogleCloudStorageService storageService = plugin.storageService.get();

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
    }

    private byte[] serviceAccountFileContent(String projectId) throws Exception {
        final KeyPairGenerator keyPairGenerator = KeyPairGenerator.getInstance("RSA");
        keyPairGenerator.initialize(2048);
        final KeyPair keyPair = keyPairGenerator.generateKeyPair();
        final String encodedKey = Base64.getEncoder().encodeToString(keyPair.getPrivate().getEncoded());
        final XContentBuilder serviceAccountBuilder = jsonBuilder().startObject()
            .field("type", "service_account")
            .field("project_id", projectId)
            .field("private_key_id", UUID.randomUUID().toString())
            .field("private_key", "-----BEGIN PRIVATE KEY-----\n" + encodedKey + "\n-----END PRIVATE KEY-----\n")
            .field("client_email", "integration_test@appspot.gserviceaccount.com")
            .field("client_id", "client_id")
            .endObject();
        return BytesReference.toBytes(BytesReference.bytes(serviceAccountBuilder));
    }

    private ProjectId projectIdForClusterClient() {
        return randomBoolean() ? ProjectId.DEFAULT : null;
    }
}
