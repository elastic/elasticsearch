/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.repositories.s3;

import fixture.s3.S3ConsistencyModel;
import fixture.s3.S3HttpHandler;

import com.sun.net.httpserver.HttpServer;

import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.RepositoryMetadata;
import org.elasticsearch.cluster.project.TestProjectResolvers;
import org.elasticsearch.common.BackoffPolicy;
import org.elasticsearch.common.blobstore.BlobPath;
import org.elasticsearch.common.blobstore.OperationPurpose;
import org.elasticsearch.common.blobstore.support.BlobMetadata;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.network.InetAddresses;
import org.elasticsearch.common.settings.MockSecureSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.concurrent.DeterministicTaskQueue;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.core.SuppressForbidden;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.env.Environment;
import org.elasticsearch.mocksocket.MockHttpServer;
import org.elasticsearch.repositories.RepositoriesMetrics;
import org.elasticsearch.test.ClusterServiceUtils;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.watcher.ResourceWatcherService;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.mockito.Mockito;

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.util.Arrays;

import static org.elasticsearch.repositories.s3.S3ClientSettings.ACCESS_KEY_SETTING;
import static org.elasticsearch.repositories.s3.S3ClientSettings.ENDPOINT_SETTING;
import static org.elasticsearch.repositories.s3.S3ClientSettings.MAX_RETRIES_SETTING;
import static org.elasticsearch.repositories.s3.S3ClientSettings.SECRET_KEY_SETTING;
import static org.elasticsearch.repositories.s3.S3ClientSettingsTests.DEFAULT_REGION_UNAVAILABLE;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;

/**
 * A listing reports each blob's ETag as its version and its last-modified time, so a reader can tell an object that was
 * overwritten in place, even with content of the same length, from the one it listed earlier.
 */
@SuppressForbidden(reason = "use a http server")
public class S3BlobContainerListingMetadataTests extends ESTestCase {

    private static final String BUCKET = "bucket";

    private static HttpServer httpServer;
    private static S3Service service;

    private S3HttpHandler s3HttpHandler;

    @BeforeClass
    public static void startServer() throws Exception {
        httpServer = MockHttpServer.createHttp(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        httpServer.start();
        service = new S3Service(
            Mockito.mock(Environment.class),
            ClusterServiceUtils.createClusterService(new DeterministicTaskQueue().getThreadPool()),
            TestProjectResolvers.DEFAULT_PROJECT_ONLY,
            Mockito.mock(ResourceWatcherService.class),
            DEFAULT_REGION_UNAVAILABLE
        );
        service.start();
    }

    @AfterClass
    public static void stopServer() throws Exception {
        httpServer.stop(0);
        IOUtils.close(service);
        httpServer = null;
        service = null;
    }

    @Before
    public void initHttpHandler() {
        s3HttpHandler = new S3HttpHandler(BUCKET, S3ConsistencyModel.randomConsistencyModel());
        httpServer.createContext("/", s3HttpHandler);
    }

    @After
    public void removeHttpContext() {
        httpServer.removeContext("/");
    }

    public void testListingCarriesVersionAndLastModified() throws IOException {
        S3BlobContainer container = buildContainer();
        OperationPurpose purpose = randomFrom(OperationPurpose.SNAPSHOT_DATA, OperationPurpose.INDICES);
        byte[] first = randomByteArrayOfLength(between(1, 512));
        container.writeBlob(purpose, "data.parquet", new BytesArray(first), false);

        BlobMetadata listed = container.listBlobsByPrefix(purpose, "data").get("data.parquet");
        assertThat(listed.length(), equalTo((long) first.length));
        assertThat(listed.version(), notNullValue());
        assertThat(listed.lastModified(), notNullValue());

        byte[] second = randomValueOtherThanMany(b -> Arrays.equals(b, first), () -> randomByteArrayOfLength(first.length));
        container.writeBlob(purpose, "data.parquet", new BytesArray(second), false);
        BlobMetadata relisted = container.listBlobs(purpose).get("data.parquet");
        assertThat(relisted.length(), equalTo(listed.length()));
        assertThat(relisted.version(), not(equalTo(listed.version())));
    }

    private S3BlobContainer buildContainer() {
        final String clientName = randomIdentifier();
        final Settings.Builder clientSettings = Settings.builder();
        final InetSocketAddress address = httpServer.getAddress();
        final String host = InetAddresses.toUriString(address.getAddress());
        clientSettings.put(
            ENDPOINT_SETTING.getConcreteSettingForNamespace(clientName).getKey(),
            "http://" + host + ":" + address.getPort()
        );
        clientSettings.put(MAX_RETRIES_SETTING.getConcreteSettingForNamespace(clientName).getKey(), 0);
        final MockSecureSettings secureSettings = new MockSecureSettings();
        secureSettings.setString(ACCESS_KEY_SETTING.getConcreteSettingForNamespace(clientName).getKey(), "test_access_key");
        secureSettings.setString(SECRET_KEY_SETTING.getConcreteSettingForNamespace(clientName).getKey(), "test_secret_key");
        clientSettings.setSecureSettings(secureSettings);
        service.refreshAndClearCache(S3ClientSettings.load(clientSettings.build()));

        final RepositoryMetadata repositoryMetadata = new RepositoryMetadata(
            "repository",
            S3Repository.TYPE,
            Settings.builder()
                .put(S3Repository.CLIENT_NAME.getKey(), clientName)
                .put(S3Repository.GET_REGISTER_RETRY_DELAY.getKey(), TimeValue.ZERO)
                .build()
        );
        final S3BlobStore blobStore = new S3BlobStore(
            ProjectId.DEFAULT,
            service,
            BUCKET,
            false,
            S3Repository.MIN_PART_SIZE_USING_MULTIPART,
            S3Repository.CANNED_ACL_SETTING.getDefault(Settings.EMPTY),
            S3Repository.FALLBACK_STORAGE_CLASS_SETTING.getDefault(Settings.EMPTY),
            S3Repository.DATA_STORAGE_CLASS_SETTING.getDefault(Settings.EMPTY),
            S3Repository.METADATA_STORAGE_CLASS_SETTING.getDefault(Settings.EMPTY),
            true,
            repositoryMetadata,
            BigArrays.NON_RECYCLING_INSTANCE,
            new DeterministicTaskQueue().getThreadPool(),
            new S3RepositoriesMetrics(RepositoriesMetrics.NOOP),
            BackoffPolicy.noBackoff()
        );
        return new S3BlobContainer(BlobPath.EMPTY, blobStore);
    }
}
