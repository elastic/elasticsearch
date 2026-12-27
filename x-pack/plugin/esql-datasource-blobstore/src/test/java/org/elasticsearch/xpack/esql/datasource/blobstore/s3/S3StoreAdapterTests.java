/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.blobstore.s3;

import software.amazon.awssdk.fake.FakeApiCallTimeoutException;
import software.amazon.awssdk.fake.FakeServiceException;

import org.elasticsearch.cluster.metadata.RepositoryMetadata;
import org.elasticsearch.common.ValidationException;
import org.elasticsearch.common.blobstore.BlobPath;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.datasource.blobstore.StoreAdapter.BlobLocation;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceSettings;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalUnavailableException;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;

import java.io.IOException;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.sameInstance;

public class S3StoreAdapterTests extends ESTestCase {

    private final S3StoreAdapter adapter = new S3StoreAdapter();

    public void testLocate() {
        BlobLocation nested = adapter.locate(StoragePath.of("s3x://bucket/a/b/c.parquet"));
        assertThat(nested.storeKey(), equalTo("bucket"));
        assertThat(nested.container(), equalTo(BlobPath.EMPTY.add("a/b")));
        assertThat(nested.blobName(), equalTo("c.parquet"));
        assertThat(nested.key(), equalTo("a/b/c.parquet"));

        BlobLocation root = adapter.locate(StoragePath.of("s3x://bucket/c.parquet"));
        assertThat(root.container(), equalTo(BlobPath.EMPTY));
        assertThat(root.blobName(), equalTo("c.parquet"));
    }

    public void testPathOfRoundTrips() {
        StoragePath path = StoragePath.of("s3x://bucket/a/b/c.parquet");
        assertThat(adapter.pathOf(path, adapter.locate(path).key()), equalTo(path));
    }

    public void testRepositorySettings() {
        S3xConfiguration cfg = S3xConfiguration.fromMap(
            Map.of("endpoint", "https://s3.eu-west-1.amazonaws.com", "region", "eu-west-1", "addressing_style", "path", "client", "esql")
        );
        Settings node = Settings.builder().put("esql.external.max_concurrent_requests", 31).build();
        RepositoryMetadata md = adapter.repositoryMetadata(cfg, "bucket", node);
        assertThat(md.type(), equalTo("s3"));
        Settings s = md.settings();
        assertThat(s.get("bucket"), equalTo("bucket"));
        assertThat(s.get("client"), equalTo("esql"));
        assertThat(s.get("endpoint"), equalTo("https://s3.eu-west-1.amazonaws.com"));
        assertThat(s.get("region"), equalTo("eu-west-1"));
        assertThat(s.get("path_style_access"), equalTo("true"));
        assertThat(s.get("max_retries"), equalTo("0"));
        assertThat(s.get("readonly"), equalTo("true"));
        assertThat(s.getAsInt("max_connections", -1), equalTo(ExternalSourceSettings.sdkConnectionPoolSize(node)));

        // Same settings, same repository; different settings, different repository.
        assertThat(adapter.repositoryMetadata(cfg, "bucket", node).name(), equalTo(md.name()));
        assertThat(adapter.repositoryMetadata(adapter.defaultConfiguration(), "bucket", node).name(), not(equalTo(md.name())));
        assertThat(adapter.repositoryMetadata(adapter.defaultConfiguration(), "bucket", node).settings().get("client"), equalTo("default"));
    }

    public void testAddressingStyleOverridesTheClientEitherWay() {
        Settings node = Settings.EMPTY;
        assertThat(pathStyleFor("path", node), equalTo("true"));
        assertThat(pathStyleFor("virtual_hosted", node), equalTo("false"));
        // auto, or nothing set, keeps whatever the node's client is configured with.
        assertNull(pathStyleFor("auto", node));
        assertNull(adapter.repositoryMetadata(adapter.defaultConfiguration(), "bucket", node).settings().get("path_style_access"));
    }

    private String pathStyleFor(String style, Settings node) {
        S3xConfiguration cfg = S3xConfiguration.fromMap(Map.of("addressing_style", style));
        return adapter.repositoryMetadata(cfg, "bucket", node).settings().get("path_style_access");
    }

    public void testIdentityFollowsClientSettings() {
        S3xConfiguration a = S3xConfiguration.fromMap(Map.of("region", "eu-west-1"));
        S3xConfiguration b = S3xConfiguration.fromMap(Map.of("region", "eu-west-1"));
        S3xConfiguration c = S3xConfiguration.fromMap(Map.of("region", "us-east-1"));
        assertThat(adapter.identity(a), equalTo(adapter.identity(b)));
        assertThat(adapter.identity(a), not(equalTo(adapter.identity(c))));
    }

    public void testEndpointCheck() {
        Settings none = Settings.EMPTY;
        adapter.checkConfig(S3xConfiguration.fromMap(Map.of("endpoint", "https://s3.us-west-2.amazonaws.com")), none);
        adapter.checkConfig(S3xConfiguration.fromMap(Map.of("endpoint", "https://s3-us-west-2.amazonaws.com")), none);
        adapter.checkConfig(S3xConfiguration.fromMap(Map.of("endpoint", "https://s3.amazonaws.com")), none);
        adapter.checkConfig(S3xConfiguration.fromMap(Map.of("endpoint", "https://s3.cn-north-1.amazonaws.com.cn")), none);
        adapter.checkConfig(adapter.defaultConfiguration(), none);
        for (String notRegional : List.of(
            "https://s3-accelerate.amazonaws.com",
            "https://s3-external-1.amazonaws.com",
            "https://s3.notaregion.amazonaws.com"
        )) {
            expectThrows(
                ValidationException.class,
                () -> adapter.checkConfig(S3xConfiguration.fromMap(Map.of("endpoint", notRegional)), none)
            );
        }
        expectThrows(
            ValidationException.class,
            () -> adapter.checkConfig(S3xConfiguration.fromMap(Map.of("endpoint", "https://evil.example.com")), none)
        );
        expectThrows(
            ValidationException.class,
            () -> adapter.checkConfig(S3xConfiguration.fromMap(Map.of("endpoint", "http://127.0.0.1:9000")), none)
        );
        Settings allowed = Settings.builder().putList(ExternalSourceSettings.ALLOWED_ENDPOINT_HOSTS_KEY, "127.0.0.1:*").build();
        adapter.checkConfig(S3xConfiguration.fromMap(Map.of("endpoint", "http://127.0.0.1:9000")), allowed);
    }

    public void testClassify() {
        StoragePath path = StoragePath.of("s3x://bucket/key");
        Exception throttled = adapter.classify(new IOException("wrapped", new FakeServiceException(503)), path);
        assertThat(throttled, instanceOf(ExternalUnavailableException.class));
        assertTrue(((ExternalUnavailableException) throttled).throttling());

        Exception unavailable = adapter.classify(new RuntimeException(new FakeServiceException(500)), path);
        assertThat(unavailable, instanceOf(ExternalUnavailableException.class));
        assertFalse(((ExternalUnavailableException) unavailable).throttling());

        // Any other SDK failure is an I/O failure of the store, not an internal error.
        Exception forbiddenIo = new IOException(new FakeServiceException(403));
        assertThat(adapter.classify(forbiddenIo, path), sameInstance(forbiddenIo));
        Exception forbidden = new FakeServiceException(403);
        assertThat(adapter.classify(forbidden, path), instanceOf(IOException.class));

        Exception timedOut = adapter.classify(new FakeApiCallTimeoutException(), path);
        assertThat(timedOut, instanceOf(ExternalUnavailableException.class));

        // A failure with no SDK exception in its chain is ours, and keeps its type.
        Exception bug = new IllegalStateException("bug");
        assertThat(adapter.classify(bug, path), sameInstance(bug));

        Exception unrelated = new IOException("disk");
        assertThat(adapter.classify(unrelated, path), sameInstance(unrelated));
    }
}
