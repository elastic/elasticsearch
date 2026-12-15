/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.repositories.gcs;

import fixture.gcs.FakeOAuth2HttpHandler;
import fixture.gcs.GoogleCloudStorageHttpHandler;
import fixture.gcs.GoogleCloudStorageHttpHandler.ListFieldsMode;
import fixture.gcs.MultipartUpload;

import com.google.api.client.http.HttpExecuteInterceptor;
import com.google.api.client.http.HttpRequestInitializer;
import com.google.api.gax.retrying.RetrySettings;
import com.google.cloud.ServiceOptions;
import com.google.cloud.http.HttpTransportOptions;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.StorageException;
import com.google.cloud.storage.StorageOptions;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;

import org.apache.http.HttpStatus;
import org.apache.lucene.store.AlreadyClosedException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.project.TestProjectResolvers;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.BackoffPolicy;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.UUIDs;
import org.elasticsearch.common.blobstore.BlobContainer;
import org.elasticsearch.common.blobstore.BlobPath;
import org.elasticsearch.common.blobstore.BlobVersionMismatchException;
import org.elasticsearch.common.blobstore.OperationPurpose;
import org.elasticsearch.common.blobstore.OptionalBytesReference;
import org.elasticsearch.common.blobstore.support.BlobContainerUtils;
import org.elasticsearch.common.blobstore.support.FilterBlobContainer;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.Streams;
import org.elasticsearch.common.lucene.store.ByteArrayIndexInput;
import org.elasticsearch.common.lucene.store.InputStreamIndexInput;
import org.elasticsearch.common.network.InetAddresses;
import org.elasticsearch.common.settings.MockSecureSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.concurrent.CountDown;
import org.elasticsearch.common.util.concurrent.DeterministicTaskQueue;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.SuppressForbidden;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.http.ResponseInjectingHttpHandler;
import org.elasticsearch.repositories.RepositoriesMetrics;
import org.elasticsearch.repositories.blobstore.AbstractBlobContainerRetriesTestCase;
import org.elasticsearch.repositories.blobstore.ESMockAPIBasedRepositoryIntegTestCase;
import org.elasticsearch.rest.RequestParams;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.telemetry.InstrumentType;
import org.elasticsearch.telemetry.RecordingMeterRegistry;
import org.elasticsearch.test.ClusterServiceUtils;
import org.elasticsearch.test.fixture.HttpHeaderParser;
import org.junit.After;
import org.junit.Before;
import org.threeten.bp.Duration;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.net.SocketTimeoutException;
import java.util.Arrays;
import java.util.Iterator;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalInt;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;

import static fixture.gcs.TestUtils.createServiceAccount;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.elasticsearch.common.bytes.BytesReferenceTestUtils.equalBytes;
import static org.elasticsearch.common.io.Streams.readFully;
import static org.elasticsearch.repositories.blobstore.BlobStoreTestUtil.randomPurpose;
import static org.elasticsearch.repositories.blobstore.BlobStoreTestUtil.randomRetryingPurpose;
import static org.elasticsearch.repositories.blobstore.ESBlobStoreRepositoryIntegTestCase.randomBytes;
import static org.elasticsearch.repositories.gcs.GoogleCloudStorageBlobStore.MAX_DELETES_PER_BATCH;
import static org.elasticsearch.repositories.gcs.GoogleCloudStorageClientSettings.CREDENTIALS_FILE_SETTING;
import static org.elasticsearch.repositories.gcs.GoogleCloudStorageClientSettings.ENDPOINT_SETTING;
import static org.elasticsearch.repositories.gcs.GoogleCloudStorageClientSettings.MAX_RETRIES_SETTING;
import static org.elasticsearch.repositories.gcs.GoogleCloudStorageClientSettings.READ_TIMEOUT_SETTING;
import static org.elasticsearch.repositories.gcs.GoogleCloudStorageClientSettings.TOKEN_URI_SETTING;
import static org.hamcrest.Matchers.anyOf;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.startsWith;
import static org.mockito.Mockito.mock;

@SuppressForbidden(reason = "use a http server")
public class GoogleCloudStorageBlobContainerRetriesTests extends AbstractBlobContainerRetriesTestCase {

    private final ClusterService clusterService = ClusterServiceUtils.createClusterService(new DeterministicTaskQueue().getThreadPool());
    private final Map<String, AtomicInteger> requestCounters = new ConcurrentHashMap<>();

    private String endpointUrlOverride;
    private GoogleCloudStorageClientsManager clientsManager;
    private GoogleCloudStorageService service;

    @Before
    public void createService() {
        var clientBuilder = new GoogleCloudStorageClientBuilder() {
            @Override
            protected StorageOptions createStorageOptions(
                final GoogleCloudStorageClientSettings gcsClientSettings,
                final HttpTransportOptions httpTransportOptions
            ) {
                final HttpTransportOptions requestCountingHttpTransportOptions = new HttpTransportOptions(
                    HttpTransportOptions.newBuilder()
                        .setConnectTimeout(httpTransportOptions.getConnectTimeout())
                        .setHttpTransportFactory(httpTransportOptions.getHttpTransportFactory())
                        .setReadTimeout(httpTransportOptions.getReadTimeout())
                ) {
                    @Override
                    public HttpRequestInitializer getHttpRequestInitializer(ServiceOptions<?, ?> serviceOptions) {
                        // Add initializer/interceptor without interfering with any pre-existing ones
                        HttpRequestInitializer httpRequestInitializer = httpTransportOptions.getHttpRequestInitializer(serviceOptions);
                        return request -> {
                            if (httpRequestInitializer != null) {
                                httpRequestInitializer.initialize(request);
                            }
                            HttpExecuteInterceptor interceptor = request.getInterceptor();
                            request.setInterceptor(req -> {
                                if (interceptor != null) {
                                    interceptor.intercept(req);
                                }
                                requestCounters.computeIfAbsent(request.getUrl().getRawPath(), (url) -> new AtomicInteger())
                                    .incrementAndGet();
                            });
                        };
                    }
                };
                final StorageOptions options = super.createStorageOptions(gcsClientSettings, requestCountingHttpTransportOptions);
                final RetrySettings.Builder retrySettingsBuilder = options.getRetrySettings()
                    .toBuilder()
                    .setInitialRetryDelay(Duration.ofMillis(10L))
                    .setRetryDelayMultiplier(1.0d)
                    .setMaxRetryDelay(Duration.ofSeconds(1L))
                    .setJittered(false)
                    .setInitialRpcTimeout(Duration.ofSeconds(1))
                    .setMaxRpcTimeout(Duration.ofSeconds(1));
                return options.toBuilder()
                    .setStorageRetryStrategy(getRetryStrategy())
                    .setHost(options.getHost())
                    .setCredentials(options.getCredentials())
                    .setRetrySettings(retrySettingsBuilder.build())
                    .build();
            }
        };
        clientsManager = new GoogleCloudStorageClientsManager(
            clusterService,
            clientBuilder,
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            TestProjectResolvers.DEFAULT_PROJECT_ONLY.supportsMultipleProjects()
        );
        service = new GoogleCloudStorageService(clusterService.getSettings(), clientsManager);
    }

    @After
    public void close() {
        clientsManager.close();
    }

    private String httpServerUrl() {
        assertThat(httpServer, notNullValue());
        InetSocketAddress address = httpServer.getAddress();
        return "http://" + InetAddresses.toUriString(address.getAddress()) + ":" + address.getPort();
    }

    private String getEndpointUrl() {
        return endpointUrlOverride != null ? endpointUrlOverride : httpServerUrl();
    }

    @Override
    protected String downloadStorageEndpoint(BlobContainer container, String blob) {
        return "/download/storage/v1/b/bucket/o/" + container.path().buildAsString() + blob;
    }

    @Override
    protected String bytesContentType() {
        return "application/octet-stream";
    }

    @Override
    protected Class<? extends Exception> unresponsiveExceptionType() {
        return StorageException.class;
    }

    @Override
    protected BlobContainer createBlobContainer(
        final @Nullable Integer maxRetries,
        final @Nullable TimeValue readTimeout,
        final @Nullable TimeValue requestTimeout,
        final @Nullable Boolean disableChunkedEncoding,
        final @Nullable Integer maxConnections,
        final @Nullable ByteSizeValue bufferSize,
        final @Nullable Integer maxBulkDeletes,
        final @Nullable BlobPath blobContainerPath
    ) {
        final Settings.Builder clientSettings = Settings.builder();
        final String client = randomAlphaOfLength(5).toLowerCase(Locale.ROOT);
        clientSettings.put(ENDPOINT_SETTING.getConcreteSettingForNamespace(client).getKey(), getEndpointUrl());
        clientSettings.put(TOKEN_URI_SETTING.getConcreteSettingForNamespace(client).getKey(), httpServerUrl() + "/token");
        if (readTimeout != null) {
            clientSettings.put(READ_TIMEOUT_SETTING.getConcreteSettingForNamespace(client).getKey(), readTimeout);
        }
        if (maxRetries != null) {
            clientSettings.put(MAX_RETRIES_SETTING.getConcreteSettingForNamespace(client).getKey(), maxRetries);
        }

        final MockSecureSettings secureSettings = new MockSecureSettings();
        secureSettings.setFile(CREDENTIALS_FILE_SETTING.getConcreteSettingForNamespace(client).getKey(), createServiceAccount(random()));
        clientSettings.setSecureSettings(secureSettings);

        service.refreshAndClearCache(GoogleCloudStorageClientSettings.load(clientSettings.build()));

        httpServer.createContext("/token", new FakeOAuth2HttpHandler());
        final GoogleCloudStorageBlobStore blobStore = new GoogleCloudStorageBlobStore(
            ProjectId.DEFAULT,
            "bucket",
            client,
            "repo",
            service,
            BigArrays.NON_RECYCLING_INSTANCE,
            randomIntBetween(1, 8) * 1024,
            GoogleCloudStorageBlobStore.LARGE_BLOB_THRESHOLD_BYTE_SIZE,
            ByteSizeValue.ofMb(1).getBytes(),
            BackoffPolicy.linearBackoff(TimeValue.timeValueMillis(1), 3, TimeValue.timeValueSeconds(1)),
            new GcsRepositoryStatsCollector(),
            null,
            null
        ) {

            @Override
            InputStream readBlob(OperationPurpose purpose, String blobName) throws IOException {
                return new GoogleCloudStorageRetryingInputStream(this, purpose, BlobId.of(bucketName, blobName)) {
                    @Override
                    protected long getRetryDelayInMillis() {
                        return 10L;
                    }
                };
            }

            @Override
            InputStream readBlob(OperationPurpose purpose, String blobName, long position, long length) throws IOException {
                assertThat(position, greaterThanOrEqualTo(0L));
                assertThat(length, greaterThanOrEqualTo(0L));
                if (length == 0) {
                    return new ByteArrayInputStream(new byte[0]);
                } else {
                    return new GoogleCloudStorageRetryingInputStream(
                        this,
                        purpose,
                        BlobId.of(bucketName, blobName),
                        position,
                        Math.addExact(position, length - 1)
                    ) {
                        @Override
                        protected long getRetryDelayInMillis() {
                            return 10L;
                        }
                    };
                }
            }
        };

        return new GoogleCloudStorageBlobContainer(
            Objects.requireNonNullElse(blobContainerPath, randomBoolean() ? BlobPath.EMPTY : BlobPath.EMPTY.add("foo")),
            blobStore
        );
    }

    @Override
    protected void addSuccessfulDownloadHeaders(HttpExchange exchange, byte[] blobContents, int contentLength) {
        exchange.getResponseHeaders().add("x-goog-generation", String.valueOf(randomNonNegativeInt()));
    }

    @Override
    protected Predicate<Throwable> suppressedExceptionsFilter() {
        // In tests that don't send a full response like `testReadBlobWithReadTimeouts`
        // we'll attempt to drain the remaining response body when we close the blob stream to keep the connection open.
        // But since the tests are set up to never sends the full response, we fail and get an additional raw exception
        // from the HTTP client (like "premature end of response") that is added to suppressed exceptions list.
        // Tests that use the number of suppressed exceptions to assert the number of retries performed don't expect that
        // so we filter those out (they don't matter for the asserts anyway).
        return t -> t instanceof StorageException;
    }

    public void testShouldRetryOnConnectionRefused() {
        // port 1 should never be open
        endpointUrlOverride = "http://127.0.0.1:1";
        executeListBlobsAndAssertRetries();
    }

    public void testShouldRetryOnUnresolvableHost() {
        // https://www.rfc-editor.org/rfc/rfc2606.html#page-2
        endpointUrlOverride = "http://unresolvable.invalid";
        executeListBlobsAndAssertRetries();
    }

    private void executeListBlobsAndAssertRetries() {
        final int maxRetries = randomIntBetween(3, 5);
        final BlobContainer blobContainer = blobContainerBuilder().maxRetries(maxRetries).build();
        expectThrows(StorageException.class, () -> blobContainer.listBlobs(randomPurpose()));
        assertEquals(maxRetries + 1, requestCounters.get("/storage/v1/b/bucket/o").get());
    }

    public void testReadLargeBlobWithRetries() throws Exception {
        final int maxRetries = randomIntBetween(2, 10);
        final AtomicInteger countDown = new AtomicInteger(maxRetries);

        final BlobContainer blobContainer = blobContainerBuilder().maxRetries(maxRetries).build();

        // SDK reads in 2 MB chunks so we use twice that to simulate 2 chunks
        final byte[] bytes = randomBytes(1 << 22);
        httpServer.createContext(downloadStorageEndpoint(blobContainer, "large_blob_retries"), exchange -> {
            Streams.readFully(exchange.getRequestBody());
            exchange.getResponseHeaders().add("Content-Type", "application/octet-stream");
            final HttpHeaderParser.Range range = getRange(exchange);
            final int offset = Math.toIntExact(range.start());
            final byte[] chunk = Arrays.copyOfRange(bytes, offset, Math.toIntExact(Math.min(range.end() + 1, bytes.length)));
            addSuccessfulDownloadHeaders(exchange, bytes, chunk.length);
            exchange.sendResponseHeaders(RestStatus.OK.getStatus(), chunk.length);
            if (randomBoolean() && countDown.decrementAndGet() >= 0) {
                exchange.getResponseBody().write(chunk, 0, chunk.length - 1);
                exchange.close();
                return;
            }
            exchange.getResponseBody().write(chunk);
            exchange.close();
        });

        try (InputStream inputStream = blobContainer.readBlob(randomRetryingPurpose(), "large_blob_retries")) {
            assertArrayEquals(bytes, BytesReference.toBytes(Streams.readFully(inputStream)));
        }
    }

    public void testWriteBlobWithRetries() throws Exception {
        final int maxRetries = randomIntBetween(2, 10);
        final CountDown countDown = new CountDown(maxRetries);

        final BlobContainer blobContainer = blobContainerBuilder().maxRetries(maxRetries).build();
        final byte[] bytes = randomBlobContent(0);
        final boolean failIfAlreadyExists = randomBoolean();
        final AtomicInteger gzippedUploads = new AtomicInteger();
        httpServer.createContext("/upload/storage/v1/b/bucket/o", safeHandler(exchange -> {
            assertThat(exchange.getRequestURI().getQuery(), containsString("uploadType=multipart"));
            if (exchange.getRequestHeaders().getFirst("Content-Encoding") != null) {
                gzippedUploads.incrementAndGet();
            }
            if (countDown.countDown()) {
                MultipartUpload multipartUpload = MultipartUpload.parseBody(exchange, exchange.getRequestBody());
                assertEquals(multipartUpload.name(), blobContainer.path().buildAsString() + "write_blob_max_retries");
                if (multipartUpload.content().equals(new BytesArray(bytes))) {
                    byte[] response = Strings.format("""
                        {"bucket":"bucket","name":"%s"}
                        """, multipartUpload.name()).getBytes(UTF_8);
                    exchange.getResponseHeaders().add("Content-Type", "application/json");
                    exchange.sendResponseHeaders(RestStatus.OK.getStatus(), response.length);
                    exchange.getResponseBody().write(response);
                } else {
                    exchange.sendResponseHeaders(HttpStatus.SC_BAD_REQUEST, -1);
                }
                return;
            }
            if (randomBoolean()) {
                if (randomBoolean()) {
                    org.elasticsearch.core.Streams.readFully(
                        exchange.getRequestBody(),
                        new byte[randomIntBetween(1, Math.max(1, bytes.length - 1))]
                    );
                } else {
                    Streams.readFully(exchange.getRequestBody());
                    exchange.sendResponseHeaders(HttpStatus.SC_INTERNAL_SERVER_ERROR, -1);
                }
            }
        }));

        try (InputStream stream = new InputStreamIndexInput(new ByteArrayIndexInput("desc", bytes), bytes.length)) {
            blobContainer.writeBlob(randomPurpose(), "write_blob_max_retries", stream, bytes.length, failIfAlreadyExists);
        }
        assertThat(countDown.isCountedDown(), is(true));
        // small blobs must be uploaded without gzip
        assertEquals(0, gzippedUploads.get());
    }

    public void testWriteBlobWithReadTimeouts() {
        final byte[] bytes = randomByteArrayOfLength(randomIntBetween(10, 128));
        final TimeValue readTimeout = TimeValue.timeValueMillis(randomIntBetween(100, 500));
        final BlobContainer blobContainer = blobContainerBuilder().maxRetries(1).readTimeout(readTimeout).build();

        // HTTP server does not send a response
        httpServer.createContext("/upload/storage/v1/b/bucket/o", exchange -> {
            if (randomBoolean()) {
                if (randomBoolean()) {
                    org.elasticsearch.core.Streams.readFully(exchange.getRequestBody(), new byte[randomIntBetween(1, bytes.length - 1)]);
                } else {
                    Streams.readFully(exchange.getRequestBody());
                }
            }
        });

        Exception exception = expectThrows(StorageException.class, () -> {
            try (InputStream stream = new InputStreamIndexInput(new ByteArrayIndexInput("desc", bytes), bytes.length)) {
                blobContainer.writeBlob(randomPurpose(), "write_blob_timeout", stream, bytes.length, false);
            }
        });
        assertThat(exception.getMessage().toLowerCase(Locale.ROOT), containsString("read timed out"));

        assertThat(exception.getCause(), instanceOf(SocketTimeoutException.class));
        assertThat(exception.getCause().getMessage().toLowerCase(Locale.ROOT), containsString("read timed out"));
    }

    public void testWriteLargeBlob() throws IOException {
        final int defaultChunkSize = GoogleCloudStorageBlobStore.SDK_DEFAULT_CHUNK_SIZE;
        final int nbChunks = randomIntBetween(3, 5);
        final int lastChunkSize = randomIntBetween(1, defaultChunkSize - 1);
        final int totalChunks = nbChunks + 1;
        final byte[] data = randomBytes(defaultChunkSize * nbChunks + lastChunkSize);
        assertThat(data.length, greaterThan(GoogleCloudStorageBlobStore.LARGE_BLOB_THRESHOLD_BYTE_SIZE));

        logger.debug(
            "resumable upload is composed of [{}] total chunks ([{}] chunks of length [{}] and last chunk of length [{}]",
            totalChunks,
            nbChunks,
            defaultChunkSize,
            lastChunkSize
        );

        final int nbErrors = 2; // we want all requests to fail at least once
        final AtomicInteger countInits = new AtomicInteger(nbErrors);
        final AtomicInteger countUploads = new AtomicInteger(nbErrors * totalChunks);
        final AtomicBoolean allow410Gone = new AtomicBoolean(randomBoolean());
        final AtomicBoolean allowReadTimeout = new AtomicBoolean(rarely());
        final AtomicInteger bytesReceived = new AtomicInteger();
        final int wrongChunk = randomIntBetween(1, totalChunks);

        final AtomicReference<String> sessionUploadId = new AtomicReference<>(UUIDs.randomBase64UUID());
        logger.debug("starting with resumable upload id [{}]", sessionUploadId.get());

        final TimeValue readTimeout = allowReadTimeout.get() ? TimeValue.timeValueSeconds(3) : null;
        final BlobContainer blobContainer = blobContainerBuilder().maxRetries(nbErrors + 1).readTimeout(readTimeout).build();

        httpServer.createContext("/upload/storage/v1/b/bucket/o", safeHandler(exchange -> {
            final BytesReference requestBody = Streams.readFully(exchange.getRequestBody());

            final var params = RequestParams.fromQueryString(exchange.getRequestURI().getQuery());
            assertThat(params.get("uploadType"), equalTo("resumable"));

            if ("POST".equals(exchange.getRequestMethod())) {
                assertThat(params.get("name"), equalTo(blobContainer.path().buildAsString() + "write_large_blob"));
                if (countInits.decrementAndGet() <= 0) {
                    byte[] response = requestBody.utf8ToString().getBytes(UTF_8);
                    exchange.getResponseHeaders().add("Content-Type", "application/json");
                    exchange.getResponseHeaders()
                        .add(
                            "Location",
                            httpServerUrl() + "/upload/storage/v1/b/bucket/o?uploadType=resumable&upload_id=" + sessionUploadId.get()
                        );
                    exchange.sendResponseHeaders(RestStatus.OK.getStatus(), response.length);
                    exchange.getResponseBody().write(response);
                    return;
                }
                if (allowReadTimeout.get()) {
                    assertThat(wrongChunk, greaterThan(0));
                    return;
                }

            } else if ("PUT".equals(exchange.getRequestMethod())) {
                final String uploadId = params.get("upload_id");
                if (uploadId.equals(sessionUploadId.get()) == false) {
                    logger.debug("session id [{}] is gone", uploadId);
                    assertThat(wrongChunk, greaterThan(0));
                    exchange.sendResponseHeaders(HttpStatus.SC_GONE, -1);
                    return;
                }

                if (countUploads.get() == (wrongChunk * nbErrors)) {
                    if (allowReadTimeout.compareAndSet(true, false)) {
                        assertThat(wrongChunk, greaterThan(0));
                        return;
                    }
                    if (allow410Gone.compareAndSet(true, false)) {
                        final String newUploadId = UUIDs.randomBase64UUID(random());
                        logger.debug("chunk [{}] gone, updating session ids [{} -> {}]", wrongChunk, sessionUploadId.get(), newUploadId);
                        sessionUploadId.set(newUploadId);

                        // we must reset the counters because the whole object upload will be retried
                        countInits.set(nbErrors);
                        countUploads.set(nbErrors * totalChunks);
                        bytesReceived.set(0);

                        exchange.sendResponseHeaders(HttpStatus.SC_GONE, -1);
                        return;
                    }
                }

                final String contentRangeHeaderValue = exchange.getRequestHeaders().getFirst("Content-Range");
                final HttpHeaderParser.ContentRange contentRange = HttpHeaderParser.parseContentRangeHeader(contentRangeHeaderValue);
                assertNotNull("Invalid content range header: " + contentRangeHeaderValue, contentRange);

                if (contentRange.hasRange() == false) {
                    // Content-Range: */... is a status check
                    // https://cloud.google.com/storage/docs/performing-resumable-uploads#status-check
                    final int receivedSoFar = bytesReceived.get();
                    if (receivedSoFar > 0) {
                        exchange.getResponseHeaders().add("Range", Strings.format("bytes=0-%s", receivedSoFar));
                    }
                    exchange.getResponseHeaders().add("Content-Length", "0");
                    exchange.sendResponseHeaders(308 /* Resume Incomplete */, -1);
                    return;
                }

                if (countUploads.decrementAndGet() % 2 == 0) {

                    assertThat(Math.toIntExact(requestBody.length()), anyOf(equalTo(defaultChunkSize), equalTo(lastChunkSize)));

                    final int rangeStart = Math.toIntExact(contentRange.start());
                    final int rangeEnd = Math.toIntExact(contentRange.end());
                    assertThat(rangeEnd + 1 - rangeStart, equalTo(Math.toIntExact(requestBody.length())));
                    assertThat(new BytesArray(data, rangeStart, rangeEnd - rangeStart + 1), is(requestBody));
                    bytesReceived.updateAndGet(existing -> Math.max(existing, rangeEnd));

                    if (contentRange.size() != null) {
                        exchange.getResponseHeaders().add("x-goog-stored-content-length", String.valueOf(bytesReceived.get() + 1));
                        exchange.sendResponseHeaders(RestStatus.OK.getStatus(), -1);
                        return;
                    } else {
                        exchange.getResponseHeaders().add("Range", Strings.format("bytes=%s-%s", rangeStart, rangeEnd));
                        exchange.getResponseHeaders().add("Content-Length", "0");
                        exchange.sendResponseHeaders(308 /* Resume Incomplete */, -1);
                        return;
                    }
                }
            } else {
                ExceptionsHelper.maybeDieOnAnotherThread(
                    new AssertionError("Unexpected request" + exchange.getRequestMethod() + " " + exchange.getRequestURI())
                );
            }

            if (randomBoolean()) {
                exchange.sendResponseHeaders(HttpStatus.SC_INTERNAL_SERVER_ERROR, -1);
            }
        }));

        if (randomBoolean()) {
            try (InputStream stream = new InputStreamIndexInput(new ByteArrayIndexInput("desc", data), data.length)) {
                blobContainer.writeBlob(randomPurpose(), "write_large_blob", stream, data.length, false);
            }
        } else {
            blobContainer.writeMetadataBlob(randomPurpose(), "write_large_blob", false, randomBoolean(), out -> out.write(data));
        }

        assertThat(countInits.get(), equalTo(0));
        assertThat(countUploads.get(), equalTo(0));
        assertThat(allow410Gone.get(), is(false));
    }

    public void testDeleteBatchesAreSentIncrementally() throws Exception {
        // See com.google.cloud.storage.spi.v1.HttpStorageRpc.DefaultRpcBatch.MAX_BATCH_SIZE
        final int sdkMaxBatchSize = 100;
        final AtomicInteger receivedBatchRequests = new AtomicInteger();

        final int totalDeletes = randomIntBetween(MAX_DELETES_PER_BATCH - 1, MAX_DELETES_PER_BATCH * 2);
        final AtomicInteger pendingDeletes = new AtomicInteger();
        final Iterator<String> blobNamesIterator = new Iterator<>() {
            int totalDeletesSent = 0;

            @Override
            public boolean hasNext() {
                return totalDeletesSent < totalDeletes;
            }

            @Override
            public String next() {
                if (pendingDeletes.get() == MAX_DELETES_PER_BATCH) {
                    // Check that once MAX_DELETES_PER_BATCH deletes are enqueued the pending batch requests are sent
                    assertThat(receivedBatchRequests.get(), is(greaterThan(0)));
                    assertThat(receivedBatchRequests.get(), is(lessThanOrEqualTo(MAX_DELETES_PER_BATCH / sdkMaxBatchSize)));
                    receivedBatchRequests.set(0);
                    pendingDeletes.set(0);
                }

                pendingDeletes.incrementAndGet();
                return Integer.toString(totalDeletesSent++);
            }
        };
        final BlobContainer blobContainer = blobContainerBuilder().maxRetries(1).build();
        httpServer.createContext("/batch/storage/v1", safeHandler(exchange -> {
            assert pendingDeletes.get() <= MAX_DELETES_PER_BATCH;

            receivedBatchRequests.incrementAndGet();
            final StringBuilder batch = new StringBuilder();
            for (String line : Streams.readAllLines(exchange.getRequestBody())) {
                if (line.length() == 0 || line.startsWith("--") || line.toLowerCase(Locale.ROOT).startsWith("content")) {
                    batch.append(line).append("\r\n");
                } else if (line.startsWith("DELETE")) {
                    batch.append("HTTP/1.1 204 NO_CONTENT").append("\r\n");
                    batch.append("\r\n");
                }
            }
            byte[] response = batch.toString().getBytes(UTF_8);
            exchange.getResponseHeaders().add("Content-Type", exchange.getRequestHeaders().getFirst("Content-Type"));
            exchange.sendResponseHeaders(RestStatus.OK.getStatus(), response.length);
            exchange.getResponseBody().write(response);
        }));

        blobContainer.deleteBlobsIgnoringIfNotExists(randomPurpose(), blobNamesIterator);

        // Ensure that the remaining deletes are sent in the last batch
        if (pendingDeletes.get() > 0) {
            assertThat(receivedBatchRequests.get(), is(greaterThan(0)));
            assertThat(receivedBatchRequests.get(), is(lessThanOrEqualTo(MAX_DELETES_PER_BATCH / sdkMaxBatchSize)));

            assertThat(pendingDeletes.get(), is(lessThanOrEqualTo(MAX_DELETES_PER_BATCH)));
        }
    }

    public void testCompareAndExchangeWhenThrottled() throws IOException {
        final Queue<ResponseInjectingHttpHandler.RequestHandler> requestHandlers = new ConcurrentLinkedQueue<>();
        httpServer.createContext(
            "/",
            new ResponseInjectingHttpHandler(requestHandlers, new GoogleCloudStorageHttpHandler("bucket", ListFieldsMode.REQUIRED))
        );

        final int maxRetries = randomIntBetween(1, 3);
        final BlobContainer container = blobContainerBuilder().maxRetries(maxRetries).build();
        final byte[] data = randomBytes(randomIntBetween(1, BlobContainerUtils.MAX_REGISTER_CONTENT_LENGTH));
        final String key = randomIdentifier();

        final OptionalBytesReference createResult = safeAwait(
            l -> container.compareAndExchangeRegister(randomPurpose(), key, BytesArray.EMPTY, new BytesArray(data), l)
        );
        assertEquals(createResult, OptionalBytesReference.EMPTY);

        final byte[] updatedData = randomBytes(randomIntBetween(1, BlobContainerUtils.MAX_REGISTER_CONTENT_LENGTH));
        final int failuresToExhaustAttempts = maxRetries + 1;
        final int numberOfThrottles = randomIntBetween(failuresToExhaustAttempts, (4 * failuresToExhaustAttempts) - 1);
        for (int i = 0; i < numberOfThrottles; i++) {
            requestHandlers.offer(
                new ResponseInjectingHttpHandler.FixedRequestHandler(
                    RestStatus.TOO_MANY_REQUESTS,
                    null,
                    ex -> ex.getRequestURI().getPath().equals("/upload/storage/v1/b/bucket/o") && ex.getRequestMethod().equals("POST")
                )
            );
        }
        final OptionalBytesReference updateResult = safeAwait(
            l -> container.compareAndExchangeRegister(randomPurpose(), key, new BytesArray(data), new BytesArray(updatedData), l)
        );
        assertThat(updateResult.bytesReference(), equalBytes(new BytesArray(data)));

        assertEquals(0, requestHandlers.size());
        container.delete(randomPurpose());
    }

    public void testCompareAndExchangeRegisterUploadsWithoutGzip() {
        final GoogleCloudStorageHttpHandler handler = new GoogleCloudStorageHttpHandler("bucket", ListFieldsMode.REQUIRED);
        final AtomicInteger uploads = new AtomicInteger();
        final AtomicInteger gzippedUploads = new AtomicInteger();
        httpServer.createContext("/", safeHandler(exchange -> {
            if (exchange.getRequestMethod().equals("POST") && exchange.getRequestURI().getPath().equals("/upload/storage/v1/b/bucket/o")) {
                uploads.incrementAndGet();
                if (exchange.getRequestHeaders().getFirst("Content-Encoding") != null) {
                    gzippedUploads.incrementAndGet();
                }
            }
            handler.handle(exchange);
        }));

        final BlobContainer container = blobContainerBuilder().build();
        final String key = randomIdentifier();
        final byte[] data = randomBytes(randomIntBetween(1, BlobContainerUtils.MAX_REGISTER_CONTENT_LENGTH));
        final byte[] updatedData = randomBytes(randomIntBetween(1, BlobContainerUtils.MAX_REGISTER_CONTENT_LENGTH));

        final OptionalBytesReference createResult = safeAwait(
            l -> container.compareAndExchangeRegister(randomPurpose(), key, BytesArray.EMPTY, new BytesArray(data), l)
        );
        assertEquals(OptionalBytesReference.EMPTY, createResult);
        final OptionalBytesReference updateResult = safeAwait(
            l -> container.compareAndExchangeRegister(randomPurpose(), key, new BytesArray(data), new BytesArray(updatedData), l)
        );
        assertThat(updateResult.bytesReference(), equalBytes(new BytesArray(data)));

        // registers are tiny, so gzip would only cost CPU
        assertThat(uploads.get(), greaterThanOrEqualTo(2));
        assertEquals(0, gzippedUploads.get());
    }

    public void testListingsOnlyAskForNameAndSize() throws IOException {
        final GoogleCloudStorageHttpHandler handler = new GoogleCloudStorageHttpHandler("bucket", ListFieldsMode.REQUIRED);
        handler.setDefaultPageLimit(1); // so that later pages are requested too
        final Queue<String> listFields = new ConcurrentLinkedQueue<>();
        httpServer.createContext("/", safeHandler(exchange -> {
            if (exchange.getRequestMethod().equals("GET") && exchange.getRequestURI().getPath().equals("/storage/v1/b/bucket/o")) {
                final var fields = RequestParams.fromQueryString(exchange.getRequestURI().getQuery()).get("fields");
                listFields.add(Objects.requireNonNullElse(fields, "<none>"));
            }
            handler.handle(exchange);
        }));

        final BlobContainer container = blobContainerBuilder().build();
        container.writeBlob(randomPurpose(), randomIdentifier(), new BytesArray(randomBytes(between(1, 100))), false);
        container.writeBlob(randomPurpose(), "sub/" + randomIdentifier(), new BytesArray(randomBytes(between(1, 100))), false);
        container.listBlobs(randomPurpose()); // listBlobsByPrefix
        assertEquals(Set.of("sub"), container.children(randomPurpose()).keySet()); // listChildren, which reads the prefixes
        container.delete(randomPurpose()); // deleteDirectory

        assertThat(listFields.size(), greaterThan(3)); // at least one listing needed more than one page
        for (String fields : listFields) {
            assertEquals(Set.of("items/bucket", "items/name", "items/size", "nextPageToken", "prefixes"), Set.of(fields.split(",")));
        }
    }

    public void testContentsChangeWhileStreaming() throws IOException {
        GoogleCloudStorageHttpHandler handler = new GoogleCloudStorageHttpHandler("bucket", ListFieldsMode.REQUIRED);
        httpServer.createContext("/", handler);
        // The blob needs to be large enough that it won't be entirely buffered on the first request
        final int enoughBytesToNotBeEntirelyBuffered = Math.toIntExact(ByteSizeValue.ofMb(30).getBytes());

        final BlobContainer container = createBlobContainer(1, null, null, null, null, null, null, null);

        final String key = randomIdentifier();
        byte[] initialValue = randomByteArrayOfLength(enoughBytesToNotBeEntirelyBuffered);
        container.writeBlob(randomPurpose(), key, new BytesArray(initialValue), true);

        BytesReference reference = readFully(container.readBlob(randomRetryingPurpose(), key));
        assertThat(reference, equalBytes(new BytesArray(initialValue)));

        try (InputStream inputStream = container.readBlob(randomRetryingPurpose(), key)) {
            // Trigger the first chunk to load
            int read = inputStream.read();
            assert read != -1;

            // Restart the server (this triggers a retry)
            restartHttpServer();
            httpServer.createContext("/", handler);

            // Update the file
            byte[] updatedValue = randomByteArrayOfLength(enoughBytesToNotBeEntirelyBuffered);
            container.writeBlob(randomPurpose(), key, new BytesArray(updatedValue), false);

            // Read the rest of the stream, it should throw because the contents changed
            String message = assertThrows(BlobVersionMismatchException.class, () -> readFully(inputStream)).getMessage();
            assertThat(message, startsWith("blob [" + container.path().buildAsString() + key + "] version [1] is no longer available"));
        }
    }

    public void testRetriesAreTerminatedWhenClientProviderIsClosed() {
        final GoogleCloudStorageBlobContainer blobContainer = asInstanceOf(
            GoogleCloudStorageBlobContainer.class,
            blobContainerBuilder().maxRetries(randomIntBetween(1000, 2000)).build()
        );
        final byte[] blobContents = randomByteArrayOfLength(1024);
        final int incompleteLength = 10;
        httpServer.createContext(downloadStorageEndpoint(blobContainer, "read_blob_while_store_closes"), exchange -> {
            try {
                Streams.readFully(exchange.getRequestBody());
                if ("GET".equals(exchange.getRequestMethod())) {
                    final int rangeStart = getRangeStart(exchange);
                    assertThat(rangeStart, lessThan(blobContents.length));
                    final OptionalInt rangeEnd = getRangeEnd(exchange);
                    final int requestedLength = rangeEnd.orElse(blobContents.length) - rangeStart;
                    if (rangeEnd.isPresent()) {
                        assertThat(rangeEnd.getAsInt(), greaterThanOrEqualTo(rangeStart));
                    }
                    assertThat(requestedLength, lessThanOrEqualTo(blobContents.length - rangeStart));
                    assertThat(requestedLength, greaterThan(incompleteLength));
                    addSuccessfulDownloadHeaders(exchange, blobContents, requestedLength);
                    exchange.sendResponseHeaders(RestStatus.OK.getStatus(), requestedLength);
                    exchange.getResponseBody().write(blobContents, rangeStart, incompleteLength);
                } else {
                    ExceptionsHelper.maybeDieOnAnotherThread(
                        new AssertionError("unexpected request method: " + exchange.getRequestMethod())
                    );
                }
            } finally {
                exchange.close();
                // Close the blob store once we've sent the first chunk
                blobContainer.getBlobStore().close();
            }
        });

        assertThrows(
            AlreadyClosedException.class,
            () -> Streams.readFully(blobContainer.readBlob(randomRetryingPurpose(), "read_blob_while_store_closes"))
        );
    }

    private HttpHandler safeHandler(HttpHandler handler) {
        final HttpHandler loggingHandler = ESMockAPIBasedRepositoryIntegTestCase.wrap(handler, logger);
        return exchange -> {
            try {
                loggingHandler.handle(exchange);
            } finally {
                exchange.close();
            }
        };
    }

    final RecordingMeterRegistry recordingMeterRegistry = new RecordingMeterRegistry();
    final RepositoriesMetrics repositoriesMetrics = new RepositoriesMetrics(recordingMeterRegistry);

    static class TestGoogleCloudStorageBlobContainer extends FilterBlobContainer {
        private long attempts = 0;
        private long expectedAttempts = 0;
        private final BlobContainer delegate;

        TestGoogleCloudStorageBlobContainer(BlobContainer delegate) {
            super(delegate);
            this.delegate = delegate;
        }

        public void clear() {
            attempts = 0;
        }

        public void setExpectedAttempts(long expectedAttempts) {
            this.expectedAttempts = expectedAttempts;
        }

        @Override
        protected BlobContainer wrapChild(BlobContainer child) {
            return new TestGoogleCloudStorageBlobContainer(child);
        }

        @Override
        public Map<String, BlobContainer> children(OperationPurpose purpose) throws IOException {
            attempts++;
            if (attempts >= expectedAttempts) {
                return Map.of("success", mock(BlobContainer.class), "takesTime", mock(BlobContainer.class));
            }
            return delegate.children(purpose);
        }
    }

    class TestGcsTenaciousRetryBlobContainer extends GcsTenaciousRetryBlobContainer {
        TestGcsTenaciousRetryBlobContainer(BlobContainer delegate, RepositoriesMetrics repositoriesMetrics) {
            super(delegate, repositoriesMetrics);
        }

        @Override
        protected BlobContainer wrapChild(BlobContainer child) {
            return new TestGcsTenaciousRetryBlobContainer(child, repositoriesMetrics);
        }

        @Override
        protected long getRetryDelayInMillis(int attempt) {
            return 1;
        }
    }

    private int getMeasurements(RecordingMeterRegistry meterRegistry) {
        return meterRegistry.getRecorder()
            .getMeasurements(InstrumentType.LONG_COUNTER, RepositoriesMetrics.METRIC_TRANSIENT_ERROR_RETRY_ATTEMPTS_TOTAL)
            .size();
    }

    private Map<String, Object> getAttributes(RecordingMeterRegistry meterRegistry) {
        return meterRegistry.getRecorder()
            .getMeasurements(InstrumentType.LONG_COUNTER, RepositoriesMetrics.METRIC_TRANSIENT_ERROR_RETRY_ATTEMPTS_TOTAL)
            .getFirst()
            .attributes();
    }

    public void testShouldTenaciousRetryOnUnresolvableHost() throws IOException {
        endpointUrlOverride = "http://unresolvable.invalid";

        final int maxRetries = randomIntBetween(4, 5);
        final BlobContainer blobContainer = blobContainerBuilder().maxRetries(maxRetries).build();

        final TestGoogleCloudStorageBlobContainer testGoogleCloudStorageBlobContainer = new TestGoogleCloudStorageBlobContainer(
            blobContainer
        );
        final TestGcsTenaciousRetryBlobContainer tenaciousRetryBlobContainer = new TestGcsTenaciousRetryBlobContainer(
            testGoogleCloudStorageBlobContainer,
            repositoriesMetrics
        );

        // No additional retries for NON INDICES purposes.
        expectThrows(
            StorageException.class,
            () -> blobContainer.listBlobs(
                randomFrom(Arrays.stream(OperationPurpose.values()).filter(v -> v != OperationPurpose.INDICES).toList())
            )
        );
        assertEquals(maxRetries + 1, requestCounters.get("/storage/v1/b/bucket/o").get());

        final int expectedAttempts = randomIntBetween(20, 30);
        testGoogleCloudStorageBlobContainer.setExpectedAttempts(expectedAttempts);
        Map<String, BlobContainer> result = tenaciousRetryBlobContainer.children(OperationPurpose.INDICES);

        assertThat(result.size(), equalTo(2));
        assertThat(result.containsKey("success"), is(true));
        assertThat(result.containsKey("takesTime"), is(true));
        recordingMeterRegistry.getRecorder().collect();
        assertThat(getMeasurements(recordingMeterRegistry), greaterThanOrEqualTo(expectedAttempts - 1));
        assertThat(getAttributes(recordingMeterRegistry).size(), equalTo(3));
        assertThat(getAttributes(recordingMeterRegistry).get("repo_type"), equalTo("gcs"));
        assertThat(getAttributes(recordingMeterRegistry).get("operation"), equalTo("ListObjects"));
        assertThat(getAttributes(recordingMeterRegistry).get("purpose"), equalTo(OperationPurpose.INDICES.getKey()));

    }
}
