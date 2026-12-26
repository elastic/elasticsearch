/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.repositories.azure;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.util.ReferenceCountUtil;
import reactor.core.Exceptions;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import com.azure.core.http.HttpHeaderName;
import com.azure.core.http.HttpHeaders;
import com.azure.core.http.HttpMethod;
import com.azure.core.http.HttpRequest;
import com.azure.core.http.policy.AddHeadersFromContextPolicy;
import com.azure.core.http.rest.Response;
import com.azure.core.util.BinaryData;
import com.azure.core.util.Context;
import com.azure.core.util.polling.LongRunningOperationStatus;
import com.azure.core.util.polling.PollResponse;
import com.azure.storage.blob.BlobAsyncClient;
import com.azure.storage.blob.BlobClient;
import com.azure.storage.blob.BlobContainerAsyncClient;
import com.azure.storage.blob.BlobContainerClient;
import com.azure.storage.blob.BlobServiceAsyncClient;
import com.azure.storage.blob.BlobServiceClient;
import com.azure.storage.blob.batch.BlobBatch;
import com.azure.storage.blob.batch.BlobBatchAsyncClient;
import com.azure.storage.blob.batch.BlobBatchClientBuilder;
import com.azure.storage.blob.batch.BlobBatchStorageException;
import com.azure.storage.blob.models.AccessTier;
import com.azure.storage.blob.models.BlobCopyInfo;
import com.azure.storage.blob.models.BlobErrorCode;
import com.azure.storage.blob.models.BlobItem;
import com.azure.storage.blob.models.BlobItemProperties;
import com.azure.storage.blob.models.BlobListDetails;
import com.azure.storage.blob.models.BlobRange;
import com.azure.storage.blob.models.BlobRequestConditions;
import com.azure.storage.blob.models.BlobStorageException;
import com.azure.storage.blob.models.DownloadRetryOptions;
import com.azure.storage.blob.models.ListBlobsOptions;
import com.azure.storage.blob.options.BlobBeginCopyOptions;
import com.azure.storage.blob.options.BlobParallelUploadOptions;
import com.azure.storage.blob.options.BlockBlobCommitBlockListOptions;
import com.azure.storage.blob.options.BlockBlobSimpleUploadOptions;
import com.azure.storage.blob.specialized.BlobLeaseClient;
import com.azure.storage.blob.specialized.BlobLeaseClientBuilder;
import com.azure.storage.blob.specialized.BlockBlobAsyncClient;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.core.util.Throwables;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.RepositoryMetadata;
import org.elasticsearch.common.CheckedSupplier;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.UUIDs;
import org.elasticsearch.common.blobstore.BlobContainer;
import org.elasticsearch.common.blobstore.BlobPath;
import org.elasticsearch.common.blobstore.BlobStore;
import org.elasticsearch.common.blobstore.BlobStoreActionStats;
import org.elasticsearch.common.blobstore.BlobStoreException;
import org.elasticsearch.common.blobstore.DeleteResult;
import org.elasticsearch.common.blobstore.OperationPurpose;
import org.elasticsearch.common.blobstore.OptionalBytesReference;
import org.elasticsearch.common.blobstore.support.BlobContainerUtils;
import org.elasticsearch.common.blobstore.support.BlobMetadata;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.unit.ByteSizeUnit;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.core.Assertions;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.core.SuppressForbidden;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.repositories.RepositoriesMetrics;
import org.elasticsearch.repositories.azure.AzureRepository.Repository;
import org.elasticsearch.repositories.blobstore.ChunkedBlobOutputStream;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.telemetry.metric.LongCounter;
import org.elasticsearch.threadpool.ThreadPool;

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.net.HttpURLConnection;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.URL;
import java.nio.ByteBuffer;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.NoSuchFileException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Spliterator;
import java.util.Spliterators;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

import static org.elasticsearch.core.Strings.format;

public class AzureBlobStore implements BlobStore {
    private static final Logger logger = LogManager.getLogger(AzureBlobStore.class);
    // See https://learn.microsoft.com/en-us/rest/api/storageservices/blob-batch#request-body
    public static final int MAX_ELEMENTS_PER_BATCH = 256;
    private static final long DEFAULT_READ_CHUNK_SIZE = ByteSizeValue.of(32, ByteSizeUnit.MB).getBytes();
    private static final int DEFAULT_UPLOAD_BUFFERS_SIZE = (int) ByteSizeValue.of(64, ByteSizeUnit.KB).getBytes();
    public static final Map<String, AccessTier> ALLOWED_ACCESS_TIERS_BY_LOWER_NAME = Stream.of(
        AccessTier.HOT,
        AccessTier.COOL,
        AccessTier.COLD
    ).collect(Collectors.toUnmodifiableMap(t -> t.toString().toLowerCase(Locale.ENGLISH), t -> t));

    @Nullable // for cluster level object store in MP
    private final ProjectId projectId;
    private final AzureStorageService service;
    private final BigArrays bigArrays;
    private final RepositoryMetadata repositoryMetadata;

    private final String clientName;
    private final String container;
    private final LocationMode locationMode;
    private final ByteSizeValue maxSinglePartUploadSize;
    private final ByteSizeValue multiPartUploadPartSize;
    private final int deletionBatchSize;
    private final int maxConcurrentBatchDeletes;
    private final int multipartUploadMaxConcurrency;
    private final TimeValue copyPollInterval;

    private final RequestMetricsRecorder requestMetricsRecorder;
    private final LongCounter uploadCrc64Failures;
    private final AzureClientProvider.RequestMetricsHandler requestMetricsHandler;

    private final AccessTier dataAccessTier;
    private final AccessTier metadataAccessTier;

    public AzureBlobStore(
        @Nullable ProjectId projectId,
        RepositoryMetadata metadata,
        AzureStorageService service,
        BigArrays bigArrays,
        AzureRepositoriesMetrics repositoriesMetrics,
        String dataAccessTier,
        String metadataAccessTier
    ) {
        this.projectId = projectId;
        this.container = Repository.CONTAINER_SETTING.get(metadata.settings());
        this.clientName = Repository.CLIENT_NAME.get(metadata.settings());
        this.service = service;
        this.bigArrays = bigArrays;
        this.requestMetricsRecorder = new RequestMetricsRecorder(repositoriesMetrics.common());
        this.uploadCrc64Failures = repositoriesMetrics.uploadCrc64FailureCounter();
        this.repositoryMetadata = metadata;
        // locationMode is set per repository, not per client
        this.locationMode = Repository.LOCATION_MODE_SETTING.get(metadata.settings());
        this.maxSinglePartUploadSize = Repository.MAX_SINGLE_PART_UPLOAD_SIZE_SETTING.get(metadata.settings());
        this.multiPartUploadPartSize = Repository.MULTIPART_UPLOAD_PART_SIZE_SETTING.get(metadata.settings());
        this.deletionBatchSize = Repository.DELETION_BATCH_SIZE_SETTING.get(metadata.settings());
        this.maxConcurrentBatchDeletes = Repository.MAX_CONCURRENT_BATCH_DELETES_SETTING.get(metadata.settings());
        this.multipartUploadMaxConcurrency = service.getMultipartUploadMaxConcurrency();
        this.copyPollInterval = Repository.COPY_POLL_INTERVAL.get(metadata.settings());
        this.dataAccessTier = initAccessTier(dataAccessTier);
        this.metadataAccessTier = initAccessTier(metadataAccessTier);

        List<RequestMatcher> requestMatchers = List.of(
            new RequestMatcher(httpRequest -> httpRequest.getHttpMethod() == HttpMethod.HEAD, Operation.GET_BLOB_PROPERTIES),
            new RequestMatcher(
                httpRequest -> httpRequest.getHttpMethod() == HttpMethod.GET && isListRequest(httpRequest) == false,
                Operation.GET_BLOB
            ),
            new RequestMatcher(AzureBlobStore::isListRequest, Operation.LIST_BLOBS),
            new RequestMatcher(AzureBlobStore::isPutBlockRequest, Operation.PUT_BLOCK),
            new RequestMatcher(AzureBlobStore::isPutBlockListRequest, Operation.PUT_BLOCK_LIST),
            new RequestMatcher(
                // https://docs.microsoft.com/en-us/rest/api/storageservices/put-blob#uri-parameters
                // The only URI parameter allowed for put-blob operation is "timeout", but if a sas token is used,
                // it's possible that the URI parameters contain additional parameters unrelated to the upload type.
                httpRequest -> httpRequest.getHttpMethod() == HttpMethod.PUT
                    && isPutBlockRequest(httpRequest) == false
                    && isPutBlockListRequest(httpRequest) == false
                    && isCopyRequest(httpRequest) == false,
                Operation.PUT_BLOB
            ),
            new RequestMatcher(AzureBlobStore::isBlobBatch, Operation.BLOB_BATCH),
            new RequestMatcher(AzureBlobStore::isCopyRequest, Operation.COPY_BLOB)
        );

        this.requestMetricsHandler = (purpose, httpRequest, metrics) -> {
            try {
                URI uri = httpRequest.getUrl().toURI();
                String path = uri.getPath() == null ? "" : uri.getPath();
                assert path.contains(container) : uri.toString();
            } catch (URISyntaxException ignored) {
                return;
            }

            for (RequestMatcher requestMatcher : requestMatchers) {
                if (requestMatcher.filter.test(httpRequest)) {
                    requestMetricsRecorder.onRequestComplete(requestMatcher.operation, purpose, metrics);
                    return;
                }
            }
        };
    }

    public static AccessTier initAccessTier(String accessTierName) {
        if (Strings.hasText(accessTierName) == false) {
            return null;
        }
        final String stripped = accessTierName.strip();
        final AccessTier accessTier = ALLOWED_ACCESS_TIERS_BY_LOWER_NAME.get(stripped.toLowerCase(Locale.ENGLISH));
        if (accessTier == null) {
            throw new BlobStoreException("`" + stripped + "` is not an allowed Azure Access Tier.");
        }
        return accessTier;
    }

    // visible for testing
    Optional<AccessTier> resolveAccessTier(OperationPurpose purpose) {
        return switch (purpose) {
            case SNAPSHOT_DATA -> Optional.ofNullable(dataAccessTier);
            case SNAPSHOT_METADATA -> Optional.ofNullable(metadataAccessTier);
            case REPOSITORY_ANALYSIS, CLUSTER_STATE, INDICES, TRANSLOG, RESHARDING -> Optional.empty();
        };
    }

    private static boolean isBlobBatch(HttpRequest httpRequest) {
        final URL url = httpRequest.getUrl();
        return httpRequest.getHttpMethod() == HttpMethod.POST && url.getQuery() != null && url.getQuery().contains("comp=batch");
    }

    private static boolean isListRequest(HttpRequest httpRequest) {
        final URL url = httpRequest.getUrl();
        return httpRequest.getHttpMethod() == HttpMethod.GET && url.getQuery() != null && url.getQuery().contains("comp=list");
    }

    // https://docs.microsoft.com/en-us/rest/api/storageservices/put-block
    private static boolean isPutBlockRequest(HttpRequest httpRequest) {
        final URL url = httpRequest.getUrl();
        String queryParams = url.getQuery() == null ? "" : url.getQuery();
        return httpRequest.getHttpMethod() == HttpMethod.PUT && queryParams.contains("comp=block") && queryParams.contains("blockid=");
    }

    // https://docs.microsoft.com/en-us/rest/api/storageservices/put-block-list
    private static boolean isPutBlockListRequest(HttpRequest httpRequest) {
        final URL url = httpRequest.getUrl();
        String queryParams = url.getQuery() == null ? "" : url.getQuery();
        return httpRequest.getHttpMethod() == HttpMethod.PUT && queryParams.contains("comp=blocklist");
    }

    // https://learn.microsoft.com/en-us/rest/api/storageservices/copy-blob
    private static boolean isCopyRequest(HttpRequest httpRequest) {
        return httpRequest.getHttpMethod() == HttpMethod.PUT
            && httpRequest.getHeaders().get(HttpHeaderName.fromString("x-ms-copy-source")) != null;
    }

    public long getReadChunkSize() {
        return DEFAULT_READ_CHUNK_SIZE;
    }

    @Override
    public String toString() {
        return container;
    }

    public AzureStorageService getService() {
        return service;
    }

    /**
     * Gets the configured {@link LocationMode} for the Azure storage requests.
     */
    public LocationMode getLocationMode() {
        return locationMode;
    }

    @Override
    public BlobContainer blobContainer(BlobPath path) {
        return new AzureBlobContainer(path, this);
    }

    @Override
    public void close() {}

    public boolean blobExists(OperationPurpose purpose, String blob) throws IOException {
        try (var client = getAzureBlobServiceClientClient(purpose)) {
            final BlobServiceClient syncClient = client.getSyncClient();

            try {
                final BlobClient azureBlob = syncClient.getBlobContainerClient(container).getBlobClient(blob);
                return azureBlob.exists();
            } catch (Exception e) {
                logger.trace("can not access [{}] in container {{}}: {}", blob, container, e.getMessage());
                throw new IOException("Unable to check if blob " + blob + " exists", e);
            }
        }
    }

    public DeleteResult deleteBlobDirectory(OperationPurpose purpose, String path) throws IOException {
        final AtomicInteger blobsDeleted = new AtomicInteger(0);
        final AtomicLong bytesDeleted = new AtomicLong(0);

        try (var client = getAzureBlobServiceClientClient(purpose)) {
            final BlobContainerAsyncClient blobContainerAsyncClient = client.getAsyncClient().getBlobContainerAsyncClient(container);
            final ListBlobsOptions options = new ListBlobsOptions().setPrefix(path)
                .setDetails(new BlobListDetails().setRetrieveMetadata(true));
            final Flux<String> blobsFlux = blobContainerAsyncClient.listBlobs(options).filter(bi -> bi.isPrefix() == false).map(bi -> {
                bytesDeleted.addAndGet(bi.getProperties().getContentLength());
                blobsDeleted.incrementAndGet();
                return bi.getName();
            });
            deleteListOfBlobs(client, blobsFlux);
        }

        return new DeleteResult(blobsDeleted.get(), bytesDeleted.get());
    }

    void deleteBlobs(OperationPurpose purpose, Iterator<String> blobNames) throws IOException {
        if (blobNames.hasNext() == false) {
            return;
        }
        try (var client = getAzureBlobServiceClientClient(purpose)) {
            deleteListOfBlobs(
                client,
                Flux.fromStream(StreamSupport.stream(Spliterators.spliteratorUnknownSize(blobNames, Spliterator.ORDERED), false))
            );
        }
    }

    private void deleteListOfBlobs(AzureBlobServiceClient azureBlobServiceClient, Flux<String> blobNames) throws IOException {
        // We need to use a container-scoped BlobBatchClient, so the restype=container parameter
        // is sent, and we can support all SAS token types
        // See https://learn.microsoft.com/en-us/rest/api/storageservices/blob-batch?tabs=shared-access-signatures#authorization
        final BlobBatchAsyncClient batchAsyncClient = new BlobBatchClientBuilder(
            azureBlobServiceClient.getAsyncClient().getBlobContainerAsyncClient(container)
        ).buildAsyncClient();
        final List<Throwable> errors;
        final AtomicInteger errorsCollected = new AtomicInteger(0);
        try {
            errors = blobNames.buffer(deletionBatchSize).flatMap(blobs -> {
                final BlobBatch blobBatch = batchAsyncClient.getBlobBatch();
                blobs.forEach(blob -> blobBatch.deleteBlob(container, blob));
                return batchAsyncClient.submitBatch(blobBatch).then(Mono.<Throwable>empty()).onErrorResume(t -> {
                    // Ignore errors that are just 404s, send other errors downstream as values
                    if (AzureBlobStore.isIgnorableBatchDeleteException(t)) {
                        return Mono.empty();
                    } else {
                        // Propagate the first 10 errors only
                        if (errorsCollected.getAndIncrement() < 10) {
                            return Mono.just(t);
                        } else {
                            return Mono.empty();
                        }
                    }
                });
            }, maxConcurrentBatchDeletes).collectList().block();
        } catch (Exception e) {
            throw new IOException("Error deleting batches", e);
        }
        if (errors.isEmpty() == false) {
            final int totalErrorCount = errorsCollected.get();
            final String errorMessage = totalErrorCount > errors.size()
                ? "Some errors occurred deleting batches, the first "
                    + errors.size()
                    + " are included as suppressed, but the total count was "
                    + totalErrorCount
                : "Some errors occurred deleting batches, all errors included as suppressed";
            final IOException ex = new IOException(errorMessage);
            errors.forEach(ex::addSuppressed);
            throw ex;
        }
    }

    /**
     * We can ignore {@link BlobBatchStorageException}s when they are just telling us some of the files were not found
     *
     * @param exception An exception throw by batch delete
     * @return true if it is safe to ignore, false otherwise
     */
    private static boolean isIgnorableBatchDeleteException(Throwable exception) {
        if (exception instanceof BlobBatchStorageException bbse) {
            final Iterable<BlobStorageException> batchExceptions = bbse.getBatchExceptions();
            for (BlobStorageException bse : batchExceptions) {
                // If any requests failed with something other than a BLOB_NOT_FOUND, it is not ignorable
                if (BlobErrorCode.BLOB_NOT_FOUND.equals(bse.getErrorCode()) == false) {
                    return false;
                }
            }
            return true;
        }
        return false;
    }

    int getMaxReadRetries() {
        return service.getMaxReadRetries(projectId, clientName);
    }

    /**
     * Get an {@link InputStream} for reading the specified blob. The returned input stream will not retry on a read failure,
     * to get an input stream that implements retries use {@link AzureBlobContainer#readBlob(OperationPurpose, String, long, long)}
     */
    AzureInputStream getInputStream(
        OperationPurpose purpose,
        String blob,
        long position,
        final @Nullable Long length,
        @Nullable String eTag
    ) {
        logger.trace(() -> format("reading container [%s], blob [%s]", container, blob));
        final AzureBlobServiceClient azureBlobServiceClient = getAzureBlobServiceClientClient(purpose);
        // we release the reference if we fail to create the AzureInputStream, so that we don't leak the connection provider
        Releasable toRelease = azureBlobServiceClient;

        try {
            final BlobServiceClient syncClient = azureBlobServiceClient.getSyncClient();
            final BlobServiceAsyncClient asyncClient = azureBlobServiceClient.getAsyncClient();

            final BlobContainerClient blobContainerClient = syncClient.getBlobContainerClient(container);
            final BlobClient blobClient = blobContainerClient.getBlobClient(blob);
            final long totalSize;
            if (length == null) {
                totalSize = blobClient.getProperties().getBlobSize();
            } else {
                totalSize = position + length;
            }
            BlobAsyncClient blobAsyncClient = asyncClient.getBlobContainerAsyncClient(container).getBlobAsyncClient(blob);
            var stream = new AzureInputStream(
                blobAsyncClient,
                position,
                length == null ? totalSize : length,
                totalSize,
                azureBlobServiceClient.getAllocator(),
                eTag,
                azureBlobServiceClient
            );
            toRelease = null;
            return stream;
        } finally {
            Releasables.close(toRelease);
        }

    }

    public Map<String, BlobMetadata> listBlobsByPrefix(OperationPurpose purpose, String keyPath, String prefix) throws IOException {
        final var blobsBuilder = new HashMap<String, BlobMetadata>();
        logger.trace(() -> format("listing container [%s], keyPath [%s], prefix [%s]", container, keyPath, prefix));

        try (var client = getAzureBlobServiceClientClient(purpose)) {
            final BlobServiceClient syncClient = client.getSyncClient();
            final BlobContainerClient containerClient = syncClient.getBlobContainerClient(container);
            final BlobListDetails details = new BlobListDetails().setRetrieveMetadata(true);
            final ListBlobsOptions listBlobsOptions = new ListBlobsOptions().setPrefix(keyPath + (prefix == null ? "" : prefix))
                .setDetails(details);

            for (final BlobItem blobItem : containerClient.listBlobsByHierarchy("/", listBlobsOptions, null)) {
                BlobItemProperties properties = blobItem.getProperties();
                if (blobItem.isPrefix()) {
                    continue;
                }
                String blobName = blobItem.getName().substring(keyPath.length());

                blobsBuilder.put(blobName, new BlobMetadata(blobName, properties.getContentLength()));
            }
        } catch (Exception e) {
            throw new IOException("Unable to list blobs by prefix [" + prefix + "] for path " + keyPath, e);
        }
        return Map.copyOf(blobsBuilder);
    }

    public Map<String, BlobContainer> children(OperationPurpose purpose, BlobPath path) throws IOException {
        final var childrenBuilder = new HashMap<String, BlobContainer>();
        final String keyPath = path.buildAsString();

        try (var client = getAzureBlobServiceClientClient(purpose)) {
            final BlobServiceClient syncClient = client.getSyncClient();
            BlobContainerClient blobContainer = syncClient.getBlobContainerClient(container);
            final ListBlobsOptions listBlobsOptions = new ListBlobsOptions();
            listBlobsOptions.setPrefix(keyPath).setDetails(new BlobListDetails().setRetrieveMetadata(true));
            for (final BlobItem blobItem : blobContainer.listBlobsByHierarchy("/", listBlobsOptions, null)) {
                Boolean isPrefix = blobItem.isPrefix();
                if (isPrefix != null && isPrefix) {
                    String directoryName = blobItem.getName();
                    directoryName = directoryName.substring(keyPath.length());
                    if (directoryName.isEmpty()) {
                        continue;
                    }
                    // Remove trailing slash
                    directoryName = directoryName.substring(0, directoryName.length() - 1);
                    childrenBuilder.put(directoryName, new AzureBlobContainer(BlobPath.EMPTY.add(blobItem.getName()), this));
                }
            }
        } catch (Exception e) {
            throw new IOException("Unable to provide children blob containers for " + path, e);
        }

        return Collections.unmodifiableMap(childrenBuilder);
    }

    public void writeBlob(OperationPurpose purpose, String blobName, BytesReference bytes, boolean failIfAlreadyExists) throws IOException {
        executeSingleUpload(purpose, blobName, inMemoryBody(bytes), failIfAlreadyExists);
    }

    public void writeBlob(
        OperationPurpose purpose,
        String blobName,
        boolean failIfAlreadyExists,
        CheckedConsumer<OutputStream, IOException> writer
    ) throws IOException {
        try (var client = getAzureBlobServiceClientClient(purpose)) {
            final BlockBlobAsyncClient blockBlobAsyncClient = client.getAsyncClient()
                .getBlobContainerAsyncClient(container)
                .getBlobAsyncClient(blobName)
                .getBlockBlobAsyncClient();
            try (ChunkedBlobOutputStream<String> out = new ChunkedBlobOutputStream<>(bigArrays, getUploadBlockSize()) {

                @Override
                protected void flushBuffer() throws IOException {
                    if (buffer.size() == 0) {
                        return;
                    }
                    final String blockId = makeMultipartBlockId();
                    blockAndUnwrap(stageBlockChecked(purpose, blockBlobAsyncClient, blobName, blockId, inMemoryBody(buffer.bytes())));
                    finishPart(blockId);
                }

                @Override
                protected void onCompletion() throws IOException {
                    if (flushedBytes == 0L) {
                        writeBlob(purpose, blobName, buffer.bytes(), failIfAlreadyExists);
                    } else {
                        flushBuffer();
                        final var commitOptions = new BlockBlobCommitBlockListOptions(parts);
                        if (failIfAlreadyExists) {
                            commitOptions.setRequestConditions(new BlobRequestConditions().setIfNoneMatch("*"));
                        }
                        resolveAccessTier(purpose).ifPresent(commitOptions::setTier);
                        blockBlobAsyncClient.commitBlockListWithResponse(commitOptions).block();
                    }
                }

                @Override
                protected void onFailure() {
                    // Nothing to do here, already uploaded blocks will be GCed by Azure after a week.
                    // see https://docs.microsoft.com/en-us/rest/api/storageservices/put-block#remarks
                }
            }) {
                writer.accept(out);
                out.markSuccess();
            }
        }
    }

    void writeBlobAtomic(
        final OperationPurpose purpose,
        final String blobName,
        final long blobSize,
        final BlobContainer.BlobMultiPartInputStreamProvider provider,
        final boolean failIfAlreadyExists
    ) throws IOException {
        try {
            if (blobSize == 0L) {
                // Azure does not accept an empty block, and an empty body cannot be corrupted
                executeSingleUpload(purpose, blobName, inMemoryBody(BytesArray.EMPTY), failIfAlreadyExists);
            } else {
                // An atomic write sends its streamed body as blocks. Blocks stay invisible until the block list is committed, so every
                // block is checked before the blob exists. A blob up to the single-part threshold is sent as one block.
                final long partSize = blobSize <= getLargeBlobThresholdInBytes() ? blobSize : getUploadBlockSize();
                final List<MultiPart> multiParts = computeMultiParts(blobSize, partSize);
                logger.debug("{}: uploading blob of size [{}] using [{}] parts", blobName, blobSize, multiParts.size());
                assert blobSize == ((multiParts.size() - 1) * partSize) + multiParts.getLast().blockSize();

                try (var client = getAzureBlobServiceClientClient(purpose)) {
                    final var asyncClient = client.getAsyncClient()
                        .getBlobContainerAsyncClient(container)
                        .getBlobAsyncClient(blobName)
                        .getBlockBlobAsyncClient();

                    Flux.fromIterable(multiParts)
                        .flatMapSequential(
                            multipart -> stageBlock(purpose, asyncClient, blobName, multipart, provider),
                            multipartUploadMaxConcurrency
                        )
                        .collect(Collectors.toList())
                        .flatMap(blockIds -> {
                            logger.debug("{}: all {} parts uploaded, now committing", blobName, multiParts.size());
                            final var commitOptions = new BlockBlobCommitBlockListOptions(
                                multiParts.stream().map(MultiPart::blockId).toList()
                            );
                            if (failIfAlreadyExists) {
                                commitOptions.setRequestConditions(new BlobRequestConditions().setIfNoneMatch("*"));
                            }
                            resolveAccessTier(purpose).ifPresent(commitOptions::setTier);
                            return asyncClient.commitBlockListWithResponse(commitOptions)
                                .doOnSuccess(unused -> logger.debug("{}: all {} parts committed", blobName, multiParts.size()))
                                // Note: non-committed uploaded blocks will be deleted by Azure after a week
                                // (see https://docs.microsoft.com/en-us/rest/api/storageservices/put-block#remarks)
                                .doOnError(
                                    e -> logger.error(() -> format("%s: failed to commit %d parts", blobName, multiParts.size()), e)
                                );
                        })
                        .block();
                }
            }
        } catch (final BlobStorageException e) {
            if (failIfAlreadyExists
                && e.getStatusCode() == HttpURLConnection.HTTP_CONFLICT
                && BlobErrorCode.BLOB_ALREADY_EXISTS.equals(e.getErrorCode())) {
                throw new FileAlreadyExistsException(blobName, null, e.getMessage());
            }
            throw new IOException("Unable to write blob " + blobName, e);
        } catch (Exception e) {
            throw new IOException("Unable to write blob " + blobName, Exceptions.unwrap(e));
        }
    }

    private record MultiPart(int part, String blockId, long blockOffset, long blockSize, boolean isLast) {}

    private static List<MultiPart> computeMultiParts(long totalSize, long partSize) {
        if (partSize <= 0) {
            throw new IllegalArgumentException("Part size must be greater than zero");
        }
        if ((totalSize == 0L) || (totalSize <= partSize)) {
            return List.of(new MultiPart(0, makeMultipartBlockId(), 0L, totalSize, true));
        }

        long remaining = totalSize % partSize;
        int parts = Math.toIntExact(totalSize / partSize) + (0L < remaining ? 1 : 0);
        long lastPartSize = 0L < remaining ? remaining : partSize;

        long blockOffset = 0L;
        var list = new ArrayList<MultiPart>(parts);
        for (int p = 0; p < parts; p++) {
            boolean isLast = (p == parts - 1);
            var multipart = new MultiPart(p, makeMultipartBlockId(), blockOffset, isLast ? lastPartSize : partSize, isLast);
            blockOffset += multipart.blockSize();
            list.add(multipart);
        }
        return List.copyOf(list);
    }

    private Mono<String> stageBlock(
        OperationPurpose purpose,
        BlockBlobAsyncClient asyncClient,
        String blobName,
        MultiPart multiPart,
        BlobContainer.BlobMultiPartInputStreamProvider provider
    ) {
        logger.debug(
            "{}: staging part [{}] of size [{}] from offset [{}]",
            blobName,
            multiPart.part(),
            multiPart.blockSize(),
            multiPart.blockOffset()
        );
        return stageBlockChecked(
            purpose,
            asyncClient,
            blobName,
            multiPart.blockId(),
            providerBody(blobName, provider, multiPart.blockOffset(), multiPart.blockSize(), multiPart.part())
        ).doOnSuccess(
            unused -> logger.debug(() -> format("%s: part [%s] of size [%s] uploaded", blobName, multiPart.part(), multiPart.blockSize()))
        )
            .doOnCancel(
                () -> logger.warn(() -> format("%s: part [%s] of size [%s] cancelled", blobName, multiPart.part(), multiPart.blockSize()))
            )
            .doOnError(
                t -> logger.error(() -> format("%s: part [%s] of size [%s] failed", blobName, multiPart.part(), multiPart.blockSize()), t)
            )
            .map(unused -> multiPart.blockId());
    }

    /**
     * Writes a blob from a stream. A blob up to the single-part threshold goes as one Put Blob, which makes it visible straight away,
     * and we check it right after Azure stores it. If the check fails, the write fails but the blob stays. So a caller that retries with
     * {@code failIfAlreadyExists} must not take a {@link FileAlreadyExistsException} to mean that an earlier attempt succeeded. The same
     * goes for an SDK retry of a Put Blob whose response was lost: the retry finds the blob, whose body was never checked.
     */
    public void writeBlob(OperationPurpose purpose, String blobName, InputStream inputStream, long blobSize, boolean failIfAlreadyExists)
        throws IOException {
        writeStream(purpose, blobName, inputStream, blobSize, failIfAlreadyExists, false);
    }

    /**
     * Like {@link #writeBlob(OperationPurpose, String, InputStream, long, boolean)}, but the blob only appears after all of it has
     * passed the CRC-64 check. This is the same as for
     * {@link #writeBlobAtomic(OperationPurpose, String, long, BlobMultiPartInputStreamProvider, boolean)}.
     */
    public void writeBlobAtomic(
        OperationPurpose purpose,
        String blobName,
        InputStream inputStream,
        long blobSize,
        boolean failIfAlreadyExists
    ) throws IOException {
        writeStream(purpose, blobName, inputStream, blobSize, failIfAlreadyExists, true);
    }

    private void writeStream(
        OperationPurpose purpose,
        String blobName,
        InputStream inputStream,
        long blobSize,
        boolean failIfAlreadyExists,
        boolean atomic
    ) throws IOException {
        assert inputStream.markSupported()
            : "Should not be used with non-mark supporting streams as their retry handling in the SDK is broken";
        logger.trace(() -> format("writeBlob(%s, stream, %s, atomic=%s)", blobName, blobSize, atomic));
        try {
            if (blobSize == 0L) {
                // Azure does not accept an empty block, and an empty body cannot be corrupted
                executeSingleUpload(purpose, blobName, inMemoryBody(BytesArray.EMPTY), failIfAlreadyExists);
            } else if (blobSize > getLargeBlobThresholdInBytes()) {
                executeMultipartUpload(purpose, blobName, inputStream, blobSize, getUploadBlockSize(), failIfAlreadyExists);
            } else if (atomic == false) {
                // nobody uses the blob of a non-atomic write until the write returns, so one Put Blob checked after the fact is enough
                executeSingleUpload(purpose, blobName, markedStreamBody(inputStream, blobSize), failIfAlreadyExists);
            } else {
                // one block with the whole body, checked before the block list makes the blob visible
                executeMultipartUpload(purpose, blobName, inputStream, blobSize, blobSize, failIfAlreadyExists);
            }
        } catch (final BlobStorageException e) {
            if (failIfAlreadyExists
                && e.getStatusCode() == HttpURLConnection.HTTP_CONFLICT
                && BlobErrorCode.BLOB_ALREADY_EXISTS.equals(e.getErrorCode())) {
                throw new FileAlreadyExistsException(blobName, null, e.getMessage());
            }
            throw new IOException("Unable to write blob " + blobName, e);
        } catch (Exception e) {
            throw new IOException("Unable to write blob " + blobName, e);
        }

        logger.trace(() -> format("writeBlob(%s, stream, %s, atomic=%s) - done", blobName, blobSize, atomic));
    }

    /**
     * Uploads {@code body} with a single Put Blob and fails unless Azure stored exactly the bytes we read. For an in-memory body, the
     * CRC-64 goes in the request, so Azure refuses to store anything else. For a streamed body, we only know the CRC-64 after sending,
     * and Put Blob makes the blob visible straight away. So a corrupt streamed body is stored before the check fails the upload.
     * Atomic writes avoid this by sending streamed bodies as blocks.
     */
    @SuppressForbidden(reason = "the Put Blob for blob writes, checked by sendChecked")
    private void executeSingleUpload(OperationPurpose purpose, String blobName, UploadBody body, boolean failIfAlreadyExists)
        throws IOException {
        try (var client = getAzureBlobServiceClientClient(purpose)) {
            final BlobServiceAsyncClient asyncClient = client.getAsyncClient();

            final BlobAsyncClient blobAsyncClient = asyncClient.getBlobContainerAsyncClient(container).getBlobAsyncClient(blobName);
            final BlockBlobAsyncClient blockBlobAsyncClient = blobAsyncClient.getBlockBlobAsyncClient();

            final BlockBlobSimpleUploadOptions options = new BlockBlobSimpleUploadOptions(body.flux(), body.length());
            resolveAccessTier(purpose).ifPresent(options::setTier);
            BlobRequestConditions requestConditions = new BlobRequestConditions();
            if (failIfAlreadyExists) {
                requestConditions.setIfNoneMatch("*");
            }
            options.setRequestConditions(requestConditions);
            blockAndUnwrap(sendChecked(purpose, blobName, "upload", body, blockBlobAsyncClient.uploadWithResponse(options)));
        }
    }

    private void executeMultipartUpload(
        OperationPurpose purpose,
        String blobName,
        InputStream inputStream,
        long blobSize,
        long partSize,
        boolean failIfAlreadyExists
    ) throws IOException {
        try (var client = getAzureBlobServiceClientClient(purpose)) {
            final BlobServiceAsyncClient asyncClient = client.getAsyncClient();
            final BlobAsyncClient blobAsyncClient = asyncClient.getBlobContainerAsyncClient(container).getBlobAsyncClient(blobName);
            final BlockBlobAsyncClient blockBlobAsyncClient = blobAsyncClient.getBlockBlobAsyncClient();

            final Tuple<Long, Long> multiParts = numberOfMultiparts(blobSize, partSize);
            final int nbParts = multiParts.v1().intValue();
            final long lastPartSize = multiParts.v2();
            assert blobSize == (((nbParts - 1) * partSize) + lastPartSize) : "blobSize does not match multipart sizes";

            final List<String> blockIds = new ArrayList<>(nbParts);
            for (int i = 0; i < nbParts; i++) {
                final long length = i < nbParts - 1 ? partSize : lastPartSize;
                final String blockId = makeMultipartBlockId();
                blockAndUnwrap(stageBlockChecked(purpose, blockBlobAsyncClient, blobName, blockId, markedStreamBody(inputStream, length)));
                blockIds.add(blockId);
            }

            final var commitOptions = new BlockBlobCommitBlockListOptions(blockIds);
            if (failIfAlreadyExists) {
                commitOptions.setRequestConditions(new BlobRequestConditions().setIfNoneMatch("*"));
            }
            resolveAccessTier(purpose).ifPresent(commitOptions::setTier);
            blockBlobAsyncClient.commitBlockListWithResponse(commitOptions).block();
        }
    }

    private AzureStorageSettings getStorageSettings() {
        return service.getClientsManager().getClientSettings(projectId, clientName);
    }

    public void copyBlob(OperationPurpose purpose, String sourceBlobName, AzureBlobStore sourceBlobStore, String blobName)
        throws IOException {

        try (var sourceClient = sourceBlobStore.getAzureBlobServiceClientClient(purpose)) {
            final BlobServiceClient sourceSyncClient = sourceClient.getSyncClient();
            final BlobClient sourceBlobSyncClient = sourceSyncClient.getBlobContainerClient(sourceBlobStore.container)
                .getBlobClient(sourceBlobName);
            String sourceUrl = sourceBlobSyncClient.getBlobUrl();
            final AzureStorageSettings sourceStorageSettings = sourceBlobStore.getStorageSettings();
            String sasToken = sourceStorageSettings.getSasToken();
            if (Strings.hasText(sasToken)) {
                sourceUrl += "?" + sasToken;
            } else {
                final AzureStorageSettings.StorageEndpoint storageEndpoint = getStorageSettings().getStorageEndpoint();
                if (sourceStorageSettings.getStorageEndpoint().equals(storageEndpoint) == false) {
                    // learn.microsoft.com/en-us/rest/api/storageservices/copy-blob
                    // As of now we only expect to copy across the same storage account
                    throw new IllegalArgumentException(
                        "Cannot copy blob ["
                            + sourceBlobName
                            + "] to ["
                            + blobName
                            + "] across different Azure storage accounts without an SAS token"
                    );
                }
            }

            try (var client = getAzureBlobServiceClientClient(purpose)) {
                final BlobServiceClient syncClient = client.getSyncClient();
                final BlobClient blobSyncClient = syncClient.getBlobContainerClient(container).getBlobClient(blobName);
                try {
                    final var copyOptions = new BlobBeginCopyOptions(sourceUrl).setPollInterval(
                        Duration.ofMillis(copyPollInterval.millis())
                    );
                    resolveAccessTier(purpose).ifPresent(copyOptions::setTier);
                    PollResponse<BlobCopyInfo> response = blobSyncClient.beginCopy(copyOptions).waitForCompletion();
                    LongRunningOperationStatus status = response.getStatus();
                    if (status != LongRunningOperationStatus.SUCCESSFULLY_COMPLETED) {
                        throw new IOException("Copy from " + sourceBlobName + " to " + blobName + " failed: " + response.getStatus());
                    }
                } catch (BlobStorageException e) {
                    boolean blobNotFound = BlobErrorCode.BLOB_NOT_FOUND.equals(e.getErrorCode());
                    boolean blobNotFoundWithSasToken = Strings.hasText(sasToken)
                        && BlobErrorCode.CANNOT_VERIFY_COPY_SOURCE.equals(e.getErrorCode())
                        && e.getServiceMessage() != null
                        && e.getServiceMessage().contains("<CopySourceErrorCode>BlobNotFound</CopySourceErrorCode>");
                    if (e.getStatusCode() == RestStatus.NOT_FOUND.getStatus() && (blobNotFound || blobNotFoundWithSasToken)) {
                        throw new NoSuchFileException("Copy source [" + sourceBlobName + "] not found: " + e.getMessage());
                    }
                    throw new IOException("Unable to copy object [" + blobName + "] from [" + sourceBlobName + "]", e);
                }
            }
        }
    }

    private static final Base64.Encoder base64Encoder = Base64.getEncoder().withoutPadding();
    private static final Base64.Decoder base64UrlDecoder = Base64.getUrlDecoder();

    private static String makeMultipartBlockId() {
        return base64Encoder.encodeToString(base64UrlDecoder.decode(UUIDs.base64UUID()));
    }

    /**
     * Converts the provided input stream into a Flux of ByteBuffer. To avoid having large amounts of outstanding
     * memory this Flux reads the InputStream into ByteBuffers of {@code chunkSize} size.
     * @param delegate the InputStream to convert
     * @param length the InputStream length
     * @param chunkSize the chunk size in bytes
     * @return a Flux of ByteBuffers
     */
    // package-private for testing
    static Flux<ByteBuffer> convertStreamToByteBuffer(InputStream delegate, long length, int chunkSize) {
        assert delegate.markSupported() : "An InputStream with mark support was expected";
        final AttemptScopedStream stream = new AttemptScopedStream(delegate);
        return Flux.defer(() -> {
            final AtomicLong currentTotalLength = new AtomicLong(0);
            final long attempt;
            try {
                attempt = stream.startAttempt();
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
            // This flux is subscribed by a downstream operator that finally queues the
            // buffers into netty output queue. Sadly we are not able to get a signal once
            // the buffer has been flushed, so we have to allocate those and let the GC to
            // reclaim them (see MonoSendMany). Additionally, that very same operator requests
            // 128 elements (that's hardcoded) once it's subscribed (later on, it requests
            // by 64 elements), that's why we provide 64kb buffers.

            // length is at most max_single_part_upload_size (256 MB by default) or one upload block, and these int casts assume it is
            // under 2 GB
            final int parts = (int) length / chunkSize;
            final long remaining = length % chunkSize;
            // The buffers are produced with a synchronous map rather than concatMap(Mono.fromCallable(...)): the downstream MonoSendMany
            // issues its refill requests from the Netty event loop, which the subscribeOn below hands to another repository_azure thread,
            // and concatMap's inner scalar subscription is not safe against such concurrent demand (it can emit a buffer twice and drop
            // the next one, keeping the body length intact but corrupting the blob).
            return Flux.range(0, remaining == 0 ? parts : parts + 1).map(i -> i * chunkSize).map(pos -> {
                long count = pos + chunkSize > length ? length - pos : chunkSize;
                int numOfBytesRead = 0;
                int offset = 0;
                int len = (int) count;
                final byte[] buffer = new byte[len];
                try {
                    while (numOfBytesRead != -1 && offset < count) {
                        numOfBytesRead = stream.read(attempt, buffer, offset, len);
                        offset += numOfBytesRead;
                        len -= numOfBytesRead;
                        if (numOfBytesRead != -1) {
                            currentTotalLength.addAndGet(numOfBytesRead);
                        }
                    }
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
                if (numOfBytesRead == -1 && currentTotalLength.get() < length) {
                    throw new IllegalStateException(
                        "InputStream provided " + currentTotalLength.get() + " bytes, less than the expected" + length + " bytes"
                    );
                }
                return ByteBuffer.wrap(buffer);
            }).doOnComplete(() -> {
                if (currentTotalLength.get() > length) {
                    throw new IllegalStateException(
                        "Read more data than was requested. Size of data read: "
                            + currentTotalLength.get()
                            + "."
                            + " Size of data requested: "
                            + length
                    );
                }
            });
        }).subscribeOn(Schedulers.boundedElastic()); // We need to subscribe on a different scheduler to avoid blocking the io threads when
                                                     // we read the input stream (i.e. when it's rate limited)
    }

    /**
     * Gives the attempts to upload the same content, each of which starts reading again from the position the stream had when it was
     * wrapped, exclusive access to that one stream. Attempts are numbered as they arrive and only the latest one to have arrived rewinds
     * the stream and reads from it, whatever the order in which the waiting attempts get the lock. Starting an attempt waits for a read
     * that an earlier attempt still has in flight, and the earlier attempts can no longer read once a later one has arrived, so the late
     * read of a cancelled attempt cannot take bytes that belong to its retry. Every access is synchronized, which also provides
     * visibility of the stream state to the different threads that read it.
     */
    // package-private for testing
    static final class AttemptScopedStream {
        private final InputStream delegate;
        private final AtomicLong latestAttempt = new AtomicLong();

        AttemptScopedStream(InputStream delegate) {
            this.delegate = delegate;
            // We need to mark the InputStream as it's possible that we need to retry for the same chunk
            delegate.mark(Integer.MAX_VALUE);
        }

        /**
         * Rewinds the stream and returns the number of the attempt that has to pass to {@link #read} to read from it.
         */
        long startAttempt() throws IOException {
            final long attempt = latestAttempt.incrementAndGet();
            synchronized (this) {
                // an attempt that a later one overtook while it waited must not rewind the stream under that later attempt
                if (attempt == latestAttempt.get()) {
                    delegate.reset();
                }
            }
            return attempt;
        }

        /**
         * Reads from the stream on behalf of {@code attempt}, which fails if a later attempt has arrived.
         */
        synchronized int read(long attempt, byte[] buffer, int offset, int length) throws IOException {
            final long latest = latestAttempt.get();
            if (attempt != latest) {
                throw new IllegalStateException("Attempt [" + attempt + "] was superseded by attempt [" + latest + "]");
            }
            return delegate.read(buffer, offset, length);
        }
    }

    private static final HttpHeaderName X_MS_CONTENT_CRC64 = HttpHeaderName.fromString("x-ms-content-crc64");
    private static final BlobErrorCode CRC64_MISMATCH = BlobErrorCode.fromString("Crc64Mismatch");

    /**
     * The body of one Put Block or Put Blob request.
     *
     * @param flux             the buffers the SDK sends, subscribed again for every attempt
     * @param length           the number of bytes in the body
     * @param crcBeforeSending the CRC-64 of the body in Azure's base64 form, if we know it before sending (for bytes already in memory),
     *                         so it can go in the request; {@code null} for a body that is streamed as it is read
     * @param crcOfRead        the CRC-64 of the bytes the latest attempt read into the body. It fails if that attempt did not read
     *                         exactly {@code length} bytes.
     */
    record UploadBody(
        Flux<ByteBuffer> flux,
        long length,
        @Nullable String crcBeforeSending,
        CheckedSupplier<Long, IOException> crcOfRead
    ) {}

    private static UploadBody inMemoryBody(BytesReference bytes) {
        final long crc = Crc64.of(bytes);
        return new UploadBody(Flux.fromArray(BytesReference.toByteBuffers(bytes)), bytes.length(), Crc64.toBase64(crc), () -> crc);
    }

    /**
     * A body read from a stream that {@code provider} opens again for every attempt, including the Azure SDK's retries. Each attempt
     * computes the CRC-64 of its own stream. We check the latest one, because that is the attempt Azure answers.
     */
    // package-private for testing
    static UploadBody providerBody(
        String blobName,
        BlobContainer.BlobMultiPartInputStreamProvider provider,
        long offset,
        long length,
        int part
    ) {
        final AtomicReference<Crc64InputStream> latestStream = new AtomicReference<>();
        final Flux<ByteBuffer> flux = toFlux(() -> {
            final Crc64InputStream stream = new Crc64InputStream(provider.apply(offset, length), length);
            latestStream.set(stream);
            return wrapInputStream(blobName, stream, part);
        }, length, DEFAULT_UPLOAD_BUFFERS_SIZE);
        return new UploadBody(flux, length, null, () -> {
            final Crc64InputStream stream = latestStream.get();
            if (stream == null) {
                throw new IOException("upload did not open its stream");
            }
            return stream.finish();
        });
    }

    /**
     * A body read from the current position of a stream, which every attempt resets to its mark. All attempts share one stream, and
     * the CRC-64 starts again with each reset.
     */
    // package-private for testing
    static UploadBody markedStreamBody(InputStream delegate, long length) {
        assert delegate.markSupported() : "An InputStream with mark support was expected";
        final Crc64InputStream stream = new Crc64InputStream(delegate, length);
        return new UploadBody(convertStreamToByteBuffer(stream, length, DEFAULT_UPLOAD_BUFFERS_SIZE), length, null, stream::finish);
    }

    /**
     * Stages one block and fails unless Azure stored exactly the bytes we read. Every block of every upload goes through here, so a
     * block list is only committed after each of its blocks has been checked.
     */
    // package-private for testing
    @SuppressForbidden(reason = "the one Put Block, checked by sendChecked")
    Mono<Void> stageBlockChecked(OperationPurpose purpose, BlockBlobAsyncClient client, String blobName, String blockId, UploadBody body) {
        return sendChecked(
            purpose,
            blobName,
            "block [" + blockId + "]",
            body,
            client.stageBlockWithResponse(blockId, body.flux(), body.length(), null, null)
        ).then();
    }

    /**
     * Sends {@code request}, which uploads {@code body}, and fails unless Azure stored exactly the bytes we read. A body already in
     * memory carries its CRC-64 in the request, so Azure refuses to store anything else. For every body, Azure must also return the
     * CRC-64 it computed, and it must match ours.
     */
    // package-private for testing
    <T extends Response<?>> Mono<T> sendChecked(OperationPurpose purpose, String blobName, String what, UploadBody body, Mono<T> request) {
        final Mono<T> sent = body.crcBeforeSending() == null
            ? request
            // only for this request: the policy adds these headers to every request that uses this context
            : request.contextWrite(
                context -> context.put(
                    AddHeadersFromContextPolicy.AZURE_REQUEST_HTTP_HEADERS_KEY,
                    new HttpHeaders().set(X_MS_CONTENT_CRC64, body.crcBeforeSending())
                )
            )
                .onErrorMap(
                    e -> e instanceof BlobStorageException bse && CRC64_MISMATCH.equals(bse.getErrorCode()),
                    e -> uploadCheckFailed(
                        purpose,
                        blobName,
                        what,
                        "rejected",
                        "Azure rejected our CRC-64 [" + body.crcBeforeSending() + "]",
                        e
                    )
                );
        return sent.handle((response, sink) -> {
            try {
                checkCrc(purpose, blobName, what, body, response);
                sink.next(response);
            } catch (IOException e) {
                sink.error(e);
            }
        });
    }

    private void checkCrc(OperationPurpose purpose, String blobName, String what, UploadBody body, Response<?> response)
        throws IOException {
        final String azureCrc = response.getHeaders().getValue(X_MS_CONTENT_CRC64);
        final String ourCrc;
        try {
            ourCrc = Crc64.toBase64(body.crcOfRead().get());
        } catch (IOException e) {
            throw uploadCheckFailed(purpose, blobName, what, "read", e.getMessage(), e);
        }
        if (azureCrc == null) {
            throw uploadCheckFailed(
                purpose,
                blobName,
                what,
                "missing",
                format("we read bytes with CRC-64 [%s] but Azure returned no CRC-64", ourCrc),
                null
            );
        }
        if (ourCrc.equals(azureCrc) == false) {
            throw uploadCheckFailed(
                purpose,
                blobName,
                what,
                "mismatch",
                format("we read bytes with CRC-64 [%s] but Azure stored [%s]", ourCrc, azureCrc),
                null
            );
        }
    }

    /**
     * Returns the exception for an upload where Azure did not store exactly the bytes we read. It also logs a warning on purpose, even
     * though the caller may log the failure again, so that every CRC-64 failure can be found in the logs with the same message. And it
     * counts the failure, because a retry by the caller may hide it otherwise.
     */
    private IOException uploadCheckFailed(
        OperationPurpose purpose,
        String blobName,
        String what,
        String reason,
        String detail,
        @Nullable Throwable cause
    ) {
        final String message = format("%s of blob [%s] failed its CRC-64 check: %s", what, blobName, detail);
        logger.warn("{}", message);
        uploadCrc64Failures.incrementBy(
            1,
            Map.of(
                AzureRepositoriesMetrics.CRC64_FAILURE_REASON,
                reason,
                AzureRepositoriesMetrics.REPOSITORY_NAME,
                repositoryMetadata.name(),
                AzureRepositoriesMetrics.PURPOSE,
                purpose.getKey()
            )
        );
        return new IOException(message, cause);
    }

    /** Blocks on {@code mono}. If it fails with an {@link IOException}, rethrows it as it is, not wrapped by Reactor. */
    private static <T> T blockAndUnwrap(Mono<T> mono) throws IOException {
        try {
            return mono.block();
        } catch (RuntimeException e) {
            if (Exceptions.unwrap(e) instanceof IOException ioException) {
                throw ioException;
            }
            throw e;
        }
    }

    /**
     * Wraps an {@link InputStream} to assert that it is read only by a single thread at a time and to add log traces.
     */
    private static InputStream wrapInputStream(final String blobName, final InputStream delegate, final int part) {
        return new FilterInputStream(delegate) {

            private final AtomicReference<Thread> currentThread = Assertions.ENABLED ? new AtomicReference<>() : null;
            private final boolean isTraceEnabled = logger.isTraceEnabled();

            @Override
            public int read(byte[] b, int off, int len) throws IOException {
                assert assertThread(null, Thread.currentThread());
                assert ThreadPool.assertCurrentThreadPool(AzureRepositoryPlugin.REPOSITORY_THREAD_POOL_NAME);
                try {
                    var result = super.read(b, off, len);
                    if (isTraceEnabled) {
                        logger.trace("{} reads {} bytes from {} part {}", Thread.currentThread(), result, blobName, part);
                    }
                    return result;
                } finally {
                    assert assertThread(Thread.currentThread(), null);
                }
            }

            @Override
            public int read() throws IOException {
                assert assertThread(null, Thread.currentThread());
                assert ThreadPool.assertCurrentThreadPool(AzureRepositoryPlugin.REPOSITORY_THREAD_POOL_NAME);
                try {
                    var result = super.read();
                    if (isTraceEnabled) {
                        logger.trace("{} reads {} byte from {} part {}", Thread.currentThread(), result, blobName, part);
                    }
                    return result;
                } finally {
                    assert assertThread(Thread.currentThread(), null);
                }
            }

            private boolean assertThread(Thread current, Thread updated) {
                final Thread witness = currentThread.compareAndExchange(current, updated);
                assert witness == current
                    : "Unable to set current thread to ["
                        + updated
                        + "]: expected thread ["
                        + current
                        + "] to be the thread currently accessing the input stream for reading, but thread "
                        + witness
                        + " is already reading "
                        + blobName
                        + " part "
                        + part;
                return true;
            }
        };
    }

    /**
     * Converts a stream from {@code openStream} into a Flux of ByteBuffer. {@link Flux#using} opens a
     * fresh stream on each subscribe (including Azure SDK retries) and closes it on terminate.
     * Does not mark or reset the stream. Also checks that the stream provided the expected number of bytes.
     *
     * @param openStream        opens an independent {@link InputStream} for this subscription
     * @param length            the expected length in bytes of the input stream
     * @param byteBufferSize    the size of the ByteBuffers to be created
     */
    // package-private for testing
    static Flux<ByteBuffer> toFlux(Callable<InputStream> openStream, long length, final int byteBufferSize) {
        // Flux.using creates the stream per subscriber so retries resubscribe with a new InputStream.
        // subscribeOn a different scheduler to avoid blocking the network io threads when reading bytes from disk
        return Flux.using(openStream, stream -> {
            // the number of bytes read is updated in a thread pool (repository_azure) and later compared to the expected length in another
            // thread pool (azure_event_loop), so we need this to be atomic.
            final var bytesRead = new AtomicLong(0L);

            final int parts = Math.toIntExact(length / byteBufferSize);
            final long remaining = length % byteBufferSize;

            // This flux is subscribed by a downstream subscriber (reactor.netty.channel.MonoSendMany) that queues the buffers into netty
            // output queue. Sadly we are not able to get a signal once the buffer has been flushed, so we have to allocate those and let
            // the GC to reclaim them. Additionally, the MonoSendMany subscriber requests 128 elements from the flux when it subscribes to
            // it. This 128 value is hardcoded in reactor.netty.channel.MonoSend.MAX_SIZE). After 128 byte buffers have been published by
            // the flux, the MonoSendMany subscriber requests 64 more byte buffers (see reactor.netty.channel.MonoSend.REFILL_SIZE) and so
            // on.
            //
            // So this flux instantiates 128 ByteBuffer objects of DEFAULT_UPLOAD_BUFFERS_SIZE bytes in heap every time the NettyOutbound in
            // the Azure's Netty event loop requests byte buffers to write to the network channel. That represents 128 * 64kb = 8 mb per
            // flux which is aligned with BlobAsyncClient.BLOB_DEFAULT_HTBB_UPLOAD_BLOCK_SIZE. The creation of the ByteBuffer objects are
            // forked to the repository_azure thread pool, which has a maximum of 15 threads (most of the time, can be less than that for
            // nodes with less than 750mb heap). It means that max. 15 * 8 = 120mb bytes are allocated on heap at a time here (omitting the
            // ones already created and pending garbage collection).
            //
            // The buffers are produced with a synchronous map rather than concatMap(Mono.fromCallable(...)): MonoSendMany issues its refill
            // requests from the Netty event loop, which the subscribeOn below hands to another repository_azure thread, and concatMap's
            // inner scalar subscription is not safe against such concurrent demand (it can emit a buffer twice and drop the next one,
            // keeping the body length intact but corrupting the blob). See AzureBlobStoreToFluxTests.
            return Flux.range(0, remaining == 0 ? parts : parts + 1).map(i -> i * byteBufferSize).map(pos -> {
                long count = pos + byteBufferSize > length ? length - pos : byteBufferSize;
                int numOfBytesRead = 0;
                int offset = 0;
                int len = (int) count;
                final byte[] buffer = new byte[len];
                try {
                    while (numOfBytesRead != -1 && offset < count) {
                        numOfBytesRead = stream.read(buffer, offset, len);
                        offset += numOfBytesRead;
                        len -= numOfBytesRead;
                        if (numOfBytesRead != -1) {
                            bytesRead.addAndGet(numOfBytesRead);
                        }
                    }
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
                if (numOfBytesRead == -1 && bytesRead.get() < length) {
                    throw new IllegalStateException(
                        format("Input stream [%s] emitted %d bytes, less than the expected %d bytes.", stream, bytesRead.get(), length)
                    );
                }
                return ByteBuffer.wrap(buffer);
            }).doOnComplete(() -> {
                if (bytesRead.get() > length) {
                    throw new IllegalStateException(
                        format("Input stream [%s] emitted %d bytes, more than the expected %d bytes.", stream, bytesRead.get(), length)
                    );
                }
            });
        }, IOUtils::closeWhileHandlingException).subscribeOn(Schedulers.boundedElastic());
    }

    /**
     * Returns the number parts of size of {@code partSize} needed to reach {@code totalSize},
     * along with the size of the last (or unique) part.
     *
     * @param totalSize the total size
     * @param partSize  the part size
     * @return a {@link Tuple} containing the number of parts to fill {@code totalSize} and
     * the size of the last part
     */
    static Tuple<Long, Long> numberOfMultiparts(final long totalSize, final long partSize) {
        if (partSize <= 0) {
            throw new IllegalArgumentException("Part size must be greater than zero");
        }

        if ((totalSize == 0L) || (totalSize <= partSize)) {
            return Tuple.tuple(1L, totalSize);
        }

        final long parts = totalSize / partSize;
        final long remaining = totalSize % partSize;

        if (remaining == 0) {
            return Tuple.tuple(parts, partSize);
        } else {
            return Tuple.tuple(parts + 1, remaining);
        }
    }

    long getLargeBlobThresholdInBytes() {
        return maxSinglePartUploadSize.getBytes();
    }

    long getUploadBlockSize() {
        return multiPartUploadPartSize.getBytes();
    }

    // package-private for testing
    AzureBlobServiceClient getAzureBlobServiceClientClient(OperationPurpose purpose) {
        return service.client(projectId, clientName, locationMode, purpose, requestMetricsHandler);
    }

    @Override
    public Map<String, BlobStoreActionStats> stats() {
        return requestMetricsRecorder.statsMap(service.isStateless());
    }

    // visible for testing
    enum Operation {
        GET_BLOB("GetBlob"),
        LIST_BLOBS("ListBlobs"),
        GET_BLOB_PROPERTIES("GetBlobProperties"),
        PUT_BLOB("PutBlob"),
        PUT_BLOCK("PutBlock"),
        PUT_BLOCK_LIST("PutBlockList"),
        BLOB_BATCH("BlobBatch"),
        COPY_BLOB("CopyBlob");

        private final String key;

        public String getKey() {
            return key;
        }

        Operation(String key) {
            this.key = key;
        }

        public static Operation fromKey(String key) {
            for (Operation operation : Operation.values()) {
                if (operation.key.equals(key)) {
                    return operation;
                }
            }
            throw new IllegalArgumentException("No matching key: " + key);
        }
    }

    // visible for testing
    record StatsKey(Operation operation, OperationPurpose purpose) {
        @Override
        public String toString() {
            return purpose.getKey() + "_" + operation.getKey();
        }
    }

    // visible for testing
    record StatsCounter(LongAdder operations, LongAdder requests) {
        StatsCounter() {
            this(new LongAdder(), new LongAdder());
        }

        BlobStoreActionStats getEndpointStats() {
            return new BlobStoreActionStats(operations.sum(), requests.sum());
        }
    }

    // visible for testing
    class RequestMetricsRecorder {
        private final RepositoriesMetrics repositoriesMetrics;
        final Map<StatsKey, StatsCounter> statsCounters = new ConcurrentHashMap<>();
        final Map<StatsKey, Map<String, Object>> opsAttributes = new ConcurrentHashMap<>();

        RequestMetricsRecorder(RepositoriesMetrics repositoriesMetrics) {
            this.repositoriesMetrics = repositoriesMetrics;
        }

        Map<String, BlobStoreActionStats> statsMap(boolean stateless) {
            if (stateless) {
                return statsCounters.entrySet()
                    .stream()
                    .collect(Collectors.toUnmodifiableMap(e -> e.getKey().toString(), e -> e.getValue().getEndpointStats()));
            } else {
                Map<String, BlobStoreActionStats> normalisedStats = Arrays.stream(Operation.values())
                    .collect(Collectors.toMap(Operation::getKey, o -> BlobStoreActionStats.ZERO));
                statsCounters.forEach(
                    (key, value) -> normalisedStats.compute(
                        key.operation.getKey(),
                        (k, current) -> value.getEndpointStats().add(Objects.requireNonNull(current))
                    )
                );
                return Map.copyOf(normalisedStats);
            }
        }

        public void onRequestComplete(Operation operation, OperationPurpose purpose, AzureClientProvider.RequestMetrics requestMetrics) {
            final StatsKey statsKey = new StatsKey(operation, purpose);
            final StatsCounter counter = statsCounters.computeIfAbsent(statsKey, k -> new StatsCounter());
            final Map<String, Object> attributes = opsAttributes.computeIfAbsent(
                statsKey,
                k -> RepositoriesMetrics.createAttributesMap(repositoryMetadata, purpose, operation.getKey())
            );

            counter.operations.increment();
            counter.requests.add(requestMetrics.getRequestCount());

            logger.trace(
                () -> format(
                    "incrementing stats for [%s], operations+=1, requests+=%d, total # of operations=%d, total # of requests=%d",
                    statsKey,
                    requestMetrics.getRequestCount(),
                    counter.operations.sum(),
                    counter.requests().sum()
                )
            );

            // range not satisfied is not retried, so we count them by checking the final response
            if (requestMetrics.getStatusCode() == RestStatus.REQUESTED_RANGE_NOT_SATISFIED.getStatus()) {
                repositoriesMetrics.requestRangeNotSatisfiedExceptionCounter().incrementBy(1, attributes);
            }

            repositoriesMetrics.operationCounter().incrementBy(1, attributes);
            if (RestStatus.isSuccessful(requestMetrics.getStatusCode()) == false) {
                repositoriesMetrics.unsuccessfulOperationCounter().incrementBy(1, attributes);
            }

            repositoriesMetrics.requestCounter().incrementBy(requestMetrics.getRequestCount(), attributes);
            if (requestMetrics.getErrorCount() > 0) {
                repositoriesMetrics.exceptionCounter().incrementBy(requestMetrics.getErrorCount(), attributes);
                repositoriesMetrics.exceptionHistogram().record(requestMetrics.getErrorCount(), attributes);
            }

            if (requestMetrics.getThrottleCount() > 0) {
                repositoriesMetrics.throttleCounter().incrementBy(requestMetrics.getThrottleCount(), attributes);
                repositoriesMetrics.throttleHistogram().record(requestMetrics.getThrottleCount(), attributes);
            }

            // We use nanosecond precision, so a zero value indicates that no requests were executed
            if (requestMetrics.getTotalRequestTimeNanos() > 0) {
                repositoriesMetrics.httpRequestTimeInMillisHistogram()
                    .record(TimeUnit.NANOSECONDS.toMillis(requestMetrics.getTotalRequestTimeNanos()), attributes);
            }
        }
    }

    public RepositoriesMetrics getRepositoriesMetrics() {
        return requestMetricsRecorder.repositoriesMetrics;
    }

    public RepositoryMetadata getRepositoryMetadata() {
        return repositoryMetadata;
    }

    // visible for testing
    RequestMetricsRecorder getMetricsRecorder() {
        return requestMetricsRecorder;
    }

    static class AzureInputStream extends InputStream {
        private final CancellableRateLimitedFluxIterator<ByteBuf> cancellableRateLimitedFluxIterator;
        private ByteBuf byteBuf;
        private boolean closed;
        private final ByteBufAllocator allocator;
        private final String eTag;
        private final AzureBlobServiceClient serviceClient;

        private AzureInputStream(
            final BlobAsyncClient client,
            long rangeOffset,
            long rangeLength,
            long contentLength,
            ByteBufAllocator allocator,
            @Nullable String ifMatchETag,
            final AzureBlobServiceClient serviceClient
        ) {
            rangeLength = Math.min(rangeLength, contentLength - rangeOffset);
            final BlobRange range = new BlobRange(rangeOffset, rangeLength);
            final DownloadRetryOptions downloadRetryOptions = new DownloadRetryOptions().setMaxRetryRequests(0);
            final BlobRequestConditions requestConditions = new BlobRequestConditions().setIfMatch(ifMatchETag);
            final AtomicReference<String> eTagRef = new AtomicReference<>();
            Flux<ByteBuf> byteBufFlux = client.downloadWithResponse(range, downloadRetryOptions, requestConditions, false)
                .flux()
                .concatMap(response -> {
                    if (eTagRef.compareAndSet(null, response.getDeserializedHeaders().getETag()) == false) {
                        assert eTagRef.get().equals(response.getDeserializedHeaders().getETag()) : "Got multiple, differing ETags?!";
                    }
                    return response.getValue();
                }) // it's important to use concatMap, since flatMap doesn't provide ordering
                   // guarantees and that's not fun to debug :(
                .filter(Objects::nonNull)
                .map(this::copyBuffer); // Sadly we have to copy the buffers since the memory is released after the flux execution
                                        // ends and we need that the byte buffer outlives that lifecycle. Since the SDK provides an
                                        // ByteBuffer instead of a ByteBuf we cannot just increase the ref count and release the
                                        // memory later on.
            this.allocator = allocator;

            // On the transport layer we read the recv buffer in 64kb chunks, but later on those buffers are
            // split into 8kb chunks (see HttpObjectDecoder), so we request upstream the equivalent to 64kb. (i.e. 8 elements per batch *
            // 8kb)
            this.cancellableRateLimitedFluxIterator = new CancellableRateLimitedFluxIterator<>(8, ReferenceCountUtil::safeRelease);
            // Read eagerly the first chunk so we can throw early if the
            // blob doesn't exist
            byteBufFlux.subscribe(cancellableRateLimitedFluxIterator);
            getNextByteBuf();
            assert eTagRef.get() != null : "eTag should have been set";
            assert ifMatchETag == null || eTagRef.get().equals(ifMatchETag)
                : "eTag mismatch; requested=" + ifMatchETag + " received=" + eTagRef.get();
            this.eTag = eTagRef.get();
            this.serviceClient = serviceClient;
        }

        private ByteBuf copyBuffer(ByteBuffer buffer) {
            ByteBuf byteBuffer = allocator.heapBuffer(buffer.remaining(), buffer.remaining());
            byteBuffer.writeBytes(buffer);
            return byteBuffer;
        }

        @Override
        public int read() throws IOException {
            byte[] b = new byte[1];
            var bytesRead = read(b, 0, 1);

            if (bytesRead > 1) {
                throw new IOException("Stream returned more data than requested");
            }

            if (bytesRead == 1) {
                return b[0] & 0xFF;
            } else if (bytesRead == 0) {
                throw new IOException("Stream returned unexpected number of bytes");
            } else {
                return -1;
            }
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            if (off < 0 || len < 0 || len > b.length - off) {
                throw new IndexOutOfBoundsException();
            }

            ByteBuf buffer = getNextByteBuf();
            if (buffer == null || buffer.readableBytes() == 0) {
                releaseByteBuf(buffer);
                return -1;
            }

            int totalBytesRead = 0;
            while (buffer != null && totalBytesRead < len) {
                int toRead = Math.min(len - totalBytesRead, buffer.readableBytes());
                buffer.readBytes(b, off + totalBytesRead, toRead);
                totalBytesRead += toRead;
                if (buffer.readableBytes() == 0) {
                    releaseByteBuf(buffer);
                    buffer = getNextByteBuf();
                }
            }

            return totalBytesRead;
        }

        @Override
        public void close() {
            if (closed == false) {
                cancellableRateLimitedFluxIterator.cancel();
                closed = true;
                releaseByteBuf(byteBuf);
                serviceClient.close();
            }
        }

        public String getETag() {
            return eTag;
        }

        private void releaseByteBuf(ByteBuf buf) {
            ReferenceCountUtil.safeRelease(buf);
            this.byteBuf = null;
        }

        @Nullable
        private ByteBuf getNextByteBuf() {
            if (byteBuf == null && cancellableRateLimitedFluxIterator.hasNext() == false) {
                return null;
            }

            if (byteBuf != null) {
                return byteBuf;
            }

            byteBuf = cancellableRateLimitedFluxIterator.next();
            return byteBuf;
        }
    }

    private record RequestMatcher(Predicate<HttpRequest> filter, Operation operation) {}

    OptionalBytesReference getRegister(OperationPurpose purpose, String blobPath, String containerPath, String blobKey) {
        try (var client = getAzureBlobServiceClientClient(purpose)) {
            return OptionalBytesReference.of(
                downloadRegisterBlob(
                    containerPath,
                    blobKey,
                    client.getSyncClient().getBlobContainerClient(container).getBlobClient(blobPath),
                    null
                )
            );
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } catch (Exception e) {
            if (Throwables.getRootCause(e) instanceof BlobStorageException blobStorageException
                && blobStorageException.getStatusCode() == RestStatus.NOT_FOUND.getStatus()) {
                return OptionalBytesReference.EMPTY;
            }
            throw e;
        }
    }

    OptionalBytesReference compareAndExchangeRegister(
        OperationPurpose purpose,
        String blobPath,
        String containerPath,
        String blobKey,
        BytesReference expected,
        BytesReference updated
    ) {
        BlobContainerUtils.ensureValidRegisterContent(updated);
        try (var client = getAzureBlobServiceClientClient(purpose)) {
            return OptionalBytesReference.of(
                innerCompareAndExchangeRegister(
                    purpose,
                    containerPath,
                    blobKey,
                    client.getSyncClient().getBlobContainerClient(container).getBlobClient(blobPath),
                    expected,
                    updated
                )
            );
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } catch (Exception e) {
            if (Throwables.getRootCause(e) instanceof BlobStorageException blobStorageException) {
                if (blobStorageException.getStatusCode() == RestStatus.PRECONDITION_FAILED.getStatus()
                    || blobStorageException.getStatusCode() == RestStatus.CONFLICT.getStatus()) {
                    return OptionalBytesReference.MISSING;
                }
            }
            throw e;
        }
    }

    private BytesReference innerCompareAndExchangeRegister(
        OperationPurpose purpose,
        String containerPath,
        String blobKey,
        BlobClient blobClient,
        BytesReference expected,
        BytesReference updated
    ) throws IOException {
        if (blobClient.exists()) {
            final var leaseClient = new BlobLeaseClientBuilder().blobClient(blobClient).buildClient();
            final var leaseId = leaseClient.acquireLease(60);
            try {
                final BytesReference currentValue = downloadRegisterBlob(
                    containerPath,
                    blobKey,
                    blobClient,
                    new BlobRequestConditions().setLeaseId(leaseId)
                );
                if (currentValue.equals(expected)) {
                    uploadRegisterBlob(purpose, updated, blobClient, new BlobRequestConditions().setLeaseId(leaseId));
                }
                return currentValue;
            } finally {
                bestEffortRelease(leaseClient);
            }
        } else {
            if (expected.length() == 0) {
                uploadRegisterBlob(purpose, updated, blobClient, new BlobRequestConditions().setIfNoneMatch("*"));
            }
            return BytesArray.EMPTY;
        }
    }

    /**
     * Release the lease, ignoring conflicts due to expiry
     *
     * @see <a href="https://learn.microsoft.com/en-us/rest/api/storageservices/lease-blob?outcomes-of-lease-operations-on-blobs-by-lease-state">Outcomes of lease operations by lease state</a>
     * @param leaseClient The client for the lease
     */
    private static void bestEffortRelease(BlobLeaseClient leaseClient) {
        try {
            leaseClient.releaseLease();
        } catch (BlobStorageException blobStorageException) {
            if (blobStorageException.getStatusCode() == RestStatus.CONFLICT.getStatus()) {
                // This is OK, we tried to release a lease that was expired/re-acquired
                logger.debug(
                    "Ignored conflict on release: errorCode={}, message={}",
                    blobStorageException.getErrorCode(),
                    blobStorageException.getMessage()
                );
            } else {
                throw blobStorageException;
            }
        }
    }

    private static BytesReference downloadRegisterBlob(
        String containerPath,
        String blobKey,
        BlobClient blobClient,
        BlobRequestConditions blobRequestConditions
    ) throws IOException {
        return BlobContainerUtils.getRegisterUsingConsistentRead(
            blobClient.downloadContentWithResponse(new DownloadRetryOptions().setMaxRetryRequests(0), blobRequestConditions, null, null)
                .getValue()
                .toStream(),
            containerPath,
            blobKey
        );
    }

    /**
     * Uploads a register value with its CRC-64 in the request, so Azure refuses to store anything else. A register is much smaller than
     * the SDK's single-upload threshold, so this is one Put Blob, and the header goes on that request only. Like every other upload, it
     * also fails unless Azure returns the same CRC-64, in case the header did not reach Azure.
     */
    @SuppressForbidden(reason = "register values are a few bytes in memory, sent with their CRC-64 so that Azure checks them")
    private void uploadRegisterBlob(
        OperationPurpose purpose,
        BytesReference blobContents,
        BlobClient blobClient,
        BlobRequestConditions requestConditions
    ) throws IOException {
        assert blobContents.length() <= BlobContainerUtils.MAX_REGISTER_CONTENT_LENGTH : blobContents.length();
        final UploadBody body = inMemoryBody(blobContents);
        final String crc = body.crcBeforeSending();
        final Response<?> response;
        try {
            response = blobClient.uploadWithResponse(
                new BlobParallelUploadOptions(BinaryData.fromStream(blobContents.streamInput(), (long) blobContents.length()))
                    .setRequestConditions(requestConditions),
                null,
                new Context(AddHeadersFromContextPolicy.AZURE_REQUEST_HTTP_HEADERS_KEY, new HttpHeaders().set(X_MS_CONTENT_CRC64, crc))
            );
        } catch (BlobStorageException e) {
            if (CRC64_MISMATCH.equals(e.getErrorCode())) {
                throw uploadCheckFailed(
                    purpose,
                    blobClient.getBlobName(),
                    "register",
                    "rejected",
                    "Azure rejected our CRC-64 [" + crc + "]",
                    e
                );
            }
            throw e;
        }
        checkCrc(purpose, blobClient.getBlobName(), "register", body, response);
    }

}
