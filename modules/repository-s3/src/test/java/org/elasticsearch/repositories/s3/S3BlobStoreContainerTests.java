/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.repositories.s3;

import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.http.SdkHttpClient;
import software.amazon.awssdk.metrics.MetricCollection;
import software.amazon.awssdk.metrics.MetricPublisher;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.AbortMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.AbortMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.CompletedPart;
import software.amazon.awssdk.services.s3.model.CopyObjectRequest;
import software.amazon.awssdk.services.s3.model.CopyObjectResponse;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.ObjectCannedACL;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.model.SdkPartType;
import software.amazon.awssdk.services.s3.model.StorageClass;
import software.amazon.awssdk.services.s3.model.UploadPartCopyRequest;
import software.amazon.awssdk.services.s3.model.UploadPartCopyResponse;
import software.amazon.awssdk.services.s3.model.UploadPartRequest;
import software.amazon.awssdk.services.s3.model.UploadPartResponse;

import org.elasticsearch.common.blobstore.BlobContainer;
import org.elasticsearch.common.blobstore.BlobPath;
import org.elasticsearch.common.blobstore.BlobStoreException;
import org.elasticsearch.common.blobstore.OperationPurpose;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeUnit;
import org.elasticsearch.common.util.MockBigArrays;
import org.elasticsearch.common.util.MockPageCacheRecycler;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.indices.breaker.NoneCircuitBreakerService;
import org.elasticsearch.test.ESTestCase;
import org.mockito.ArgumentCaptor;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.EnumSet;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.elasticsearch.repositories.blobstore.BlobStoreTestUtil.randomPurpose;
import static org.elasticsearch.repositories.s3.S3BlobContainer.ConditionalOperation;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class S3BlobStoreContainerTests extends ESTestCase {

    private static final int MAX_MULTIPART_PARTS = S3Repository.MAX_MULTIPART_PARTS.getDefault(Settings.EMPTY);

    public void testExecuteSingleUploadBlobSizeTooLarge() {
        final long blobSize = ByteSizeUnit.GB.toBytes(randomIntBetween(6, 10));
        final S3BlobStore blobStore = mock(S3BlobStore.class);
        final S3BlobContainer blobContainer = new S3BlobContainer(mock(BlobPath.class), blobStore);

        final IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> blobContainer.executeSingleUpload(
                randomPurpose(),
                blobStore,
                randomAlphaOfLengthBetween(1, 10),
                null,
                blobSize,
                randomCondition()
            )
        );
        assertEquals("Upload request size [" + blobSize + "] can't be larger than 5gb", e.getMessage());
    }

    public void testExecuteSingleUploadBlobSizeLargerThanBufferSize() {
        final S3BlobStore blobStore = mock(S3BlobStore.class);
        when(blobStore.bufferSizeInBytes()).thenReturn(ByteSizeUnit.MB.toBytes(1));
        when(blobStore.maxMultipartParts()).thenReturn(MAX_MULTIPART_PARTS);

        final S3BlobContainer blobContainer = new S3BlobContainer(mock(BlobPath.class), blobStore);
        final String blobName = randomAlphaOfLengthBetween(1, 10);

        final IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> blobContainer.executeSingleUpload(
                randomPurpose(),
                blobStore,
                blobName,
                new ByteArrayInputStream(new byte[0]),
                ByteSizeUnit.MB.toBytes(2),
                randomCondition()
            )
        );
        assertEquals("Upload request size [2097152] can't be larger than buffer size", e.getMessage());
    }

    public void testExecuteSingleUpload() throws IOException {
        final String bucketName = randomAlphaOfLengthBetween(1, 10);
        final String blobName = randomAlphaOfLengthBetween(1, 10);

        final BlobPath blobPath = BlobPath.EMPTY;
        if (randomBoolean()) {
            IntStream.of(randomIntBetween(1, 5)).forEach(value -> blobPath.add("path_" + value));
        }

        final int bufferSize = randomIntBetween(1024, 2048);
        final int blobSize = randomIntBetween(0, bufferSize);

        final S3BlobStore blobStore = mock(S3BlobStore.class);
        when(blobStore.bucket()).thenReturn(bucketName);
        when(blobStore.bufferSizeInBytes()).thenReturn((long) bufferSize);
        when(blobStore.maxMultipartParts()).thenReturn(MAX_MULTIPART_PARTS);
        when(blobStore.supportsConditionalWrites()).thenReturn(true);

        final S3BlobContainer blobContainer = new S3BlobContainer(blobPath, blobStore);

        final boolean serverSideEncryption = randomBoolean();
        when(blobStore.serverSideEncryption()).thenReturn(serverSideEncryption);

        final StorageClass storageClass = randomFrom(StorageClass.values());
        when(blobStore.resolveStorageClass(any(OperationPurpose.class))).thenReturn(storageClass);

        final ObjectCannedACL cannedAccessControlList = randomBoolean() ? randomFrom(ObjectCannedACL.values()) : null;
        if (cannedAccessControlList != null) {
            when(blobStore.getCannedACL()).thenReturn(cannedAccessControlList);
        }

        final ConditionalOperation conditionalOperation = randomCondition();

        final S3Client client = configureMockClient(blobStore);

        final ArgumentCaptor<PutObjectRequest> requestCaptor = ArgumentCaptor.forClass(PutObjectRequest.class);
        final ArgumentCaptor<RequestBody> bodyCaptor = ArgumentCaptor.forClass(RequestBody.class);

        when(client.putObject(requestCaptor.capture(), bodyCaptor.capture())).thenReturn(PutObjectResponse.builder().build());

        final ByteArrayInputStream inputStream = new ByteArrayInputStream(new byte[blobSize]);
        blobContainer.executeSingleUpload(randomPurpose(), blobStore, blobName, inputStream, blobSize, conditionalOperation);

        final PutObjectRequest request = requestCaptor.getValue();
        assertEquals(bucketName, request.bucket());
        assertEquals(blobPath.buildAsString() + blobName, request.key());

        assertEquals(Long.valueOf(blobSize), request.contentLength());
        assertEquals(storageClass, request.storageClass());
        assertEquals(cannedAccessControlList, request.acl());
        if (serverSideEncryption) {
            assertEquals(
                PutObjectRequest.builder().serverSideEncryption("AES256").build().sseCustomerAlgorithm(),
                request.sseCustomerAlgorithm()
            );
        }

        switch (conditionalOperation) {
            case ConditionalOperation.IfMatch ifMatch -> {
                assertEquals(ifMatch.etag(), request.ifMatch());
                assertNull(request.ifNoneMatch());
            }
            case ConditionalOperation.IfNoneMatch ignored -> {
                assertNull(request.ifMatch());
                assertEquals("*", request.ifNoneMatch());
            }
            case ConditionalOperation.None ignored -> {
                assertNull(request.ifMatch());
                assertNull(request.ifNoneMatch());
            }
        }

        final RequestBody requestBody = bodyCaptor.getValue();
        try (var contentStream = requestBody.contentStreamProvider().newStream()) {
            assertEquals(inputStream.available(), blobSize);
            // checking that reading from contentStream also reads from inputStream
            final int toSkip = between(0, blobSize);
            contentStream.skipNBytes(toSkip);
            assertEquals(inputStream.available(), blobSize - toSkip);
        }
    }

    public void testExecuteMultipartUploadBlobSizeTooLarge() {
        final long blobSize = ByteSizeUnit.TB.toBytes(randomIntBetween(6, 10));
        final S3BlobStore blobStore = mock(S3BlobStore.class);
        // the part size is calculated from these before the size of the blob is checked
        when(blobStore.bufferSizeInBytes()).thenReturn(ByteSizeUnit.MB.toBytes(randomIntBetween(5, 1024)));
        when(blobStore.maxMultipartParts()).thenReturn(MAX_MULTIPART_PARTS);
        final S3BlobContainer blobContainer = new S3BlobContainer(mock(BlobPath.class), blobStore);

        final IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> blobContainer.executeMultipartUpload(
                randomPurpose(),
                blobStore,
                randomAlphaOfLengthBetween(1, 10),
                null,
                blobSize,
                randomCondition()
            )
        );
        assertEquals("Multipart upload request size [" + blobSize + "] can't be larger than 5tb", e.getMessage());
    }

    public void testExecuteMultipartUploadBlobSizeTooSmall() {
        final long blobSize = ByteSizeUnit.MB.toBytes(randomIntBetween(1, 4));
        final S3BlobStore blobStore = mock(S3BlobStore.class);
        // the part size is calculated from these before the size of the blob is checked
        when(blobStore.bufferSizeInBytes()).thenReturn(ByteSizeUnit.MB.toBytes(randomIntBetween(5, 1024)));
        when(blobStore.maxMultipartParts()).thenReturn(MAX_MULTIPART_PARTS);
        final S3BlobContainer blobContainer = new S3BlobContainer(mock(BlobPath.class), blobStore);

        final IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> blobContainer.executeMultipartUpload(
                randomPurpose(),
                blobStore,
                randomAlphaOfLengthBetween(1, 10),
                null,
                blobSize,
                randomCondition()
            )
        );
        assertEquals("Multipart upload request size [" + blobSize + "] can't be smaller than 5mb", e.getMessage());
    }

    public void testExecuteMultipartUpload() throws IOException {
        testExecuteMultipart(false);
    }

    public void testExecuteMultipartCopy() throws IOException {
        testExecuteMultipart(true);
    }

    public void testExecuteMultipartUploadGrowsPartSizeToFitMaxParts() throws IOException {
        final long bufferSize = S3Repository.MIN_PART_SIZE_USING_MULTIPART.getBytes();
        // needs more than the largest number of parts of the buffer size
        final long blobSize = ByteSizeUnit.GB.toBytes(randomIntBetween(49, 128));
        assertThat(blobSize, greaterThan(bufferSize * MAX_MULTIPART_PARTS));

        testExecuteMultipart(false, blobSize, bufferSize);
    }

    void testExecuteMultipart(boolean doCopy) throws IOException {
        testExecuteMultipart(doCopy, ByteSizeUnit.GB.toBytes(randomIntBetween(1, 128)), ByteSizeUnit.MB.toBytes(randomIntBetween(5, 1024)));
    }

    void testExecuteMultipart(boolean doCopy, long blobSize, long bufferSize) throws IOException {
        final String bucketName = randomAlphaOfLengthBetween(1, 10);
        final String blobName = randomAlphaOfLengthBetween(1, 10);
        final String sourceBucketName = randomAlphaOfLengthBetween(1, 10);
        final String sourceBlobName = randomAlphaOfLengthBetween(1, 10);

        final BlobPath blobPath = BlobPath.EMPTY;
        if (randomBoolean()) {
            IntStream.of(randomIntBetween(1, 5)).forEach(value -> blobPath.add("path_" + value));
        }
        final var sourceBlobPath = BlobPath.EMPTY;
        if (randomBoolean()) {
            IntStream.of(randomIntBetween(1, 5)).forEach(value -> sourceBlobPath.add("path_" + value));
        }

        final long maxCopySizeBeforeMultipart = ByteSizeUnit.MB.toBytes(randomIntBetween(5, 1024));

        final S3BlobStore blobStore = mock(S3BlobStore.class);
        when(blobStore.bucket()).thenReturn(bucketName);
        when(blobStore.bufferSizeInBytes()).thenReturn(bufferSize);
        when(blobStore.maxMultipartParts()).thenReturn(MAX_MULTIPART_PARTS);
        when(blobStore.maxCopySizeBeforeMultipart()).thenReturn(maxCopySizeBeforeMultipart);
        when(blobStore.supportsConditionalWrites()).thenReturn(true);

        final S3BlobStore sourceBlobStore = mock(S3BlobStore.class);
        when(sourceBlobStore.bucket()).thenReturn(sourceBucketName);

        final boolean serverSideEncryption = randomBoolean();
        when(blobStore.serverSideEncryption()).thenReturn(serverSideEncryption);

        final StorageClass storageClass = randomFrom(StorageClass.values());
        when(blobStore.resolveStorageClass(any(OperationPurpose.class))).thenReturn(storageClass);

        final ObjectCannedACL cannedAccessControlList = randomBoolean() ? randomFrom(ObjectCannedACL.values()) : null;
        if (cannedAccessControlList != null) {
            when(blobStore.getCannedACL()).thenReturn(cannedAccessControlList);
        }

        final ConditionalOperation conditionalOperation = doCopy ? ConditionalOperation.NONE : randomCondition();

        final S3Client client = configureMockClient(blobStore);

        final var uploadId = randomIdentifier();
        final ArgumentCaptor<CreateMultipartUploadRequest> createMultipartUploadRequestCaptor = ArgumentCaptor.forClass(
            CreateMultipartUploadRequest.class
        );
        when(client.createMultipartUpload(createMultipartUploadRequestCaptor.capture())).thenReturn(
            CreateMultipartUploadResponse.builder().uploadId(uploadId).build()
        );

        final ArgumentCaptor<UploadPartRequest> uploadPartRequestCaptor = ArgumentCaptor.forClass(UploadPartRequest.class);
        final ArgumentCaptor<UploadPartCopyRequest> uploadPartCopyRequestCaptor = ArgumentCaptor.forClass(UploadPartCopyRequest.class);
        final ArgumentCaptor<RequestBody> uploadPartBodyCaptor = ArgumentCaptor.forClass(RequestBody.class);

        final List<String> expectedEtags = new ArrayList<>();
        // an upload grows its parts when the blob does not fit in the largest number of parts of the buffer size
        final long partSize = Math.min(
            doCopy ? maxCopySizeBeforeMultipart : S3BlobContainer.multipartUploadPartSize(blobStore, blobSize),
            blobSize
        );
        long totalBytes = 0;
        do {
            expectedEtags.add(randomAlphaOfLength(50));
            totalBytes += partSize;
        } while (totalBytes < blobSize);

        if (doCopy) {
            when(client.uploadPartCopy(uploadPartCopyRequestCaptor.capture())).thenAnswer(invocationOnMock -> {
                final UploadPartCopyRequest request = invocationOnMock.getArgument(0);
                return UploadPartCopyResponse.builder().copyPartResult(b -> b.eTag(expectedEtags.get(request.partNumber() - 1))).build();
            });
        } else {
            when(client.uploadPart(uploadPartRequestCaptor.capture(), uploadPartBodyCaptor.capture())).thenAnswer(invocationOnMock -> {
                final UploadPartRequest request = invocationOnMock.getArgument(0);
                return UploadPartResponse.builder().eTag(expectedEtags.get(request.partNumber() - 1)).build();
            });
        }

        final ArgumentCaptor<CompleteMultipartUploadRequest> completeMultipartUploadRequestCaptor = ArgumentCaptor.forClass(
            CompleteMultipartUploadRequest.class
        );
        when(client.completeMultipartUpload(completeMultipartUploadRequestCaptor.capture())).thenReturn(
            CompleteMultipartUploadResponse.builder().build()
        );

        final ByteArrayInputStream inputStream = new ByteArrayInputStream(new byte[0]);
        final S3BlobContainer blobContainer = new S3BlobContainer(blobPath, blobStore);
        final S3BlobContainer sourceContainer = new S3BlobContainer(sourceBlobPath, sourceBlobStore);

        if (doCopy) {
            blobContainer.executeMultipartCopy(randomPurpose(), sourceContainer, sourceBlobName, blobName, blobSize, null);
        } else {
            blobContainer.executeMultipartUpload(randomPurpose(), blobStore, blobName, inputStream, blobSize, conditionalOperation);
        }

        final CreateMultipartUploadRequest initRequest = createMultipartUploadRequestCaptor.getValue();
        assertEquals(bucketName, initRequest.bucket());
        assertEquals(blobPath.buildAsString() + blobName, initRequest.key());
        assertEquals(storageClass, initRequest.storageClass());
        assertEquals(cannedAccessControlList, initRequest.acl());
        if (serverSideEncryption) {
            assertEquals(
                PutObjectRequest.builder().serverSideEncryption("AES256").build().sseCustomerAlgorithm(),
                initRequest.sseCustomerAlgorithm()
            );
        }

        final Tuple<Long, Long> numberOfParts = S3BlobContainer.numberOfMultiparts(blobSize, partSize);

        if (doCopy) {
            final var copyRequests = uploadPartCopyRequestCaptor.getAllValues();
            assertEquals(numberOfParts.v1().intValue(), copyRequests.size());
            for (int i = 0; i < copyRequests.size(); i++) {
                final var uploadPartCopyRequest = copyRequests.get(i);
                final long startOffset = i * partSize;
                final long endOffset = Math.min(startOffset + partSize - 1, blobSize - 1);

                assertEquals(sourceBucketName, uploadPartCopyRequest.sourceBucket());
                assertEquals(sourceBlobPath.buildAsString() + sourceBlobName, uploadPartCopyRequest.sourceKey());
                assertEquals(bucketName, uploadPartCopyRequest.destinationBucket());
                assertEquals(blobPath.buildAsString() + blobName, uploadPartCopyRequest.destinationKey());
                assertEquals(uploadId, uploadPartCopyRequest.uploadId());
                assertEquals(Integer.valueOf(i + 1), uploadPartCopyRequest.partNumber());
                assertEquals("bytes=" + startOffset + "-" + endOffset, uploadPartCopyRequest.copySourceRange());
            }
        } else {
            final List<UploadPartRequest> uploadPartRequests = uploadPartRequestCaptor.getAllValues();
            assertEquals(numberOfParts.v1().intValue(), uploadPartRequests.size());

            final List<RequestBody> uploadPartBodies = uploadPartBodyCaptor.getAllValues();
            assertEquals(numberOfParts.v1().intValue(), uploadPartBodies.size());

            for (int i = 0; i < uploadPartRequests.size(); i++) {
                final UploadPartRequest uploadRequest = uploadPartRequests.get(i);

                assertEquals(bucketName, uploadRequest.bucket());
                assertEquals(blobPath.buildAsString() + blobName, uploadRequest.key());
                assertEquals(uploadId, uploadRequest.uploadId());
                assertEquals(i + 1, uploadRequest.partNumber().intValue());

                assertEquals(
                    uploadRequest.sdkPartType() + " at " + i + " of " + uploadPartRequests.size(),
                    uploadRequest.sdkPartType() == SdkPartType.LAST,
                    i == uploadPartRequests.size() - 1
                );

                assertEquals(
                    "part " + i,
                    uploadRequest.sdkPartType() == SdkPartType.LAST ? Optional.of(numberOfParts.v2()) : Optional.of(partSize),
                    uploadPartBodies.get(i).optionalContentLength()
                );
            }
        }

        final CompleteMultipartUploadRequest compRequest = completeMultipartUploadRequestCaptor.getValue();
        assertEquals(bucketName, compRequest.bucket());
        assertEquals(blobPath.buildAsString() + blobName, compRequest.key());
        assertEquals(uploadId, compRequest.uploadId());

        switch (conditionalOperation) {
            case ConditionalOperation.IfMatch ifMatch -> {
                assertEquals(ifMatch.etag(), compRequest.ifMatch());
                assertNull(compRequest.ifNoneMatch());
            }
            case ConditionalOperation.IfNoneMatch ignored -> {
                assertNull(compRequest.ifMatch());
                assertEquals("*", compRequest.ifNoneMatch());
            }
            case ConditionalOperation.None ignored -> {
                assertNull(compRequest.ifMatch());
                assertNull(compRequest.ifNoneMatch());
            }
        }

        final List<String> actualETags = compRequest.multipartUpload()
            .parts()
            .stream()
            .map(CompletedPart::eTag)
            .collect(Collectors.toList());
        assertEquals(expectedEtags, actualETags);

        closeMockClient(blobStore);
    }

    public void testExecuteMultipartUploadAborted() {
        final String bucketName = randomAlphaOfLengthBetween(1, 10);
        final String blobName = randomAlphaOfLengthBetween(1, 10);

        final long blobSize = ByteSizeUnit.MB.toBytes(765);
        final long bufferSize = ByteSizeUnit.MB.toBytes(150);

        final S3BlobStore blobStore = mock(S3BlobStore.class);
        when(blobStore.bucket()).thenReturn(bucketName);
        when(blobStore.bufferSizeInBytes()).thenReturn(bufferSize);
        when(blobStore.maxMultipartParts()).thenReturn(MAX_MULTIPART_PARTS);
        when(blobStore.resolveStorageClass(any(OperationPurpose.class))).thenReturn(randomFrom(StorageClass.values()));

        final S3Client client = mock(S3Client.class);
        final SdkHttpClient httpClient = mock(SdkHttpClient.class);
        final AmazonS3Reference clientReference = new AmazonS3Reference(client, httpClient);
        when(blobStore.clientReference()).then(invocation -> {
            clientReference.mustIncRef();
            return clientReference;
        });
        when(blobStore.getMetricPublisher(any(), any())).thenReturn(new MetricPublisher() {
            @Override
            public void publish(MetricCollection metricCollection) {}

            @Override
            public void close() {}
        });

        final String uploadId = randomAlphaOfLength(25);

        final int stage = randomInt(2);
        final List<AwsServiceException> exceptions = Arrays.asList(
            S3Exception.builder().message("Expected initialization request to fail").build(),
            S3Exception.builder().message("Expected upload part request to fail").build(),
            S3Exception.builder().message("Expected completion request to fail").build()
        );

        if (stage == 0) {
            // Fail the initialization request
            when(client.createMultipartUpload(any(CreateMultipartUploadRequest.class))).thenThrow(exceptions.get(stage));

        } else if (stage == 1) {
            final CreateMultipartUploadResponse.Builder initResult = CreateMultipartUploadResponse.builder();
            initResult.uploadId(uploadId);
            when(client.createMultipartUpload(any(CreateMultipartUploadRequest.class))).thenReturn(initResult.build());

            // Fail the upload part request
            when(client.uploadPart(any(UploadPartRequest.class), any(RequestBody.class))).thenThrow(exceptions.get(stage));

        } else {
            final CreateMultipartUploadResponse.Builder initResult = CreateMultipartUploadResponse.builder();
            initResult.uploadId(uploadId);
            when(client.createMultipartUpload(any(CreateMultipartUploadRequest.class))).thenReturn(initResult.build());

            when(client.uploadPart(any(UploadPartRequest.class), any(RequestBody.class))).thenAnswer(invocationOnMock -> {
                final UploadPartRequest request = (UploadPartRequest) invocationOnMock.getArguments()[0];
                final UploadPartResponse.Builder response = UploadPartResponse.builder();
                response.eTag(randomAlphaOfLength(20));
                return response.build();
            });

            // Fail the completion request
            when(client.completeMultipartUpload(any(CompleteMultipartUploadRequest.class))).thenThrow(exceptions.get(stage));
        }

        final ArgumentCaptor<AbortMultipartUploadRequest> argumentCaptor = ArgumentCaptor.forClass(AbortMultipartUploadRequest.class);
        when(client.abortMultipartUpload(argumentCaptor.capture())).thenReturn(AbortMultipartUploadResponse.builder().build());

        final IOException e = expectThrows(IOException.class, () -> {
            final S3BlobContainer blobContainer = new S3BlobContainer(BlobPath.EMPTY, blobStore);
            blobContainer.executeMultipartUpload(
                randomPurpose(),
                blobStore,
                blobName,
                new ByteArrayInputStream(new byte[0]),
                blobSize,
                randomCondition()
            );
        });

        assertEquals("Unable to upload object [" + blobName + "] using multipart upload", e.getMessage());
        assertThat(e.getCause(), instanceOf(S3Exception.class));
        assertEquals(exceptions.get(stage).getMessage(), e.getCause().getMessage());

        if (stage == 0) {
            verify(client, times(1)).createMultipartUpload(any(CreateMultipartUploadRequest.class));
            verify(client, times(0)).uploadPart(any(UploadPartRequest.class), any(RequestBody.class));
            verify(client, times(0)).completeMultipartUpload(any(CompleteMultipartUploadRequest.class));
            verify(client, times(0)).abortMultipartUpload(any(AbortMultipartUploadRequest.class));

        } else {
            verify(client, times(1)).createMultipartUpload(any(CreateMultipartUploadRequest.class));

            if (stage == 1) {
                verify(client, times(1)).uploadPart(any(UploadPartRequest.class), any(RequestBody.class));
                verify(client, times(0)).completeMultipartUpload(any(CompleteMultipartUploadRequest.class));
            } else {
                verify(client, times(6)).uploadPart(any(UploadPartRequest.class), any(RequestBody.class));
                verify(client, times(1)).completeMultipartUpload(any(CompleteMultipartUploadRequest.class));
            }

            verify(client, times(1)).abortMultipartUpload(any(AbortMultipartUploadRequest.class));

            final AbortMultipartUploadRequest abortRequest = argumentCaptor.getValue();
            assertEquals(bucketName, abortRequest.bucket());
            assertEquals(blobName, abortRequest.key());
            assertEquals(uploadId, abortRequest.uploadId());
        }

        closeMockClient(blobStore);
    }

    public void testConcurrentWriteBlobAtomicAborted() {
        final String bucketName = randomAlphaOfLengthBetween(1, 10);
        final String blobName = randomAlphaOfLengthBetween(1, 10);
        final long blobSize = ByteSizeUnit.MB.toBytes(765);
        final long bufferSize = ByteSizeUnit.MB.toBytes(150);

        final S3BlobStore blobStore = mock(S3BlobStore.class);
        when(blobStore.bucket()).thenReturn(bucketName);
        when(blobStore.bufferSizeInBytes()).thenReturn(bufferSize);
        when(blobStore.maxMultipartParts()).thenReturn(MAX_MULTIPART_PARTS);
        when(blobStore.resolveStorageClass(any(OperationPurpose.class))).thenReturn(randomFrom(StorageClass.values()));
        when(blobStore.serverSideEncryption()).thenReturn(false);
        when(blobStore.supportsConditionalWrites()).thenReturn(false);

        final S3Client client = configureMockClient(blobStore);
        final String uploadId = randomAlphaOfLength(25);
        final AwsServiceException s3Exception = S3Exception.builder().message("Expected failure").build();

        // stages: 0=upload part throws S3Exception, 1=complete throws S3Exception, 2=provider throws IOException
        final int stage = randomInt(2);
        final IOException providerException = (stage == 2) ? new IOException("provider failure") : null;

        when(client.createMultipartUpload(any(CreateMultipartUploadRequest.class))).thenReturn(
            CreateMultipartUploadResponse.builder().uploadId(uploadId).build()
        );

        if (stage == 0) {
            when(client.uploadPart(any(UploadPartRequest.class), any(RequestBody.class))).thenThrow(s3Exception);
        } else if (stage == 1) {
            when(client.uploadPart(any(UploadPartRequest.class), any(RequestBody.class))).thenAnswer(
                inv -> UploadPartResponse.builder().eTag(randomAlphaOfLength(20)).build()
            );
            when(client.completeMultipartUpload(any(CompleteMultipartUploadRequest.class))).thenThrow(s3Exception);
        }

        final ArgumentCaptor<AbortMultipartUploadRequest> abortCaptor = ArgumentCaptor.forClass(AbortMultipartUploadRequest.class);
        when(client.abortMultipartUpload(abortCaptor.capture())).thenReturn(AbortMultipartUploadResponse.builder().build());

        final BlobContainer.BlobMultiPartInputStreamProvider provider = (stage == 2)
            ? (offset, length) -> { throw providerException; }
            : (offset, length) -> new ByteArrayInputStream(new byte[0]);

        final IOException e = expectThrows(
            IOException.class,
            () -> new S3BlobContainer(BlobPath.EMPTY, blobStore).writeBlobAtomic(
                randomPurpose(),
                blobName,
                blobSize,
                provider,
                randomBoolean(),
                Runnable::run
            )
        );

        if (stage == 2) {
            assertSame(providerException, e);
        } else {
            assertEquals("Unable to upload object [" + blobName + "] using multipart upload", e.getMessage());
            assertThat(e.getCause(), instanceOf(AwsServiceException.class));
        }

        verify(client, times(1)).createMultipartUpload(any(CreateMultipartUploadRequest.class));
        verify(client, times(1)).abortMultipartUpload(any(AbortMultipartUploadRequest.class));

        final AbortMultipartUploadRequest abortRequest = abortCaptor.getValue();
        assertEquals(bucketName, abortRequest.bucket());
        assertEquals(blobName, abortRequest.key());
        assertEquals(uploadId, abortRequest.uploadId());

        closeMockClient(blobStore);
    }

    public void testWriteMetadataBlobPropagatesErrorWhenAbortFails() {
        new PropagatesErrorWhenAbortFailsTestCase() {
            @Override
            protected void doMultipartUpload() throws IOException {
                container.writeMetadataBlob(
                    OperationPurpose.SNAPSHOT_METADATA,
                    blobName,
                    false,
                    false,
                    out -> out.write(randomByteArrayOfLength(Math.toIntExact(bufferSize)))
                );
            }
        }.run();
    }

    public void testExecuteMultipartUploadPropagatesErrorWhenAbortFails() {
        new PropagatesErrorWhenAbortFailsTestCase() {
            @Override
            protected void doMultipartUpload() throws IOException {
                container.executeMultipartUpload(
                    randomPurpose(),
                    blobStore,
                    blobName,
                    new ByteArrayInputStream(new byte[0]),
                    blobSize,
                    randomCondition()
                );
            }
        }.run();
    }

    public void testWriteBlobAtomicPropagatesErrorWhenAbortFails() {
        new PropagatesErrorWhenAbortFailsTestCase() {
            @Override
            protected void doMultipartUpload() throws IOException {
                container.writeBlobAtomic(
                    randomPurpose(),
                    blobName,
                    blobSize,
                    (offset, length) -> new ByteArrayInputStream(new byte[0]),
                    randomBoolean(),
                    Runnable::run
                );
            }
        }.run();
    }

    /**
     * Verifies that a fatal {@link Error} from the MPU upload path is not masked when best-effort MPU abort fails.
     */
    private abstract class PropagatesErrorWhenAbortFailsTestCase {

        protected final long bufferSize = S3Repository.MIN_PART_SIZE_USING_MULTIPART.getBytes();
        protected final long blobSize = bufferSize + 1;

        protected final String bucketName = randomIdentifier("bucket-");
        protected final String blobName = randomIdentifier("blob-");
        protected final String uploadId = randomIdentifier("upload-");
        protected final Error simulatedError = new Error("simulated error");

        protected final S3BlobStore blobStore = mock(S3BlobStore.class);
        protected final S3BlobContainer container = new S3BlobContainer(BlobPath.EMPTY, blobStore);
        protected S3Client client;

        protected abstract void doMultipartUpload() throws IOException;

        final void run() {
            when(blobStore.bucket()).thenReturn(bucketName);
            when(blobStore.bufferSizeInBytes()).thenReturn(bufferSize);
            when(blobStore.maxMultipartParts()).thenReturn(MAX_MULTIPART_PARTS);
            when(blobStore.bigArrays()).thenReturn(
                new MockBigArrays(new MockPageCacheRecycler(Settings.EMPTY), new NoneCircuitBreakerService())
            );
            when(blobStore.resolveStorageClass(any(OperationPurpose.class))).thenReturn(randomFrom(StorageClass.values()));
            when(blobStore.serverSideEncryption()).thenReturn(false);
            when(blobStore.supportsConditionalWrites()).thenReturn(false);

            client = configureMockClient(blobStore);
            when(client.createMultipartUpload(any(CreateMultipartUploadRequest.class))).thenReturn(
                CreateMultipartUploadResponse.builder().uploadId(uploadId).build()
            );
            when(client.abortMultipartUpload(any(AbortMultipartUploadRequest.class))).thenThrow(
                S3Exception.builder().message("abort failed").build()
            );
            when(client.uploadPart(any(UploadPartRequest.class), any(RequestBody.class))).thenThrow(simulatedError);

            final Error thrown = expectThrows(Error.class, this::doMultipartUpload);
            assertSame(simulatedError, thrown);
            assertEquals(0, simulatedError.getSuppressed().length);
            verify(client, times(1)).createMultipartUpload(any(CreateMultipartUploadRequest.class));
            verify(client, atLeastOnce()).uploadPart(any(UploadPartRequest.class), any(RequestBody.class));
            verify(client, never()).completeMultipartUpload(any(CompleteMultipartUploadRequest.class));
            verify(client, times(1)).abortMultipartUpload(any(AbortMultipartUploadRequest.class));
            closeMockClient(blobStore);
        }
    }

    public void testConcurrentWriteBlobAtomicSingleThread() throws Exception {
        testConcurrentWriteBlobAtomic(true);
    }

    public void testConcurrentWriteBlobAtomicMultipleThreads() throws Exception {
        testConcurrentWriteBlobAtomic(false);
    }

    public void testConcurrentWriteBlobAtomic(boolean singleThread) throws Exception {
        final String bucketName = randomAlphaOfLengthBetween(1, 10);
        final String blobName = randomAlphaOfLengthBetween(1, 10);
        final int nbParts = randomIntBetween(2, 5);
        final long minBufferSize = S3Repository.MIN_PART_SIZE_USING_MULTIPART.getBytes();
        final long bufferSize = randomLongBetween(minBufferSize, minBufferSize * 2);
        // nbParts = ceil(blobSize / bufferSize)
        final long blobSize = randomLongBetween((nbParts - 1) * bufferSize + 1, nbParts * bufferSize);
        assert nbParts == (blobSize + bufferSize - 1) / bufferSize;

        final S3BlobStore blobStore = mock(S3BlobStore.class);
        when(blobStore.bucket()).thenReturn(bucketName);
        when(blobStore.bufferSizeInBytes()).thenReturn(bufferSize);
        when(blobStore.maxMultipartParts()).thenReturn(MAX_MULTIPART_PARTS);
        when(blobStore.resolveStorageClass(any(OperationPurpose.class))).thenReturn(randomFrom(StorageClass.values()));
        when(blobStore.serverSideEncryption()).thenReturn(false);
        when(blobStore.supportsConditionalWrites()).thenReturn(false);

        final S3Client client = configureMockClient(blobStore);
        when(client.createMultipartUpload(any(CreateMultipartUploadRequest.class))).thenReturn(
            CreateMultipartUploadResponse.builder().uploadId(randomAlphaOfLength(25)).build()
        );

        final int numThreads = singleThread ? 1 : nbParts;
        // Barrier requires all nbParts threads to arrive before proceeding
        final CyclicBarrier barrier = new CyclicBarrier(numThreads);
        when(client.uploadPart(any(UploadPartRequest.class), any(RequestBody.class))).thenAnswer(inv -> {
            safeAwait(barrier);
            return UploadPartResponse.builder().eTag("test-etag").build();
        });
        when(client.completeMultipartUpload(any(CompleteMultipartUploadRequest.class))).thenReturn(
            CompleteMultipartUploadResponse.builder().build()
        );

        final ExecutorService executorService = Executors.newFixedThreadPool(numThreads);
        try {
            executorService.submit(() -> {
                new S3BlobContainer(BlobPath.EMPTY, blobStore).writeBlobAtomic(
                    randomPurpose(),
                    blobName,
                    blobSize,
                    (offset, length) -> new ByteArrayInputStream(new byte[0]),
                    randomBoolean(),
                    executorService
                );
                return null;
            }).get();
        } finally {
            ESTestCase.terminate(executorService);
        }

        verify(client, times(1)).createMultipartUpload(any(CreateMultipartUploadRequest.class));
        verify(client, times(nbParts)).uploadPart(any(UploadPartRequest.class), any(RequestBody.class));
        verify(client, times(1)).completeMultipartUpload(any(CompleteMultipartUploadRequest.class));

        closeMockClient(blobStore);
    }

    public void testCopy() throws Exception {
        final var sourceBucketName = randomAlphaOfLengthBetween(1, 10);
        final var sourceBlobName = randomAlphaOfLengthBetween(1, 10);
        final var blobName = randomAlphaOfLengthBetween(1, 10);

        final StorageClass storageClass = randomFrom(StorageClass.values());
        final ObjectCannedACL cannedAccessControlList = randomBoolean() ? randomFrom(ObjectCannedACL.values()) : null;

        final var blobStore = mock(S3BlobStore.class);
        when(blobStore.bucket()).thenReturn(sourceBucketName);
        when(blobStore.resolveStorageClass(any(OperationPurpose.class))).thenReturn(storageClass);
        if (cannedAccessControlList != null) {
            when(blobStore.getCannedACL()).thenReturn(cannedAccessControlList);
        }
        when(blobStore.maxCopySizeBeforeMultipart()).thenReturn(S3Repository.MIN_PART_SIZE_USING_MULTIPART.getBytes());

        final var sourceBlobPath = BlobPath.EMPTY.add(randomAlphaOfLengthBetween(1, 10));
        final var sourceBlobContainer = new S3BlobContainer(sourceBlobPath, blobStore);

        final var destinationBlobPath = BlobPath.EMPTY.add(randomAlphaOfLengthBetween(1, 10));
        final var destinationBlobContainer = new S3BlobContainer(destinationBlobPath, blobStore);

        final var client = configureMockClient(blobStore);

        final ArgumentCaptor<CopyObjectRequest> captor = ArgumentCaptor.forClass(CopyObjectRequest.class);
        when(client.copyObject(captor.capture())).thenReturn(CopyObjectResponse.builder().build());

        destinationBlobContainer.copyBlob(
            randomPurpose(),
            sourceBlobContainer,
            sourceBlobName,
            blobName,
            randomLongBetween(1, 10_000),
            null
        );

        final CopyObjectRequest request = captor.getValue();
        assertEquals(sourceBucketName, request.sourceBucket());
        assertEquals(sourceBlobPath.buildAsString() + sourceBlobName, request.sourceKey());
        assertEquals(sourceBucketName, request.destinationBucket());
        assertEquals(destinationBlobPath.buildAsString() + blobName, request.destinationKey());
        assertEquals(storageClass, request.storageClass());
        assertEquals(cannedAccessControlList, request.acl());

        closeMockClient(blobStore);
    }

    public void testConcurrentMultipartCopyAborted() {
        final String bucketName = randomAlphaOfLengthBetween(1, 10);
        final String sourceBlobName = randomAlphaOfLengthBetween(1, 10);
        final String blobName = randomAlphaOfLengthBetween(1, 10);
        final long blobSize = ByteSizeUnit.MB.toBytes(765);
        final long copyPartSize = ByteSizeUnit.MB.toBytes(150);

        final S3BlobStore blobStore = mock(S3BlobStore.class);
        when(blobStore.bucket()).thenReturn(bucketName);
        when(blobStore.maxCopySizeBeforeMultipart()).thenReturn(copyPartSize);
        when(blobStore.serverSideEncryption()).thenReturn(false);
        when(blobStore.supportsConditionalWrites()).thenReturn(false);
        when(blobStore.resolveStorageClass(any(OperationPurpose.class))).thenReturn(randomFrom(StorageClass.values()));

        final S3BlobStore sourceBlobStore = mock(S3BlobStore.class);
        when(sourceBlobStore.bucket()).thenReturn(randomAlphaOfLengthBetween(1, 10));

        final S3Client client = configureMockClient(blobStore);
        final String uploadId = randomAlphaOfLength(25);
        final AwsServiceException s3Exception = S3Exception.builder().message("Expected failure").build();

        // stages: 0=uploadPartCopy throws S3Exception, 1=complete throws S3Exception
        final int stage = randomInt(1);

        when(client.createMultipartUpload(any(CreateMultipartUploadRequest.class))).thenReturn(
            CreateMultipartUploadResponse.builder().uploadId(uploadId).build()
        );

        if (stage == 0) {
            when(client.uploadPartCopy(any(UploadPartCopyRequest.class))).thenThrow(s3Exception);
        } else {
            when(client.uploadPartCopy(any(UploadPartCopyRequest.class))).thenAnswer(
                inv -> UploadPartCopyResponse.builder().copyPartResult(b -> b.eTag(randomAlphaOfLength(20))).build()
            );
            when(client.completeMultipartUpload(any(CompleteMultipartUploadRequest.class))).thenThrow(s3Exception);
        }

        final ArgumentCaptor<AbortMultipartUploadRequest> abortCaptor = ArgumentCaptor.forClass(AbortMultipartUploadRequest.class);
        when(client.abortMultipartUpload(abortCaptor.capture())).thenReturn(AbortMultipartUploadResponse.builder().build());

        final S3BlobContainer blobContainer = new S3BlobContainer(BlobPath.EMPTY, blobStore);
        final S3BlobContainer sourceContainer = new S3BlobContainer(BlobPath.EMPTY, sourceBlobStore);

        final IOException e = expectThrows(
            IOException.class,
            () -> blobContainer.executeMultipartCopy(randomPurpose(), sourceContainer, sourceBlobName, blobName, blobSize, Runnable::run)
        );

        assertEquals("Unable to copy object [" + blobName + "] using multipart upload", e.getMessage());
        assertThat(e.getCause(), instanceOf(AwsServiceException.class));

        verify(client, times(1)).createMultipartUpload(any(CreateMultipartUploadRequest.class));
        verify(client, times(1)).abortMultipartUpload(any(AbortMultipartUploadRequest.class));

        final AbortMultipartUploadRequest abortRequest = abortCaptor.getValue();
        assertEquals(bucketName, abortRequest.bucket());
        assertEquals(blobName, abortRequest.key());
        assertEquals(uploadId, abortRequest.uploadId());

        closeMockClient(blobStore);
    }

    public void testConcurrentMultipartCopySingleThread() throws Exception {
        testConcurrentMultipartCopy(true);
    }

    public void testConcurrentMultipartCopyMultipleThreads() throws Exception {
        testConcurrentMultipartCopy(false);
    }

    void testConcurrentMultipartCopy(boolean singleThread) throws Exception {
        final String bucketName = randomAlphaOfLengthBetween(1, 10);
        final String sourceBucketName = randomAlphaOfLengthBetween(1, 10);
        final String sourceBlobName = randomAlphaOfLengthBetween(1, 10);
        final String blobName = randomAlphaOfLengthBetween(1, 10);
        final int nbParts = randomIntBetween(2, 5);
        final long minPartSize = S3Repository.MIN_PART_SIZE_USING_MULTIPART.getBytes();
        final long copyPartSize = randomLongBetween(minPartSize, minPartSize * 2);
        // nbParts = ceil(blobSize / copyPartSize)
        final long blobSize = randomLongBetween((nbParts - 1) * copyPartSize + 1, nbParts * copyPartSize);
        assert nbParts == (blobSize + copyPartSize - 1) / copyPartSize;

        final S3BlobStore blobStore = mock(S3BlobStore.class);
        when(blobStore.bucket()).thenReturn(bucketName);
        when(blobStore.maxCopySizeBeforeMultipart()).thenReturn(copyPartSize);
        when(blobStore.serverSideEncryption()).thenReturn(false);
        when(blobStore.supportsConditionalWrites()).thenReturn(false);
        when(blobStore.resolveStorageClass(any(OperationPurpose.class))).thenReturn(randomFrom(StorageClass.values()));

        final S3BlobStore sourceBlobStore = mock(S3BlobStore.class);
        when(sourceBlobStore.bucket()).thenReturn(sourceBucketName);

        final S3Client client = configureMockClient(blobStore);
        when(client.createMultipartUpload(any(CreateMultipartUploadRequest.class))).thenReturn(
            CreateMultipartUploadResponse.builder().uploadId(randomAlphaOfLength(25)).build()
        );

        final int numThreads = singleThread ? 1 : nbParts;
        final CyclicBarrier barrier = new CyclicBarrier(numThreads);
        when(client.uploadPartCopy(any(UploadPartCopyRequest.class))).thenAnswer(inv -> {
            safeAwait(barrier);
            return UploadPartCopyResponse.builder().copyPartResult(b -> b.eTag("test-etag")).build();
        });
        when(client.completeMultipartUpload(any(CompleteMultipartUploadRequest.class))).thenReturn(
            CompleteMultipartUploadResponse.builder().build()
        );

        final S3BlobContainer blobContainer = new S3BlobContainer(BlobPath.EMPTY, blobStore);
        final S3BlobContainer sourceContainer = new S3BlobContainer(BlobPath.EMPTY, sourceBlobStore);

        final ExecutorService executorService = Executors.newFixedThreadPool(numThreads);
        try {
            executorService.submit(() -> {
                blobContainer.executeMultipartCopy(randomPurpose(), sourceContainer, sourceBlobName, blobName, blobSize, executorService);
                return null;
            }).get();
        } finally {
            ESTestCase.terminate(executorService);
        }

        verify(client, times(1)).createMultipartUpload(any(CreateMultipartUploadRequest.class));
        verify(client, times(nbParts)).uploadPartCopy(any(UploadPartCopyRequest.class));
        verify(client, times(1)).completeMultipartUpload(any(CompleteMultipartUploadRequest.class));

        closeMockClient(blobStore);
    }

    private static S3Client configureMockClient(S3BlobStore blobStore) {
        final S3Client client = mock(S3Client.class);
        final SdkHttpClient httpClient = mock(SdkHttpClient.class);
        try (AmazonS3Reference clientReference = new AmazonS3Reference(client, httpClient)) {
            clientReference.mustIncRef(); // held by the mock, ultimately released in closeMockClient
            when(blobStore.clientReference()).then(invocation -> {
                clientReference.mustIncRef();
                return clientReference;
            });
            when(blobStore.getMetricPublisher(any(), any())).thenReturn(new MetricPublisher() {
                @Override
                public void publish(MetricCollection metricCollection) {}

                @Override
                public void close() {}
            });
        }
        return client;
    }

    private ConditionalOperation randomCondition() {
        return switch (between(0, 2)) {
            case 0 -> ConditionalOperation.NONE;
            case 1 -> ConditionalOperation.IF_NONE_MATCH;
            default -> ConditionalOperation.ifMatch(randomAlphanumericOfLength(128));
        };
    }

    private static void closeMockClient(S3BlobStore blobStore) {
        final var finalClientReference = blobStore.clientReference();
        assertFalse(finalClientReference.decRef());
        assertTrue(finalClientReference.decRef());
        assertFalse(finalClientReference.hasReferences());
    }

    public void testMultipartUploadPartSizeIsBufferSizeWhenBlobFitsInMaxParts() {
        final int maxParts = randomIntBetween(1, 500);
        final long bufferSize = randomLongBetween(
            S3Repository.MIN_PART_SIZE_USING_MULTIPART.getBytes(),
            S3Repository.MAX_PART_SIZE_USING_MULTIPART.getBytes() / maxParts / 2
        );
        final S3BlobStore blobStore = mock(S3BlobStore.class);
        when(blobStore.bufferSizeInBytes()).thenReturn(bufferSize);
        when(blobStore.maxMultipartParts()).thenReturn(maxParts);

        final long blobSize = randomLongBetween(1L, bufferSize * maxParts);
        assertEquals(bufferSize, S3BlobContainer.multipartUploadPartSize(blobStore, blobSize));
        assertThat(S3BlobContainer.numberOfMultiparts(blobSize, bufferSize).v1(), lessThanOrEqualTo((long) maxParts));
    }

    public void testMultipartUploadPartSizeGrowsWhenBlobDoesNotFitInMaxParts() {
        final int maxParts = randomIntBetween(1, 500);
        final long bufferSize = randomLongBetween(
            S3Repository.MIN_PART_SIZE_USING_MULTIPART.getBytes(),
            S3Repository.MAX_PART_SIZE_USING_MULTIPART.getBytes() / maxParts / 2
        );
        final S3BlobStore blobStore = mock(S3BlobStore.class);
        when(blobStore.bufferSizeInBytes()).thenReturn(bufferSize);
        when(blobStore.maxMultipartParts()).thenReturn(maxParts);

        // too large for the largest number of parts of the buffer size, but small enough for that many parts of the largest part size
        final long blobSize = randomLongBetween(
            bufferSize * maxParts + 1,
            Math.min(
                S3Repository.MAX_PART_SIZE_USING_MULTIPART.getBytes() * maxParts,
                S3Repository.MAX_FILE_SIZE_USING_MULTIPART.getBytes()
            )
        );
        final long partSize = S3BlobContainer.multipartUploadPartSize(blobStore, blobSize);
        assertThat(partSize, greaterThan(bufferSize));
        assertThat(partSize, lessThanOrEqualTo(S3Repository.MAX_PART_SIZE_USING_MULTIPART.getBytes()));
        // the blob fits in the largest number of parts, and would not with parts that are any smaller
        assertThat(S3BlobContainer.numberOfMultiparts(blobSize, partSize).v1(), lessThanOrEqualTo((long) maxParts));
        assertThat(S3BlobContainer.numberOfMultiparts(blobSize, partSize - 1).v1(), greaterThan((long) maxParts));
    }

    public void testMultipartUploadPartSizeWithDefaultSettings() {
        final S3BlobStore blobStore = mock(S3BlobStore.class);
        when(blobStore.bufferSizeInBytes()).thenReturn(ByteSizeUnit.MB.toBytes(32));
        when(blobStore.maxMultipartParts()).thenReturn(MAX_MULTIPART_PARTS);

        // the largest blob that fits in 10,000 parts of 32mb
        assertEquals(ByteSizeUnit.MB.toBytes(32), S3BlobContainer.multipartUploadPartSize(blobStore, ByteSizeUnit.MB.toBytes(320_000)));
        // one byte more needs larger parts
        assertEquals(
            ByteSizeUnit.MB.toBytes(32) + 1,
            S3BlobContainer.multipartUploadPartSize(blobStore, ByteSizeUnit.MB.toBytes(320_000) + 1)
        );
        // the largest object that S3 accepts
        assertEquals(
            S3Repository.MAX_FILE_SIZE_USING_MULTIPART.getBytes() / MAX_MULTIPART_PARTS + 1,
            S3BlobContainer.multipartUploadPartSize(blobStore, S3Repository.MAX_FILE_SIZE_USING_MULTIPART.getBytes())
        );
    }

    public void testMultipartUploadPartSizeTooLarge() {
        final int maxParts = randomIntBetween(1, 100);
        final S3BlobStore blobStore = mock(S3BlobStore.class);
        when(blobStore.bufferSizeInBytes()).thenReturn(S3Repository.MIN_PART_SIZE_USING_MULTIPART.getBytes());
        when(blobStore.maxMultipartParts()).thenReturn(maxParts);

        // the largest blob that fits in the largest number of parts of the largest size that S3 accepts
        final long largestBlobSize = S3Repository.MAX_PART_SIZE_USING_MULTIPART.getBytes() * maxParts;
        assertEquals(
            S3Repository.MAX_PART_SIZE_USING_MULTIPART.getBytes(),
            S3BlobContainer.multipartUploadPartSize(blobStore, largestBlobSize)
        );

        // one byte more does not fit
        final long blobSize = largestBlobSize + 1;
        final IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> S3BlobContainer.multipartUploadPartSize(blobStore, blobSize)
        );
        assertEquals(
            "Multipart upload request size [" + blobSize + "] can't be uploaded in at most [" + maxParts + "] parts no larger than 5gb",
            e.getMessage()
        );
    }

    public void testConcurrentWriteBlobAtomicGrowsPartSizeToFitMaxParts() throws Exception {
        final long bufferSize = S3Repository.MIN_PART_SIZE_USING_MULTIPART.getBytes();
        final int maxParts = randomIntBetween(2, 5);
        // needs more than maxParts parts of the buffer size
        final long blobSize = randomLongBetween(bufferSize * maxParts + 1, bufferSize * maxParts * 3);

        final S3BlobStore blobStore = mock(S3BlobStore.class);
        when(blobStore.bucket()).thenReturn(randomIdentifier("bucket-"));
        when(blobStore.bufferSizeInBytes()).thenReturn(bufferSize);
        when(blobStore.maxMultipartParts()).thenReturn(maxParts);
        when(blobStore.resolveStorageClass(any(OperationPurpose.class))).thenReturn(randomFrom(StorageClass.values()));

        final S3Client client = configureMockClient(blobStore);
        when(client.createMultipartUpload(any(CreateMultipartUploadRequest.class))).thenReturn(
            CreateMultipartUploadResponse.builder().uploadId(randomIdentifier("upload-")).build()
        );
        final List<Long> partSizes = Collections.synchronizedList(new ArrayList<>());
        final List<Integer> partNumbers = Collections.synchronizedList(new ArrayList<>());
        // the offset and the length of the range of the blob that is requested for each part
        final List<long[]> requestedRanges = Collections.synchronizedList(new ArrayList<>());
        when(client.uploadPart(any(UploadPartRequest.class), any(RequestBody.class))).thenAnswer(invocation -> {
            final UploadPartRequest request = invocation.getArgument(0);
            partNumbers.add(request.partNumber());
            partSizes.add(request.contentLength());
            return UploadPartResponse.builder().eTag(randomAlphaOfLength(20)).build();
        });
        when(client.completeMultipartUpload(any(CompleteMultipartUploadRequest.class))).thenReturn(
            CompleteMultipartUploadResponse.builder().build()
        );

        new S3BlobContainer(BlobPath.EMPTY, blobStore).writeBlobAtomic(
            randomPurpose(),
            randomIdentifier("blob-"),
            blobSize,
            (offset, length) -> {
                requestedRanges.add(new long[] { offset, length });
                return new ByteArrayInputStream(new byte[0]);
            },
            false,
            Runnable::run
        );

        final long expectedPartSize = S3BlobContainer.multipartUploadPartSize(blobStore, blobSize);
        assertThat(expectedPartSize, greaterThan(bufferSize));
        assertThat(partNumbers.size(), lessThanOrEqualTo(maxParts));
        assertThat(partNumbers.stream().mapToInt(Integer::intValue).max().getAsInt(), lessThanOrEqualTo(maxParts));
        assertEquals(blobSize, partSizes.stream().mapToLong(Long::longValue).sum());
        assertThat(partSizes.stream().mapToLong(Long::longValue).max().getAsLong(), equalTo(expectedPartSize));
        assertEquals(partNumbers.size(), requestedRanges.size());
        assertPartsCoverBlob(requestedRanges, blobSize, expectedPartSize);
        verify(client, times(1)).completeMultipartUpload(any(CompleteMultipartUploadRequest.class));
        verify(client, never()).abortMultipartUpload(any(AbortMultipartUploadRequest.class));
        closeMockClient(blobStore);
    }

    public void testConcurrentWriteBlobAtomicUploadsNothingWhenPartSizeWouldBeTooLarge() {
        final int maxParts = randomIntBetween(2, 5);
        final S3BlobStore blobStore = mock(S3BlobStore.class);
        when(blobStore.bufferSizeInBytes()).thenReturn(S3Repository.MIN_PART_SIZE_USING_MULTIPART.getBytes());
        when(blobStore.maxMultipartParts()).thenReturn(maxParts);
        // one byte too many for the largest number of parts of the largest size that S3 accepts
        final long blobSize = S3Repository.MAX_PART_SIZE_USING_MULTIPART.getBytes() * maxParts + 1;

        final IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> new S3BlobContainer(BlobPath.EMPTY, blobStore).writeBlobAtomic(
                randomPurpose(),
                randomIdentifier("blob-"),
                blobSize,
                (offset, length) -> {
                    throw new AssertionError("no part of the blob should be read");
                },
                false,
                Runnable::run
            )
        );
        assertEquals(
            "Multipart upload request size [" + blobSize + "] can't be uploaded in at most [" + maxParts + "] parts no larger than 5gb",
            e.getMessage()
        );
        // the upload is rejected before a client is obtained, so no request is sent and there is no multipart upload to abort
        verify(blobStore, never()).clientReference();
    }

    /**
     * Asserts that the parts are consecutive ranges that start at the beginning of the blob and end at its end, and that every part
     * has the expected size except for the last one, which may be smaller.
     *
     * @param ranges the offset and the length of each part, in any order
     */
    private static void assertPartsCoverBlob(List<long[]> ranges, long blobSize, long expectedPartSize) {
        final List<long[]> sortedRanges = new ArrayList<>(ranges);
        sortedRanges.sort(Comparator.comparingLong(range -> range[0]));
        long expectedOffset = 0;
        for (int i = 0; i < sortedRanges.size(); i++) {
            final long offset = sortedRanges.get(i)[0];
            final long length = sortedRanges.get(i)[1];
            assertEquals("offset of part " + i, expectedOffset, offset);
            if (i < sortedRanges.size() - 1) {
                assertEquals("length of part " + i, expectedPartSize, length);
            } else {
                assertThat("length of the last part", length, greaterThan(0L));
                assertThat("length of the last part", length, lessThanOrEqualTo(expectedPartSize));
            }
            expectedOffset += length;
        }
        assertEquals(blobSize, expectedOffset);
    }

    public void testNumberOfMultipartsWithZeroPartSize() {
        final IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> S3BlobContainer.numberOfMultiparts(randomNonNegativeLong(), 0L)
        );
        assertEquals("Part size must be greater than zero", e.getMessage());
    }

    public void testNumberOfMultiparts() {
        final ByteSizeUnit unit = randomFrom(ByteSizeUnit.BYTES, ByteSizeUnit.KB, ByteSizeUnit.MB, ByteSizeUnit.GB);
        final long size = unit.toBytes(randomIntBetween(2, 1000));
        final int factor = randomIntBetween(2, 10);

        // Fits in 1 empty part
        assertNumberOfMultiparts(1, 0L, 0L, size);

        // Fits in 1 part exactly
        assertNumberOfMultiparts(1, size, size, size);
        assertNumberOfMultiparts(1, size, size, size * factor);

        // Fits in N parts exactly
        assertNumberOfMultiparts(factor, size, size * factor, size);

        // Fits in N parts plus a bit more
        final long remaining = randomIntBetween(1, (size > Integer.MAX_VALUE) ? Integer.MAX_VALUE : (int) size - 1);
        assertNumberOfMultiparts(factor + 1, remaining, (size * factor) + remaining, size);
    }

    public void testInitCannedACL() {
        String[] aclList = new String[] {
            "private",
            "public-read",
            "public-read-write",
            "authenticated-read",
            "bucket-owner-read",
            "bucket-owner-full-control" };

        // empty acl
        assertThat(S3BlobStore.initCannedACL(null), equalTo(ObjectCannedACL.PRIVATE));
        assertThat(S3BlobStore.initCannedACL(""), equalTo(ObjectCannedACL.PRIVATE));

        // it should init cannedACL correctly
        for (String aclString : aclList) {
            ObjectCannedACL acl = S3BlobStore.initCannedACL(aclString);
            assertThat(acl.toString(), equalTo(aclString));
        }

        // it should accept all aws cannedACLs
        for (ObjectCannedACL awsList : ObjectCannedACL.values()) {
            ObjectCannedACL acl = S3BlobStore.initCannedACL(awsList.toString());
            assertThat(acl, equalTo(awsList));
        }
    }

    public void testInvalidCannedACL() {
        BlobStoreException ex = expectThrows(BlobStoreException.class, () -> S3BlobStore.initCannedACL("test_invalid"));
        assertThat(ex.getMessage(), equalTo("cannedACL is not valid: [test_invalid]"));
    }

    public void testInitStorageClassForAllowList() {
        // it should default to `standard`
        assertThat(S3BlobStore.initStorageClass(null, true), equalTo(StorageClass.STANDARD));
        assertThat(S3BlobStore.initStorageClass("", true), equalTo(StorageClass.STANDARD));

        for (final String name : EnumSet.allOf(StorageClass.class)
            .stream()
            .filter(S3BlobStore.ALLOWED_STORAGE_CLASSES::contains)
            .map(Enum::name)
            .toList()) {
            assertThat(S3BlobStore.initStorageClass(name, true), equalTo(StorageClass.valueOf(name)));
        }
    }

    public void testCaseInsensitiveStorageClass() {
        assertThat(S3BlobStore.initStorageClass("sTandaRd", true), equalTo(StorageClass.STANDARD));
        assertThat(S3BlobStore.initStorageClass("sTandaRd_Ia", true), equalTo(StorageClass.STANDARD_IA));
        assertThat(S3BlobStore.initStorageClass("oNeZoNe_iA", true), equalTo(StorageClass.ONEZONE_IA));
        assertThat(S3BlobStore.initStorageClass("reduCED_redundancy", true), equalTo(StorageClass.REDUCED_REDUNDANCY));
        assertThat(S3BlobStore.initStorageClass("intelLigeNt_tieriNG", true), equalTo(StorageClass.INTELLIGENT_TIERING));
        assertThat(S3BlobStore.initStorageClass("oUtPoSts", true), equalTo(StorageClass.OUTPOSTS));
        assertThat(S3BlobStore.initStorageClass("glaCiEr_iR", true), equalTo(StorageClass.GLACIER_IR));
        assertThat(S3BlobStore.initStorageClass("SnOw", true), equalTo(StorageClass.SNOW));
    }

    public void testInvalidStorageClass() {
        BlobStoreException ex = expectThrows(BlobStoreException.class, () -> S3BlobStore.initStorageClass("whatever", false));
        assertThat(ex.getMessage(), equalTo("`whatever` is not a known S3 Storage Class."));
    }

    public void testDisallowedKnownStorageClassesInAllowList() {
        for (final String name : EnumSet.allOf(StorageClass.class)
            .stream()
            .filter(
                storageClass -> StorageClass.UNKNOWN_TO_SDK_VERSION.equals(storageClass) == false
                    && S3BlobStore.ALLOWED_STORAGE_CLASSES.contains(storageClass) == false
            )
            .map(Enum::name)
            .toList()) {
            BlobStoreException ex = expectThrows(BlobStoreException.class, () -> S3BlobStore.initStorageClass(name, true));
            assertThat(ex.getMessage(), equalTo("`" + name + "` is not an allowed S3 Storage Class."));
        }
    }

    public void testRejectGlacierStorageClassForNonAllowList() {
        BlobStoreException ex = expectThrows(BlobStoreException.class, () -> S3BlobStore.initStorageClass("glacier", false));
        assertThat(ex.getMessage(), equalTo("Glacier storage class is not supported"));
    }

    private static void assertNumberOfMultiparts(final int expectedParts, final long expectedRemaining, long totalSize, long partSize) {
        final Tuple<Long, Long> result = S3BlobContainer.numberOfMultiparts(totalSize, partSize);

        assertEquals("Expected number of parts [" + expectedParts + "] but got [" + result.v1() + "]", expectedParts, (long) result.v1());
        assertEquals("Expected remaining [" + expectedRemaining + "] but got [" + result.v2() + "]", expectedRemaining, (long) result.v2());
    }
}
