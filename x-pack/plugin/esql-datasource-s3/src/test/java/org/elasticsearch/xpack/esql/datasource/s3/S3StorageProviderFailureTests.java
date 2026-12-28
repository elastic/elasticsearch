/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.s3;

import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.http.SdkHttpResponse;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.HeadBucketRequest;
import software.amazon.awssdk.services.s3.model.HeadObjectRequest;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.sts.StsClient;
import software.amazon.awssdk.services.sts.model.GetCallerIdentityResponse;
import software.amazon.awssdk.services.sts.model.StsException;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.datasources.StorageIterator;
import org.elasticsearch.xpack.esql.datasources.StorageProviderRegistry;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalCredentialsExpiredException;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalUnavailableException;
import org.elasticsearch.xpack.esql.datasources.spi.InvalidListingContinuationException;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProviderFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.instanceOf;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class S3StorageProviderFailureTests extends ESTestCase {

    private static final StoragePath PATH = StoragePath.of("s3://test-bucket/data/file.parquet");
    private static final StoragePath PREFIX = StoragePath.of("s3://test-bucket/data");

    public void testNullConfigurationNamesTheMissingAuthSettings() {
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> new S3StorageProvider((S3Configuration) null));
        assertEquals(S3Configuration.UNRESOLVED_AUTH_MESSAGE, e.getMessage());
    }

    public void testExistsTypesEveryRetryableStatus() {
        for (int status : new int[] { 429, 500, 502, 503, 504 }) {
            S3Client client = mock(S3Client.class);
            S3Exception failure = s3Failure(status, status == 503 ? "3" : null);
            when(client.headObject(any(HeadObjectRequest.class))).thenThrow(failure);

            S3StorageProvider provider = S3StorageProvider.forTesting(client, null);
            ExternalUnavailableException thrown = expectThrows(ExternalUnavailableException.class, () -> provider.exists(PATH));

            assertSame(failure, thrown.getCause());
            assertEquals(RestStatus.SERVICE_UNAVAILABLE, thrown.status());
            assertEquals(ExternalUnavailableException.isThrottlingStatus(status), thrown.throttling());
            assertEquals(status == 503 ? 3000L : 0L, thrown.retryAfterMs());
        }
    }

    public void testExistsRangeFallbackTypesRetryableFailure() {
        S3Client client = mock(S3Client.class);
        when(client.headObject(any(HeadObjectRequest.class))).thenThrow(s3Failure(403, null));
        S3Exception unavailable = s3Failure(503, null);
        when(client.getObject(any(GetObjectRequest.class))).thenThrow(unavailable);

        S3StorageProvider provider = S3StorageProvider.forTesting(client, null);
        ExternalUnavailableException thrown = expectThrows(ExternalUnavailableException.class, () -> provider.exists(PATH));

        assertSame(unavailable, thrown.getCause());
        assertEquals(RestStatus.SERVICE_UNAVAILABLE, thrown.status());
        assertTrue(thrown.throttling());
    }

    public void testLazyListingTypesEveryRetryableStatus() throws IOException {
        for (int status : new int[] { 429, 500, 502, 503, 504 }) {
            S3Client client = mock(S3Client.class);
            S3Exception failure = s3Failure(status, null);
            when(client.listObjectsV2(any(ListObjectsV2Request.class))).thenThrow(failure);

            S3StorageProvider provider = S3StorageProvider.forTesting(client, null);
            try (StorageIterator iterator = provider.listObjects(PREFIX, true)) {
                ExternalUnavailableException thrown = expectThrows(ExternalUnavailableException.class, iterator::hasNext);
                assertSame(failure, thrown.getCause());
                assertEquals(RestStatus.SERVICE_UNAVAILABLE, thrown.status());
                assertEquals(ExternalUnavailableException.isThrottlingStatus(status), thrown.throttling());
            }
        }
    }

    public void testLazyListingRetriesMappedFailureOnSameIterator() throws IOException {
        S3Client client = mock(S3Client.class);
        when(client.listObjectsV2(any(ListObjectsV2Request.class))).thenThrow(s3Failure(500, null))
            .thenReturn(ListObjectsV2Response.builder().contents(java.util.List.of()).isTruncated(false).build());

        try (StorageProviderRegistry registry = new StorageProviderRegistry(Settings.EMPTY)) {
            registry.registerFactory("s3", StorageProviderFactory.noConfigKeys(() -> S3StorageProvider.forTesting(client, null)));
            StorageProvider provider = registry.provider(PREFIX);
            try (StorageIterator iterator = provider.listObjects(PREFIX, true)) {
                assertFalse(iterator.hasNext());
            }
        }

        verify(client, times(2)).listObjectsV2(any(ListObjectsV2Request.class));
    }

    public void testExistsTypesSdkClientTransportFailure() {
        S3Client client = mock(S3Client.class);
        SdkClientException failure = transportWrap();
        when(client.headObject(any(HeadObjectRequest.class))).thenThrow(failure);

        S3StorageProvider provider = S3StorageProvider.forTesting(client, null);
        ExternalUnavailableException thrown = expectThrows(ExternalUnavailableException.class, () -> provider.exists(PATH));

        assertSame(failure, thrown.getCause());
        assertEquals(RestStatus.SERVICE_UNAVAILABLE, thrown.status());
        assertFalse(thrown.throttling());
    }

    public void testLazyListingTypesSdkClientTransportFailure() throws IOException {
        S3Client client = mock(S3Client.class);
        SdkClientException failure = transportWrap();
        when(client.listObjectsV2(any(ListObjectsV2Request.class))).thenThrow(failure);

        S3StorageProvider provider = S3StorageProvider.forTesting(client, null);
        try (StorageIterator iterator = provider.listObjects(PREFIX, true)) {
            ExternalUnavailableException thrown = expectThrows(ExternalUnavailableException.class, iterator::hasNext);
            assertSame(failure, thrown.getCause());
            assertEquals(RestStatus.SERVICE_UNAVAILABLE, thrown.status());
            assertFalse(thrown.throttling());
        }
    }

    public void testLazyListingRetriesSdkClientTransportFailureOnSameIterator() throws IOException {
        S3Client client = mock(S3Client.class);
        when(client.listObjectsV2(any(ListObjectsV2Request.class))).thenThrow(transportWrap())
            .thenReturn(ListObjectsV2Response.builder().contents(java.util.List.of()).isTruncated(false).build());

        try (StorageProviderRegistry registry = new StorageProviderRegistry(Settings.EMPTY)) {
            registry.registerFactory("s3", StorageProviderFactory.noConfigKeys(() -> S3StorageProvider.forTesting(client, null)));
            StorageProvider provider = registry.provider(PREFIX);
            try (StorageIterator iterator = provider.listObjects(PREFIX, true)) {
                assertFalse(iterator.hasNext());
            }
        }

        verify(client, times(2)).listObjectsV2(any(ListObjectsV2Request.class));
    }

    public void testListingExpiredTokenThrowsTypedException() throws IOException {
        S3Client client = mock(S3Client.class);
        S3Exception expired = s3FailureWithErrorCode(400, "ExpiredToken", null);
        when(client.listObjectsV2(any(ListObjectsV2Request.class))).thenThrow(expired);

        S3StorageProvider provider = S3StorageProvider.forTesting(client, null);
        try (StorageIterator iterator = provider.listObjects(PREFIX, true)) {
            ExternalCredentialsExpiredException thrown = expectThrows(ExternalCredentialsExpiredException.class, iterator::hasNext);
            assertSame(expired, thrown.getCause());
            assertThat(thrown.getMessage(), containsString("expired or invalid"));
            assertThat(thrown.getMessage(), containsString("Refresh the data source credentials"));
            assertEquals(RestStatus.BAD_REQUEST, thrown.status());
        }
        verify(client, never()).headBucket(any(HeadBucketRequest.class));
    }

    public void testExistsExpiredTokenThrowsTypedException() {
        S3Client client = mock(S3Client.class);
        S3Exception expired = s3FailureWithErrorCode(400, "ExpiredToken", null);
        when(client.headObject(any(HeadObjectRequest.class))).thenThrow(expired);

        S3StorageProvider provider = S3StorageProvider.forTesting(client, null);
        ExternalCredentialsExpiredException thrown = expectThrows(ExternalCredentialsExpiredException.class, () -> provider.exists(PATH));
        assertSame(expired, thrown.getCause());
        assertThat(thrown.getMessage(), containsString("expired or invalid"));
        verify(client, never()).headBucket(any(HeadBucketRequest.class));
    }

    public void testExpiredTokenDoesNotTriggerHeadBucket() throws IOException {
        S3Client client = mock(S3Client.class);
        when(client.headObject(any(HeadObjectRequest.class))).thenThrow(s3FailureWithErrorCode(400, "ExpiredToken", null));
        when(client.listObjectsV2(any(ListObjectsV2Request.class))).thenThrow(s3FailureWithErrorCode(400, "ExpiredToken", null));

        try (S3StorageProvider provider = S3StorageProvider.forTesting(client, null)) {
            expectThrows(ExternalCredentialsExpiredException.class, () -> provider.exists(PATH));
            try (StorageIterator iterator = provider.listObjects(PREFIX, true)) {
                expectThrows(ExternalCredentialsExpiredException.class, iterator::hasNext);
            }
            verify(client, never()).headBucket(any(HeadBucketRequest.class));
        }
    }

    public void testListingAuthorizationHeaderMalformedIsNotExpiry() throws IOException {
        S3Client client = mock(S3Client.class);
        S3Exception authMalformed = s3FailureWithErrorCode(400, "AuthorizationHeaderMalformed", "eu-west-1");
        when(client.listObjectsV2(any(ListObjectsV2Request.class))).thenThrow(authMalformed);

        S3StorageProvider provider = S3StorageProvider.forTesting(client, null);
        try (StorageIterator iterator = provider.listObjects(PREFIX, true)) {
            UncheckedIOException thrown = expectThrows(UncheckedIOException.class, iterator::hasNext);
            assertNull(ExceptionsHelper.unwrap(thrown, ExternalCredentialsExpiredException.class));
            assertThat(thrown.getCause(), instanceOf(IOException.class));
            assertSame(authMalformed, thrown.getCause().getCause());
        }
    }

    /**
     * {@code SignatureDoesNotMatch} (wrong credentials) must NOT trigger a HeadBucket
     * region-discovery attempt — only {@code AuthorizationHeaderMalformed} should.
     */
    public void testSignatureDoesNotMatchDoesNotTriggerHeadBucket() throws IOException {
        S3Client client = mock(S3Client.class);
        S3Exception sigFailure = s3FailureWithErrorCode(400, "SignatureDoesNotMatch", null);
        when(client.headObject(any(HeadObjectRequest.class))).thenThrow(sigFailure);

        try (S3StorageProvider provider = S3StorageProvider.forTesting(client, null)) {
            IOException thrown = expectThrows(IOException.class, () -> provider.exists(PATH));

            verify(client, never()).headBucket(any(HeadBucketRequest.class));
            assertThat(thrown.getCause(), instanceOf(S3Exception.class));
            assertSame(sigFailure, thrown.getCause());
        }
    }

    /**
     * Injected-client tests do not run {@link BucketRegionResolver}; a wrong-region 400 must
     * propagate without a HeadBucket probe.
     */
    public void testAuthorizationHeaderMalformedOnInjectedClientPropagatesError() {
        S3Client client = mock(S3Client.class);
        S3Exception authMalformed = s3FailureWithErrorCode(400, "AuthorizationHeaderMalformed", "eu-west-1");
        when(client.headObject(any(HeadObjectRequest.class))).thenThrow(authMalformed);

        S3StorageProvider provider = S3StorageProvider.forTesting(client, null);
        IOException thrown = expectThrows(IOException.class, () -> provider.exists(PATH));

        verify(client, never()).headBucket(any(HeadBucketRequest.class));
        assertSame(authMalformed, thrown.getCause());
    }

    private static SdkClientException transportWrap() {
        return SdkClientException.create("Unable to execute HTTP request", new IOException("The target server failed to respond"));
    }

    /**
     * Builds an {@link S3Exception} with an explicit AWS error code and an optional
     * {@code x-amz-bucket-region} response header (used by HeadBucket region-discovery tests).
     */
    private static S3Exception s3FailureWithErrorCode(int status, String errorCode, String bucketRegionHeader) {
        SdkHttpResponse.Builder response = SdkHttpResponse.builder().statusCode(status);
        if (bucketRegionHeader != null) {
            response.appendHeader("x-amz-bucket-region", bucketRegionHeader);
        }
        return (S3Exception) S3Exception.builder()
            .statusCode(status)
            .message(errorCode)
            .awsErrorDetails(AwsErrorDetails.builder().errorCode(errorCode).sdkHttpResponse(response.build()).build())
            .build();
    }

    private static S3Exception s3Failure(int status, String retryAfter) {
        SdkHttpResponse.Builder response = SdkHttpResponse.builder().statusCode(status);
        if (retryAfter != null) {
            response.appendHeader("Retry-After", retryAfter);
        }
        return (S3Exception) S3Exception.builder()
            .statusCode(status)
            .message("S3 failure")
            .awsErrorDetails(AwsErrorDetails.builder().sdkHttpResponse(response.build()).build())
            .build();
    }

    public void testTestConnectionAnonymousSkipsProbe() {
        S3Configuration config = S3Configuration.fromFields(null, null, null, null, "anonymous");
        S3StorageProvider provider = new S3StorageProvider(config, null);
        // No credentials to verify: returns without building an STS client.
        provider.testConnection();
    }

    public void testTestConnectionNonAwsEndpointWithoutStsEndpointSkipsProbe() {
        // S3-compatible stores (MinIO and similar) do not implement the Security Token Service.
        S3Configuration config = S3Configuration.fromFields("key", "secret", "http://localhost:9000", null);
        assertTrue(S3StorageProvider.shouldSkipConnectionTest(config));
        new S3StorageProvider(config, null).testConnection();
    }

    public void testTestConnectionAwsEndpointIsProbed() {
        for (String endpoint : new String[] {
            "https://s3.eu-west-1.amazonaws.com",
            "https://s3.eu-west-1.amazonaws.com.",
            "https://bucket.vpce-0123456789abcdef-abcdefgh.s3.eu-west-1.vpce.amazonaws.com",
            "https://s3.cn-north-1.amazonaws.com.cn",
            "https://S3.US-GOV-WEST-1.AMAZONAWS.COM" }) {
            assertFalse(endpoint, S3StorageProvider.shouldSkipConnectionTest(S3Configuration.fromFields("key", "secret", endpoint, null)));
        }
    }

    public void testTestConnectionNonAwsEndpointWithStsEndpointIsProbed() {
        S3Configuration config = S3Configuration.fromFederatedFields(
            "arn:aws:iam::123456789012:role/r",
            null,
            null,
            "https://sts.example.com",
            null,
            "http://localhost:9000",
            null
        );
        assertFalse(S3StorageProvider.shouldSkipConnectionTest(config));
    }

    /**
     * Hosts under amazonaws.com that are not AWS S3 endpoints may front an S3-compatible store: not probed. That includes
     * EC2 and load balancer names, even one whose name starts with {@code s3-}, and a bucket-prefixed host.
     */
    public void testTestConnectionNonS3AwsHostIsSkipped() {
        for (String endpoint : new String[] {
            "http://ec2-198-51-100-1.compute-1.amazonaws.com:9000",
            "https://my-lb-123.us-east-1.elb.amazonaws.com",
            "https://s3-minio-123.us-east-1.elb.amazonaws.com",
            "https://logs-cn-north-1.s3.us-east-1.amazonaws.com" }) {
            assertTrue(endpoint, S3StorageProvider.shouldSkipConnectionTest(S3Configuration.fromFields("key", "secret", endpoint, null)));
        }
    }

    public void testRegionFromAwsEndpoint() {
        assertEquals("eu-west-1", S3StorageProvider.regionFromAwsEndpoint("https://s3.eu-west-1.amazonaws.com"));
        assertEquals("eu-west-1", S3StorageProvider.regionFromAwsEndpoint("https://s3.eu-west-1.amazonaws.com."));
        assertEquals("cn-north-1", S3StorageProvider.regionFromAwsEndpoint("https://s3.cn-north-1.amazonaws.com.cn"));
        assertEquals("us-gov-west-1", S3StorageProvider.regionFromAwsEndpoint("https://s3.us-gov-west-1.amazonaws.com"));
        assertEquals("us-gov-west-1", S3StorageProvider.regionFromAwsEndpoint("https://S3.US-GOV-WEST-1.AMAZONAWS.COM"));
        assertEquals("eu-west-1", S3StorageProvider.regionFromAwsEndpoint("https://bucket.vpce-0123-abcd.s3.eu-west-1.vpce.amazonaws.com"));
        assertEquals("us-west-2", S3StorageProvider.regionFromAwsEndpoint("https://s3-us-west-2.amazonaws.com"));
        assertNull("global endpoint names no region", S3StorageProvider.regionFromAwsEndpoint("https://s3.amazonaws.com"));
        assertNull("not an S3 host", S3StorageProvider.regionFromAwsEndpoint("http://ec2-198-51-100-1.compute-1.amazonaws.com:9000"));
        assertNull(
            "S3-prefixed load balancer",
            S3StorageProvider.regionFromAwsEndpoint("https://s3-minio-123.us-east-1.elb.amazonaws.com")
        );
        assertNull(
            "a region-shaped bucket name is not an endpoint",
            S3StorageProvider.regionFromAwsEndpoint("https://logs-cn-north-1.s3.amazonaws.com")
        );
        assertNull("not an AWS host", S3StorageProvider.regionFromAwsEndpoint("https://s3.eu-west-1.example.com"));
        assertNull(S3StorageProvider.regionFromAwsEndpoint(null));
    }

    public void testStsClientRegionFromAwsEndpoint() {
        AwsCredentialsProvider creds = StaticCredentialsProvider.create(AwsBasicCredentials.create("key", "secret"));
        S3Configuration china = S3Configuration.fromFields("key", "secret", "https://s3.cn-north-1.amazonaws.com.cn", null);
        try (StsClient sts = S3StorageProvider.buildStsClient(china, creds, 1)) {
            assertEquals(Region.CN_NORTH_1, sts.serviceClientConfiguration().region());
        }
        // An explicit region still wins over the endpoint.
        S3Configuration explicit = S3Configuration.fromFields("key", "secret", "https://s3.cn-north-1.amazonaws.com.cn", "cn-northwest-1");
        try (StsClient sts = S3StorageProvider.buildStsClient(explicit, creds, 1)) {
            assertEquals(Region.CN_NORTHWEST_1, sts.serviceClientConfiguration().region());
        }
    }

    public void testTestConnectionLookalikeAwsHostIsSkipped() {
        assertTrue(
            S3StorageProvider.shouldSkipConnectionTest(
                S3Configuration.fromFields("key", "secret", "https://amazonaws.com.evil.example", null)
            )
        );
    }

    public void testTestConnectionCallsGetCallerIdentity() {
        // Mock needed: StsClient would call the real Security Token Service; no local fake exists for it.
        StsClient sts = mock(StsClient.class);
        when(sts.getCallerIdentity()).thenReturn(GetCallerIdentityResponse.builder().arn("arn:aws:iam::123456789012:user/u").build());
        S3StorageProvider provider = new S3StorageProvider(S3Configuration.fromFields("key", "secret", null, null), null);
        provider.testConnection(sts);
        verify(sts).getCallerIdentity();
    }

    public void testTestConnectionFailurePropagatesAwsMessage() {
        // Mock needed: StsClient would call the real Security Token Service; no local fake exists for it.
        StsClient sts = mock(StsClient.class);
        StsException invalidToken = (StsException) StsException.builder()
            .statusCode(403)
            .message("The security token included in the request is invalid.")
            .awsErrorDetails(AwsErrorDetails.builder().errorCode("InvalidClientTokenId").build())
            .build();
        when(sts.getCallerIdentity()).thenThrow(invalidToken);
        S3StorageProvider provider = new S3StorageProvider(S3Configuration.fromFields("key", "secret", null, null), null);
        StsException ex = expectThrows(StsException.class, () -> provider.testConnection(sts));
        assertThat(ex.getMessage(), containsString("The security token included in the request is invalid."));
    }

    public void testStsClientRegionAndEndpoint() {
        AwsCredentialsProvider creds = StaticCredentialsProvider.create(AwsBasicCredentials.create("key", "secret"));
        // sts_region wins over region; sts_endpoint is honored.
        S3Configuration federated = S3Configuration.fromFederatedFields(
            "arn:aws:iam::123456789012:role/r",
            null,
            null,
            "https://sts.eu-west-3.amazonaws.com",
            "eu-west-3",
            null,
            "us-west-2"
        );
        try (StsClient sts = S3StorageProvider.buildStsClient(federated, creds, 1)) {
            assertEquals(Region.EU_WEST_3, sts.serviceClientConfiguration().region());
            assertEquals(URI.create("https://sts.eu-west-3.amazonaws.com"), sts.serviceClientConfiguration().endpointOverride().get());
        }
        // No sts_region: falls back to region.
        try (StsClient sts = S3StorageProvider.buildStsClient(S3Configuration.fromFields("key", "secret", null, "us-west-2"), creds, 1)) {
            assertEquals(Region.US_WEST_2, sts.serviceClientConfiguration().region());
            assertTrue(sts.serviceClientConfiguration().endpointOverride().isEmpty());
        }
        // Neither: us-east-1.
        try (StsClient sts = S3StorageProvider.buildStsClient(S3Configuration.fromFields("key", "secret", null, null), creds, 1)) {
            assertEquals(Region.US_EAST_1, sts.serviceClientConfiguration().region());
        }
    }

    public void testListObjectsPageContinuationTokenRejectionClassification() throws IOException {
        S3Client client = mock(S3Client.class);
        S3StorageProvider provider = S3StorageProvider.forTesting(client, null);

        // AWS 400 InvalidArgument mentioning continuation token on resumed page -> InvalidListingContinuationException.
        S3Exception tokenRejected = s3FailureWithErrorCodeAndMessage(
            400,
            "InvalidArgument",
            "The continuation token provided is incorrect"
        );
        when(client.listObjectsV2(any(ListObjectsV2Request.class))).thenThrow(tokenRejected);
        InvalidListingContinuationException thrown = expectThrows(
            InvalidListingContinuationException.class,
            () -> provider.listObjectsPage(PREFIX, "", true, "tok-1")
        );
        assertSame(tokenRejected, thrown.getCause());

        // Same error without a continuation token (page 1) is NOT a token rejection.
        IOException pageOneErr = expectThrows(IOException.class, () -> provider.listObjectsPage(PREFIX, "", true, null));
        assertFalse(pageOneErr instanceof InvalidListingContinuationException);

        // Generic 400 InvalidArgument without continuation-token wording stays plain IOException.
        when(client.listObjectsV2(any(ListObjectsV2Request.class))).thenThrow(
            s3FailureWithErrorCodeAndMessage(400, "InvalidArgument", "Invalid prefix parameter")
        );
        IOException genericArg = expectThrows(IOException.class, () -> provider.listObjectsPage(PREFIX, "", true, "tok-1"));
        assertFalse(genericArg instanceof InvalidListingContinuationException);

        // InvalidRequest and non-S3 error code InvalidContinuationToken stay plain IOException.
        for (String code : new String[] { "InvalidRequest", "InvalidContinuationToken" }) {
            when(client.listObjectsV2(any(ListObjectsV2Request.class))).thenThrow(
                s3FailureWithErrorCodeAndMessage(400, code, "The continuation token provided is incorrect")
            );
            IOException nonMatch = expectThrows(IOException.class, () -> provider.listObjectsPage(PREFIX, "", true, "tok-1"));
            assertFalse(
                code + " must not map to InvalidListingContinuationException",
                nonMatch instanceof InvalidListingContinuationException
            );
        }

        // InvalidToken stays ExternalCredentialsExpiredException (expired STS/session credentials, not continuation token).
        when(client.listObjectsV2(any(ListObjectsV2Request.class))).thenThrow(
            s3FailureWithErrorCodeAndMessage(400, "InvalidToken", "The continuation token provided is incorrect")
        );
        expectThrows(ExternalCredentialsExpiredException.class, () -> provider.listObjectsPage(PREFIX, "", true, "tok-1"));
    }

    private static S3Exception s3FailureWithErrorCodeAndMessage(int status, String errorCode, String message) {
        return (S3Exception) S3Exception.builder()
            .statusCode(status)
            .message(message)
            .awsErrorDetails(
                AwsErrorDetails.builder()
                    .errorCode(errorCode)
                    .errorMessage(message)
                    .sdkHttpResponse(SdkHttpResponse.builder().statusCode(status).build())
                    .build()
            )
            .build();
    }

}
