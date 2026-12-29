/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.s3;

import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.http.SdkHttpResponse;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.model.S3Object;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.datasources.StorageEntry;
import org.elasticsearch.xpack.esql.datasources.spi.InvalidListingContinuationException;
import org.elasticsearch.xpack.esql.datasources.spi.KeyRangeUnsupportedException;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider.ListingPage;
import org.mockito.ArgumentCaptor;

import java.io.IOException;
import java.time.Instant;
import java.util.List;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/** Unit tests for {@link S3StorageProvider#listObjectsRangePage}. */
public class S3RangeListingTests extends ESTestCase {

    private static final StoragePath DIR = StoragePath.of("s3://test-bucket/data");

    public void testSupportsKeyRangeListing() {
        S3StorageProvider provider = S3StorageProvider.forTesting(mock(S3Client.class), null);
        assertTrue(provider.supportsKeyRangeListing());
        assertTrue(provider.listsInKeyOrder());
    }

    public void testSendsStartAfterOnEveryPageAndTrimsEndInclusive() throws IOException {
        S3Client client = mock(S3Client.class);
        ListObjectsV2Response response = ListObjectsV2Response.builder()
            .contents(obj("data/p-2"), obj("data/p-3"), obj("data/p-4"))
            .isTruncated(true)
            .nextContinuationToken("next-tok")
            .build();
        when(client.listObjectsV2(any(ListObjectsV2Request.class))).thenReturn(response);

        S3StorageProvider provider = S3StorageProvider.forTesting(client, null);
        ListingPage page = provider.listObjectsRangePage(DIR, "p-", true, "data/p-1", "data/p-3", 5, "tok-1");

        assertEquals(
            List.of("s3://test-bucket/data/p-2", "s3://test-bucket/data/p-3"),
            page.entries().stream().map(e -> e.path().toString()).toList()
        );
        assertNull("nextToken must clear once a key > endInclusive is observed", page.nextToken());

        ArgumentCaptor<ListObjectsV2Request> captor = ArgumentCaptor.forClass(ListObjectsV2Request.class);
        verify(client).listObjectsV2(captor.capture());
        ListObjectsV2Request req = captor.getValue();
        assertEquals("test-bucket", req.bucket());
        assertEquals("data/p-", req.prefix());
        assertEquals("data/p-1", req.startAfter());
        assertEquals(Integer.valueOf(5), req.maxKeys());
        assertEquals("tok-1", req.continuationToken());
    }

    public void testUtf8OrderTrimOnBmpVsSupplementary() throws IOException {
        S3Client client = mock(S3Client.class);
        ListObjectsV2Response response = ListObjectsV2Response.builder()
            .contents(obj("data/k-\uFFFF"), obj("data/k-\uD800\uDC00"), obj("data/k-\uD83D\uDE00"))
            .isTruncated(true)
            .nextContinuationToken("tok-more")
            .build();
        when(client.listObjectsV2(any(ListObjectsV2Request.class))).thenReturn(response);

        S3StorageProvider provider = S3StorageProvider.forTesting(client, null);
        ListingPage page = provider.listObjectsRangePage(DIR, "k-", false, "data/k-\uE000", "data/k-\uD800\uDC00", 10, null);

        // U+E000 < U+FFFF < U+10000 < U+1F600 in UTF-8 order.
        assertEquals(
            List.of("s3://test-bucket/data/k-\uFFFF", "s3://test-bucket/data/k-\uD800\uDC00"),
            page.entries().stream().map(StorageEntry::path).map(StoragePath::toString).toList()
        );
        assertNull(page.nextToken());
    }

    public void testIgnoredStartAfterThrowsKeyRangeUnsupportedException() {
        S3Client client = mock(S3Client.class);
        ListObjectsV2Response response = ListObjectsV2Response.builder()
            .contents(obj("data/p-1"), obj("data/p-2"))
            .isTruncated(false)
            .build();
        when(client.listObjectsV2(any(ListObjectsV2Request.class))).thenReturn(response);

        S3StorageProvider provider = S3StorageProvider.forTesting(client, null);
        expectThrows(KeyRangeUnsupportedException.class, () -> provider.listObjectsRangePage(DIR, "p-", true, "data/p-1", null, 10, null));
    }

    public void testErrorTranslationDistinguishesKeyRangeFromContinuationToken() {
        S3Client client = mock(S3Client.class);
        when(client.listObjectsV2(any(ListObjectsV2Request.class))).thenThrow(s3Error(400, "InvalidArgument", "Unknown param start-after"));
        S3StorageProvider provider = S3StorageProvider.forTesting(client, null);
        expectThrows(KeyRangeUnsupportedException.class, () -> provider.listObjectsRangePage(DIR, "", true, "data/a", null, 10, null));

        S3Client notImplClient = mock(S3Client.class);
        when(notImplClient.listObjectsV2(any(ListObjectsV2Request.class))).thenThrow(s3Error(501, "NotImplemented", "Not implemented"));
        S3StorageProvider notImplProvider = S3StorageProvider.forTesting(notImplClient, null);
        expectThrows(
            KeyRangeUnsupportedException.class,
            () -> notImplProvider.listObjectsRangePage(DIR, "", true, "data/a", null, 10, null)
        );

        S3Client badTokenClient = mock(S3Client.class);
        when(badTokenClient.listObjectsV2(any(ListObjectsV2Request.class))).thenThrow(
            s3Error(400, "InvalidArgument", "The continuation token provided is incorrect")
        );
        S3StorageProvider badTokenProvider = S3StorageProvider.forTesting(badTokenClient, null);
        expectThrows(
            InvalidListingContinuationException.class,
            () -> badTokenProvider.listObjectsRangePage(DIR, "", true, "data/a", null, 10, "expired-tok")
        );

        S3Client page2InvalidArgClient = mock(S3Client.class);
        when(page2InvalidArgClient.listObjectsV2(any(ListObjectsV2Request.class))).thenThrow(
            s3Error(400, "InvalidArgument", "Invalid parameter on page 2")
        );
        S3StorageProvider page2Provider = S3StorageProvider.forTesting(page2InvalidArgClient, null);
        IOException page2Ex = expectThrows(
            IOException.class,
            () -> page2Provider.listObjectsRangePage(DIR, "", true, "data/a", null, 10, "page2-tok")
        );
        assertFalse(page2Ex instanceof KeyRangeUnsupportedException);
    }

    public void testListObjectsRangePageReturnsEmptyWithoutListForEmptyOrReversedBounds() throws IOException {
        S3Client client = mock(S3Client.class);
        S3StorageProvider provider = S3StorageProvider.forTesting(client, null);

        ListingPage equalBounds = provider.listObjectsRangePage(DIR, "p-", true, "data/p-1", "data/p-1", 10, null);
        assertEquals(List.of(), equalBounds.entries());
        assertNull(equalBounds.nextToken());

        ListingPage reversedBounds = provider.listObjectsRangePage(DIR, "p-", true, "data/p-2", "data/p-1", 10, "tok-ignored");
        assertEquals(List.of(), reversedBounds.entries());
        assertNull(reversedBounds.nextToken());

        verifyNoInteractions(client);
    }

    private static S3Object obj(String key) {
        return S3Object.builder().key(key).size(10L).lastModified(Instant.EPOCH).build();
    }

    private static S3Exception s3Error(int status, String code, String message) {
        SdkHttpResponse httpResponse = SdkHttpResponse.builder().statusCode(status).build();
        return (S3Exception) S3Exception.builder()
            .statusCode(status)
            .message(message)
            .awsErrorDetails(AwsErrorDetails.builder().errorCode(code).errorMessage(message).sdkHttpResponse(httpResponse).build())
            .build();
    }
}
