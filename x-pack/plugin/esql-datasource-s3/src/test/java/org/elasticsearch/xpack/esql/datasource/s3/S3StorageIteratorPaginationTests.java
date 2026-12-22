/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.s3;

import fixture.s3.S3ConsistencyModel;
import fixture.s3.S3HttpFixture;
import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.awscore.retry.AwsRetryStrategy;
import software.amazon.awssdk.core.async.AsyncResponseTransformer;
import software.amazon.awssdk.http.SdkHttpResponse;
import software.amazon.awssdk.retries.api.RetryStrategy;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.CommonPrefix;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.model.S3Object;

import com.carrotsearch.randomizedtesting.annotations.ThreadLeakFilters;
import com.sun.net.httpserver.HttpHandler;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.SuppressForbidden;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.datasources.BudgetedStorageProvider;
import org.elasticsearch.xpack.esql.datasources.DelegatingStorageProvider;
import org.elasticsearch.xpack.esql.datasources.FileSplitProvider;
import org.elasticsearch.xpack.esql.datasources.StorageEntry;
import org.elasticsearch.xpack.esql.datasources.StorageIterator;
import org.elasticsearch.xpack.esql.datasources.StorageRetryCancellation;
import org.elasticsearch.xpack.esql.datasources.spi.DirectBufferFactory;
import org.elasticsearch.xpack.esql.datasources.spi.DirectReadBuffer;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalPlanningIo;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalUnavailableException;
import org.elasticsearch.xpack.esql.datasources.spi.StorageChildren;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider.ListingPage;
import org.mockito.ArgumentCaptor;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.not;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Paging behaviour of the S3 listing paths. ListObjectsV2 bounds a page's key count only from above, so a page may
 * carry no keys while more follow; continuation is decided by the continuation token, never by whether the page had
 * entries. The S3 client is mocked because the shared {@code S3HttpHandler} fixture always answers a listing in a
 * single page and cannot script multi-page shapes.
 */
@ThreadLeakFilters(filters = { S3StorageObjectAsyncTests.DelaySchedulerThreadFilter.class })
public class S3StorageIteratorPaginationTests extends ESTestCase {

    private static final StoragePath PREFIX = StoragePath.of("s3://test-bucket/data");

    public void testMultiPageListingForwardsContinuationTokens() throws IOException {
        int pageCount = randomIntBetween(2, 6);
        List<ListObjectsV2Response> pages = new ArrayList<>();
        List<String> expected = new ArrayList<>();
        for (int i = 0; i < pageCount; i++) {
            expected.add("k" + i + ".csv");
            pages.add(
                i == pageCount - 1 ? lastPage(List.of("data/k" + i + ".csv")) : page(List.of("data/k" + i + ".csv"), "token-" + (i + 1))
            );
        }
        S3Client client = clientReturning(pages);

        assertEquals(expected, listNames(client));

        ArgumentCaptor<ListObjectsV2Request> requests = ArgumentCaptor.forClass(ListObjectsV2Request.class);
        verify(client, times(pageCount)).listObjectsV2(requests.capture());
        assertNull(requests.getAllValues().get(0).continuationToken());
        for (int i = 1; i < pageCount; i++) {
            assertEquals("token-" + i, requests.getAllValues().get(i).continuationToken());
        }
    }

    public void testMultiPageListingWithNamePrefixForwardsPrefixAndTokens() throws IOException {
        int pageCount = randomIntBetween(2, 6);
        List<ListObjectsV2Response> pages = new ArrayList<>();
        List<String> expected = new ArrayList<>();
        for (int i = 0; i < pageCount; i++) {
            expected.add("01_" + i + ".csv");
            pages.add(
                i == pageCount - 1 ? lastPage(List.of("data/01_" + i + ".csv")) : page(List.of("data/01_" + i + ".csv"), "token-" + (i + 1))
            );
        }
        S3Client client = clientReturning(pages);
        S3StorageProvider provider = S3StorageProvider.forTesting(client, null);
        List<String> names = new ArrayList<>();
        try (StorageIterator iterator = provider.listObjects(PREFIX, "01", true)) {
            while (iterator.hasNext()) {
                names.add(iterator.next().path().objectName());
            }
        }
        assertEquals(expected, names);

        ArgumentCaptor<ListObjectsV2Request> requests = ArgumentCaptor.forClass(ListObjectsV2Request.class);
        verify(client, times(pageCount)).listObjectsV2(requests.capture());
        for (int i = 0; i < pageCount; i++) {
            assertEquals("data/01", requests.getAllValues().get(i).prefix());
            assertEquals(i == 0 ? null : "token-" + i, requests.getAllValues().get(i).continuationToken());
        }
    }

    public void testEmptyTruncatedPageMidListingDoesNotEndListing() throws IOException {
        int emptyPages = randomIntBetween(1, 5);
        List<ListObjectsV2Response> pages = new ArrayList<>();
        pages.add(page(List.of("data/a.csv"), "token-1"));
        for (int i = 0; i < emptyPages; i++) {
            pages.add(page(List.of(), "token-" + (i + 2)));
        }
        pages.add(lastPage(List.of("data/b.csv")));
        S3Client client = clientReturning(pages);

        assertEquals(List.of("a.csv", "b.csv"), listNames(client));
        verify(client, times(pages.size())).listObjectsV2(any(ListObjectsV2Request.class));
    }

    public void testLeadingEmptyTruncatedPagesDoNotEndListing() throws IOException {
        int emptyPages = randomIntBetween(1, 5);
        List<ListObjectsV2Response> pages = new ArrayList<>();
        for (int i = 0; i < emptyPages; i++) {
            pages.add(page(List.of(), "token-" + (i + 1)));
        }
        pages.add(lastPage(List.of("data/a.csv")));
        S3Client client = clientReturning(pages);

        assertEquals(List.of("a.csv"), listNames(client));
        verify(client, times(pages.size())).listObjectsV2(any(ListObjectsV2Request.class));
    }

    public void testTruncatedPageWithoutContinuationTokenFails() throws IOException {
        assertTruncatedWithoutTokenFails(List.of(truncatedWithoutToken("data/a.csv")), List.of());
    }

    public void testTruncatedPageWithEmptyContinuationTokenFails() throws IOException {
        assertTruncatedWithoutTokenFails(List.of(truncatedWithEmptyToken("data/a.csv")), List.of());
    }

    public void testTruncatedPageWithEmptyContinuationTokenMidListingFails() throws IOException {
        assertTruncatedWithoutTokenFails(
            List.of(page(List.of("data/a.csv"), "token-1"), truncatedWithEmptyToken("data/b.csv")),
            List.of("a.csv")
        );
    }

    public void testLastPageWithEmptyContinuationTokenEndsListing() throws IOException {
        S3Client client = clientReturning(
            List.of(
                page(List.of("data/a.csv"), "token-1"),
                ListObjectsV2Response.builder()
                    .contents(objects(List.of("data/b.csv")))
                    .isTruncated(false)
                    .nextContinuationToken("")
                    .build()
            )
        );

        assertEquals(List.of("a.csv", "b.csv"), listNames(client));
        verify(client, times(2)).listObjectsV2(any(ListObjectsV2Request.class));
    }

    public void testPageWithoutIsTruncatedEndsListing() throws IOException {
        S3Client client = mock(S3Client.class);
        when(client.listObjectsV2(any(ListObjectsV2Request.class))).thenReturn(
            ListObjectsV2Response.builder().contents(objects(List.of("data/a.csv"))).build()
        );

        assertEquals(List.of("a.csv"), listNames(client));
        verify(client, times(1)).listObjectsV2(any(ListObjectsV2Request.class));
    }

    public void testTruncatedPageWithoutContinuationTokenMidListingFails() throws IOException {
        assertTruncatedWithoutTokenFails(
            List.of(page(List.of("data/a.csv"), "token-1"), truncatedWithoutToken("data/b.csv")),
            List.of("a.csv")
        );
    }

    private void assertTruncatedWithoutTokenFails(List<ListObjectsV2Response> pages, List<String> expectedSeen) throws IOException {
        S3Client client = clientReturning(pages);
        S3StorageProvider provider = S3StorageProvider.forTesting(client, null);
        List<String> seen = new ArrayList<>();
        try (StorageIterator iterator = provider.listObjects(PREFIX, true)) {
            UncheckedIOException thrown = expectThrows(UncheckedIOException.class, () -> {
                while (iterator.hasNext() && seen.size() < 10) {
                    seen.add(iterator.next().path().objectName());
                }
            });
            assertThat(thrown.getMessage(), containsString("without a continuation token"));
            assertThat(thrown.getMessage(), not(containsString("set [region]")));
        }
        assertEquals(expectedSeen, seen);
        verify(client, times(pages.size())).listObjectsV2(any(ListObjectsV2Request.class));
    }

    public void testFailureOnLaterPageResumesFromItsToken() throws IOException {
        S3Client client = mock(S3Client.class);
        when(client.listObjectsV2(any(ListObjectsV2Request.class))).thenReturn(page(List.of("data/a.csv"), "token-1"))
            .thenThrow(s3Failure(503))
            .thenReturn(lastPage(List.of("data/b.csv")));

        S3StorageProvider provider = S3StorageProvider.forTesting(client, null);
        List<String> names = new ArrayList<>();
        try (StorageIterator iterator = provider.listObjects(PREFIX, true)) {
            assertTrue(iterator.hasNext());
            names.add(iterator.next().path().objectName());
            expectThrows(ExternalUnavailableException.class, iterator::hasNext);
            while (iterator.hasNext()) {
                names.add(iterator.next().path().objectName());
            }
        }

        assertEquals(List.of("a.csv", "b.csv"), names);
        ArgumentCaptor<ListObjectsV2Request> requests = ArgumentCaptor.forClass(ListObjectsV2Request.class);
        verify(client, times(3)).listObjectsV2(requests.capture());
        assertNull(requests.getAllValues().get(0).continuationToken());
        assertEquals("token-1", requests.getAllValues().get(1).continuationToken());
        assertEquals("token-1", requests.getAllValues().get(2).continuationToken());
    }

    public void testAccessDeniedListingNamesListBucketPermission() throws IOException {
        S3Client client = mock(S3Client.class);
        when(client.listObjectsV2(any(ListObjectsV2Request.class))).thenThrow(s3Failure(403));

        S3StorageProvider provider = S3StorageProvider.forTesting(client, null);
        try (StorageIterator iterator = provider.listObjects(PREFIX, true)) {
            UncheckedIOException thrown = expectThrows(UncheckedIOException.class, iterator::hasNext);
            assertThat(thrown.getMessage(), containsString("s3:ListBucket"));
        }
    }

    public void testNextPastEndThrows() throws IOException {
        S3Client client = mock(S3Client.class);
        when(client.listObjectsV2(any(ListObjectsV2Request.class))).thenReturn(lastPage(List.of("data/a.csv")));

        S3StorageProvider provider = S3StorageProvider.forTesting(client, null);
        try (StorageIterator iterator = provider.listObjects(PREFIX, true)) {
            iterator.next();
            expectThrows(NoSuchElementException.class, iterator::next);
        }
    }

    public void testListChildrenFollowsEmptyTruncatedPage() throws IOException {
        S3Client client = mock(S3Client.class);
        when(client.listObjectsV2(any(ListObjectsV2Request.class))).thenReturn(
            page(List.of("data/a.csv"), "token-1"),
            page(List.of(), "token-2"),
            ListObjectsV2Response.builder()
                .contents(objects(List.of("data/b.csv")))
                .commonPrefixes(CommonPrefix.builder().prefix("data/year=2026/").build())
                .isTruncated(false)
                .build()
        );

        S3StorageProvider provider = S3StorageProvider.forTesting(client, null);
        StorageChildren children = provider.listChildren(PREFIX, 100);

        assertNotNull(children);
        assertEquals(List.of("a.csv", "b.csv"), children.files().stream().map(e -> e.path().objectName()).toList());
        assertEquals(List.of("year=2026"), children.directories().stream().map(StoragePath::objectName).toList());
        verify(client, times(3)).listObjectsV2(any(ListObjectsV2Request.class));
    }

    public void testListChildrenTruncatedPageWithoutTokenFails() {
        S3Client client = mock(S3Client.class);
        when(client.listObjectsV2(any(ListObjectsV2Request.class))).thenReturn(
            ListObjectsV2Response.builder().contents(objects(List.of("data/a.csv"))).isTruncated(true).build()
        );

        S3StorageProvider provider = S3StorageProvider.forTesting(client, null);
        IOException thrown = expectThrows(IOException.class, () -> provider.listChildren(PREFIX, 100));

        assertThat(thrown.getMessage(), containsString("without a continuation token"));
        verify(client, times(1)).listObjectsV2(any(ListObjectsV2Request.class));
    }

    public void testListChildrenTruncatedPageWithEmptyTokenFails() {
        S3Client client = clientReturning(List.of(truncatedWithEmptyToken("data/a.csv")));
        S3StorageProvider provider = S3StorageProvider.forTesting(client, null);

        IOException thrown = expectThrows(IOException.class, () -> provider.listChildren(PREFIX, 100));

        assertThat(thrown.getMessage(), containsString("without a continuation token"));
        verify(client, times(1)).listObjectsV2(any(ListObjectsV2Request.class));
    }

    public void testListChildrenLastPageWithEmptyTokenEndsListing() throws IOException {
        S3Client client = clientReturning(
            List.of(
                page(List.of("data/a.csv"), "token-1"),
                ListObjectsV2Response.builder()
                    .contents(objects(List.of("data/b.csv")))
                    .isTruncated(false)
                    .nextContinuationToken("")
                    .build()
            )
        );
        S3StorageProvider provider = S3StorageProvider.forTesting(client, null);

        StorageChildren children = provider.listChildren(PREFIX, 100);

        assertNotNull(children);
        assertEquals(List.of("a.csv", "b.csv"), children.files().stream().map(e -> e.path().objectName()).toList());
        verify(client, times(2)).listObjectsV2(any(ListObjectsV2Request.class));
    }

    public void testListObjectsPageReturnsFirstPageAndToken() throws IOException {
        S3Client client = clientReturning(List.of(page(List.of("data/a.csv", "data/b.csv"), "token-1"), lastPage(List.of("data/c.csv"))));
        S3StorageProvider provider = S3StorageProvider.forTesting(client, null);

        ListingPage first = provider.listObjectsPage(PREFIX, "", true, null);
        assertEquals(List.of("a.csv", "b.csv"), namesOf(first));
        assertEquals("token-1", first.nextToken());
        verify(client, times(1)).listObjectsV2(any(ListObjectsV2Request.class));
    }

    public void testListObjectsPageChainsTokensUntilLastPageHasNull() throws IOException {
        S3Client client = clientReturning(
            List.of(page(List.of("data/a.csv"), "token-1"), page(List.of("data/b.csv"), "token-2"), lastPage(List.of("data/c.csv")))
        );
        S3StorageProvider provider = S3StorageProvider.forTesting(client, null);

        ListingPage first = provider.listObjectsPage(PREFIX, "", true, null);
        ListingPage second = provider.listObjectsPage(PREFIX, "", true, first.nextToken());
        ListingPage last = provider.listObjectsPage(PREFIX, "", true, second.nextToken());

        assertEquals(List.of("a.csv"), namesOf(first));
        assertEquals("token-1", first.nextToken());
        assertEquals(List.of("b.csv"), namesOf(second));
        assertEquals("token-2", second.nextToken());
        assertEquals(List.of("c.csv"), namesOf(last));
        assertNull(last.nextToken());

        ArgumentCaptor<ListObjectsV2Request> requests = ArgumentCaptor.forClass(ListObjectsV2Request.class);
        verify(client, times(3)).listObjectsV2(requests.capture());
        assertNull(requests.getAllValues().get(0).continuationToken());
        assertEquals("token-1", requests.getAllValues().get(1).continuationToken());
        assertEquals("token-2", requests.getAllValues().get(2).continuationToken());
    }

    public void testListObjectsPageTruncatedWithoutTokenFails() {
        S3Client client = clientReturning(List.of(truncatedWithoutToken("data/a.csv")));
        S3StorageProvider provider = S3StorageProvider.forTesting(client, null);

        IOException thrown = expectThrows(IOException.class, () -> provider.listObjectsPage(PREFIX, "", true, null));
        assertThat(thrown.getMessage(), containsString("without a continuation token"));
        verify(client, times(1)).listObjectsV2(any(ListObjectsV2Request.class));
    }

    public void testListObjectsPageAndIteratorShareOneMetadataGetPerPage() throws IOException {
        S3Client client = clientReturning(List.of(page(List.of("data/a.csv"), "token-1"), lastPage(List.of("data/b.csv"))));
        ExternalPlanningIo io = new ExternalPlanningIo();

        try (Releasable ignored = ExternalPlanningIo.activate(io)) {
            assertEquals(List.of("a.csv", "b.csv"), listNames(client));
        }
        assertEquals("iterator pages through listObjectsPage, so each LIST is counted once", 2L, io.requestCount());
    }

    public void testListChildrenTruncatedPageWithoutTokenCountsTheRequestOnce() {
        S3Client client = clientReturning(List.of(truncatedWithoutToken("data/a.csv")));
        S3StorageProvider provider = S3StorageProvider.forTesting(client, null);
        ExternalPlanningIo io = new ExternalPlanningIo();

        try (Releasable ignored = ExternalPlanningIo.activate(io)) {
            expectThrows(IOException.class, () -> provider.listChildren(PREFIX, 100));
        }

        assertEquals(1L, io.requestCount());
    }

    public void testListObjectsPageCountsDispatchAttemptOnceIncludingAbortHealAndFailure() throws IOException {
        ExternalPlanningIo preCancelledIo = new ExternalPlanningIo();
        S3Client unusedClient = mock(S3Client.class);
        S3StorageProvider preCancelledProvider = S3StorageProvider.forTesting(unusedClient, null);
        try (Releasable ignored = ExternalPlanningIo.activate(preCancelledIo)) {
            expectThrows(
                TaskCancelledException.class,
                () -> StorageRetryCancellation.runWithCancellation(
                    () -> true,
                    () -> preCancelledProvider.listObjectsPage(PREFIX, "", true, null)
                )
            );
        }
        verify(unusedClient, times(0)).listObjectsV2(any(ListObjectsV2Request.class));
        assertEquals("pre-start cancellation must not count an S3 LIST", 0L, preCancelledIo.requestCount());

        AtomicBoolean cancelled = new AtomicBoolean(false);
        S3Client abortedClient = mock(S3Client.class);
        when(abortedClient.listObjectsV2(any(ListObjectsV2Request.class))).thenAnswer(invocation -> {
            cancelled.set(true);
            throw new IOException("socket aborted");
        });
        S3StorageProvider abortedProvider = S3StorageProvider.forTesting(abortedClient, null);
        ExternalPlanningIo abortedIo = new ExternalPlanningIo();
        try (Releasable ignored = ExternalPlanningIo.activate(abortedIo)) {
            expectThrows(
                TaskCancelledException.class,
                () -> StorageRetryCancellation.runWithCancellation(
                    cancelled::get,
                    () -> abortedProvider.listObjectsPage(PREFIX, "", true, null)
                )
            );
        }
        verify(abortedClient, times(1)).listObjectsV2(any(ListObjectsV2Request.class));
        assertEquals("started-then-aborted LIST must count the dispatched request once", 1L, abortedIo.requestCount());

        S3Client failingClient = mock(S3Client.class);
        when(failingClient.listObjectsV2(any(ListObjectsV2Request.class))).thenThrow(s3Failure(500));
        S3StorageProvider failingProvider = S3StorageProvider.forTesting(failingClient, null);
        ExternalPlanningIo failIo = new ExternalPlanningIo();
        try (Releasable ignored = ExternalPlanningIo.activate(failIo)) {
            expectThrows(ExternalUnavailableException.class, () -> failingProvider.listObjectsPage(PREFIX, "", true, null));
        }
        assertEquals("ordinary failed LIST must count once", 1L, failIo.requestCount());

        S3Client healClient = mock(S3Client.class);
        when(healClient.listObjectsV2(any(ListObjectsV2Request.class))).thenThrow(s3Failure(301))
            .thenReturn(lastPage(List.of("data/a.csv")));
        AtomicBoolean healed = new AtomicBoolean(false);
        S3StorageProvider healProvider = new S3StorageProvider(healClient, null, null) {
            @Override
            boolean healWrongRegion(String bucket, Throwable cause) {
                return healed.compareAndSet(false, true);
            }
        };
        ExternalPlanningIo healIo = new ExternalPlanningIo();
        try (Releasable ignored = ExternalPlanningIo.activate(healIo)) {
            ListingPage page = healProvider.listObjectsPage(PREFIX, "", true, null);
            assertEquals(List.of("a.csv"), namesOf(page));
        }
        assertTrue(healed.get());
        assertEquals("wrong-region heal retry must count both dispatched LISTs", 2L, healIo.requestCount());
    }

    /**
     * Sol R5 #1 pins for real {@link S3StorageProvider} physical-dispatch gating:
     * (a) an empty S3 page followed by a non-empty page must admit page 2 independently at the physical
     * dispatch boundary (cap=1 stops before page 2; cap=2 succeeds);
     * (b) multi-page {@code listChildren} must admit page 2 independently (cap=1 stops before page 2; cap=2 succeeds).
     */
    public void testBudgetedEmptyS3PageAndListChildrenRespectTightRequestCaps() throws IOException {
        // (a) Empty page 1 + non-empty page 2 under lazy listObjects.
        S3Client clientCap1 = clientReturning(List.of(page(List.of(), "tok-2"), lastPage(List.of("data/a.csv"))));
        CountingGate cap1Gate = new CountingGate(1);
        StorageProvider budgetedCap1 = BudgetedStorageProvider.wrap(S3StorageProvider.forTesting(clientCap1, null), cap1Gate);
        try (StorageIterator it = budgetedCap1.listObjects(PREFIX, true)) {
            expectThrows(TaskCancelledException.class, it::hasNext);
        }
        verify(clientCap1, times(1)).listObjectsV2(any(ListObjectsV2Request.class));
        assertEquals(0, cap1Gate.inFlight.get());
        assertEquals(1, cap1Gate.committed.get());

        S3Client clientCap2 = clientReturning(List.of(page(List.of(), "tok-2"), lastPage(List.of("data/a.csv"))));
        CountingGate cap2Gate = new CountingGate(2);
        StorageProvider budgetedCap2 = BudgetedStorageProvider.wrap(S3StorageProvider.forTesting(clientCap2, null), cap2Gate);
        try (StorageIterator it = budgetedCap2.listObjects(PREFIX, true)) {
            assertTrue(it.hasNext());
            assertEquals("a.csv", it.next().path().objectName());
            assertFalse(it.hasNext());
        }
        verify(clientCap2, times(2)).listObjectsV2(any(ListObjectsV2Request.class));
        assertEquals(0, cap2Gate.inFlight.get());
        assertEquals(2, cap2Gate.committed.get());

        // (b) Multi-page listChildren loop.
        S3Client childrenCap1 = clientReturning(List.of(page(List.of("data/a.csv"), "tok-2"), lastPage(List.of("data/b.csv"))));
        CountingGate childrenGate1 = new CountingGate(1);
        StorageProvider budgetedChildren1 = BudgetedStorageProvider.wrap(S3StorageProvider.forTesting(childrenCap1, null), childrenGate1);
        expectThrows(TaskCancelledException.class, () -> budgetedChildren1.listChildren(PREFIX, 100));
        verify(childrenCap1, times(1)).listObjectsV2(any(ListObjectsV2Request.class));
        assertEquals(0, childrenGate1.inFlight.get());
        assertEquals(1, childrenGate1.committed.get());

        S3Client childrenCap2 = clientReturning(List.of(page(List.of("data/a.csv"), "tok-2"), lastPage(List.of("data/b.csv"))));
        CountingGate childrenGate2 = new CountingGate(2);
        StorageProvider budgetedChildren2 = BudgetedStorageProvider.wrap(S3StorageProvider.forTesting(childrenCap2, null), childrenGate2);
        StorageChildren children = budgetedChildren2.listChildren(PREFIX, 100);
        assertNotNull(children);
        assertEquals(2, children.files().size());
        verify(childrenCap2, times(2)).listObjectsV2(any(ListObjectsV2Request.class));
        assertEquals(0, childrenGate2.inFlight.get());
        assertEquals(2, childrenGate2.committed.get());
    }

    /**
     * Sol R6 #2 pin: a real {@link S3StorageProvider} (with Apache {@link AbortRegisteringHttpClient},
     * {@code standardRetryStrategy}, and {@code WarmingExecutionInterceptor}) hitting a local HTTP fixture
     * returning 503 at {@code max_requests = 1} must dispatch exactly 1 physical HTTP wire request and stop
     * before the SDK issues retry #2 (also pinning 500 at cap=1 and 500 -> 200 at cap=2).
     */
    public void testRealS3ClientHttp503AtCapOneStopsSdkRetryBeforeWire() throws Throwable {
        AtomicInteger wireRequests = new AtomicInteger();
        AtomicInteger statusToReturn = new AtomicInteger(503);
        AtomicBoolean flip500To200 = new AtomicBoolean(false);
        AtomicReferenceFixture holder = new AtomicReferenceFixture(wireRequests, statusToReturn, flip500To200);
        holder.startFixture();
        try (
            S3StorageProvider realProvider = new S3StorageProvider(
                S3Configuration.fromFields("test-access-key", "test-secret-key", holder.getAddress(), "us-east-1")
            )
        ) {
            // 1. HTTP 503 at cap=1: trips stopOnThrottle and aborts SDK retry #2 before hitting the wire.
            CountingGate gate503 = new CountingGate(1);
            StorageProvider budgeted503 = BudgetedStorageProvider.wrap(realProvider, gate503);
            expectThrows(TaskCancelledException.class, () -> budgeted503.listObjectsPage(PREFIX, "", true, null));
            assertEquals("only 1 physical HTTP request must hit the wire on 503 at cap=1", 1, wireRequests.get());
            assertTrue("HTTP 503 must trip gate.onThrottled()", gate503.stopped.get());
            assertEquals(0, gate503.inFlight.get());
            assertEquals(1, gate503.committed.get());

            // 2. HTTP 500 at cap=1: cap exhaustion aborts SDK retry #2 before hitting the wire.
            wireRequests.set(0);
            statusToReturn.set(500);
            CountingGate gate500Cap1 = new CountingGate(1);
            StorageProvider budgeted500Cap1 = BudgetedStorageProvider.wrap(realProvider, gate500Cap1);
            expectThrows(TaskCancelledException.class, () -> budgeted500Cap1.listObjectsPage(PREFIX, "", true, null));
            assertEquals("only 1 physical HTTP request must hit the wire on 500 at cap=1", 1, wireRequests.get());
            assertEquals(0, gate500Cap1.inFlight.get());
            assertEquals(1, gate500Cap1.committed.get());

            // 3. HTTP 500 -> 200 at cap=2: SDK retry #2 reserves request 2 and succeeds cleanly.
            wireRequests.set(0);
            statusToReturn.set(500);
            flip500To200.set(true);
            CountingGate gate500Cap2 = new CountingGate(2);
            StorageProvider budgeted500Cap2 = BudgetedStorageProvider.wrap(realProvider, gate500Cap2);
            ListingPage page = budgeted500Cap2.listObjectsPage(PREFIX, "", true, null);
            assertEquals(List.of("a.csv"), namesOf(page));
            assertEquals(2, wireRequests.get());
            assertEquals(0, gate500Cap2.inFlight.get());
            assertEquals(2, gate500Cap2.committed.get());
        } finally {
            holder.stopFixture();
        }
    }

    /**
     * Sol R7 #2 pin: a real native-async {@link S3StorageProvider} footer read (Netty {@code S3AsyncClient}
     * wrapped by {@link BudgetedStorageProvider}) hitting HTTP 503 at {@code max_requests = 1} must dispatch
     * exactly 1 physical wire GET and stop immediately without scheduling a Netty retry (also pinning 429
     * even with budget headroom, 500 at cap=1, and 500 -> 200 byte reconciliation at cap=2).
     */
    public void testRealAsyncS3FooterReadHttp503AtCapOneStopsNettyRetry() throws Throwable {
        byte[] footerBytes = "PAR1-footer-payload-PAR1".getBytes(StandardCharsets.UTF_8);
        StoragePath footerPath = StoragePath.of("s3://test-bucket/data/part-0.parquet");
        DirectBufferFactory heapFactory = len -> new DirectReadBuffer(ByteBuffer.allocate(len), () -> {});

        AtomicInteger wireRequests = new AtomicInteger();
        AtomicInteger statusToReturn = new AtomicInteger(503);
        AtomicBoolean flip500To200 = new AtomicBoolean(false);
        AtomicReferenceFixture holder = new AtomicReferenceFixture(wireRequests, statusToReturn, flip500To200, footerBytes);
        holder.startFixture();
        try (
            S3StorageProvider realProvider = new S3StorageProvider(
                S3Configuration.fromFields("test-access-key", "test-secret-key", holder.getAddress(), "us-east-1")
            )
        ) {
            // 1. HTTP 503 at cap=1: trips gate.onThrottled() and fails immediately with zero Netty retry.
            CountingGate gate503 = new CountingGate(1);
            StorageObject budgeted503 = BudgetedStorageProvider.wrap(realProvider, gate503).newObject(footerPath, footerBytes.length);
            ExecutionException ex503 = expectThrows(
                ExecutionException.class,
                () -> readAsyncFuture(budgeted503, 0L, footerBytes.length, heapFactory).get(10, TimeUnit.SECONDS)
            );
            assertTrue(ex503.getCause() instanceof ExternalUnavailableException unavailable && unavailable.throttling());
            assertEquals("only 1 physical wire GET must run on async 503 at cap=1", 1, wireRequests.get());
            assertTrue("async HTTP 503 must trip gate.onThrottled()", gate503.stopped.get());
            assertEquals(0, gate503.inFlight.get());
            assertEquals(1, gate503.committed.get());
            assertEquals(0L, gate503.committedBytes.get());

            // 2. HTTP 429 even at cap=3: stops on throttle after 1 physical wire GET.
            wireRequests.set(0);
            statusToReturn.set(429);
            CountingGate gate429 = new CountingGate(3);
            StorageObject budgeted429 = BudgetedStorageProvider.wrap(realProvider, gate429).newObject(footerPath, footerBytes.length);
            ExecutionException ex429 = expectThrows(
                ExecutionException.class,
                () -> readAsyncFuture(budgeted429, 0L, footerBytes.length, heapFactory).get(10, TimeUnit.SECONDS)
            );
            assertTrue(ex429.getCause() instanceof ExternalUnavailableException unavailable && unavailable.throttling());
            assertEquals("only 1 physical wire GET must run on async 429", 1, wireRequests.get());
            assertTrue(gate429.stopped.get());
            assertEquals(0, gate429.inFlight.get());
            assertEquals(1, gate429.committed.get());

            // 3. HTTP 500 at cap=1: Netty retry #2 is rejected pre-dispatch by warming budget exhaustion.
            wireRequests.set(0);
            statusToReturn.set(500);
            CountingGate gate500Cap1 = new CountingGate(1);
            StorageObject budgeted500Cap1 = BudgetedStorageProvider.wrap(realProvider, gate500Cap1)
                .newObject(footerPath, footerBytes.length);
            ExecutionException ex500 = expectThrows(
                ExecutionException.class,
                () -> readAsyncFuture(budgeted500Cap1, 0L, footerBytes.length, heapFactory).get(10, TimeUnit.SECONDS)
            );
            assertTrue(ex500.getCause() instanceof TaskCancelledException);
            assertEquals("only 1 physical wire GET must run on async 500 at cap=1", 1, wireRequests.get());
            assertEquals(0, gate500Cap1.inFlight.get());
            assertEquals(1, gate500Cap1.committed.get());

            // 4. HTTP 500 -> 200 at cap=2: retry #2 reserves request 2 and reconciles exact footer bytes once.
            wireRequests.set(0);
            statusToReturn.set(500);
            flip500To200.set(true);
            CountingGate gate500Cap2 = new CountingGate(2);
            StorageObject budgeted500Cap2 = BudgetedStorageProvider.wrap(realProvider, gate500Cap2)
                .newObject(footerPath, footerBytes.length);
            try (DirectReadBuffer buf = readAsyncFuture(budgeted500Cap2, 0L, footerBytes.length, heapFactory).get(10, TimeUnit.SECONDS)) {
                byte[] actual = new byte[buf.buffer().remaining()];
                buf.buffer().get(actual);
                assertArrayEquals(footerBytes, actual);
            }
            assertEquals(2, wireRequests.get());
            assertEquals(0, gate500Cap2.inFlight.get());
            assertEquals(2, gate500Cap2.committed.get());
            assertEquals(footerBytes.length, gate500Cap2.committedBytes.get());
        } finally {
            holder.stopFixture();
        }
    }

    /**
     * Verifies that when a delayed async retry's {@code readAttempt} fails with a fatal {@link Error}
     * after acquiring its attempt reservation token, the reservation is refunded ({@code inFlight == 0},
     * {@code inFlightBytes == 0}, {@code committed == 1}), the read listener is settled, and the
     * original {@link Error} is forwarded to the uncaught exception handler rather than trapped in the
     * unobserved delay future.
     */
    @SuppressWarnings("unchecked")
    public void testDelayedAsyncRetryFatalErrorRefundsReservationAndSettlesListener() throws Exception {
        StoragePath path = StoragePath.of("s3://test-bucket/data/part-0.parquet");
        DirectBufferFactory heapFactory = len -> new DirectReadBuffer(ByteBuffer.allocate(len), () -> {});
        RetryStrategy delayedStrategy = AwsRetryStrategy.standardRetryStrategy()
            .toBuilder()
            .backoffStrategy(attempt -> Duration.ofMillis(1))
            .throttlingBackoffStrategy(attempt -> Duration.ofMillis(1))
            .build();

        S3Client syncClient = mock(S3Client.class);
        S3AsyncClient asyncClient = mock(S3AsyncClient.class);
        AtomicInteger attempts = new AtomicInteger();
        AssertionError fatalError = new AssertionError("fatal async start");
        when(asyncClient.getObject(any(GetObjectRequest.class), any(AsyncResponseTransformer.class))).thenAnswer(inv -> {
            if (attempts.incrementAndGet() == 1) {
                return CompletableFuture.failedFuture(s3Failure(500));
            }
            throw fatalError;
        });

        S3StorageProvider baseProvider = S3StorageProvider.forTesting(syncClient, asyncClient);
        StorageProvider rawProvider = new DelegatingStorageProvider() {
            @Override
            protected StorageProvider delegate() {
                return baseProvider;
            }

            @Override
            public StorageObject newObject(StoragePath p, long length) {
                return new S3StorageObject(syncClient, asyncClient, delayedStrategy, "test-bucket", "data/part-0.parquet", p, length);
            }

            @Override
            public void close() throws IOException {
                baseProvider.close();
            }
        };

        Thread.UncaughtExceptionHandler originalHandler = Thread.getDefaultUncaughtExceptionHandler();
        CountDownLatch uncaughtLatch = new CountDownLatch(1);
        AtomicReference<Throwable> uncaughtError = new AtomicReference<>();
        Thread.setDefaultUncaughtExceptionHandler((thread, throwable) -> {
            if ("elasticsearch-error-rethrower".equals(thread.getName())) {
                uncaughtError.set(throwable);
                uncaughtLatch.countDown();
                return;
            }
            if (originalHandler != null) {
                originalHandler.uncaughtException(thread, throwable);
            }
        });
        try {
            CountingGate gate = new CountingGate(2);
            StorageObject budgeted = BudgetedStorageProvider.wrap(rawProvider, gate).newObject(path, 16L);
            ExecutionException thrown = expectThrows(
                ExecutionException.class,
                () -> readAsyncFuture(budgeted, 0L, 16, heapFactory).get(10, TimeUnit.SECONDS)
            );
            assertEquals(2, attempts.get());
            assertNotNull(thrown.getCause());
            assertSame(fatalError, thrown.getCause().getCause());
            assertTrue("fatal Error was not forwarded to uncaught handler", uncaughtLatch.await(10, TimeUnit.SECONDS));
            assertSame(fatalError, uncaughtError.get());
            assertEquals("delayed retry attempt reservation must be refunded", 0, gate.inFlight.get());
            assertEquals("delayed retry byte reservation must be refunded", 0L, gate.inFlightBytes.get());
            assertEquals("only attempt 1 should remain committed", 1, gate.committed.get());
            assertEquals(0L, gate.committedBytes.get());
        } finally {
            Thread.setDefaultUncaughtExceptionHandler(originalHandler);
        }
    }

    private static PlainActionFuture<DirectReadBuffer> readAsyncFuture(
        StorageObject object,
        long pos,
        int len,
        DirectBufferFactory factory
    ) {
        PlainActionFuture<DirectReadBuffer> future = new PlainActionFuture<>();
        object.readBytesAsync(pos, len, factory, Runnable::run, ActionListener.wrap(future::onResponse, future::onFailure));
        return future;
    }

    @SuppressForbidden(reason = "overrides S3HttpFixture.createHandler which returns com.sun.net.httpserver.HttpHandler")
    private static final class AtomicReferenceFixture extends S3HttpFixture {
        private final AtomicInteger wireRequests;
        private final AtomicInteger statusToReturn;
        private final AtomicBoolean flip500To200;
        private final byte[] objectBytes;

        AtomicReferenceFixture(AtomicInteger wireRequests, AtomicInteger statusToReturn, AtomicBoolean flip500To200) {
            this(wireRequests, statusToReturn, flip500To200, new byte[0]);
        }

        AtomicReferenceFixture(AtomicInteger wireRequests, AtomicInteger statusToReturn, AtomicBoolean flip500To200, byte[] objectBytes) {
            super(true, () -> S3ConsistencyModel.STRONG_MPUS);
            this.wireRequests = wireRequests;
            this.statusToReturn = statusToReturn;
            this.flip500To200 = flip500To200;
            this.objectBytes = objectBytes;
        }

        void startFixture() throws Throwable {
            before();
        }

        void stopFixture() {
            after();
        }

        @Override
        protected HttpHandler createHandler() {
            return exchange -> {
                try (exchange) {
                    int attempt = wireRequests.incrementAndGet();
                    int status = statusToReturn.get();
                    if (flip500To200.get() && attempt >= 2) {
                        status = 200;
                    }
                    if (status == 200) {
                        String path = exchange.getRequestURI().getPath();
                        if (path != null && path.endsWith(".parquet")) {
                            exchange.getResponseHeaders().add("Content-Type", "application/octet-stream");
                            exchange.getResponseHeaders().add("ETag", "\"etag-1\"");
                            exchange.getResponseHeaders()
                                .add("Content-Range", "bytes 0-" + (objectBytes.length - 1) + "/" + objectBytes.length);
                            exchange.sendResponseHeaders(206, objectBytes.length);
                            exchange.getResponseBody().write(objectBytes);
                            return;
                        }
                        String xml = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>"
                            + "<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
                            + "<Name>test-bucket</Name><Prefix>data/</Prefix>"
                            + "<KeyCount>1</KeyCount><MaxKeys>1000</MaxKeys>"
                            + "<IsTruncated>false</IsTruncated>"
                            + "<Contents><Key>data/a.csv</Key><LastModified>2026-01-01T00:00:00.000Z</LastModified>"
                            + "<Size>1</Size><StorageClass>STANDARD</StorageClass></Contents>"
                            + "</ListBucketResult>";
                        byte[] bytes = xml.getBytes(StandardCharsets.UTF_8);
                        exchange.getResponseHeaders().add("Content-Type", "application/xml");
                        exchange.sendResponseHeaders(200, bytes.length);
                        exchange.getResponseBody().write(bytes);
                    } else {
                        exchange.sendResponseHeaders(status, -1);
                    }
                }
            };
        }
    }

    private static final class CountingGate implements FileSplitProvider.WarmingGate {
        private final int maxRequests;
        private final AtomicInteger reserved = new AtomicInteger();
        private final AtomicInteger inFlight = new AtomicInteger();
        private final AtomicLong inFlightBytes = new AtomicLong();
        private final AtomicInteger committed = new AtomicInteger();
        private final AtomicLong committedBytes = new AtomicLong();
        private final AtomicBoolean stopped = new AtomicBoolean();

        CountingGate(int maxRequests) {
            this.maxRequests = maxRequests;
        }

        @Override
        public int maxFooterConcurrency(int defaultConcurrency) {
            return defaultConcurrency;
        }

        @Override
        public synchronized IoReservation tryReserveIo(int requestedRequests, long requestedBytes) {
            if (stopped.get() || reserved.get() + requestedRequests > maxRequests) {
                stopped.set(true);
                return null;
            }
            long needBytes = Math.max(0L, requestedBytes);
            reserved.addAndGet(requestedRequests);
            inFlight.addAndGet(requestedRequests);
            inFlightBytes.addAndGet(needBytes);
            AtomicBoolean settled = new AtomicBoolean();
            return (actualBytes, actualRequests) -> {
                if (settled.compareAndSet(false, true)) {
                    synchronized (CountingGate.this) {
                        inFlight.addAndGet(-requestedRequests);
                        inFlightBytes.addAndGet(-needBytes);
                        int used = (int) actualRequests;
                        reserved.addAndGet(used - requestedRequests);
                        committed.addAndGet(used);
                        if (actualBytes > 0L) {
                            committedBytes.addAndGet(actualBytes);
                        }
                    }
                }
            };
        }

        @Override
        public synchronized void recordUnreservedIo(long actualBytes, long actualRequests) {
            committed.addAndGet((int) actualRequests);
            reserved.addAndGet((int) actualRequests);
        }

        @Override
        public void onThrottled() {
            stopped.set(true);
        }
    }

    private static List<String> namesOf(ListingPage page) {
        return page.entries().stream().map(e -> e.path().objectName()).toList();
    }

    private static List<String> listNames(S3Client client) throws IOException {
        S3StorageProvider provider = S3StorageProvider.forTesting(client, null);
        List<String> names = new ArrayList<>();
        try (StorageIterator iterator = provider.listObjects(PREFIX, true)) {
            while (iterator.hasNext()) {
                StorageEntry entry = iterator.next();
                names.add(entry.path().objectName());
            }
        }
        return names;
    }

    private static S3Client clientReturning(List<ListObjectsV2Response> pages) {
        S3Client client = mock(S3Client.class);
        when(client.listObjectsV2(any(ListObjectsV2Request.class))).thenReturn(
            pages.get(0),
            pages.subList(1, pages.size()).toArray(new ListObjectsV2Response[0])
        );
        return client;
    }

    private static ListObjectsV2Response truncatedWithEmptyToken(String key) {
        return ListObjectsV2Response.builder().contents(objects(List.of(key))).isTruncated(true).nextContinuationToken("").build();
    }

    private static ListObjectsV2Response truncatedWithoutToken(String key) {
        return ListObjectsV2Response.builder().contents(objects(List.of(key))).isTruncated(true).build();
    }

    private static ListObjectsV2Response page(List<String> keys, String nextToken) {
        return ListObjectsV2Response.builder().contents(objects(keys)).isTruncated(true).nextContinuationToken(nextToken).build();
    }

    private static ListObjectsV2Response lastPage(List<String> keys) {
        return ListObjectsV2Response.builder().contents(objects(keys)).isTruncated(false).build();
    }

    private static List<S3Object> objects(List<String> keys) {
        return keys.stream().map(k -> S3Object.builder().key(k).size(1L).build()).toList();
    }

    private static S3Exception s3Failure(int status) {
        SdkHttpResponse response = SdkHttpResponse.builder().statusCode(status).build();
        return (S3Exception) S3Exception.builder()
            .statusCode(status)
            .message("S3 failure")
            .awsErrorDetails(AwsErrorDetails.builder().sdkHttpResponse(response).build())
            .build();
    }
}
