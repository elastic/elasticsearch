/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.core.async;

import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.action.DocWriteResponse;
import org.elasticsearch.action.admin.cluster.settings.ClusterUpdateSettingsRequest;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.update.UpdateResponse;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.indices.breaker.AllCircuitBreakerStats;
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.indices.breaker.CircuitBreakerStats;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.test.ESSingleNodeTestCase;
import org.elasticsearch.transport.TransportService;
import org.junit.Before;

import java.io.IOException;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicInteger;

import static org.elasticsearch.search.SearchService.ASYNC_SEARCH_DEFAULT_KEEP_ALIVE_SETTING;
import static org.elasticsearch.search.SearchService.ASYNC_SEARCH_MAX_KEEP_ALIVE_SETTING;
import static org.elasticsearch.search.SearchService.MAX_ASYNC_SEARCH_RESPONSE_SIZE_SETTING;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.core.ClientHelper.ASYNC_SEARCH_ORIGIN;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;

// TODO: test CRUD operations
public class AsyncSearchIndexServiceTests extends ESSingleNodeTestCase {

    /**
     * Minimum circuit breaker limit that allows allocating the initial async response buffer and overhead for the ByteArrayWrapper object.
     * The 40 bytes is the overhead derived from RamUsageEstimator.shallowSizeOfInstance(ByteArrayWrapper.class)
     */
    private static final int MIN_CIRCUIT_BREAKER_LIMIT_FOR_INITIAL_BUFFER = Math.toIntExact(
        RamUsageEstimator.sizeOf(new byte[PageCacheRecycler.PAGE_SIZE_IN_BYTES]) + 40L
    );

    private AsyncTaskIndexService<TestAsyncResponse> indexService;

    public static class TestAsyncResponse implements AsyncResponse<TestAsyncResponse> {
        public final String test;
        public final long expirationTimeMillis;
        public String failure;

        public TestAsyncResponse(String test, long expirationTimeMillis) {
            this.test = test;
            this.expirationTimeMillis = expirationTimeMillis;
        }

        public TestAsyncResponse(String test, long expirationTimeMillis, String failure) {
            this.test = test;
            this.expirationTimeMillis = expirationTimeMillis;
            this.failure = failure;
        }

        public TestAsyncResponse(StreamInput input) throws IOException {
            test = input.readOptionalString();
            this.expirationTimeMillis = input.readLong();
            failure = input.readOptionalString();
        }

        @Override
        public long getExpirationTime() {
            return expirationTimeMillis;
        }

        @Override
        public TestAsyncResponse withExpirationTime(long expirationTime) {
            return new TestAsyncResponse(test, expirationTime, failure);
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeOptionalString(test);
            out.writeLong(expirationTimeMillis);
            out.writeOptionalString(failure);
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            TestAsyncResponse that = (TestAsyncResponse) o;
            return expirationTimeMillis == that.expirationTimeMillis
                && Objects.equals(test, that.test)
                && Objects.equals(failure, that.failure);
        }

        @Override
        public int hashCode() {
            return Objects.hash(test, expirationTimeMillis, failure);
        }

        @Override
        public String toString() {
            return "TestAsyncResponse{"
                + "test='"
                + test
                + '\''
                + "failure='"
                + failure
                + '\''
                + ", expirationTimeMillis="
                + expirationTimeMillis
                + '}';
        }

        @Override
        public TestAsyncResponse convertToFailure(Exception exc) {
            return new TestAsyncResponse(test, expirationTimeMillis, exc.getMessage());
        }

        @Override
        public void incRef() {}

        @Override
        public boolean tryIncRef() {
            return true;
        }

        @Override
        public boolean decRef() {
            return false;
        }

        @Override
        public boolean hasReferences() {
            return true;
        }
    }

    @Before
    public void setup() {
        ClusterService clusterService = getInstanceFromNode(ClusterService.class);
        BigArrays bigArrays = getInstanceFromNode(BigArrays.class);
        TransportService transportService = getInstanceFromNode(TransportService.class);
        indexService = new AsyncTaskIndexService<>(
            "test",
            clusterService,
            transportService.getThreadPool().getThreadContext(),
            client(),
            ASYNC_SEARCH_ORIGIN,
            TestAsyncResponse::new,
            writableRegistry(),
            bigArrays
        );
    }

    public void testEncodeSearchResponse() throws IOException {
        final int iterations = iterations(1, 20);
        for (int i = 0; i < iterations; i++) {
            long expirationTime = randomLong();
            String testMessage = randomAlphaOfLength(10);
            TestAsyncResponse initialResponse = new TestAsyncResponse(testMessage, expirationTime);
            AsyncExecutionId executionId = new AsyncExecutionId(
                Long.toString(randomNonNegativeLong()),
                new TaskId(randomAlphaOfLength(10), randomNonNegativeLong())
            );

            PlainActionFuture<DocWriteResponse> createFuture = new PlainActionFuture<>();
            indexService.createResponse(executionId.getDocId(), Map.of(), initialResponse, createFuture);
            assertThat(createFuture.actionGet().getResult(), equalTo(DocWriteResponse.Result.CREATED));

            if (randomBoolean()) {
                PlainActionFuture<TestAsyncResponse> getFuture = new PlainActionFuture<>();
                indexService.getResponse(executionId, randomBoolean(), getFuture);
                assertThat(getFuture.actionGet(), equalTo(initialResponse));
            }

            int updates = randomIntBetween(1, 5);
            for (int u = 0; u < updates; u++) {
                if (randomBoolean()) {
                    testMessage = randomAlphaOfLength(10);
                    TestAsyncResponse updateResponse = new TestAsyncResponse(testMessage, randomLong());
                    PlainActionFuture<UpdateResponse> updateFuture = new PlainActionFuture<>();
                    indexService.updateResponse(executionId.getDocId(), Map.of(), updateResponse, updateFuture);
                    updateFuture.actionGet();
                } else {
                    expirationTime = randomLong();
                    PlainActionFuture<UpdateResponse> updateFuture = new PlainActionFuture<>();
                    indexService.updateExpirationTime(executionId.getDocId(), expirationTime, updateFuture);
                    updateFuture.actionGet();
                }
                if (randomBoolean()) {
                    PlainActionFuture<TestAsyncResponse> getFuture = new PlainActionFuture<>();
                    indexService.getResponse(executionId, randomBoolean(), getFuture);
                    assertThat(getFuture.actionGet().test, equalTo(testMessage));
                    assertThat(getFuture.actionGet().expirationTimeMillis, equalTo(expirationTime));
                }
            }
        }
    }

    static class AdjustableLimitCircuitBreaker extends NoopCircuitBreaker {
        private long used = 0;
        private long limit = 0;

        AdjustableLimitCircuitBreaker(String name) {
            super(name);
        }

        @Override
        public void addEstimateBytesAndMaybeBreak(long bytes, String label) throws CircuitBreakingException {
            if (bytes <= 0) {
                addWithoutBreaking(bytes);
            } else {
                if (used + bytes > limit) {
                    throw new CircuitBreakingException(
                        "Current used [" + used + "] and requesting bytes [" + bytes + "] " + "is greater than the limit [" + limit + "]",
                        Durability.TRANSIENT
                    );
                }
                used += bytes;
            }
        }

        @Override
        public void addWithoutBreaking(long bytes) {
            used += bytes;
        }

        @Override
        public long getUsed() {
            return used;
        }

        @Override
        public long getLimit() {
            return limit;
        }

        void adjustLimit(long newLimit) {
            if (newLimit < used) {
                throw new IllegalArgumentException("Limit must not be smaller than used; used=" + used + "; limit=" + newLimit);
            }
            this.limit = newLimit;
        }
    }

    public void testCircuitBreaker() throws Exception {
        AdjustableLimitCircuitBreaker circuitBreaker = new AdjustableLimitCircuitBreaker("test");
        CircuitBreakerService circuitBreakerService = new CircuitBreakerService() {
            @Override
            public CircuitBreaker getBreaker(String name) {
                assertThat(name, equalTo(CircuitBreaker.REQUEST));
                return circuitBreaker;
            }

            @Override
            public AllCircuitBreakerStats stats() {
                return null;
            }

            @Override
            public CircuitBreakerStats stats(String name) {
                return null;
            }
        };
        BigArrays bigArrays = new BigArrays(null, circuitBreakerService, CircuitBreaker.REQUEST);
        ClusterService clusterService = getInstanceFromNode(ClusterService.class);
        TransportService transportService = getInstanceFromNode(TransportService.class);
        indexService = new AsyncTaskIndexService<>(
            "test",
            clusterService,
            transportService.getThreadPool().getThreadContext(),
            client(),
            ASYNC_SEARCH_ORIGIN,
            TestAsyncResponse::new,
            writableRegistry(),
            bigArrays
        );

        AsyncExecutionId executionId = new AsyncExecutionId(
            Long.toString(randomNonNegativeLong()),
            new TaskId(randomAlphaOfLength(10), randomNonNegativeLong())
        );
        long expirationTime = randomLong();
        String testMessage = randomAlphaOfLength(10);
        {
            circuitBreaker.adjustLimit(randomIntBetween(1, 64)); // small limit
            TestAsyncResponse initialResponse = new TestAsyncResponse(testMessage, expirationTime);
            PlainActionFuture<DocWriteResponse> createFuture = new PlainActionFuture<>();
            indexService.createResponse(executionId.getDocId(), Map.of(), initialResponse, createFuture);
            CircuitBreakingException e = expectThrows(CircuitBreakingException.class, createFuture::actionGet);
            assertEquals(0, e.getSuppressed().length); // no other suppressed exceptions
            assertThat(circuitBreaker.getUsed(), equalTo(0L));
        }
        {
            circuitBreaker.adjustLimit(randomIntBetween(MIN_CIRCUIT_BREAKER_LIMIT_FOR_INITIAL_BUFFER, 1024 * 1024)); // large enough
            TestAsyncResponse initialResponse = new TestAsyncResponse(testMessage, expirationTime);
            PlainActionFuture<DocWriteResponse> createFuture = new PlainActionFuture<>();
            indexService.createResponse(executionId.getDocId(), Map.of(), initialResponse, createFuture);
            assertThat(createFuture.actionGet().getResult(), equalTo(DocWriteResponse.Result.CREATED));
            assertThat(circuitBreaker.getUsed(), equalTo(0L));
            if (randomBoolean()) {
                PlainActionFuture<TestAsyncResponse> getFuture = new PlainActionFuture<>();
                indexService.getResponse(executionId, randomBoolean(), getFuture);
                assertThat(getFuture.actionGet(), equalTo(initialResponse));
                assertBusy(() -> assertThat(circuitBreaker.getUsed(), equalTo(0L)));
            }
            if (randomBoolean()) {
                circuitBreaker.adjustLimit(between(1, 16));
                PlainActionFuture<TestAsyncResponse> getFuture = new PlainActionFuture<>();
                indexService.getResponse(executionId, randomBoolean(), getFuture);
                expectThrows(CircuitBreakingException.class, getFuture::actionGet);
                assertBusy(() -> assertThat(circuitBreaker.getUsed(), equalTo(0L)));
            }
        }

        int updates = randomIntBetween(1, 5);
        for (int u = 0; u < updates; u++) {
            if (randomBoolean()) {
                circuitBreaker.adjustLimit(randomIntBetween(MIN_CIRCUIT_BREAKER_LIMIT_FOR_INITIAL_BUFFER, 1024 * 1024));
                testMessage = randomAlphaOfLength(10);
                TestAsyncResponse updateResponse = new TestAsyncResponse(testMessage, randomLong());
                PlainActionFuture<UpdateResponse> updateFuture = new PlainActionFuture<>();
                indexService.updateResponse(executionId.getDocId(), Map.of(), updateResponse, updateFuture);
                updateFuture.actionGet();
                assertThat(circuitBreaker.getUsed(), equalTo(0L));
            } else {
                circuitBreaker.adjustLimit(randomIntBetween(1, 64)); // small limit
                PlainActionFuture<UpdateResponse> updateFuture = new PlainActionFuture<>();
                TestAsyncResponse updateResponse = new TestAsyncResponse(randomAlphaOfLength(100), randomLong());
                indexService.updateResponse(executionId.getDocId(), Map.of(), updateResponse, updateFuture);
                CircuitBreakingException e = expectThrows(CircuitBreakingException.class, updateFuture::actionGet);
                assertEquals(0, e.getSuppressed().length); // no other suppressed exceptions
                assertThat(circuitBreaker.getUsed(), equalTo(0L));
            }
            if (randomBoolean()) {
                circuitBreaker.adjustLimit(randomIntBetween(MIN_CIRCUIT_BREAKER_LIMIT_FOR_INITIAL_BUFFER, 1024 * 1024));
                PlainActionFuture<TestAsyncResponse> getFuture = new PlainActionFuture<>();
                indexService.getResponse(executionId, randomBoolean(), getFuture);
                assertThat(getFuture.actionGet().test, equalTo(testMessage));
                assertThat(getFuture.actionGet().expirationTimeMillis, equalTo(expirationTime));
                assertBusy(() -> assertThat(circuitBreaker.getUsed(), equalTo(0L)));
            }
            if (randomBoolean()) {
                circuitBreaker.adjustLimit(randomIntBetween(1, 16)); // small limit
                PlainActionFuture<TestAsyncResponse> getFuture = new PlainActionFuture<>();
                indexService.getResponse(executionId, randomBoolean(), getFuture);
                expectThrows(CircuitBreakingException.class, getFuture::actionGet);
                assertBusy(() -> assertThat(circuitBreaker.getUsed(), equalTo(0L)));
            }
        }
    }

    public void testMaxAsyncSearchResponseSize() throws Exception {
        try {
            // successfully create an initial response
            AsyncExecutionId executionId1 = new AsyncExecutionId(
                Long.toString(randomNonNegativeLong()),
                new TaskId(randomAlphaOfLength(10), randomNonNegativeLong())
            );
            TestAsyncResponse initialResponse = new TestAsyncResponse(randomAlphaOfLength(130), randomLong());
            PlainActionFuture<DocWriteResponse> createFuture1 = new PlainActionFuture<>();
            indexService.createResponse(executionId1.getDocId(), Map.of(), initialResponse, createFuture1);
            createFuture1.actionGet();

            // setting very small limit for the max size of async search response
            int limit = randomIntBetween(1, 125);
            ClusterUpdateSettingsRequest updateSettingsRequest = new ClusterUpdateSettingsRequest(
                TEST_REQUEST_TIMEOUT,
                TEST_REQUEST_TIMEOUT
            );
            updateSettingsRequest.transientSettings(Settings.builder().put("search.max_async_search_response_size", limit + "b"));
            assertAcked(clusterAdmin().updateSettings(updateSettingsRequest).actionGet());
            String expectedErrMsg = "Can't store an async search response larger than ["
                + limit
                + "] bytes. "
                + "This limit can be set by changing the ["
                + MAX_ASYNC_SEARCH_RESPONSE_SIZE_SETTING.getKey()
                + "] setting.";

            // test that an update operation of the initial response fails
            PlainActionFuture<UpdateResponse> updateFuture = new PlainActionFuture<>();
            TestAsyncResponse updateResponse = new TestAsyncResponse(randomAlphaOfLength(130), randomLong());
            indexService.updateResponse(executionId1.getDocId(), Map.of(), updateResponse, updateFuture);
            IllegalArgumentException e = expectThrows(IllegalArgumentException.class, updateFuture::actionGet);
            assertEquals(expectedErrMsg, e.getMessage());
            // test that the inital response is overwritten with a failure
            PlainActionFuture<TestAsyncResponse> getFuture = new PlainActionFuture<>();
            indexService.getResponse(executionId1, randomBoolean(), getFuture);
            assertEquals(expectedErrMsg, getFuture.actionGet().failure);

            // test that a create operation fails
            AsyncExecutionId executionId2 = new AsyncExecutionId(
                Long.toString(randomNonNegativeLong()),
                new TaskId(randomAlphaOfLength(10), randomNonNegativeLong())
            );
            PlainActionFuture<DocWriteResponse> createFuture = new PlainActionFuture<>();
            TestAsyncResponse initialResponse2 = new TestAsyncResponse(randomAlphaOfLength(130), randomLong());
            indexService.createResponse(executionId2.getDocId(), Map.of(), initialResponse2, createFuture);
            IllegalArgumentException e2 = expectThrows(IllegalArgumentException.class, createFuture::actionGet);
            assertEquals(expectedErrMsg, e2.getMessage());
        } finally {
            // restoring limit
            ClusterUpdateSettingsRequest updateSettingsRequest = new ClusterUpdateSettingsRequest(
                TEST_REQUEST_TIMEOUT,
                TEST_REQUEST_TIMEOUT
            );
            updateSettingsRequest.transientSettings(Settings.builder().put("search.max_async_search_response_size", (String) null));
            assertAcked(clusterAdmin().updateSettings(updateSettingsRequest).actionGet());
        }
    }

    public void testFailureStoredInPlaceOfARejectedResponseIsReleased() {
        try {
            AsyncExecutionId executionId = new AsyncExecutionId(
                Long.toString(randomNonNegativeLong()),
                new TaskId(randomAlphaOfLength(10), randomNonNegativeLong())
            );
            PlainActionFuture<DocWriteResponse> createFuture = new PlainActionFuture<>();
            indexService.createResponse(executionId.getDocId(), Map.of(), new TestAsyncResponse("initial", randomLong()), createFuture);
            createFuture.actionGet();
            updateClusterSettings(Settings.builder().put(MAX_ASYNC_SEARCH_RESPONSE_SIZE_SETTING.getKey(), "100b").build());

            // convertToFailure hands over a new reference, which the store releases once it has serialized the failure, on this
            // thread and before updateResponse returns. Only the index request is sent asynchronously.
            AtomicInteger failureDecRefs = new AtomicInteger();
            TestAsyncResponse tooLarge = new TestAsyncResponse(randomAlphaOfLength(130), randomLong()) {
                @Override
                public TestAsyncResponse convertToFailure(Exception exc) {
                    return new TestAsyncResponse(test, expirationTimeMillis, exc.getMessage()) {
                        @Override
                        public boolean decRef() {
                            failureDecRefs.incrementAndGet();
                            return true;
                        }
                    };
                }
            };
            PlainActionFuture<UpdateResponse> updateFuture = new PlainActionFuture<>();
            indexService.updateResponse(executionId.getDocId(), Map.of(), tooLarge, updateFuture);
            assertThat(failureDecRefs.get(), equalTo(1));
            IllegalArgumentException e = expectThrows(IllegalArgumentException.class, updateFuture::actionGet);
            assertThat(e.getMessage(), equalTo(tooLargeMessage(100)));

            PlainActionFuture<TestAsyncResponse> getFuture = new PlainActionFuture<>();
            indexService.getResponse(executionId, randomBoolean(), getFuture);
            assertThat(getFuture.actionGet().failure, equalTo(tooLargeMessage(100)));
        } finally {
            updateClusterSettings(Settings.builder().putNull(MAX_ASYNC_SEARCH_RESPONSE_SIZE_SETTING.getKey()).build());
        }
    }

    public void testRejectedResponseWithoutAFailureFormStillFailsTheUpdate() {
        try {
            AsyncExecutionId executionId = new AsyncExecutionId(
                Long.toString(randomNonNegativeLong()),
                new TaskId(randomAlphaOfLength(10), randomNonNegativeLong())
            );
            PlainActionFuture<DocWriteResponse> createFuture = new PlainActionFuture<>();
            indexService.createResponse(executionId.getDocId(), Map.of(), new TestAsyncResponse("initial", randomLong()), createFuture);
            createFuture.actionGet();
            updateClusterSettings(Settings.builder().put(MAX_ASYNC_SEARCH_RESPONSE_SIZE_SETTING.getKey(), "100b").build());

            // Like a response that keeps the default of AsyncResponse, which has no failure form.
            TestAsyncResponse tooLarge = new TestAsyncResponse(randomAlphaOfLength(130), randomLong()) {
                @Override
                public TestAsyncResponse convertToFailure(Exception exc) {
                    return null;
                }
            };
            PlainActionFuture<UpdateResponse> updateFuture = new PlainActionFuture<>();
            indexService.updateResponse(executionId.getDocId(), Map.of(), tooLarge, updateFuture);
            IllegalArgumentException e = expectThrows(IllegalArgumentException.class, updateFuture::actionGet);
            assertThat(e.getMessage(), equalTo(tooLargeMessage(100)));
        } finally {
            updateClusterSettings(Settings.builder().putNull(MAX_ASYNC_SEARCH_RESPONSE_SIZE_SETTING.getKey()).build());
        }
    }

    private static String tooLargeMessage(long limit) {
        return "Can't store an async search response larger than ["
            + limit
            + "] bytes. This limit can be set by changing the ["
            + MAX_ASYNC_SEARCH_RESPONSE_SIZE_SETTING.getKey()
            + "] setting.";
    }

    public void testResolveKeepAlive() {
        // null → default (5d)
        TimeValue resolved = indexService.resolveKeepAlive(null);
        assertEquals(ASYNC_SEARCH_DEFAULT_KEEP_ALIVE_SETTING.getDefault(Settings.EMPTY), resolved);

        // explicit value is returned as-is when max is unbounded
        TimeValue oneDay = TimeValue.timeValueDays(1);
        assertEquals(oneDay, indexService.resolveKeepAlive(oneDay));
    }

    public void testResolveKeepAliveMaxEnforced() {
        // apply a 7d max via cluster settings
        ClusterUpdateSettingsRequest req = new ClusterUpdateSettingsRequest(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT);
        req.transientSettings(Settings.builder().put(ASYNC_SEARCH_MAX_KEEP_ALIVE_SETTING.getKey(), "7d"));
        assertAcked(clusterAdmin().updateSettings(req).actionGet());
        try {
            // value equal to max is accepted (inclusive)
            assertEquals(TimeValue.timeValueDays(7), indexService.resolveKeepAlive(TimeValue.timeValueDays(7)));

            // null resolves to 5d which is within the 7d max
            TimeValue resolved = indexService.resolveKeepAlive(null);
            assertEquals(ASYNC_SEARCH_DEFAULT_KEEP_ALIVE_SETTING.getDefault(Settings.EMPTY), resolved);

            // value exceeding max is rejected
            IllegalArgumentException e = expectThrows(
                IllegalArgumentException.class,
                () -> indexService.resolveKeepAlive(TimeValue.timeValueDays(8))
            );
            assertThat(e.getMessage(), containsString("is too large"));
            assertThat(e.getMessage(), containsString("7d"));
        } finally {
            ClusterUpdateSettingsRequest reset = new ClusterUpdateSettingsRequest(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT);
            reset.transientSettings(Settings.builder().putNull(ASYNC_SEARCH_MAX_KEEP_ALIVE_SETTING.getKey()));
            assertAcked(clusterAdmin().updateSettings(reset).actionGet());
        }
    }

    public void testEnsureValidKeepAliveExtension() {
        // null and non-positive values are no-ops
        indexService.ensureValidKeepAliveExtension(null);
        indexService.ensureValidKeepAliveExtension(TimeValue.MINUS_ONE);
        indexService.ensureValidKeepAliveExtension(TimeValue.ZERO);

        // positive value is accepted when max is unbounded
        indexService.ensureValidKeepAliveExtension(TimeValue.timeValueDays(30));
    }

    public void testEnsureValidKeepAliveExtensionMaxEnforced() {
        ClusterUpdateSettingsRequest req = new ClusterUpdateSettingsRequest(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT);
        req.transientSettings(Settings.builder().put(ASYNC_SEARCH_MAX_KEEP_ALIVE_SETTING.getKey(), "7d"));
        assertAcked(clusterAdmin().updateSettings(req).actionGet());
        try {
            // exactly max is accepted
            indexService.ensureValidKeepAliveExtension(TimeValue.timeValueDays(7));

            // exceeding max is rejected
            IllegalArgumentException e = expectThrows(
                IllegalArgumentException.class,
                () -> indexService.ensureValidKeepAliveExtension(TimeValue.timeValueDays(8))
            );
            assertThat(e.getMessage(), containsString("is too large"));
        } finally {
            ClusterUpdateSettingsRequest reset = new ClusterUpdateSettingsRequest(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT);
            reset.transientSettings(Settings.builder().putNull(ASYNC_SEARCH_MAX_KEEP_ALIVE_SETTING.getKey()));
            assertAcked(clusterAdmin().updateSettings(reset).actionGet());
        }
    }

    public void testKeepAliveSettingsDynamicUpdate() {
        // set a 2d default and 3d max
        ClusterUpdateSettingsRequest req = new ClusterUpdateSettingsRequest(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT);
        req.transientSettings(
            Settings.builder()
                .put(ASYNC_SEARCH_DEFAULT_KEEP_ALIVE_SETTING.getKey(), "2d")
                .put(ASYNC_SEARCH_MAX_KEEP_ALIVE_SETTING.getKey(), "3d")
        );
        assertAcked(clusterAdmin().updateSettings(req).actionGet());
        try {
            // null resolves to the new default
            assertEquals(TimeValue.timeValueDays(2), indexService.resolveKeepAlive(null));

            // 3d is exactly the max → allowed
            assertEquals(TimeValue.timeValueDays(3), indexService.resolveKeepAlive(TimeValue.timeValueDays(3)));

            // 4d exceeds the max → rejected
            expectThrows(IllegalArgumentException.class, () -> indexService.resolveKeepAlive(TimeValue.timeValueDays(4)));
        } finally {
            ClusterUpdateSettingsRequest reset = new ClusterUpdateSettingsRequest(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT);
            reset.transientSettings(
                Settings.builder()
                    .putNull(ASYNC_SEARCH_DEFAULT_KEEP_ALIVE_SETTING.getKey())
                    .putNull(ASYNC_SEARCH_MAX_KEEP_ALIVE_SETTING.getKey())
            );
            assertAcked(clusterAdmin().updateSettings(reset).actionGet());
        }
    }

}
