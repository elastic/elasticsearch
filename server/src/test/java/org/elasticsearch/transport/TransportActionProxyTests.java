/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.transport;

import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.Version;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionListenerResponseHandler;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.VersionInformation;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.TrackingCircuitBreaker;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.RecyclerBytesStreamOutput;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.core.AbstractRefCounted;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.core.RefCounted;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskCancellationService;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.notNullValue;

public class TransportActionProxyTests extends ESTestCase {
    protected ThreadPool threadPool;
    // we use always a non-alpha or beta version here otherwise minimumCompatibilityVersion will be different for the two used versions
    private static final Version CURRENT_VERSION = Version.fromString(String.valueOf(Version.CURRENT.major) + ".0.0");
    protected static final VersionInformation version0 = new VersionInformation(
        CURRENT_VERSION.minimumCompatibilityVersion(),
        IndexVersions.MINIMUM_COMPATIBLE,
        IndexVersion.current()
    );
    protected static final TransportVersion transportVersion0 = TransportVersion.minimumCompatible();

    protected DiscoveryNode nodeA;
    protected MockTransportService serviceA;

    protected static final VersionInformation version1 = new VersionInformation(
        Version.fromId(CURRENT_VERSION.id + 1),
        IndexVersions.MINIMUM_COMPATIBLE,
        IndexVersion.current()
    );
    protected static final TransportVersion transportVersion1 = TransportVersion.fromId(TransportVersion.current().id() + 1);
    protected DiscoveryNode nodeB;
    protected MockTransportService serviceB;

    protected DiscoveryNode nodeC;
    protected MockTransportService serviceC;

    protected DiscoveryNode nodeD;
    protected MockTransportService serviceD;

    @Before
    public void initServices() throws Exception {
        threadPool = new TestThreadPool(getClass().getName());
        serviceA = buildService(version0, transportVersion0); // this one supports dynamic tracer updates
        serviceA.taskManager.setTaskCancellationService(new TaskCancellationService(serviceA));
        nodeA = serviceA.getLocalNode();
        serviceB = buildService(version1, transportVersion1); // this one doesn't support dynamic tracer updates
        serviceB.taskManager.setTaskCancellationService(new TaskCancellationService(serviceB));
        nodeB = serviceB.getLocalNode();
        serviceC = buildService(version1, transportVersion1); // this one doesn't support dynamic tracer updates
        serviceC.taskManager.setTaskCancellationService(new TaskCancellationService(serviceC));
        nodeC = serviceC.getLocalNode();
        serviceD = buildService(version1, transportVersion1);
        nodeD = serviceD.getLocalNode();
    }

    @After
    public void closeServices() throws Exception {
        IOUtils.close(serviceA, serviceB, serviceC, serviceD, () -> { terminate(threadPool); });
    }

    private MockTransportService buildService(VersionInformation version, TransportVersion transportVersion) {
        MockTransportService service = MockTransportService.createNewService(Settings.EMPTY, version, transportVersion, threadPool, null);
        service.start();
        service.acceptIncomingRequests();
        return service;

    }

    public void testSendMessage() throws InterruptedException {
        NamedWriteableRegistry namedWriteableRegistry = new NamedWriteableRegistry(Collections.emptyList());
        serviceA.registerRequestHandler(
            "internal:test",
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            SimpleTestRequest::new,
            (request, channel, task) -> {
                assertEquals(request.sourceNode, "TS_A");
                final SimpleTestResponse response = new SimpleTestResponse("TS_A");
                channel.sendResponse(response);
                response.decRef();
                assertThat(response.hasReferences(), equalTo(false));
            }
        );
        final boolean cancellable = randomBoolean();
        TransportActionProxy.registerProxyAction(serviceA, "internal:test", cancellable, SimpleTestResponse::new, namedWriteableRegistry);
        AbstractSimpleTransportTestCase.connectToNode(serviceA, nodeB);

        serviceB.registerRequestHandler(
            "internal:test",
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            SimpleTestRequest::new,
            (request, channel, task) -> {
                assertThat(task instanceof CancellableTask, equalTo(cancellable));
                assertEquals(request.sourceNode, "TS_A");
                final SimpleTestResponse response = new SimpleTestResponse("TS_B");
                channel.sendResponse(response);
                response.decRef();
                assertThat(response.hasReferences(), equalTo(false));
            }
        );
        TransportActionProxy.registerProxyAction(serviceB, "internal:test", cancellable, SimpleTestResponse::new, namedWriteableRegistry);
        AbstractSimpleTransportTestCase.connectToNode(serviceB, nodeC);
        serviceC.registerRequestHandler(
            "internal:test",
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            SimpleTestRequest::new,
            (request, channel, task) -> {
                assertThat(task instanceof CancellableTask, equalTo(cancellable));
                assertEquals(request.sourceNode, "TS_A");
                final SimpleTestResponse response = new SimpleTestResponse("TS_C");
                channel.sendResponse(response);
                response.decRef();
                assertThat(response.hasReferences(), equalTo(false));
            }
        );

        TransportActionProxy.registerProxyAction(serviceC, "internal:test", cancellable, SimpleTestResponse::new, namedWriteableRegistry);
        // Node A -> Node B -> Node C: different versions - serialize the response
        {
            final List<TransportResponse> responses = Collections.synchronizedList(new ArrayList<>());
            final CountDownLatch latch = new CountDownLatch(1);
            serviceB.addRequestHandlingBehavior(
                TransportActionProxy.getProxyAction("internal:test"),
                (handler, request, channel, task) -> handler.messageReceived(
                    request,
                    new CapturingTransportChannel(channel, responses::add),
                    task
                )
            );
            serviceA.sendRequest(
                nodeB,
                TransportActionProxy.getProxyAction("internal:test"),
                TransportActionProxy.wrapRequest(nodeC, new SimpleTestRequest("TS_A", cancellable)),
                new TransportResponseHandler<SimpleTestResponse>() {
                    @Override
                    public SimpleTestResponse read(StreamInput in) throws IOException {
                        return new SimpleTestResponse(in);
                    }

                    @Override
                    public Executor executor() {
                        return TransportResponseHandler.TRANSPORT_WORKER;
                    }

                    @Override
                    public void handleResponse(SimpleTestResponse response) {
                        try {
                            assertEquals("TS_C", response.targetNode);
                        } finally {
                            latch.countDown();
                        }
                    }

                    @Override
                    public void handleException(TransportException exp) {
                        try {
                            throw new AssertionError(exp);
                        } finally {
                            latch.countDown();
                        }
                    }
                }
            );
            latch.await();
            assertThat(responses, hasSize(1));
            assertThat(responses.get(0), instanceOf(SimpleTestResponse.class));
            serviceB.clearAllRules();
        }
        // Node D -> node B -> Node C: the same version - do not serialize the responses
        {
            AbstractSimpleTransportTestCase.connectToNode(serviceD, nodeB);
            final CountDownLatch latch = new CountDownLatch(1);
            final List<TransportResponse> responses = Collections.synchronizedList(new ArrayList<>());
            serviceB.addRequestHandlingBehavior(
                TransportActionProxy.getProxyAction("internal:test"),
                (handler, request, channel, task) -> handler.messageReceived(
                    request,
                    new CapturingTransportChannel(channel, responses::add),
                    task
                )
            );
            serviceD.sendRequest(
                nodeB,
                TransportActionProxy.getProxyAction("internal:test"),
                TransportActionProxy.wrapRequest(nodeC, new SimpleTestRequest("TS_A", cancellable)),
                new TransportResponseHandler<SimpleTestResponse>() {
                    @Override
                    public SimpleTestResponse read(StreamInput in) throws IOException {
                        return new SimpleTestResponse(in);
                    }

                    @Override
                    public Executor executor() {
                        return TransportResponseHandler.TRANSPORT_WORKER;
                    }

                    @Override
                    public void handleResponse(SimpleTestResponse response) {
                        try {
                            assertEquals("TS_C", response.targetNode);
                        } finally {
                            latch.countDown();
                        }
                    }

                    @Override
                    public void handleException(TransportException exp) {
                        try {
                            throw new AssertionError(exp);
                        } finally {
                            latch.countDown();
                        }
                    }
                }
            );
            latch.await();
            assertThat(responses, hasSize(1));
            assertThat(responses.get(0), instanceOf(BytesTransportResponse.class));
            serviceB.clearAllRules();
        }
    }

    /**
     * Registers a proxy on B that relays {@code internal:test} to C and charges what it relays to {@code breaker}. D, B and C share a
     * transport version, so B buffers C's response as raw bytes and sends it without copying it into the breaker-charged output stream.
     *
     * @param usedWhenSent receives the breaker's usage at the moment B sends the relayed response
     */
    private void registerBreakerChargingProxy(CircuitBreaker breaker, AtomicLong usedWhenSent) throws Exception {
        registerRelayingProxy(breaker);
        serviceB.addRequestHandlingBehavior(
            TransportActionProxy.getProxyAction("internal:test"),
            (handler, request, channel, task) -> handler.messageReceived(request, new TransportChannel() {
                @Override
                public String getProfileName() {
                    return channel.getProfileName();
                }

                @Override
                public void sendResponse(TransportResponse response) {
                    sendResponse(response, null);
                }

                @Override
                public void sendResponse(TransportResponse response, CircuitBreaker circuitBreaker) {
                    assertThat(response, instanceOf(BytesTransportResponse.class));
                    usedWhenSent.set(breaker.getUsed());
                    channel.sendResponse(response, circuitBreaker);
                }

                @Override
                public void sendResponse(Exception exception) {
                    channel.sendResponse(exception);
                }

                @Override
                public TransportVersion getVersion() {
                    return channel.getVersion();
                }
            }, task)
        );
        AbstractSimpleTransportTestCase.connectToNode(serviceD, nodeB);
    }

    /**
     * Registers {@code internal:test} on C, which answers it, and a proxy for it on B that relays to C and charges what it relays to
     * {@code breaker}, and connects B to C.
     */
    private void registerRelayingProxy(CircuitBreaker breaker) throws Exception {
        registerRelayingProxy(breaker, null);
    }

    /**
     * @param responseHeaderValue a value that C sends back as a response header, so that the header written with the relayed response
     *                            takes more than a page, or null for none
     */
    private void registerRelayingProxy(CircuitBreaker breaker, String responseHeaderValue) throws Exception {
        serviceC.registerRequestHandler(
            "internal:test",
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            SimpleTestRequest::new,
            (request, channel, task) -> {
                if (responseHeaderValue != null) {
                    serviceC.getThreadPool().getThreadContext().addResponseHeader("X-Test-Large-Header", responseHeaderValue);
                }
                final SimpleTestResponse response = new SimpleTestResponse("TS_C");
                channel.sendResponse(response);
                response.decRef();
            }
        );
        // The proxy reads the request type from the action's own handler, which B has but never runs here
        serviceB.registerRequestHandler(
            "internal:test",
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            SimpleTestRequest::new,
            (request, channel, task) -> fail("the proxy must forward the request to C")
        );
        TransportActionProxy.registerProxyAction(
            serviceB,
            "internal:test",
            true,
            SimpleTestResponse::new,
            new NamedWriteableRegistry(Collections.emptyList()),
            breaker
        );
        AbstractSimpleTransportTestCase.connectToNode(serviceB, nodeC);
    }

    private void sendThroughProxy(ActionListener<SimpleTestResponse> listener) {
        sendThroughProxy(serviceD, listener);
    }

    private void sendThroughProxy(MockTransportService caller, ActionListener<SimpleTestResponse> listener) {
        caller.sendRequest(
            nodeB,
            TransportActionProxy.getProxyAction("internal:test"),
            TransportActionProxy.wrapRequest(nodeC, new SimpleTestRequest("TS_D", true)),
            new ActionListenerResponseHandler<>(listener, SimpleTestResponse::new, TransportResponseHandler.TRANSPORT_WORKER)
        );
    }

    /**
     * The proxy holds the response it relays as raw bytes until they are written, as the node that produced it does, so it charges them to
     * the breaker it was registered with until then. The payload is what has to be charged: the transport sends it without copying it, so
     * charging on send would count only a header.
     */
    public void testRelayedResponseIsChargedUntilItIsWritten() throws Exception {
        TrackingCircuitBreaker breaker = new TrackingCircuitBreaker();
        AtomicLong usedWhenSent = new AtomicLong(-1);
        registerBreakerChargingProxy(breaker, usedWhenSent);

        // The transport releases the response once the listener returns, so it is only read here
        SimpleTestResponse response = safeAwait(this::sendThroughProxy);
        assertEquals("TS_C", response.targetNode);

        assertThat(
            "the buffered response must be charged while it is held, with a page for the header that is written for it",
            usedWhenSent.get(),
            greaterThanOrEqualTo((long) PageCacheRecycler.BYTE_PAGE_SIZE)
        );
        assertBusy(() -> assertEquals("the charge must be released once the response is written", 0L, breaker.getUsed()));
    }

    /**
     * When charging the buffered response trips the breaker, the caller gets the failure and nothing stays charged.
     */
    public void testRelayedResponseTrippingTheBreakerFailsTheCaller() throws Exception {
        TrackingCircuitBreaker breaker = new TrackingCircuitBreaker(0L);
        AtomicLong usedWhenSent = new AtomicLong(-1);
        registerBreakerChargingProxy(breaker, usedWhenSent);

        Exception failure = safeAwaitFailure(SimpleTestResponse.class, this::sendThroughProxy);

        assertThat(ExceptionsHelper.unwrapCause(failure).toString(), containsString("CircuitBreakingException"));
        assertEquals("a response that tripped must not be sent", -1L, usedWhenSent.get());
        assertEquals("a response that tripped must leave nothing charged", 0L, breaker.getUsed());
    }

    /**
     * A caller on an older transport version cannot be sent C's bytes as they are, so the proxy reads the response and writes it again
     * for the caller, and it is that write that charges the breaker. The response is held only while it is serialized, so what was
     * charged shows in the breaker's peak.
     */
    public void testResponseRelayedToAnOlderCallerIsChargedWhileItIsSerialized() throws Exception {
        TrackingCircuitBreaker breaker = new TrackingCircuitBreaker();
        registerRelayingProxy(breaker);
        AbstractSimpleTransportTestCase.connectToNode(serviceA, nodeB);

        SimpleTestResponse response = safeAwait(listener -> sendThroughProxy(serviceA, listener));
        assertEquals("TS_C", response.targetNode);

        assertThat("the response must be charged while it is serialized for the caller", breaker.peak(), greaterThan(0L));
        assertBusy(() -> assertEquals("the charge must be released once the response is written", 0L, breaker.getUsed()));
    }

    /**
     * When charging the response for an older caller trips the breaker, the caller gets the failure and nothing stays charged.
     */
    public void testResponseRelayedToAnOlderCallerTrippingTheBreakerFailsTheCaller() throws Exception {
        TrackingCircuitBreaker breaker = new TrackingCircuitBreaker(0L);
        registerRelayingProxy(breaker);
        AbstractSimpleTransportTestCase.connectToNode(serviceA, nodeB);

        Exception failure = safeAwaitFailure(SimpleTestResponse.class, listener -> sendThroughProxy(serviceA, listener));

        assertThat(ExceptionsHelper.unwrapCause(failure).toString(), containsString("CircuitBreakingException"));
        assertEquals("a response that tripped must leave nothing charged", 0L, breaker.getUsed());
    }

    /**
     * Counts the requests to cancel a child request that reach C, which is how the proxy tells C that it dropped a response, so that C
     * can free what it holds for it, such as a search reader context.
     */
    private AtomicInteger countCancelChildRequestsReceivedByC() {
        AtomicInteger cancelRequests = new AtomicInteger();
        serviceC.addRequestHandlingBehavior(TaskCancellationService.CANCEL_CHILD_ACTION_NAME, (handler, request, channel, task) -> {
            cancelRequests.incrementAndGet();
            handler.messageReceived(request, channel, task);
        });
        return cancelRequests;
    }

    /**
     * When the proxy cannot hold the response it reads from C, because the breaker trips while it does, it drops the response and
     * cancels the child request, which tells C to free what it holds for it. This is the behaviour that a trip on send must match.
     */
    public void testTrippingTheBreakerWhileReadingTheResponseCancelsTheChildRequest() throws Exception {
        registerRelayingProxy(new TrackingCircuitBreaker(0L));
        AbstractSimpleTransportTestCase.connectToNode(serviceD, nodeB);
        AtomicInteger cancelRequests = countCancelChildRequestsReceivedByC();

        safeAwaitFailure(SimpleTestResponse.class, this::sendThroughProxy);

        assertBusy(() -> assertThat("C must be told that the response was dropped", cancelRequests.get(), greaterThan(0)));
    }

    /**
     * A response relayed as raw bytes is written with a header, which takes a page. If the breaker has room for the bytes but not for that
     * page, the transport would trip while it writes the header and tell only the caller, so the proxy charges the page with the bytes,
     * where a trip cancels the child request, as the other trips there do.
     */
    public void testRelayedResponseLeavingNoRoomForItsHeaderCancelsTheChildRequest() throws Exception {
        TrackingCircuitBreaker breaker = new TrackingCircuitBreaker(PageCacheRecycler.BYTE_PAGE_SIZE / 2);
        registerRelayingProxy(breaker);
        AbstractSimpleTransportTestCase.connectToNode(serviceD, nodeB);
        AtomicInteger cancelRequests = countCancelChildRequestsReceivedByC();

        Exception failure = safeAwaitFailure(SimpleTestResponse.class, this::sendThroughProxy);
        assertThat(ExceptionsHelper.unwrapCause(failure).toString(), containsString("CircuitBreakingException"));

        assertBusy(() -> assertThat("C must be told that the response was dropped", cancelRequests.get(), greaterThan(0)));
        assertEquals("a response that tripped must leave nothing charged", 0L, breaker.getUsed());
    }

    /**
     * The response headers, such as warnings, have no size limit by default, so the header written with a relayed response can take more
     * than a page. The proxy charges the pages that the header takes, so that a response with a large header trips where the cancel of
     * the child request is seen, and does not allocate pages beyond the breaker's limit.
     */
    public void testRelayedResponseWithLargeHeaderIsChargedForTheHeaderPages() throws Exception {
        TrackingCircuitBreaker breaker = new TrackingCircuitBreaker(2L * PageCacheRecycler.BYTE_PAGE_SIZE);
        registerRelayingProxy(breaker, "x".repeat(2 * PageCacheRecycler.BYTE_PAGE_SIZE + 1));
        AbstractSimpleTransportTestCase.connectToNode(serviceD, nodeB);
        AtomicInteger cancelRequests = countCancelChildRequestsReceivedByC();

        Exception failure = safeAwaitFailure(SimpleTestResponse.class, this::sendThroughProxy);
        assertThat(ExceptionsHelper.unwrapCause(failure).toString(), containsString("CircuitBreakingException"));

        assertBusy(() -> assertThat("C must be told that the response was dropped", cancelRequests.get(), greaterThan(0)));
        assertEquals("a response that tripped must leave nothing charged", 0L, breaker.getUsed());
    }

    /**
     * A small response for an older caller is written with its header into one page, which the proxy checks against the breaker before it
     * sends the response typed. A breaker with room for exactly that page must not trip, so the check must not reserve more than the
     * transport charges, and the response is not cancelled.
     */
    public void testResponseForAnOlderCallerFittingTheBreakerIsRelayed() throws Exception {
        TrackingCircuitBreaker breaker = new TrackingCircuitBreaker(PageCacheRecycler.BYTE_PAGE_SIZE);
        registerRelayingProxy(breaker);
        AbstractSimpleTransportTestCase.connectToNode(serviceA, nodeB);
        AtomicInteger cancelRequests = countCancelChildRequestsReceivedByC();

        assertNotNull(safeAwait((ActionListener<SimpleTestResponse> listener) -> sendThroughProxy(serviceA, listener)));

        assertEquals("the response must have been charged while it was written", PageCacheRecycler.BYTE_PAGE_SIZE, breaker.peak());
        // The caller has its response, but the transport gives back what it charged for it when the write completes, a moment later
        assertBusy(() -> assertEquals("nothing may stay charged once it is written", 0L, breaker.getUsed()));
        assertEquals("a response that fits must not cancel the child request", 0, cancelRequests.get());
    }

    /**
     * A response that has to be deserialized for an older caller is held by the proxy only until it is sent. If the breaker trips on
     * that send, the response is dropped as it is when the trip is on read, so C must be told the same way, or what it holds for the
     * response, such as a search reader context, stays open until it expires.
     */
    public void testTrippingTheBreakerWhileSendingTheResponseCancelsTheChildRequest() throws Exception {
        registerRelayingProxy(new TrackingCircuitBreaker(0L));
        AbstractSimpleTransportTestCase.connectToNode(serviceA, nodeB);
        AtomicInteger cancelRequests = countCancelChildRequestsReceivedByC();

        Exception failure = safeAwaitFailure(SimpleTestResponse.class, listener -> sendThroughProxy(serviceA, listener));
        assertThat(ExceptionsHelper.unwrapCause(failure).toString(), containsString("CircuitBreakingException"));

        assertBusy(() -> assertThat("C must be told that the response was dropped", cancelRequests.get(), greaterThan(0)));
    }

    public void testSendLocalRequest() throws Exception {
        final AtomicReference<SimpleTestResponse> response = new AtomicReference<>();
        final CountDownLatch latch = new CountDownLatch(2);

        final boolean cancellable = randomBoolean();
        serviceB.registerRequestHandler("internal:test", randomExecutor(threadPool), SimpleTestRequest::new, (request, channel, task) -> {
            try {
                assertThat(task instanceof CancellableTask, equalTo(cancellable));
                assertEquals(request.sourceNode, "TS_A");
                final SimpleTestResponse responseB = new SimpleTestResponse("TS_B");
                channel.sendResponse(responseB);
                response.set(responseB);
            } finally {
                latch.countDown();
            }
        });
        TransportActionProxy.registerProxyAction(
            serviceB,
            "internal:test",
            cancellable,
            // For a proxy node proxying to itself, the response is sent directly, without it being read by the proxy layer
            r -> { throw new AssertionError(); },
            new NamedWriteableRegistry(Collections.emptyList())
        );
        AbstractSimpleTransportTestCase.connectToNode(serviceA, nodeB);

        // Node A -> Proxy Node B (Local execution)
        serviceA.sendRequest(
            nodeB,
            TransportActionProxy.getProxyAction("internal:test"),
            TransportActionProxy.wrapRequest(nodeB, new SimpleTestRequest("TS_A", cancellable)), // Request
            new TransportResponseHandler<SimpleTestResponse>() {
                @Override
                public SimpleTestResponse read(StreamInput in) throws IOException {
                    return new SimpleTestResponse(in);
                }

                @Override
                public Executor executor() {
                    return TransportResponseHandler.TRANSPORT_WORKER;
                }

                @Override
                public void handleResponse(SimpleTestResponse response) {
                    try {
                        assertEquals("TS_B", response.targetNode);
                    } finally {
                        latch.countDown();
                    }
                }

                @Override
                public void handleException(TransportException exp) {
                    try {
                        throw new AssertionError(exp);
                    } finally {
                        latch.countDown();
                    }
                }
            }
        );
        latch.await();

        final var responseInstance = response.get();
        assertThat(responseInstance, notNullValue());
        responseInstance.decRef();
        assertBusy(() -> assertThat(responseInstance.hasReferences(), equalTo(false)));
    }

    public void testSendLocalRequestBytesTransportResponseSameVersion() throws Exception {
        final AtomicReference<BytesTransportResponse> response = new AtomicReference<>();
        final CountDownLatch latch = new CountDownLatch(2);

        final boolean cancellable = randomBoolean();
        serviceB.registerRequestHandler("internal:test", randomExecutor(threadPool), SimpleTestRequest::new, (request, channel, task) -> {
            try {
                assertThat(task instanceof CancellableTask, equalTo(cancellable));
                assertEquals(request.sourceNode, "TS_A");

                SimpleTestResponse tsB = new SimpleTestResponse("TS_B");
                try (RecyclerBytesStreamOutput out = serviceB.newNetworkBytesStream(null)) {
                    out.setTransportVersion(transportVersion1);
                    tsB.writeTo(out);
                    // simulate what happens in SearchQueryThenFetchAsyncAction with NodeQueryResponse
                    final BytesTransportResponse responseB = new BytesTransportResponse(out.moveToBytesReference(), transportVersion1);
                    channel.sendResponse(responseB);
                    response.set(responseB);
                } finally {
                    tsB.decRef();
                }
            } finally {
                latch.countDown();
            }
        });
        TransportActionProxy.registerProxyAction(serviceB, "internal:test", cancellable, in -> {
            throw new AssertionError("read should not be called for local proxying when versions align");
        }, new NamedWriteableRegistry(Collections.emptyList()));
        AbstractSimpleTransportTestCase.connectToNode(serviceC, nodeB);

        // Node C -> Proxy Node B (Local execution)
        serviceC.sendRequest(
            nodeB,
            TransportActionProxy.getProxyAction("internal:test"),
            TransportActionProxy.wrapRequest(nodeB, new SimpleTestRequest("TS_A", cancellable)), // Request
            new TransportResponseHandler<SimpleTestResponse>() {
                @Override
                public SimpleTestResponse read(StreamInput in) throws IOException {
                    return new SimpleTestResponse(in);
                }

                @Override
                public Executor executor() {
                    return TransportResponseHandler.TRANSPORT_WORKER;
                }

                @Override
                public void handleResponse(SimpleTestResponse response) {
                    try {
                        assertEquals("TS_B", response.targetNode);
                    } finally {
                        latch.countDown();
                    }
                }

                @Override
                public void handleException(TransportException exp) {
                    try {
                        throw new AssertionError(exp);
                    } finally {
                        latch.countDown();
                    }
                }
            }
        );
        latch.await();

        final var responseInstance = response.get();
        assertThat(responseInstance, notNullValue());
        responseInstance.decRef();
        assertBusy(() -> assertThat(responseInstance.hasReferences(), equalTo(false)));
    }

    public void testSendLocalRequestBytesTransportResponseDifferentVersions() throws Exception {
        final AtomicReference<BytesTransportResponse> response = new AtomicReference<>();
        final CountDownLatch latch = new CountDownLatch(2);

        final boolean cancellable = randomBoolean();
        serviceB.registerRequestHandler("internal:test", randomExecutor(threadPool), SimpleTestRequest::new, (request, channel, task) -> {
            try {
                assertThat(task instanceof CancellableTask, equalTo(cancellable));
                assertEquals(request.sourceNode, "TS_A");

                SimpleTestResponse tsB = new SimpleTestResponse("TS_B");
                try (RecyclerBytesStreamOutput out = serviceB.newNetworkBytesStream(null)) {
                    out.setTransportVersion(transportVersion1);
                    tsB.writeTo(out);
                    // simulate what happens in SearchQueryThenFetchAsyncAction with NodeQueryResponse
                    final BytesTransportResponse responseB = new BytesTransportResponse(out.moveToBytesReference(), transportVersion1);
                    channel.sendResponse(responseB);
                    response.set(responseB);
                } finally {
                    tsB.decRef();
                }
            } finally {
                latch.countDown();
            }
        });
        TransportActionProxy.registerProxyAction(
            serviceB,
            "internal:test",
            cancellable,
            // this is called by the conversion layer in ProxyRequestHandler
            SimpleTestResponse::new,
            new NamedWriteableRegistry(Collections.emptyList())
        );
        AbstractSimpleTransportTestCase.connectToNode(serviceA, nodeB);

        // Node A -> Proxy Node B (Local execution)
        serviceA.sendRequest(
            nodeB,
            TransportActionProxy.getProxyAction("internal:test"),
            TransportActionProxy.wrapRequest(nodeB, new SimpleTestRequest("TS_A", cancellable)), // Request
            new TransportResponseHandler<SimpleTestResponse>() {
                @Override
                public SimpleTestResponse read(StreamInput in) throws IOException {
                    return new SimpleTestResponse(in);
                }

                @Override
                public Executor executor() {
                    return TransportResponseHandler.TRANSPORT_WORKER;
                }

                @Override
                public void handleResponse(SimpleTestResponse response) {
                    try {
                        assertEquals("TS_B", response.targetNode);
                    } finally {
                        latch.countDown();
                    }
                }

                @Override
                public void handleException(TransportException exp) {
                    try {
                        throw new AssertionError(exp);
                    } finally {
                        latch.countDown();
                    }
                }
            }
        );
        latch.await();

        final var responseInstance = response.get();
        assertThat(responseInstance, notNullValue());
        responseInstance.decRef();
        assertBusy(() -> assertThat(responseInstance.hasReferences(), equalTo(false)));
    }

    public void testException() throws InterruptedException {
        NamedWriteableRegistry namedWriteableRegistry = new NamedWriteableRegistry(Collections.emptyList());
        boolean cancellable = randomBoolean();
        serviceA.registerRequestHandler(
            "internal:test",
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            SimpleTestRequest::new,
            (request, channel, task) -> {
                assertEquals(request.sourceNode, "TS_A");
                SimpleTestResponse response = new SimpleTestResponse("TS_A");
                channel.sendResponse(response);
            }
        );
        TransportActionProxy.registerProxyAction(serviceA, "internal:test", cancellable, SimpleTestResponse::new, namedWriteableRegistry);
        AbstractSimpleTransportTestCase.connectToNode(serviceA, nodeB);

        serviceB.registerRequestHandler(
            "internal:test",
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            SimpleTestRequest::new,
            (request, channel, task) -> {
                assertEquals(request.sourceNode, "TS_A");
                SimpleTestResponse response = new SimpleTestResponse("TS_B");
                channel.sendResponse(response);
            }
        );
        TransportActionProxy.registerProxyAction(serviceB, "internal:test", cancellable, SimpleTestResponse::new, namedWriteableRegistry);
        AbstractSimpleTransportTestCase.connectToNode(serviceB, nodeC);
        serviceC.registerRequestHandler(
            "internal:test",
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            SimpleTestRequest::new,
            (request, channel, task) -> {
                throw new ElasticsearchException("greetings from TS_C");
            }
        );
        TransportActionProxy.registerProxyAction(serviceC, "internal:test", cancellable, SimpleTestResponse::new, namedWriteableRegistry);

        CountDownLatch latch = new CountDownLatch(1);
        serviceA.sendRequest(
            nodeB,
            TransportActionProxy.getProxyAction("internal:test"),
            TransportActionProxy.wrapRequest(nodeC, new SimpleTestRequest("TS_A", cancellable)),
            new TransportResponseHandler<SimpleTestResponse>() {
                @Override
                public SimpleTestResponse read(StreamInput in) throws IOException {
                    return new SimpleTestResponse(in);
                }

                @Override
                public Executor executor() {
                    return TransportResponseHandler.TRANSPORT_WORKER;
                }

                @Override
                public void handleResponse(SimpleTestResponse response) {
                    try {
                        fail("expected exception");
                    } finally {
                        latch.countDown();
                    }
                }

                @Override
                public void handleException(TransportException exp) {
                    try {
                        Throwable cause = ExceptionsHelper.unwrapCause(exp);
                        assertEquals("greetings from TS_C", cause.getMessage());
                    } finally {
                        latch.countDown();
                    }
                }
            }
        );
        latch.await();
    }

    public static class SimpleTestRequest extends AbstractTransportRequest {
        final boolean cancellable;
        final String sourceNode;

        public SimpleTestRequest(String sourceNode, boolean cancellable) {
            this.sourceNode = sourceNode;
            this.cancellable = cancellable;
        }

        public SimpleTestRequest(StreamInput in) throws IOException {
            super(in);
            sourceNode = in.readString();
            cancellable = in.readBoolean();
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            super.writeTo(out);
            out.writeString(sourceNode);
            out.writeBoolean(cancellable);
        }

        @Override
        public Task createTask(long id, String type, String action, TaskId parentTaskId, Map<String, String> headers) {
            if (cancellable) {
                return new CancellableTask(id, type, action, "", parentTaskId, headers) {
                    @Override
                    public boolean shouldCancelChildrenOnCancellation() {
                        return randomBoolean();
                    }
                };
            } else {
                return super.createTask(id, type, action, parentTaskId, headers);
            }
        }
    }

    public static class SimpleTestResponse extends TransportResponse {

        final String targetNode;
        final RefCounted refCounted = LeakTracker.wrap(new AbstractRefCounted() {
            @Override
            protected void closeInternal() {}
        });

        SimpleTestResponse(String targetNode) {
            this.targetNode = targetNode;
        }

        SimpleTestResponse(StreamInput in) throws IOException {
            this.targetNode = in.readString();
            if (in.getTransportVersion().supports(transportVersion1)) {
                in.readBoolean();
            }
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeString(targetNode);
            if (out.getTransportVersion().supports(transportVersion1)) {
                out.writeBoolean(true);
            }
        }

        @Override
        public void incRef() {
            refCounted.incRef();
        }

        @Override
        public boolean tryIncRef() {
            return refCounted.tryIncRef();
        }

        @Override
        public boolean decRef() {
            return refCounted.decRef();
        }

        @Override
        public boolean hasReferences() {
            return refCounted.hasReferences();
        }
    }

    public void testGetAction() {
        String action = "foo/bar";
        String proxyAction = TransportActionProxy.getProxyAction(action);
        assertTrue(proxyAction.endsWith(action));
        assertEquals("internal:transport/proxy/foo/bar", proxyAction);
    }

    public void testUnwrap() {
        TransportRequest transportRequest = TransportActionProxy.wrapRequest(nodeA, TransportService.HandshakeRequest.INSTANCE);
        assertTrue(transportRequest instanceof TransportActionProxy.ProxyRequest);
        assertSame(TransportService.HandshakeRequest.INSTANCE, TransportActionProxy.unwrapRequest(transportRequest));
    }

    public void testIsProxyAction() {
        String action = "foo/bar";
        String proxyAction = TransportActionProxy.getProxyAction(action);
        assertTrue(TransportActionProxy.isProxyAction(proxyAction));
        assertFalse(TransportActionProxy.isProxyAction(action));
    }

    public void testIsProxyRequest() {
        assertTrue(TransportActionProxy.isProxyRequest(new TransportActionProxy.ProxyRequest<>(new EmptyRequest(), null)));
        assertFalse(TransportActionProxy.isProxyRequest(new EmptyRequest()));
    }

    static class CapturingTransportChannel implements TransportChannel {
        final TransportChannel in;
        final Consumer<TransportResponse> onResponse;

        CapturingTransportChannel(TransportChannel in, Consumer<TransportResponse> onResponse) {
            this.in = in;
            this.onResponse = onResponse;
        }

        @Override
        public String getProfileName() {
            return in.getProfileName();
        }

        @Override
        public void sendResponse(TransportResponse response) {
            onResponse.accept(response);
            in.sendResponse(response);
        }

        @Override
        public void sendResponse(Exception exception) {
            in.sendResponse(exception);
        }

        @Override
        public TransportVersion getVersion() {
            return in.getVersion();
        }
    }
}
