/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.transport;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.bytes.ReleasableBytesReference;
import org.elasticsearch.common.io.stream.NamedWriteableAwareStreamInput;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.RecyclerBytesStreamOutput;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskId;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Map;
import java.util.concurrent.Executor;
import java.util.function.Function;

/**
 * TransportActionProxy allows an arbitrary action to be executed on a defined target node while the initial request is sent to a second
 * node that acts as a request proxy to the target node. This is useful if a node is not directly connected to a target node but is
 * connected to an intermediate node that establishes a transitive connection.
 */
public final class TransportActionProxy {

    private TransportActionProxy() {} // no instance

    private static class ProxyRequestHandler<T extends ProxyRequest<TransportRequest>> implements TransportRequestHandler<T> {

        /**
         * What is charged for the header that is written with a relayed response. The transport writes it into a stream that allocates
         * a page for it.
         */
        private static final long RESPONSE_HEADER_ALLOWANCE = PageCacheRecycler.BYTE_PAGE_SIZE;

        private final TransportService service;
        private final String action;
        private final Function<TransportRequest, Writeable.Reader<? extends TransportResponse>> responseFunction;
        private final NamedWriteableRegistry namedWriteableRegistry;
        @Nullable
        private final CircuitBreaker responseBreaker;

        ProxyRequestHandler(
            TransportService service,
            String action,
            Function<TransportRequest, Writeable.Reader<? extends TransportResponse>> responseFunction,
            NamedWriteableRegistry namedWriteableRegistry,
            @Nullable CircuitBreaker responseBreaker
        ) {
            this.service = service;
            this.action = action;
            this.responseFunction = responseFunction;
            this.namedWriteableRegistry = namedWriteableRegistry;
            this.responseBreaker = responseBreaker;
        }

        @Override
        public void messageReceived(T request, TransportChannel channel, Task task) throws Exception {
            DiscoveryNode targetNode = request.targetNode;
            TransportRequest wrappedRequest = request.wrapped;
            assert assertConsistentTaskType(task, wrappedRequest);
            TaskId taskId = task.taskInfo(service.localNode.getId(), false).taskId();
            wrappedRequest.setParentTask(taskId);
            service.sendRequest(targetNode, action, wrappedRequest, new TransportResponseHandler<>() {
                @Override
                public Executor executor() {
                    return TransportResponseHandler.TRANSPORT_WORKER;
                }

                @Override
                public void handleResponse(TransportResponse response) {
                    // This is a short term solution to ensure data node responses for batched search go back to the coordinating
                    // node in the expected format when a proxy data node proxies the request to itself. The response would otherwise
                    // be sent directly via DirectResponseChannel, skipping the read and write step that this handler normally performs.
                    if (response instanceof BytesTransportResponse btr && btr.mustConvertResponseForVersion(channel.getVersion())) {
                        try (
                            NamedWriteableAwareStreamInput in = new NamedWriteableAwareStreamInput(
                                btr.streamInput(),
                                namedWriteableRegistry
                            )
                        ) {
                            TransportResponse convertedResponse = responseFunction.apply(wrappedRequest).read(in);
                            try {
                                sendRelayedResponse(channel, convertedResponse);
                            } finally {
                                convertedResponse.decRef();
                            }
                        } catch (IOException e) {
                            throw new UncheckedIOException(e);
                        }
                    } else {
                        try {
                            sendRelayedResponse(channel, response);
                        } catch (IOException e) {
                            throw new UncheckedIOException(e);
                        }
                    }
                }

                @Override
                public void handleException(TransportException exp) {
                    channel.sendResponse(exp);
                }

                @Override
                public TransportResponse read(StreamInput in) throws IOException {
                    if (in.getTransportVersion().equals(channel.getVersion()) && in.supportReadAllToReleasableBytesReference()) {
                        return new BytesTransportResponse(
                            chargeBufferedResponse(in.readAllToReleasableBytesReference()),
                            in.getTransportVersion()
                        );
                    } else {
                        return responseFunction.apply(wrappedRequest).read(in);
                    }
                }
            });
        }

        /**
         * Sends a relayed response to the caller. A response that was deserialized, because the caller is on another transport version, is
         * written here into a copy charged to the response breaker, and the copy is sent. The transport reports a trip while it writes a
         * response only to the caller, as an error response, so the proxy would never learn of it. Throwing it from here instead fails
         * the handler of the response, which cancels the child request, so that the target node frees what it holds for the response,
         * as it does when a trip is on {@link #chargeBufferedResponse}. The charge lasts until the copy is written.
         *
         * <p>Both kinds of response are sent without a breaker, since a trip while the transport writes the header that goes with a
         * response is not seen by the proxy either. The header is charged along with the bytes, where a trip is seen, as
         * {@link #chargeBufferedResponse} does for a response that is already raw bytes when it is read.
         */
        private void sendRelayedResponse(TransportChannel channel, TransportResponse response) throws IOException {
            if (responseBreaker == null || response instanceof BytesTransportResponse) {
                channel.sendResponse(response, null);
                return;
            }
            if (TransportService.DIRECT_RESPONSE_PROFILE.equals(channel.getProfileName())) {
                // A local caller takes the typed response as it is, and nothing is serialized that could be charged
                channel.sendResponse(response, responseBreaker);
                return;
            }
            final TransportVersion version = channel.getVersion();
            final BytesTransportResponse copy;
            try (RecyclerBytesStreamOutput out = service.newNetworkBytesStream(responseBreaker)) {
                out.setTransportVersion(version);
                response.writeTo(out);
                // The pages of the copy are charged as the stream allocates them, so only the header is left to charge
                copy = new BytesTransportResponse(charge(out.moveToBytesReference(), RESPONSE_HEADER_ALLOWANCE), version);
            }
            try {
                channel.sendResponse(copy, null);
            } finally {
                copy.decRef();
            }
        }

        /**
         * Charges a response buffered as raw bytes to the response breaker until the bytes are released, which is once the relayed
         * response has been written. A {@link BytesTransportResponse} is sent without being copied into the breaker-charged output stream,
         * so charging it on send would count only its header, and a trip on send is not seen by the proxy. So the charge includes an
         * allowance for that header, and it is made here, where a trip fails the relay, which cancels the child request, and releases the
         * bytes.
         */
        private ReleasableBytesReference chargeBufferedResponse(ReleasableBytesReference bytes) {
            return charge(bytes, bytes.length() + RESPONSE_HEADER_ALLOWANCE);
        }

        /**
         * Charges {@code size} bytes to the response breaker until {@code bytes} is released, or releases it and fails if that trips.
         */
        private ReleasableBytesReference charge(ReleasableBytesReference bytes, long size) {
            if (responseBreaker == null) {
                return bytes;
            }
            try {
                responseBreaker.addEstimateBytesAndMaybeBreak(size, "transport_proxy_response");
            } catch (Exception e) {
                bytes.decRef();
                throw e;
            }
            return new ReleasableBytesReference(bytes, () -> Releasables.close(bytes, () -> responseBreaker.addWithoutBreaking(-size)));
        }

        private static boolean assertConsistentTaskType(Task proxyTask, TransportRequest wrapped) {
            final Task targetTask = wrapped.createTask(0, proxyTask.getType(), proxyTask.getAction(), TaskId.EMPTY_TASK_ID, Map.of());
            assert targetTask instanceof CancellableTask == proxyTask instanceof CancellableTask
                : "Cancellable property of proxy action ["
                    + proxyTask.getAction()
                    + "] is configured inconsistently: "
                    + "expected ["
                    + (targetTask instanceof CancellableTask)
                    + "] actual ["
                    + (proxyTask instanceof CancellableTask)
                    + "]";
            return true;
        }
    }

    static class ProxyRequest<T extends TransportRequest> extends AbstractTransportRequest {
        final T wrapped;
        final DiscoveryNode targetNode;

        ProxyRequest(T wrapped, DiscoveryNode targetNode) {
            this.wrapped = wrapped;
            this.targetNode = targetNode;
        }

        ProxyRequest(StreamInput in, Writeable.Reader<T> reader) throws IOException {
            super(in);
            targetNode = new DiscoveryNode(in);
            wrapped = reader.read(in);
            setParentTask(wrapped.getParentTask());
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            super.writeTo(out);
            targetNode.writeTo(out);
            wrapped.writeTo(out);
        }
    }

    private static class CancellableProxyRequest<T extends TransportRequest> extends ProxyRequest<T> {
        CancellableProxyRequest(StreamInput in, Writeable.Reader<T> reader) throws IOException {
            super(in, reader);
        }

        @Override
        public Task createTask(long id, String type, String action, TaskId parentTaskId, Map<String, String> headers) {
            return new CancellableTask(id, type, action, "", parentTaskId, headers) {
                @Override
                public String getDescription() {
                    return "proxy task [" + wrapped.getDescription() + "]";
                }
            };
        }
    }

    /**
     * Registers a proxy request handler that allows to forward requests for the given action to another node. To be used when the
     * response type changes based on the upcoming request (quite rare)
     */
    public static void registerProxyActionWithDynamicResponseType(
        TransportService service,
        String action,
        boolean cancellable,
        Function<TransportRequest, Writeable.Reader<? extends TransportResponse>> responseFunction,
        NamedWriteableRegistry namedWriteableRegistry

    ) {
        registerProxyActionWithDynamicResponseType(service, action, cancellable, responseFunction, namedWriteableRegistry, null);
    }

    /**
     * As {@link #registerProxyActionWithDynamicResponseType(TransportService, String, boolean, Function, NamedWriteableRegistry)}, and
     * the relayed response is charged to {@code responseBreaker}. The proxy holds a full copy of a response that can be large, as the
     * node that produced it does, so it must account for it too. A response relayed as raw bytes, which is the case when the proxy and
     * the caller share a transport version, is charged until it is written. A response that has to be deserialized is charged only
     * while it is serialized for sending, and one that is not sent over a connection is not charged.
     */
    public static void registerProxyActionWithDynamicResponseType(
        TransportService service,
        String action,
        boolean cancellable,
        Function<TransportRequest, Writeable.Reader<? extends TransportResponse>> responseFunction,
        NamedWriteableRegistry namedWriteableRegistry,
        @Nullable CircuitBreaker responseBreaker
    ) {
        RequestHandlerRegistry<? extends TransportRequest> requestHandler = service.getRequestHandler(action);
        service.registerRequestHandler(
            getProxyAction(action),
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            true,
            false,
            in -> cancellable
                ? new CancellableProxyRequest<>(in, requestHandler::newRequest)
                : new ProxyRequest<>(in, requestHandler::newRequest),
            new ProxyRequestHandler<>(service, action, responseFunction, namedWriteableRegistry, responseBreaker)
        );
    }

    /**
     * Registers a proxy request handler that allows to forward requests for the given action to another node. To be used when the
     * response type is always the same (most of the cases).
     */
    public static void registerProxyAction(
        TransportService service,
        String action,
        boolean cancellable,
        Writeable.Reader<? extends TransportResponse> reader,
        NamedWriteableRegistry namedWriteableRegistry
    ) {
        registerProxyAction(service, action, cancellable, reader, namedWriteableRegistry, null);
    }

    /**
     * As {@link #registerProxyAction(TransportService, String, boolean, Writeable.Reader, NamedWriteableRegistry)}, and the relayed
     * response is charged to {@code responseBreaker}, as described there.
     */
    public static void registerProxyAction(
        TransportService service,
        String action,
        boolean cancellable,
        Writeable.Reader<? extends TransportResponse> reader,
        NamedWriteableRegistry namedWriteableRegistry,
        @Nullable CircuitBreaker responseBreaker
    ) {
        registerProxyActionWithDynamicResponseType(
            service,
            action,
            cancellable,
            request -> reader,
            namedWriteableRegistry,
            responseBreaker
        );
    }

    private static final String PROXY_ACTION_PREFIX = "internal:transport/proxy/";

    /**
     * Returns the corresponding proxy action for the given action
     */
    public static String getProxyAction(String action) {
        return PROXY_ACTION_PREFIX + action;
    }

    /**
     * Wraps the actual request in a proxy request object that encodes the target node.
     */
    public static TransportRequest wrapRequest(DiscoveryNode node, TransportRequest request) {
        return new ProxyRequest<>(request, node);
    }

    /**
     * Unwraps a proxy request and returns the original request
     */
    public static TransportRequest unwrapRequest(TransportRequest request) {
        if (request instanceof ProxyRequest) {
            return ((ProxyRequest<?>) request).wrapped;
        }
        return request;
    }

    /**
     * Unwraps a proxy action and returns the underlying action
     */
    public static String unwrapAction(String action) {
        assert isProxyAction(action) : "Attempted to unwrap non-proxy action: " + action;
        return action.substring(PROXY_ACTION_PREFIX.length());
    }

    /**
     * Returns <code>true</code> iff the given action is a proxy action
     */
    public static boolean isProxyAction(String action) {
        return action.startsWith(PROXY_ACTION_PREFIX);
    }

    /**
     * Returns <code>true</code> iff the given request is a proxy request
     */
    public static boolean isProxyRequest(TransportRequest request) {
        return request instanceof ProxyRequest;
    }
}
