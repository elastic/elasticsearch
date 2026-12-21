/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.core.security.transport.netty4;

import io.netty.channel.embedded.EmbeddedChannel;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.common.CheckedBiConsumer;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.bytes.CompositeBytesReference;
import org.elasticsearch.common.bytes.ReleasableBytesReference;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.network.NetworkService;
import org.elasticsearch.common.network.ThreadWatchdog;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.MockPageCacheRecycler;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.indices.breaker.NoneCircuitBreakerService;
import org.elasticsearch.tasks.TaskManager;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.EmptyRequest;
import org.elasticsearch.transport.FakeTcpChannel;
import org.elasticsearch.transport.InboundPipeline;
import org.elasticsearch.transport.RemoteClusterPortSettings;
import org.elasticsearch.transport.RequestHandlerRegistry;
import org.elasticsearch.transport.TcpHeader;
import org.elasticsearch.transport.TransportRequest;
import org.elasticsearch.transport.TransportSettings;
import org.elasticsearch.transport.netty4.SharedGroupFactory;
import org.elasticsearch.xpack.core.XPackSettings;
import org.elasticsearch.xpack.core.security.authc.Authentication;
import org.elasticsearch.xpack.core.security.transport.netty4.SecurityNetty4Transport.RemoteClusterClientBootstrapOptions;
import org.elasticsearch.xpack.core.ssl.SSLService;
import org.elasticsearch.xpack.security.authc.RemoteClusterAuthenticationService;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;

import static org.hamcrest.Matchers.anEmptyMap;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.mockito.Mockito.mock;

public class SecurityNetty4TransportTests extends ESTestCase {

    /** The activity tracker of the transport created by {@link #withRemoteClusterPipeline}, for the thread the test runs on. */
    private ThreadWatchdog.ActivityTracker watchdogTracker;

    public void testBuildRemoteClusterClientBootStrapOptions() {

        // 1. The default
        final Settings settings1 = Settings.builder().build();
        final var options1 = RemoteClusterClientBootstrapOptions.fromSettings(settings1);
        assertThat(options1.isEmpty(), is(true));

        // 2. Configuration for default profile only, _remote_cluster profile defaults to settings of the default profile
        final Settings settings2 = Settings.builder()
            .put(TransportSettings.TCP_NO_DELAY.getKey(), randomBoolean())
            .put(TransportSettings.TCP_KEEP_ALIVE.getKey(), randomBoolean())
            .put(TransportSettings.TCP_KEEP_IDLE.getKey(), randomIntBetween(-1, 300))
            .put(TransportSettings.TCP_KEEP_INTERVAL.getKey(), randomIntBetween(-1, 300))
            .put(TransportSettings.TCP_KEEP_COUNT.getKey(), randomIntBetween(-1, 300))
            .put(TransportSettings.TCP_SEND_BUFFER_SIZE.getKey(), ByteSizeValue.ofBytes(randomIntBetween(-1, 1000)))
            .put(TransportSettings.TCP_RECEIVE_BUFFER_SIZE.getKey(), ByteSizeValue.ofBytes(randomIntBetween(-1, 1000)))
            .put(TransportSettings.TCP_REUSE_ADDRESS.getKey(), randomBoolean())
            .build();
        final var options2 = RemoteClusterClientBootstrapOptions.fromSettings(settings2);
        assertThat(options2.isEmpty(), is(true));

        // 3. Configure different settings for _remote_cluster profile
        final Settings.Builder builder3 = Settings.builder();
        if (randomBoolean()) {
            builder3.put(TransportSettings.TCP_NO_DELAY.getKey(), true)
                .put(TransportSettings.TCP_KEEP_ALIVE.getKey(), true)
                .put(TransportSettings.TCP_KEEP_IDLE.getKey(), randomIntBetween(-1, 300))
                .put(TransportSettings.TCP_KEEP_INTERVAL.getKey(), randomIntBetween(-1, 300))
                .put(TransportSettings.TCP_KEEP_COUNT.getKey(), randomIntBetween(-1, 300))
                .put(TransportSettings.TCP_SEND_BUFFER_SIZE.getKey(), ByteSizeValue.ofBytes(-1))
                .put(TransportSettings.TCP_RECEIVE_BUFFER_SIZE.getKey(), ByteSizeValue.ofBytes(-1));
        }
        final Settings settings3 = builder3.put(RemoteClusterPortSettings.TCP_NO_DELAY.getKey(), false)
            .put(RemoteClusterPortSettings.TCP_KEEP_ALIVE.getKey(), false)
            .put(RemoteClusterPortSettings.TCP_SEND_BUFFER_SIZE.getKey(), ByteSizeValue.ofBytes(42))
            .put(RemoteClusterPortSettings.TCP_RECEIVE_BUFFER_SIZE.getKey(), ByteSizeValue.ofBytes(99))
            .put(RemoteClusterPortSettings.TCP_REUSE_ADDRESS.getKey(), false == TransportSettings.TCP_REUSE_ADDRESS.get(Settings.EMPTY))
            .build();
        final var options3 = RemoteClusterClientBootstrapOptions.fromSettings(settings3);
        assertThat(options3.isEmpty(), is(false));
        assertThat(options3.tcpNoDelay(), is(false));
        assertThat(options3.tcpKeepAlive(), is(false));
        assertThat(options3.tcpKeepIdle(), nullValue());
        assertThat(options3.tcpKeepInterval(), nullValue());
        assertThat(options3.tcpKeepCount(), nullValue());
        assertThat(options3.tcpSendBufferSize(), equalTo(ByteSizeValue.ofBytes(42)));
        assertThat(options3.tcpReceiveBufferSize(), equalTo(ByteSizeValue.ofBytes(99)));
        assertThat(options3.tcpReuseAddress(), notNullValue());

        // 4. Configure different keepIdle, keepInterval or keepCount
        final Settings.Builder builder4 = Settings.builder();
        if (randomBoolean()) {
            builder4.put(TransportSettings.TCP_NO_DELAY.getKey(), true)
                .put(TransportSettings.TCP_KEEP_ALIVE.getKey(), true)
                .put(TransportSettings.TCP_KEEP_IDLE.getKey(), 299)
                .put(TransportSettings.TCP_KEEP_INTERVAL.getKey(), 299)
                .put(TransportSettings.TCP_KEEP_COUNT.getKey(), 299)
                .put(TransportSettings.TCP_SEND_BUFFER_SIZE.getKey(), ByteSizeValue.ofBytes(-1))
                .put(TransportSettings.TCP_RECEIVE_BUFFER_SIZE.getKey(), ByteSizeValue.ofBytes(-1));
        }
        if (randomBoolean()) {
            builder4.put(RemoteClusterPortSettings.TCP_KEEP_ALIVE.getKey(), true);
        }
        final boolean differentKeepIdle = randomBoolean();
        if (differentKeepIdle) {
            builder4.put(RemoteClusterPortSettings.TCP_KEEP_IDLE.getKey(), 42);
        }
        final boolean differentKeepInterval = randomBoolean();
        final boolean differentKeepCount = false == differentKeepInterval;
        if (differentKeepInterval) {
            builder4.put(RemoteClusterPortSettings.TCP_KEEP_INTERVAL.getKey(), 43);
        }
        if (differentKeepCount) {
            builder4.put(RemoteClusterPortSettings.TCP_KEEP_COUNT.getKey(), 44);
        }

        final Settings settings4 = builder4.build();
        final var options4 = RemoteClusterClientBootstrapOptions.fromSettings(settings4);
        assertThat(options4.isEmpty(), is(false));
        assertThat(options4.tcpKeepAlive(), is(true));
        assertThat(options4.tcpKeepIdle(), differentKeepIdle ? equalTo(42) : nullValue());
        assertThat(options4.tcpKeepInterval(), differentKeepInterval ? equalTo(43) : nullValue());
        assertThat(options4.tcpKeepCount(), differentKeepCount ? equalTo(44) : nullValue());

        // 5. Identical TCP settings between default and remote cluster client connections
        final Settings settings5 = Settings.builder()
            .put(settings2)
            .put(RemoteClusterPortSettings.TCP_NO_DELAY.getKey(), TransportSettings.TCP_NO_DELAY.get(settings2))
            .put(RemoteClusterPortSettings.TCP_KEEP_ALIVE.getKey(), TransportSettings.TCP_KEEP_ALIVE.get(settings2))
            .put(RemoteClusterPortSettings.TCP_KEEP_IDLE.getKey(), TransportSettings.TCP_KEEP_IDLE.get(settings2))
            .put(RemoteClusterPortSettings.TCP_KEEP_INTERVAL.getKey(), TransportSettings.TCP_KEEP_INTERVAL.get(settings2))
            .put(RemoteClusterPortSettings.TCP_KEEP_COUNT.getKey(), TransportSettings.TCP_KEEP_COUNT.get(settings2))
            .put(RemoteClusterPortSettings.TCP_SEND_BUFFER_SIZE.getKey(), TransportSettings.TCP_SEND_BUFFER_SIZE.get(settings2))
            .put(RemoteClusterPortSettings.TCP_RECEIVE_BUFFER_SIZE.getKey(), TransportSettings.TCP_RECEIVE_BUFFER_SIZE.get(settings2))
            .put(RemoteClusterPortSettings.TCP_REUSE_ADDRESS.getKey(), TransportSettings.TCP_REUSE_ADDRESS.get(settings2))
            .build();
        final var options5 = RemoteClusterClientBootstrapOptions.fromSettings(settings5);
        assertThat(options5.isEmpty(), is(true));

        // 6. When keepAlive is false, other keepXxx settings do not matter
        final Settings settings6 = Settings.builder()
            .put(TransportSettings.TCP_KEEP_ALIVE.getKey(), false)
            .put(TransportSettings.TCP_KEEP_IDLE.getKey(), randomIntBetween(-1, 300))
            .put(TransportSettings.TCP_KEEP_INTERVAL.getKey(), randomIntBetween(-1, 300))
            .put(TransportSettings.TCP_KEEP_COUNT.getKey(), randomIntBetween(-1, 300))
            .put(RemoteClusterPortSettings.TCP_KEEP_ALIVE.getKey(), false)
            .put(RemoteClusterPortSettings.TCP_KEEP_IDLE.getKey(), randomIntBetween(-1, 300))
            .put(RemoteClusterPortSettings.TCP_KEEP_INTERVAL.getKey(), randomIntBetween(-1, 300))
            .put(RemoteClusterPortSettings.TCP_KEEP_COUNT.getKey(), randomIntBetween(-1, 300))
            .build();
        final var options6 = RemoteClusterClientBootstrapOptions.fromSettings(settings6);
        assertThat(options6.isEmpty(), is(true));
    }

    /**
     * Request A, with a header within the limit, is followed on the same connection by request B, whose header is above the limit. Both
     * header authentications are held open. Completing A's must not resume reads while B's credentials are still being authenticated.
     */
    public void testOversizedHeaderAwaitingAuthorizationKeepsReadsPausedWhenEarlierHeaderAuthenticates() throws Exception {
        final List<Tuple<Map<String, String>, ActionListener<Void>>> authentications = new ArrayList<>();
        withRemoteClusterPipeline((headers, listener) -> authentications.add(new Tuple<>(headers, listener)), (channel, pipeline) -> {
            final String credentials = "c";
            final ThreadContext threadContextB = new ThreadContext(Settings.EMPTY);
            threadContextB.putHeader(RemoteClusterPortSettings.CROSS_CLUSTER_ACCESS_CREDENTIALS_HEADER, credentials);
            threadContextB.putHeader("padding", randomAlphaOfLength(randomIntBetween(128, 1024)));
            handleBytes(
                pipeline,
                CompositeBytesReference.of(
                    serializeRequest(randomNonNegativeLong(), new ThreadContext(Settings.EMPTY)),
                    serializeRequest(randomNonNegativeLong(), threadContextB)
                )
            );
            assertThat(authentications, hasSize(2));
            assertThat(authentications.get(0).v1(), anEmptyMap());
            assertThat(
                authentications.get(1).v1(),
                equalTo(Map.of(RemoteClusterPortSettings.CROSS_CLUSTER_ACCESS_CREDENTIALS_HEADER, credentials))
            );
            assertThat(channel.config().isAutoRead(), is(false));

            authentications.get(0).v2().onResponse(null);
            channel.runPendingTasks();
            assertThat(channel.config().isAutoRead(), is(false));

            authentications.get(1).v2().onResponse(null);
            channel.runPendingTasks();
            assertThat(authentications, hasSize(3));
            assertThat(authentications.get(2).v1(), equalTo(threadContextB.getHeaders()));

            authentications.get(2).v2().onResponse(null);
            channel.runPendingTasks();
            assertThat(channel.config().isAutoRead(), is(true));
        });
    }

    /**
     * A header authentication that completes before {@code authenticateHeaders} returns, as it does for a cached API key, resumes reads
     * before the pipeline returns, rather than in a later task on the event loop. No pending tasks are run here, so a deferred resume
     * would leave reads paused.
     */
    public void testHeaderAuthenticationCompletedInlineResumesReadsInline() throws Exception {
        withRemoteClusterPipeline((headers, listener) -> listener.onResponse(null), (channel, pipeline) -> {
            handleBytes(pipeline, serializeRequest(randomNonNegativeLong(), new ThreadContext(Settings.EMPTY)));
            assertThat(channel.config().isAutoRead(), is(true));
        });
    }

    /**
     * Requests A and B, both with headers within the limit, arrive together. A's header authentication completes inline and B's is held
     * open. A's completion must not resume reads after B has paused them, so reads stay paused until B's completes.
     */
    public void testHeaderAuthenticationCompletedInlineDoesNotResumeReadsForLaterHeader() throws Exception {
        final AtomicBoolean completeInline = new AtomicBoolean(true);
        final List<ActionListener<Void>> heldAuthentications = new ArrayList<>();
        withRemoteClusterPipeline((headers, listener) -> {
            if (completeInline.getAndSet(false)) {
                listener.onResponse(null);
            } else {
                heldAuthentications.add(listener);
            }
        }, (channel, pipeline) -> {
            handleBytes(
                pipeline,
                CompositeBytesReference.of(
                    serializeRequest(randomNonNegativeLong(), new ThreadContext(Settings.EMPTY)),
                    serializeRequest(randomNonNegativeLong(), new ThreadContext(Settings.EMPTY))
                )
            );
            assertThat(heldAuthentications, hasSize(1));
            // a resume deferred by A's completion would run here, after B's pause
            channel.runPendingTasks();
            assertThat(channel.config().isAutoRead(), is(false));

            heldAuthentications.get(0).onResponse(null);
            channel.runPendingTasks();
            assertThat(channel.config().isAutoRead(), is(true));
        });
    }

    /**
     * Once the credentials of an oversized header authenticate, a task on the event loop decodes and dispatches the bytes already pending,
     * which {@code channelRead} would otherwise do. Like any other read it must be visible to the thread watchdog, so the thread's
     * activity tracker is active while the task runs and idle again after it.
     */
    public void testOversizedHeaderContinuationIsTrackedByTheThreadWatchdog() throws Exception {
        final List<ActionListener<Void>> authentications = new ArrayList<>();
        final List<Boolean> activeDuringAuthentication = new ArrayList<>();
        withRemoteClusterPipeline((headers, listener) -> {
            activeDuringAuthentication.add(isActive(watchdogTracker));
            authentications.add(listener);
        }, (channel, pipeline) -> {
            final ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
            threadContext.putHeader(RemoteClusterPortSettings.CROSS_CLUSTER_ACCESS_CREDENTIALS_HEADER, "c");
            threadContext.putHeader("padding", randomAlphaOfLength(randomIntBetween(128, 1024)));
            handleBytes(pipeline, serializeRequest(randomNonNegativeLong(), threadContext));
            assertThat(authentications, hasSize(1));
            assertThat(isActive(watchdogTracker), is(false));
            final long activityBeforeContinuation = watchdogTracker.get();

            authentications.get(0).onResponse(null);
            channel.runPendingTasks();

            // the continuation decoded the whole header, so the authentication of all of its headers was requested from within it
            assertThat(authentications, hasSize(2));
            assertThat(activeDuringAuthentication.get(1), is(true));
            assertThat(isActive(watchdogTracker), is(false));
            assertThat(watchdogTracker.get(), equalTo(activityBeforeContinuation + 2));

            authentications.get(1).onResponse(null);
            channel.runPendingTasks();
        });
    }

    private static boolean isActive(ThreadWatchdog.ActivityTracker activityTracker) {
        // the parity of the counter tells whether the thread is active, as in ThreadWatchdog.ActivityTracker
        return (activityTracker.get() & 1) == 1;
    }

    /**
     * Runs {@code test} against the inbound pipeline of a remote cluster server channel, with an authentication service that passes each
     * header authentication to {@code headerAuthenticator}, which completes the listener inline or leaves it to the test to complete.
     */
    private void withRemoteClusterPipeline(
        BiConsumer<Map<String, String>, ActionListener<Void>> headerAuthenticator,
        CheckedBiConsumer<EmbeddedChannel, InboundPipeline, Exception> test
    ) throws Exception {
        final Settings settings = Settings.builder()
            .put(RemoteClusterPortSettings.MAX_REQUEST_HEADER_SIZE.getKey(), "128b")
            .put(XPackSettings.TRANSPORT_SSL_ENABLED.getKey(), false)
            .put(XPackSettings.REMOTE_CLUSTER_SERVER_SSL_ENABLED.getKey(), false)
            .put(XPackSettings.REMOTE_CLUSTER_CLIENT_SSL_ENABLED.getKey(), false)
            .build();
        final RemoteClusterAuthenticationService authenticationService = new RemoteClusterAuthenticationService() {
            @Override
            public void authenticate(String action, TransportRequest request, ActionListener<Authentication> listener) {
                throw new AssertionError("unexpected");
            }

            @Override
            public void authenticateHeaders(Map<String, String> headers, ActionListener<Void> listener) {
                headerAuthenticator.accept(headers, listener);
            }
        };
        final ThreadPool threadPool = new TestThreadPool(getTestName());
        final EmbeddedChannel channel = new EmbeddedChannel();
        final NetworkService networkService = new NetworkService(List.of());
        // the transport tracks the thread that creates its pipeline, which here is the test thread, as the channel's event loop is embedded
        watchdogTracker = networkService.getThreadWatchdog().getActivityTrackerForCurrentThread();
        try (
            var transport = new SecurityNetty4Transport(
                settings,
                TransportVersion.current(),
                threadPool,
                networkService,
                new MockPageCacheRecycler(Settings.EMPTY),
                new NamedWriteableRegistry(List.of()),
                new NoneCircuitBreakerService(),
                mock(SSLService.class),
                new SharedGroupFactory(settings),
                authenticationService
            );
            var pipeline = transport.getInboundPipeline(channel, true)
        ) {
            transport.registerRequestHandler(
                new RequestHandlerRegistry<>(
                    "internal:test",
                    EmptyRequest::new,
                    new TaskManager(settings, threadPool, Set.of()),
                    (request, transportChannel, task) -> transportChannel.sendResponse(ActionResponse.Empty.INSTANCE),
                    EsExecutors.DIRECT_EXECUTOR_SERVICE,
                    false,
                    true
                )
            );
            test.accept(channel, pipeline);
            channel.checkException();
        } finally {
            channel.finishAndReleaseAll();
            terminate(threadPool);
        }
    }

    private static void handleBytes(InboundPipeline pipeline, BytesReference bytes) throws IOException {
        pipeline.handleBytes(
            new FakeTcpChannel(true, RemoteClusterPortSettings.REMOTE_CLUSTER_PROFILE, new AtomicReference<>()),
            ReleasableBytesReference.wrap(bytes)
        );
    }

    private static BytesReference serializeRequest(long requestId, ThreadContext threadContext) throws IOException {
        final BytesStreamOutput variableHeader = new BytesStreamOutput();
        threadContext.writeTo(variableHeader, RemoteClusterPortSettings.CROSS_CLUSTER_ACCESS_CREDENTIALS_HEADER);
        variableHeader.writeString("internal:test");
        final BytesStreamOutput body = new BytesStreamOutput();
        new EmptyRequest().writeTo(body);
        final BytesStreamOutput out = new BytesStreamOutput();
        out.writeByte((byte) 'E');
        out.writeByte((byte) 'S');
        out.writeInt(TcpHeader.HEADER_SIZE - TcpHeader.BYTES_REQUIRED_FOR_MESSAGE_SIZE + variableHeader.size() + body.size());
        out.writeLong(requestId);
        out.writeByte((byte) 0); // status byte (request)
        out.writeInt(TransportVersion.current().id());
        out.writeInt(variableHeader.size());
        variableHeader.bytes().writeTo(out);
        body.bytes().writeTo(out);
        return out.bytes();
    }
}
