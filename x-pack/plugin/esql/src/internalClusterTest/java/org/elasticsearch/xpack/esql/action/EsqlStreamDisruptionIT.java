/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.Build;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionFuture;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.IndicesRequest;
import org.elasticsearch.action.admin.cluster.node.tasks.list.ListTasksResponse;
import org.elasticsearch.action.admin.cluster.reroute.ClusterRerouteUtils;
import org.elasticsearch.action.bulk.BatchIndexingEnabled;
import org.elasticsearch.action.bulk.BulkShardRequest;
import org.elasticsearch.action.bulk.TransportShardBulkAction;
import org.elasticsearch.action.fieldcaps.TransportFieldCapabilitiesAction;
import org.elasticsearch.action.index.IndexRequestBuilder;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.action.support.replication.TransportReplicationAction;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.client.RestClient;
import org.elasticsearch.cluster.coordination.Coordinator;
import org.elasticsearch.cluster.coordination.FollowersChecker;
import org.elasticsearch.cluster.coordination.LeaderChecker;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.component.Lifecycle;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.compute.operator.DriverTaskRunner;
import org.elasticsearch.compute.operator.exchange.ExchangeService;
import org.elasticsearch.core.CheckedRunnable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.indices.breaker.HierarchyCircuitBreakerService;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.test.FailingFieldPlugin;
import org.elasticsearch.test.disruption.NetworkDisruption;
import org.elasticsearch.test.disruption.ServiceDisruptionScheme;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.transport.RemoteClusterService;
import org.elasticsearch.transport.TransportChannel;
import org.elasticsearch.transport.TransportResponse;
import org.elasticsearch.transport.TransportSettings;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.esql.EsqlStreamTestUtils;
import org.elasticsearch.xpack.esql.EsqlStreamTestUtils.StreamControl;
import org.elasticsearch.xpack.esql.EsqlStreamTestUtils.StreamGate;
import org.elasticsearch.xpack.esql.EsqlStreamTestUtils.StreamOutcome;
import org.elasticsearch.xpack.esql.EsqlStreamTestUtils.Terminal;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.plugin.ComputeService;
import org.elasticsearch.xpack.esql.plugin.DataNodeComputeResponses;
import org.elasticsearch.xpack.esql.plugin.TransportEsqlQueryAction;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static org.elasticsearch.test.ESIntegTestCase.Scope.TEST;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.EsqlStreamTestUtils.assertStreamInvariants;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.INDEX;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.STREAM_TASK;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.createSystemIndexClient;
import static org.hamcrest.Matchers.arrayWithSize;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasKey;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.in;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;

/**
 * Integration tests for the ES|QL streaming API under network disruption.
 * Tests the fault-before-first-page case (non-200 HTTP status and a single NDJSON error line) and
 * the fault-after-first-page case (HTTP 200, at least one row line, and an error as the last
 * NDJSON line). The response is only sent once the first page arrives, so a 200 response never ends
 * in an error with no row lines.
 *
 * {@code numClientNodes = 1} gives a stable shard-free node to pin the REST client to and
 * ensures every compute request is a genuine inter-node transport hop. Real Netty HTTP is
 * enabled ({@code addMockHttpTransport() = false}) alongside {@link MockTransportService} —
 * {@code MockNode} gates transport and HTTP independently so they coexist without conflict.
 * Disruption scaffolding is adapted from {@code EsqlDisruptionIT}.
 */
@ESIntegTestCase.ClusterScope(scope = TEST, minNumDataNodes = 2, maxNumDataNodes = 3, numClientNodes = 1)
public class EsqlStreamDisruptionIT extends AbstractEsqlIntegTestCase {

    @BeforeClass
    public static void disableForReleaseBuilds() {
        assumeTrue("ES|QL streaming is not available in release builds yet", Build.current().isSnapshot());
    }

    private static final TimeValue SINK_INACTIVE_INTERVAL = TimeValue.timeValueMinutes(1);

    private static final TimeValue EXCHANGE_CLEANUP_TIMEOUT = TimeValue.timeValueSeconds(SINK_INACTIVE_INTERVAL.seconds() * 3 / 2 + 30);

    // for hitting simulated network failures quickly
    private static final Settings DEFAULT_SETTINGS = Settings.builder()
        .put(LeaderChecker.LEADER_CHECK_TIMEOUT_SETTING.getKey(), "5s")
        .put(LeaderChecker.LEADER_CHECK_RETRY_COUNT_SETTING.getKey(), 1)
        .put(FollowersChecker.FOLLOWER_CHECK_TIMEOUT_SETTING.getKey(), "5s")
        .put(FollowersChecker.FOLLOWER_CHECK_RETRY_COUNT_SETTING.getKey(), 1)
        .put(Coordinator.PUBLISH_TIMEOUT_SETTING.getKey(), "5s")
        .put(TransportSettings.CONNECT_TIMEOUT.getKey(), "10s")
        .build();

    /**
     * Must stay under the 5s leader, follower, and publish timeouts above. A check sent after the delay is armed is held
     * for this whole delay, and one timeout removes the coordinator (retry count is 1), so the stream ends with ERROR.
     */
    private static final TimeValue NETWORK_DELAY_UNDER_FAULT_DETECTION = TimeValue.timeValueSeconds(1);

    @Override
    protected boolean addMockHttpTransport() {
        return false;
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        List<Class<? extends Plugin>> plugins = new ArrayList<>(super.nodePlugins());
        plugins.add(MockTransportService.TestPlugin.class);
        plugins.add(InternalExchangePlugin.class);
        plugins.add(FailingFieldPlugin.class);
        return plugins;
    }

    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        Settings settings = Settings.builder()
            .put(super.nodeSettings(nodeOrdinal, otherSettings))
            .put(DEFAULT_SETTINGS)
            .put(ExchangeService.INACTIVE_SINKS_INTERVAL_SETTING, SINK_INACTIVE_INTERVAL)
            .put(
                HierarchyCircuitBreakerService.REQUEST_CIRCUIT_BREAKER_OVERHEAD_SETTING.getKey(),
                HierarchyCircuitBreakerService.REQUEST_CIRCUIT_BREAKER_OVERHEAD_SETTING.getDefault(Settings.EMPTY)
            )
            .put(
                HierarchyCircuitBreakerService.REQUEST_CIRCUIT_BREAKER_TYPE_SETTING.getKey(),
                HierarchyCircuitBreakerService.REQUEST_CIRCUIT_BREAKER_TYPE_SETTING.getDefault(Settings.EMPTY)
            )
            .build();
        logger.info("settings {}", settings);
        return settings;
    }

    private ServiceDisruptionScheme addRandomDisruptionScheme() throws Exception {
        return installDisruption(switch (randomInt(2)) {
            case 0 -> NetworkDisruption.UNRESPONSIVE;
            case 1 -> NetworkDisruption.DISCONNECT;
            case 2 -> NetworkDisruption.NetworkDelay.random(random(), TimeValue.timeValueMillis(2000), TimeValue.timeValueMillis(5000));
            default -> throw new IllegalArgumentException("unexpected disruption type index");
        });
    }

    private ServiceDisruptionScheme installDisruption(NetworkDisruption.NetworkLinkDisruptionType type) throws Exception {
        return installDisruption(NetworkDisruption.TwoPartitions.random(random(), internalCluster().getNodeNames()), type);
    }

    private ServiceDisruptionScheme installDisruption(
        NetworkDisruption.DisruptedLinks links,
        NetworkDisruption.NetworkLinkDisruptionType type
    ) throws Exception {
        ensureClusterStateConsistency();
        ensureClusterSizeConsistency();
        ServiceDisruptionScheme scheme = new NetworkDisruption(links, type);
        setDisruptionScheme(scheme);
        return scheme;
    }

    private void clearDisruption() throws Exception {
        logger.info("--> clear disruption scheme");
        internalCluster().clearDisruptionScheme(false);
        ensureFullyConnectedCluster();
        assertBusy(() -> ClusterRerouteUtils.rerouteRetryFailed(client()), 1, TimeUnit.MINUTES);
        ensureYellow();
    }

    private static final String STREAM_INDEX = "stream_test";
    private static final String FAIL_INDEX = "stream_fail";

    private String coordinatingNode;
    private int streamDocCount;
    private int failDocCount;
    private Set<String> allStreamRows;

    @Before
    public void setUpFixture() throws Exception {
        coordinatingNode = internalCluster().getNodeNameThat(
            settings -> DiscoveryNode.canContainData(settings) == false && DiscoveryNode.isMasterNode(settings) == false
        );
        assertNotNull("expected exactly one coordinating-only node (no data, no master roles)", coordinatingNode);
        allStreamRows = null;

        assertAcked(
            prepareCreate(STREAM_INDEX).setSettings(
                Settings.builder().put("index.number_of_shards", between(2, 5)).put("index.number_of_replicas", 0)
            ).setMapping("value", "type=integer", "tag", "type=keyword")
        );
        streamDocCount = between(500, 2000);
        List<IndexRequestBuilder> docs = new ArrayList<>(streamDocCount);
        for (int i = 0; i < streamDocCount; i++) {
            docs.add(client().prepareIndex(STREAM_INDEX).setSource(Map.of("value", i, "tag", "t" + (i % 10))));
        }
        indexRandom(true, docs);
        client().admin().indices().prepareForceMerge(STREAM_INDEX).setMaxNumSegments(1).get();
        ensureGreen(STREAM_INDEX);

        // Failure index: a runtime field that always throws, mirroring EsqlNodeFailureIT.populateIndices()
        assertAcked(
            client().admin()
                .indices()
                .prepareCreate(FAIL_INDEX)
                .setMapping(
                    Strings.format(
                        "{\"runtime\":{\"fail_me\":{\"type\":\"long\",\"script\":{\"source\":\"\",\"lang\":\"%s\"}}}}",
                        FailingFieldPlugin.FAILING_FIELD_LANG
                    )
                )
                .setSettings(Settings.builder().put("index.number_of_shards", between(1, 3)).put("index.number_of_replicas", 0))
        );
        failDocCount = between(5, 20);
        List<IndexRequestBuilder> failDocs = new ArrayList<>(failDocCount);
        for (int i = 0; i < failDocCount; i++) {
            failDocs.add(client().prepareIndex(FAIL_INDEX).setSource(Map.of("x", i)));
        }
        indexRandom(true, failDocs);
    }

    @After
    public void clearFaults() throws Exception {
        for (String node : internalCluster().getNodeNames()) {
            MockTransportService.getInstance(node).clearAllRules();
        }
        clearDisruption();
    }

    private void assertServerFullyCleanedUp() throws Exception {
        clearFaults();
        assertBusy(() -> {
            ListTasksResponse tasks = clusterAdmin().prepareListTasks()
                .setActions(EsqlStreamQueryAction.NAME, ComputeService.DATA_ACTION_NAME, DriverTaskRunner.ACTION_NAME)
                .setDetailed(true)
                .get();
            assertThat("Leftover ES|QL tasks: " + tasks.getTasks(), tasks.getTasks(), empty());
        }, 60, TimeUnit.SECONDS);
        awaitExchangesReleased();
        ensureBlocksReleased();
    }

    private void awaitExchangesReleased() throws Exception {
        for (String node : internalCluster().getNodeNames()) {
            TransportEsqlQueryAction esqlQueryAction = internalCluster().getInstance(TransportEsqlQueryAction.class, node);
            ExchangeService exchangeService = esqlQueryAction.exchangeService();
            assertBusy(() -> {
                if (exchangeService.lifecycleState() == Lifecycle.State.STARTED) {
                    assertTrue("Leftover exchanges " + exchangeService + " on node " + node, exchangeService.isEmpty());
                }
            }, EXCHANGE_CLEANUP_TIMEOUT.millis(), TimeUnit.MILLISECONDS);
        }
    }

    @After
    public void awaitExchangesReleasedAfterDisruption() throws Exception {
        awaitExchangesReleased();
    }

    private StreamOutcome stream(String body, StreamGate gate, String... queryParams) throws Exception {
        try (RestClient client = createRestClient(coordinatingNode)) {
            return EsqlStreamTestUtils.stream(client, body, gate, queryParams);
        }
    }

    private StreamOutcome streamPausingAt(
        int lineIndex,
        String body,
        boolean gateRequired,
        TestAction whileSuspended,
        String... queryParams
    ) throws Exception {
        ArrayBlockingQueue<StreamControl> controls = new ArrayBlockingQueue<>(1);
        StreamGate gate = (i, line, control) -> {
            if (i == lineIndex) {
                control.suspendInput();
                controls.offer(control);
            }
        };
        try (RestClient client = createRestClient(coordinatingNode); ExecutorService executor = Executors.newSingleThreadExecutor()) {
            Future<StreamOutcome> future = executor.submit(() -> EsqlStreamTestUtils.stream(client, body, gate, queryParams));
            StreamControl control = controls.poll(60, TimeUnit.SECONDS);
            if (control == null && gateRequired) {
                String detail;
                try {
                    StreamOutcome early = future.get(30, TimeUnit.SECONDS);
                    detail = describe(early);
                } catch (TimeoutException e) {
                    detail = "stream is still running";
                }
                fail("stream did not reach line " + lineIndex + " within 60s; " + detail);
            }
            Exception actionFailure = null;
            if (control != null) {
                try {
                    whileSuspended.run();
                } catch (Exception e) {
                    actionFailure = e;
                } finally {
                    control.requestInput();
                }
            }
            // Always wait for the future on both success and failure paths so that executor.close()
            // (ExecutorService.close() awaits termination with no timeout) returns promptly instead of
            // hanging the suite until the JUnit deadline when whileSuspended threw.
            StreamOutcome outcome;
            try {
                outcome = future.get(2, TimeUnit.MINUTES);
            } catch (Exception getException) {
                executor.shutdownNow();
                if (actionFailure != null) {
                    actionFailure.addSuppressed(getException);
                    throw actionFailure;
                }
                throw getException;
            }
            if (actionFailure != null) {
                throw actionFailure;
            }
            return outcome;
        }
    }

    private StreamOutcome streamPausingAt(int lineIndex, String body, TestAction whileSuspended) throws Exception {
        return streamPausingAt(lineIndex, body, true, whileSuspended);
    }

    @FunctionalInterface
    private interface TestAction {
        void run() throws Exception;
    }

    private AtomicLong failActionOnAllNodes(String action, String message) {
        AtomicLong hits = new AtomicLong();
        for (String node : internalCluster().getNodeNames()) {
            MockTransportService.getInstance(node).addRequestHandlingBehavior(action, (handler, request, channel, task) -> {
                hits.incrementAndGet();
                channel.sendResponse(new RuntimeException(message));
            });
        }
        return hits;
    }

    private static String streamBody(String query) {
        try (XContentBuilder builder = JsonXContent.contentBuilder()) {
            builder.startObject().field("query", query);
            return Strings.toString(builder.endObject());
        } catch (IOException e) {
            throw new AssertionError("failed to build stream request body", e);
        }
    }

    /**
     * A request body whose query produces pages of at most {@code pageSize} rows. With the default page size a small result
     * fits in a handful of pages, so the query can finish before a mid-stream disruption lands. A small page size keeps the
     * engine producing pages (and exchange fetches in flight) while the client is paused, so the disruption hits a running
     * query. Callers must check {@link #canUseQueryPragmas()}.
     */
    private static String streamBody(String query, int pageSize) {
        try (XContentBuilder builder = JsonXContent.contentBuilder()) {
            builder.startObject().field("query", query);
            builder.startObject("pragma").field("page_size", pageSize).endObject();
            builder.field("accept_pragma_risks", true);
            return Strings.toString(builder.endObject());
        } catch (IOException e) {
            throw new AssertionError("failed to build stream request body", e);
        }
    }

    /** Like {@link #streamBody(String, int)}, with extra top-level fields such as {@code max_rows} or {@code max_bytes}. */
    private static String streamBody(String query, int pageSize, Map<String, Object> extraFields) {
        try (XContentBuilder builder = JsonXContent.contentBuilder()) {
            builder.startObject().field("query", query);
            builder.startObject("pragma").field("page_size", pageSize).endObject();
            builder.field("accept_pragma_risks", true);
            for (Map.Entry<String, Object> field : extraFields.entrySet()) {
                builder.field(field.getKey(), field.getValue());
            }
            return Strings.toString(builder.endObject());
        } catch (IOException e) {
            throw new AssertionError("failed to build stream request body", e);
        }
    }

    private static String describe(StreamOutcome outcome) {
        return Strings.format(
            "httpStatus=%s, lines=%d, terminal=%s, error=%s, transportFailure=%s",
            outcome.httpStatus(),
            outcome.lines().size(),
            outcome.terminal(),
            outcome.error(),
            outcome.transportFailure()
        );
    }

    public void testHappyPathOverRealHttp() throws Exception {
        StreamOutcome outcome = stream(streamBody("FROM " + STREAM_INDEX + " | LIMIT 100"), null);
        assertServerFullyCleanedUp();
        assertStreamInvariants(outcome, false, 100);
        assertThat("happy path must produce a footer", outcome.terminal(), equalTo(Terminal.FOOTER));
    }

    public void testFaultBeforeStreamStartYieldsHttpError() throws Exception {
        failActionOnAllNodes(TransportFieldCapabilitiesAction.ACTION_NODE_NAME, "injected field-caps failure for pre-stream test");
        StreamOutcome outcome = stream(streamBody("FROM " + STREAM_INDEX + " | LIMIT 100"), null);
        assertServerFullyCleanedUp();
        assertStreamInvariants(outcome, false, 100);
        assertNotEquals("field-caps fault before stream start must produce a non-200 HTTP status", 200, (int) outcome.httpStatus());
        assertThat("terminal must be an error line", outcome.terminal(), equalTo(Terminal.ERROR));
    }

    private void assertFaultBeforeFirstPageYieldsHttpError(String action) throws Exception {
        AtomicLong faultHits = failActionOnAllNodes(action, "injected failure before the first page");
        StreamOutcome outcome = stream(streamBody("FROM " + STREAM_INDEX + " | LIMIT 1000"), null, "allow_partial_results=false");
        assertThat("injected fault on [" + action + "] was never invoked; " + describe(outcome), faultHits.get(), greaterThan(0L));
        assertServerFullyCleanedUp();
        assertStreamInvariants(outcome, false, 1000);
        assertNotEquals("a fault before the first page must produce a non-200 HTTP status", 200, (int) outcome.httpStatus());
        assertThat(outcome.terminal(), equalTo(Terminal.ERROR));
        assertNotEquals("error type must not be remote_transport_exception", "remote_transport_exception", outcome.errorType());
    }

    public void testOpenExchangeFaultBeforeFirstPageYieldsHttpError() throws Exception {
        assertFaultBeforeFirstPageYieldsHttpError(ExchangeService.OPEN_EXCHANGE_ACTION_NAME);
    }

    public void testExchangeFaultBeforeFirstPageYieldsHttpError() throws Exception {
        assertFaultBeforeFirstPageYieldsHttpError(ExchangeService.EXCHANGE_ACTION_NAME);
    }

    public void testExchangeFaultAfterFirstPageYieldsErrorAsLastLine() throws Exception {
        assumeTrue("requires query pragmas for page_size", canUseQueryPragmas());
        AtomicLong faultHits = new AtomicLong();
        AtomicBoolean firstFetchPassed = new AtomicBoolean();
        AtomicBoolean failing = new AtomicBoolean();
        List<TransportChannel> held = new ArrayList<>();
        for (String node : internalCluster().getNodeNames()) {
            MockTransportService.getInstance(node)
                .addRequestHandlingBehavior(ExchangeService.EXCHANGE_ACTION_NAME, (handler, request, channel, task) -> {
                    // One fetch delivers the first page; parking the rest keeps the exchange from draining before the fault is armed.
                    if (firstFetchPassed.compareAndSet(false, true)) {
                        handler.messageReceived(request, channel, task);
                        return;
                    }
                    synchronized (held) {
                        if (failing.get() == false) {
                            held.add(channel);
                            return;
                        }
                    }
                    faultHits.incrementAndGet();
                    channel.sendResponse(new RuntimeException("injected failure after the first page"));
                });
        }
        StreamOutcome outcome = streamPausingAt(1, streamBody("FROM " + STREAM_INDEX + " | LIMIT 1000", 5), true, () -> {
            List<TransportChannel> toFail;
            synchronized (held) {
                failing.set(true);
                toFail = List.copyOf(held);
                held.clear();
            }
            for (TransportChannel channel : toFail) {
                faultHits.incrementAndGet();
                channel.sendResponse(new RuntimeException("injected failure after the first page"));
            }
        }, "allow_partial_results=false");
        assertServerFullyCleanedUp();
        assertStreamInvariants(outcome, false, 1000);
        assertThat(outcome.httpStatus(), equalTo(200));
        assertThat("line 1 must be a row", outcome.lines().get(1), instanceOf(List.class));
        assertThat("the exchange fault must be hit after the first page", faultHits.get(), greaterThan(0L));
        assertThat("an exchange fault after the first page must end with an error line", outcome.terminal(), equalTo(Terminal.ERROR));
        assertNotEquals("error type must not be remote_transport_exception", "remote_transport_exception", outcome.errorType());
    }

    public void testBreakerTripBeforeFirstPageYieldsHttpError() throws Exception {
        setRequestCircuitBreakerLimit(ByteSizeValue.ofBytes(between(256, 512)));
        StreamOutcome outcome;
        try {
            outcome = stream(
                streamBody("FROM " + STREAM_INDEX + " | STATS c = COUNT_DISTINCT(value) BY tag"),
                null,
                "allow_partial_results=false"
            );
        } finally {
            setRequestCircuitBreakerLimit(null);
        }
        assertServerFullyCleanedUp();
        assertStreamInvariants(outcome, false, 10);
        assertThat(
            "a breaker trip before the first page must surface as HTTP 429",
            outcome.httpStatus(),
            equalTo(RestStatus.TOO_MANY_REQUESTS.getStatus())
        );
        assertThat(outcome.terminal(), equalTo(Terminal.ERROR));
    }

    @SuppressWarnings("unchecked")
    public void testFailureFooterCarriesCompletedSubPlanWarnings() throws Exception {
        String query = "FROM "
            + FAIL_INDEX
            + " | INLINE STATS m = MAX(TO_INTEGER(CONCAT(\"a\", TO_STRING(x)))) | KEEP fail_me, m | LIMIT 100";
        StreamOutcome outcome = stream(streamBody(query), null, "allow_partial_results=false");
        assertServerFullyCleanedUp();
        assertThat(describe(outcome), outcome.terminal(), equalTo(Terminal.ERROR));

        Map<String, Object> footer = outcome.terminalLine();
        logger.info("--> failure footer: {}", footer);
        List<String> warnings = (List<String>) footer.get("warnings");
        assertThat(warnings, hasItem(containsString("evaluation of [TO_INTEGER(")));
        assertThat(footer, hasKey("took"));
        Map<String, Object> error = (Map<String, Object>) footer.get("error");
        assertThat(error, hasKey("root_cause"));
        assertThat(footer, not(hasKey("documents_found")));
    }

    /**
     * A response that ends at {@code max_rows} or {@code max_bytes} builds its last line while the query is still running. If an
     * earlier phase (here the IN-subquery) already did partial work, the last line must say so: {@code complete: false} for the
     * truncation, and {@code is_partial: true} with the phase's warnings for the partial work.
     *
     * <p>The coordinator learns about that work only from the completion info of the earlier phase's data-node responses. It is
     * not recorded in the execution info until the final result arrives, which is after the response has ended. A real source of
     * such work is a lenient external read that dropped records; here the subquery's data-node responses are rewritten instead, so
     * the test needs no external source. A small page size keeps the outer query blocked on back-pressure when the limit is reached,
     * so its final result cannot arrive first and mark the execution info partial.</p>
     */
    @SuppressWarnings("unchecked")
    public void testLimitFooterReportsPartialIntermediatePhase() throws Exception {
        assumeTrue("requires query pragmas for page_size", canUseQueryPragmas());
        String subIndex = "stream_sub";
        int subDocCount = 50;
        assertAcked(
            prepareCreate(subIndex).setSettings(Settings.builder().put("index.number_of_shards", 1).put("index.number_of_replicas", 0))
                .setMapping("value", "type=integer")
        );
        List<IndexRequestBuilder> docs = new ArrayList<>(subDocCount);
        for (int i = 0; i < subDocCount; i++) {
            docs.add(client().prepareIndex(subIndex).setSource(Map.of("value", i)));
        }
        indexRandom(true, docs);
        ensureGreen(subIndex);

        String partialWarning = "Line 1:1: injected partial work in an earlier phase; results are partial";
        AtomicLong rewrites = new AtomicLong();
        for (String node : internalCluster().getNodeNames()) {
            MockTransportService.getInstance(node)
                .addRequestHandlingBehavior(ComputeService.DATA_ACTION_NAME, (handler, request, channel, task) -> {
                    if (request instanceof IndicesRequest indicesRequest && Arrays.asList(indicesRequest.indices()).contains(subIndex)) {
                        handler.messageReceived(request, new PartialWorkChannel(channel, partialWarning, rewrites), task);
                    } else {
                        handler.messageReceived(request, channel, task);
                    }
                });
        }

        // Every row of the outer query matches, so the unlimited result is subDocCount rows; the limit must cut it short.
        String query = "FROM " + STREAM_INDEX + " | WHERE value IN (FROM " + subIndex + " | KEEP value) | SORT value | KEEP value";
        Map<String, Object> limit = randomBoolean() ? Map.of("max_rows", between(1, 10)) : Map.of("max_bytes", between(1, 30));
        StreamOutcome outcome = stream(streamBody(query, 5, limit), null, "allow_partial_results=true");
        assertServerFullyCleanedUp();

        assertThat("the subquery's data-node responses must have been rewritten; " + describe(outcome), rewrites.get(), greaterThan(0L));
        assertThat(describe(outcome), outcome.httpStatus(), equalTo(200));
        assertThat(describe(outcome), outcome.terminal(), equalTo(Terminal.FOOTER));
        Map<String, Object> footer = outcome.terminalLine();
        assertThat("limit " + limit + ", footer " + footer, footer.get("complete"), equalTo(false));
        assertThat("rows were left unsent", outcome.rowCount(), lessThan((long) subDocCount));
        assertThat("an earlier phase's partial work must show in the last line", footer.get("is_partial"), equalTo(true));
        assertThat((List<String>) footer.get("warnings"), hasItem(partialWarning));
    }

    /** Delegates to {@code delegate}, but marks every data-node compute response as partial work with {@code warning}. */
    private static final class PartialWorkChannel implements TransportChannel {
        private final TransportChannel delegate;
        private final String warning;
        private final AtomicLong rewrites;

        PartialWorkChannel(TransportChannel delegate, String warning, AtomicLong rewrites) {
            this.delegate = delegate;
            this.warning = warning;
            this.rewrites = rewrites;
        }

        @Override
        public String getProfileName() {
            return delegate.getProfileName();
        }

        @Override
        public void sendResponse(TransportResponse response) {
            delegate.sendResponse(rewrite(response));
        }

        @Override
        public void sendResponse(TransportResponse response, CircuitBreaker circuitBreaker) {
            delegate.sendResponse(rewrite(response), circuitBreaker);
        }

        @Override
        public void sendResponse(Exception exception) {
            delegate.sendResponse(exception);
        }

        @Override
        public TransportVersion getVersion() {
            return delegate.getVersion();
        }

        private TransportResponse rewrite(TransportResponse response) {
            TransportResponse rewritten = DataNodeComputeResponses.markPartial(response, warning);
            if (rewritten != response) {
                rewrites.incrementAndGet();
            }
            return rewritten;
        }
    }

    private void assertShardFailureMidStream(boolean allowPartial) throws Exception {
        assumeTrue("requires query pragmas for max_concurrent_shards_per_node", canUseQueryPragmas());
        int limit = streamDocCount + failDocCount + 1;
        String body = Strings.format(
            "{\"query\":\"FROM %s,%s METADATA _id | KEEP _id, fail_me | LIMIT %d\","
                + "\"pragma\":{\"max_concurrent_shards_per_node\":1},\"accept_pragma_risks\":true}",
            FAIL_INDEX,
            STREAM_INDEX,
            limit
        );
        StreamOutcome outcome = stream(body, null, "allow_partial_results=" + allowPartial);
        assertServerFullyCleanedUp();
        assertStreamInvariants(outcome, allowPartial, limit);
        if (allowPartial) {
            assertThat("allow_partial_results=true must produce a footer", outcome.terminal(), equalTo(Terminal.FOOTER));
            assertTrue("is_partial must be true when some shards failed", outcome.isPartial());
            assertTrue("at least some rows must arrive for partial results", outcome.rowCount() > 0);
        } else {
            assertThat(
                "allow_partial_results=false must produce an error line when shards fail",
                outcome.terminal(),
                equalTo(Terminal.ERROR)
            );
        }
    }

    public void testShardFailureMidStreamWithPartialResults() throws Exception {
        assertShardFailureMidStream(true);
    }

    public void testShardFailureMidStreamWithoutPartialResults() throws Exception {
        assertShardFailureMidStream(false);
    }

    private String createAllShardsFailingIndex() {
        String indexName = "all_shards_fail";
        assertAcked(
            prepareCreate(indexName).setSettings(Settings.builder().put("index.number_of_shards", 1).put("index.number_of_replicas", 0))
                .setMapping(
                    Strings.format(
                        "{\"runtime\":{\"fail_me\":{\"type\":\"long\",\"script\":{\"source\":\"\",\"lang\":\"%s\"}}}}",
                        FailingFieldPlugin.FAILING_FIELD_LANG
                    )
                )
        );
        int docCount = between(5, 20);
        List<IndexRequestBuilder> docs = new ArrayList<>(docCount);
        for (int i = 0; i < docCount; i++) {
            docs.add(client().prepareIndex(indexName).setSource(Map.of("x", i)));
        }
        indexRandom(true, docs);
        ensureGreen(indexName);
        return indexName;
    }

    private void assertAllShardsFailedUngroupedStats(boolean allowPartial) throws Exception {
        String indexName = createAllShardsFailingIndex();
        String query = "FROM " + indexName + " | STATS c = COUNT(fail_me)";

        EsqlQueryRequest request = new EsqlQueryRequest();
        request.query(query);
        request.allowPartialResults(allowPartial);
        if (allowPartial) {
            long refCount;
            try (EsqlQueryResponse resp = run(request)) {
                EsqlExecutionInfo.Cluster localInfo = resp.getExecutionInfo().getCluster(RemoteClusterService.LOCAL_CLUSTER_GROUP_KEY);
                assertThat("test premise: all shards must have failed", localInfo.getSuccessfulShards(), equalTo(0));
                assertThat("test premise: at least one shard must have been targeted", localInfo.getFailedShards(), greaterThan(0));
                assertTrue("non-streaming must report is_partial when every shard fails", resp.isPartial());
                List<List<Object>> rows = EsqlTestUtils.getValuesList(resp);
                assertThat("non-streaming must return exactly one row (the aggregation output)", rows, hasSize(1));
                refCount = ((Number) rows.get(0).get(0)).longValue();
                assertThat("COUNT over all-failing shards must be 0", refCount, equalTo(0L));
            }
            StreamOutcome outcome = stream(streamBody(query), null, "allow_partial_results=true");
            assertServerFullyCleanedUp();
            assertStreamInvariants(outcome, true, 1);
            assertThat("HTTP status must be 200", outcome.httpStatus(), equalTo(200));
            assertThat(
                "streaming must produce a success footer when allow_partial_results=true",
                outcome.terminal(),
                equalTo(Terminal.FOOTER)
            );
            assertTrue("streaming must report is_partial when every shard fails", outcome.isPartial());
            List<List<Object>> streamRows = outcome.rows();
            assertThat("streaming must return exactly one row", streamRows, hasSize(1));
            assertThat(
                "streaming row count must match non-streaming row count",
                ((Number) streamRows.get(0).get(0)).longValue(),
                equalTo(refCount)
            );
        } else {
            expectThrows(Exception.class, () -> run(request).close());

            StreamOutcome outcome = stream(streamBody(query), null, "allow_partial_results=false");
            assertServerFullyCleanedUp();
            assertStreamInvariants(outcome, false, 1);
            assertThat(
                "allow_partial_results=false must produce an error when all shards fail",
                outcome.terminal(),
                equalTo(Terminal.ERROR)
            );
        }
    }

    public void testAllShardsFailedUngroupedStatsMatchesNonStreaming() throws Exception {
        assertAllShardsFailedUngroupedStats(true);
    }

    public void testAllShardsFailedUngroupedStatsWithoutPartialResults() throws Exception {
        assertAllShardsFailedUngroupedStats(false);
    }

    public void testNodeRestartMidStream() throws Exception {
        assumeTrue("requires query pragmas for page_size", canUseQueryPragmas());
        StreamOutcome outcome = streamPausingAt(
            1,
            streamBody("FROM " + STREAM_INDEX + " | LIMIT 1000", 2),
            true,
            () -> internalCluster().restartRandomDataNode()
        );
        assertServerFullyCleanedUp();
        assertStreamInvariants(outcome, false, 1000);
    }

    public void testClientAbortsMidStream() throws Exception {
        assumeTrue("requires query pragmas for page_size", canUseQueryPragmas());
        int abortAfterLines = between(2, 6);
        StreamOutcome outcome = stream(streamBody("FROM " + STREAM_INDEX + " | LIMIT 1000", 2), (lineIndex, line, control) -> {
            if (lineIndex == abortAfterLines - 1) {
                control.abort();
            }
        });
        assertServerFullyCleanedUp();
        assertThat("status must be 200 — abort is a client decision after stream started", outcome.httpStatus(), equalTo(200));
        assertThat("no terminal line expected after abort", outcome.terminal(), equalTo(Terminal.NONE));
        assertTrue("clientAborted flag must be set", outcome.clientAborted());
        assertThat("lines seen must equal the abort point", outcome.lines().size(), equalTo(abortAfterLines));
    }

    public void testClientAbortsMidStreamDoesNotCancelStoreAllStream() throws Exception {
        assumeTrue("requires query pragmas for page_size", canUseQueryPragmas());
        updateClusterSettings(Settings.builder().put(BatchIndexingEnabled.BATCH_INDEXING.getKey(), true));
        try {
            int resultSize = Math.min(1000, streamDocCount);
            StreamOutcome outcome = abortStoredStreamMidStream("all");
            String streamId = streamId(outcome);
            List<Object> received = outcome.lines().subList(1, outcome.lines().size());
            assertBusy(() -> {
                List<Object> stored = getStoredStream(streamId, "offset", Integer.toString(received.size()));
                Map<?, ?> footer = (Map<?, ?>) stored.getLast();
                assertThat(footer.get("complete"), equalTo(true));
                assertThat(footer.get("next_offset"), equalTo(resultSize));
                assertThat(footer.get("is_partial"), equalTo(false));
                assertThat(footer, not(hasKey("error")));
                List<Object> rows = new ArrayList<>(received);
                rows.addAll(stored.subList(1, stored.size() - 1));
                assertThat(rows, hasSize(resultSize));
                assertThat(new HashSet<>(rows), hasSize(resultSize));
            });
        } finally {
            updateClusterSettings(Settings.builder().putNull(BatchIndexingEnabled.BATCH_INDEXING.getKey()));
        }
    }

    public void testClientAbortsMidStreamCancelsOverflowStream() throws Exception {
        assumeTrue("requires query pragmas for page_size", canUseQueryPragmas());
        updateClusterSettings(Settings.builder().put(BatchIndexingEnabled.BATCH_INDEXING.getKey(), true));
        try {
            assertStoredStreamCanceled(streamId(abortStoredStreamMidStream("overflow")));
        } finally {
            updateClusterSettings(Settings.builder().putNull(BatchIndexingEnabled.BATCH_INDEXING.getKey()));
        }
    }

    public void testClientDisconnectBeforeTheFirstPageCancelsStoredStream() throws Exception {
        assumeTrue("requires query pragmas for page_size", canUseQueryPragmas());
        updateClusterSettings(Settings.builder().put(BatchIndexingEnabled.BATCH_INDEXING.getKey(), true));
        try {
            List<CheckedRunnable<Exception>> parked = new ArrayList<>();
            for (String node : internalCluster().getNodeNames()) {
                MockTransportService.getInstance(node)
                    .addRequestHandlingBehavior(ExchangeService.EXCHANGE_ACTION_NAME, (handler, request, channel, task) -> {
                        synchronized (parked) {
                            parked.add(() -> handler.messageReceived(request, channel, task));
                        }
                    });
            }
            String store = randomFrom("all", "overflow");
            String body = streamBody("FROM " + STREAM_INDEX + " | LIMIT 1000", 2, Map.of("store", store));
            TaskId taskId;
            try (ExecutorService executor = Executors.newSingleThreadExecutor(); RestClient client = createRestClient(coordinatingNode)) {
                Future<StreamOutcome> future = executor.submit(() -> EsqlStreamTestUtils.stream(client, body, null));
                taskId = streamTaskId();
                assertBusy(() -> {
                    synchronized (parked) {
                        assertThat(parked, not(empty()));
                    }
                });
                client.close();
                try {
                    future.get(1, TimeUnit.MINUTES);
                } catch (ExecutionException ignored) {}
            }
            for (String node : internalCluster().getNodeNames()) {
                MockTransportService.getInstance(node).clearAllRules();
            }
            List<CheckedRunnable<Exception>> toRelease;
            synchronized (parked) {
                toRelease = List.copyOf(parked);
                parked.clear();
            }
            for (CheckedRunnable<Exception> fetch : toRelease) {
                fetch.run();
            }
            assertServerFullyCleanedUp();
            assertStoredStreamCanceled(storedStreamIdOf(taskId));
        } finally {
            updateClusterSettings(Settings.builder().putNull(BatchIndexingEnabled.BATCH_INDEXING.getKey()));
        }
    }

    public void testStoreFailureAfterAClientAbortCancelsStoredStream() throws Exception {
        assumeTrue("requires query pragmas for page_size", canUseQueryPragmas());
        updateClusterSettings(Settings.builder().put(BatchIndexingEnabled.BATCH_INDEXING.getKey(), true));
        try {
            AtomicBoolean failing = new AtomicBoolean();
            AtomicLong failedBulks = new AtomicLong();
            for (String node : internalCluster().getNodeNames()) {
                MockTransportService.getInstance(node)
                    .addRequestHandlingBehavior(TransportShardBulkAction.ACTION_NAME + "[p]", (handler, request, channel, task) -> {
                        BulkShardRequest shardRequest = (BulkShardRequest) ((TransportReplicationAction.ConcreteShardRequest<?>) request)
                            .getRequest();
                        if (failing.get() && shardRequest.shardId().getIndexName().equals(INDEX)) {
                            failedBulks.incrementAndGet();
                            channel.sendResponse(new EsRejectedExecutionException("injected store failure"));
                            return;
                        }
                        handler.messageReceived(request, channel, task);
                    });
            }
            int abortAfterLines = between(2, 6);
            String body = streamBody("FROM " + STREAM_INDEX + " | LIMIT 1000", 2, Map.of("store", "all"));
            StreamOutcome outcome = stream(body, (lineIndex, line, control) -> {
                if (lineIndex == abortAfterLines - 1) {
                    control.abort();
                    failing.set(true);
                }
            });
            assertTrue("clientAborted flag must be set", outcome.clientAborted());
            assertBusy(() -> {
                ListTasksResponse tasks = clusterAdmin().prepareListTasks().setActions(EsqlStreamQueryAction.NAME).get();
                assertThat("the store failure must stop the query: " + tasks.getTasks(), tasks.getTasks(), empty());
            }, 60, TimeUnit.SECONDS);
            assertThat("the store must have failed", failedBulks.get(), greaterThan(0L));
            assertServerFullyCleanedUp();
        } finally {
            updateClusterSettings(Settings.builder().putNull(BatchIndexingEnabled.BATCH_INDEXING.getKey()));
        }
    }

    private TaskId streamTaskId() throws Exception {
        AtomicReference<TaskId> taskId = new AtomicReference<>();
        assertBusy(() -> {
            ListTasksResponse tasks = clusterAdmin().prepareListTasks().setActions(EsqlStreamQueryAction.NAME).get();
            assertThat(tasks.getTasks(), hasSize(1));
            taskId.set(tasks.getTasks().getFirst().taskId());
        });
        return taskId.get();
    }

    private String storedStreamIdOf(TaskId taskId) throws Exception {
        AtomicReference<String> streamId = new AtomicReference<>();
        assertBusy(() -> {
            SearchResponse response = createSystemIndexClient(client(), ProjectId.DEFAULT).prepareSearch(INDEX)
                .setQuery(QueryBuilders.termQuery(STREAM_TASK, taskId.toString()))
                .get();
            try {
                assertThat(response.getHits().getHits(), arrayWithSize(1));
                streamId.set(response.getHits().getAt(0).getId());
            } finally {
                response.decRef();
            }
        });
        return streamId.get();
    }

    private void assertStoredStreamCanceled(String streamId) throws Exception {
        assertBusy(() -> {
            Map<?, ?> footer = (Map<?, ?>) getStoredStream(streamId, "max_rows", "0").getLast();
            assertThat(footer.get("complete"), equalTo(false));
            assertThat(footer, hasKey("error"));
            assertThat(((Map<?, ?>) footer.get("error")).get("type"), equalTo("task_cancelled_exception"));
        });
    }

    private StreamOutcome abortStoredStreamMidStream(String store) throws Exception {
        int abortAfterLines = between(2, 6);
        String body = streamBody("FROM " + STREAM_INDEX + " | LIMIT 1000", 2, Map.of("store", store));
        StreamOutcome outcome = stream(body, (lineIndex, line, control) -> {
            if (lineIndex == abortAfterLines - 1) {
                control.abort();
            }
        });
        assertServerFullyCleanedUp();
        assertThat("status must be 200 — abort is a client decision after stream started", outcome.httpStatus(), equalTo(200));
        assertThat("no terminal line expected after abort", outcome.terminal(), equalTo(Terminal.NONE));
        assertTrue("clientAborted flag must be set", outcome.clientAborted());
        assertThat("lines seen must equal the abort point", outcome.lines().size(), equalTo(abortAfterLines));
        return outcome;
    }

    private static String streamId(StreamOutcome outcome) {
        String streamId = (String) ((Map<?, ?>) outcome.lines().getFirst()).get("stream_id");
        assertThat("a stored stream has an id", streamId, notNullValue());
        return streamId;
    }

    private List<Object> getStoredStream(String streamId, String param, String value) throws IOException {
        try (RestClient client = createRestClient(coordinatingNode)) {
            Request request = new Request("GET", "/_query/stream/" + streamId);
            request.addParameter(param, value);
            return EsqlStreamTestUtils.parseNdjson(client.performRequest(request));
        } catch (ResponseException e) {
            throw new AssertionError("the stream is not readable yet", e);
        }
    }

    public void testSlowConsumerUnderNetworkDelay() throws Exception {
        assumeTrue("requires query pragmas for page_size", canUseQueryPragmas());
        ServiceDisruptionScheme delay = installDisruption(new NetworkDisruption.NetworkDelay(NETWORK_DELAY_UNDER_FAULT_DETECTION));

        StreamOutcome outcome = streamPausingAt(
            1,
            streamBody("FROM " + STREAM_INDEX + " | EVAL pad = REPEAT(\"x\", 2048) | LIMIT 1000", 2),
            true,
            delay::startDisrupting
        );

        assertServerFullyCleanedUp();
        assertStreamInvariants(outcome, false, 1000);
        assertThat("delayed (not partitioned) stream must still produce a footer", outcome.terminal(), equalTo(Terminal.FOOTER));
    }

    public void testDataNodeRequestsUnderNetworkDelayYieldFooter() throws Exception {
        Set<String> dataNodes = new HashSet<>(List.of(internalCluster().getNodeNames()));
        dataNodes.remove(coordinatingNode);
        ServiceDisruptionScheme delay = installDisruption(
            new NetworkDisruption.TwoPartitions(Set.of(coordinatingNode), dataNodes),
            new NetworkDisruption.NetworkDelay(NETWORK_DELAY_UNDER_FAULT_DETECTION)
        );
        // The coordinator sends each data node request from the open-exchange response callback. Arming the delay while a data
        // node handles its open-exchange guarantees the data node requests are sent inside the delay window. Arming it before the
        // query would not: the first delayed hop waits out the whole window, and the data node requests go out undelayed.
        AtomicBoolean armed = new AtomicBoolean();
        for (String dataNode : dataNodes) {
            MockTransportService.getInstance(dataNode)
                .addRequestHandlingBehavior(ExchangeService.OPEN_EXCHANGE_ACTION_NAME, (handler, request, channel, task) -> {
                    if (armed.compareAndSet(false, true)) {
                        delay.startDisrupting();
                    }
                    handler.messageReceived(request, channel, task);
                });
        }

        StreamOutcome outcome = stream(streamBody("FROM " + STREAM_INDEX + " | LIMIT 1000"), null);

        assertTrue("the delay must have been armed", armed.get());
        assertServerFullyCleanedUp();
        assertStreamInvariants(outcome, false, 1000);
        assertThat(describe(outcome), outcome.terminal(), equalTo(Terminal.FOOTER));
        assertStreamDeliveredCompleteRows(outcome, 1000);
    }

    public void testRandomDisruptionDuringStream() throws Exception {
        assumeTrue("requires query pragmas for page_size", canUseQueryPragmas());
        boolean allowPartial = randomBoolean();
        int pageSize = between(1, 8);
        int limit = randomBoolean() ? between(100, 1000) : streamDocCount + between(1, 100);
        int faultAtLine = randomFrom(0, 1, 2, between(3, 10));
        logger.info(
            "--> testRandomDisruptionDuringStream allowPartial={} pageSize={} limit={} faultAtLine={}",
            allowPartial,
            pageSize,
            limit,
            faultAtLine
        );
        String body = streamBody("FROM " + STREAM_INDEX + " | LIMIT " + limit, pageSize);
        String partialParam = "allow_partial_results=" + allowPartial;

        ServiceDisruptionScheme scheme = addRandomDisruptionScheme();

        if (faultAtLine == 0) {
            logger.info("--> pre-stream disruption [{}]", scheme);
            scheme.startDisrupting();
            StreamOutcome outcome = stream(body, null, partialParam);
            assertServerFullyCleanedUp();
            assertStreamInvariants(outcome, allowPartial, limit);
            assertStreamDeliveredCompleteRows(outcome, limit);
        } else {
            int gateLineIndex = faultAtLine - 1;
            StreamOutcome outcome = streamPausingAt(gateLineIndex, body, false, () -> {
                logger.info("--> post-stream disruption [{}] at line {}", scheme, faultAtLine);
                scheme.startDisrupting();
            }, partialParam);
            assertServerFullyCleanedUp();
            assertStreamInvariants(outcome, allowPartial, limit);
            assertStreamDeliveredCompleteRows(outcome, limit);
        }
    }

    private static String rowKey(List<Object> row) {
        return row.stream().map(String::valueOf).collect(Collectors.joining(" "));
    }

    private Set<String> allStreamRows() {
        if (allStreamRows == null) {
            try (EsqlQueryResponse resp = run("FROM " + STREAM_INDEX + " | SORT value | LIMIT " + (streamDocCount + 1))) {
                List<List<Object>> rows = EsqlTestUtils.getValuesList(resp);
                assertThat("reference query must return every indexed doc", rows, hasSize(streamDocCount));
                allStreamRows = rows.stream().map(EsqlStreamDisruptionIT::rowKey).collect(Collectors.toSet());
            }
        }
        return allStreamRows;
    }

    private void assertStreamDeliveredCompleteRows(StreamOutcome outcome, int limit) {
        if (outcome.terminal() != Terminal.FOOTER || outcome.isPartial()) {
            return;
        }
        List<List<Object>> rows = outcome.rows();
        assertThat("clean non-partial footer must deliver exactly the requested row count", rows, hasSize(Math.min(limit, streamDocCount)));
        Set<String> seen = new HashSet<>();
        Set<String> expected = allStreamRows();
        for (List<Object> row : rows) {
            String key = rowKey(row);
            assertThat("stream delivered a row that is not in the index: " + row, key, in(expected));
            assertTrue("stream delivered a duplicate row — a page was double-delivered: " + row, seen.add(key));
        }
    }

    public void testDropNullColumnsPartialFieldCapsFailureRetainsColumn() throws Exception {
        // Ask the cluster state which nodes actually hold data. internalCluster() may include dedicated
        // master-only nodes, and pinning index.routing.allocation.require._name to one of those makes the
        // shard unallocatable, causing create-index to block until the ack timeout.
        List<String> dataNodeNames = clusterService().state().nodes().getDataNodes().values().stream().map(DiscoveryNode::getName).toList();
        assumeTrue("test requires at least two data nodes", dataNodeNames.size() >= 2);
        String nodeA = dataNodeNames.get(0);
        String nodeB = dataNodeNames.get(1);

        String idxA = "drop_null_a";
        String idxB = "drop_null_b";
        assertAcked(
            prepareCreate(idxA).setSettings(
                Settings.builder()
                    .put("index.number_of_shards", 1)
                    .put("index.number_of_replicas", 0)
                    .put("index.routing.allocation.require._name", nodeA)
            ).setMapping("value", "type=keyword", "sparse", "type=keyword")
        );
        assertAcked(
            prepareCreate(idxB).setSettings(
                Settings.builder()
                    .put("index.number_of_shards", 1)
                    .put("index.number_of_replicas", 0)
                    .put("index.routing.allocation.require._name", nodeB)
            ).setMapping("value", "type=keyword", "sparse", "type=keyword")
        );
        indexRandom(
            true,
            client().prepareIndex(idxA).setSource("value", "v1"),
            client().prepareIndex(idxA).setSource("value", "v2"),
            client().prepareIndex(idxB).setSource("value", "v3", "sparse", "s1"),
            client().prepareIndex(idxB).setSource("value", "v4", "sparse", "s2")
        );
        ensureGreen(idxA, idxB);

        String query = "FROM " + idxA + "," + idxB + " | KEEP value, sparse";

        boolean[] control = streamDropNullColumns(query);
        assertEquals("control probe must see two output columns", 2, control.length);
        assertFalse("control: 'sparse' is populated in " + idxB + " and must not be dropped", control[1]);

        MockTransportService.getInstance(nodeB)
            .addRequestHandlingBehavior(TransportFieldCapabilitiesAction.ACTION_NODE_NAME, (handler, request, channel, task) -> {
                if (request.getDescription().contains("includeEmptyFields[false]")) {
                    channel.sendResponse(new IllegalStateException("injected probe failure for drop_null_columns test"));
                } else {
                    handler.messageReceived(request, channel, task);
                }
            });
        try {
            boolean[] withFailure = streamDropNullColumns(query);
            assertFalse("partial field-caps failure must not drop 'sparse' — it may be populated in the failed index", withFailure[1]);
        } finally {
            MockTransportService.getInstance(nodeB).clearAllRules();
        }
    }

    private boolean[] streamDropNullColumns(String query) throws Exception {
        AtomicReference<boolean[]> nullColumnsRef = new AtomicReference<>();
        StreamQueryTestUtils.CountingStreamSubscriber subscriber = new StreamQueryTestUtils.CountingStreamSubscriber();
        EsqlQueryRequest source = EsqlQueryRequest.syncEsqlQueryRequest(query);
        ActionFuture<ActionResponse.Empty> future = client(coordinatingNode).execute(
            EsqlStreamQueryAction.INSTANCE,
            new EsqlStreamQueryRequest(source, ActionListener.wrap(resultStream -> {
                nullColumnsRef.set(resultStream.nullColumns());
                resultStream.publisher().subscribe(subscriber);
            }, subscriber.failure::set), true)
        );
        future.actionGet(TimeValue.timeValueSeconds(60));
        subscriber.rethrowIfFailed();
        return nullColumnsRef.get();
    }
}
