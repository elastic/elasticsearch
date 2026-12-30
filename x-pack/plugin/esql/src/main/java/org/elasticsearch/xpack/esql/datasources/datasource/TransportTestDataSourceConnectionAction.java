/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.datasources.datasource;

import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.HandledTransportAction;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.util.concurrent.AtomicArray;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.injection.guice.Inject;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.TransportException;
import org.elasticsearch.transport.TransportRequestOptions;
import org.elasticsearch.transport.TransportResponseHandler;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xpack.esql.datasources.FederationLicense;
import org.elasticsearch.xpack.esql.datasources.spi.DataSourceValidator;
import org.elasticsearch.xpack.esql.plugin.ExternalWorkerReadiness;
import org.elasticsearch.xpack.esql.plugin.NodeEligibilityStrategy;
import org.elasticsearch.xpack.esql.session.EsqlLicenseChecker;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Coordinator for {@link TestDataSourceConnectionAction}.
 *
 * <ol>
 *   <li>Validates the data source type against the PUT registry — unknown types are rejected with
 *       HTTP 400.</li>
 *   <li>Validates the settings structure via {@link DataSourceValidator#validateDatasource} —
 *       malformed settings are rejected with HTTP 400.</li>
 *   <li>Fans out a {@link TestDataSourceNodeAction} request to every eligible node (data-capable,
 *       non-index-role nodes) with a per-node timeout of {@link #PROBE_TIMEOUT}.</li>
 *   <li>Aggregates the per-node outcomes: any failing node fails the call with an HTTP 400 whose reason is
 *       that node's message; a node that does not answer (timeout, old node, registry mismatch) is a failure too.</li>
 * </ol>
 *
 * <p><b>Two-registry note.</b> The coordinator gates on the PUT validator registry
 * ({@code DataSourceService.validatorFor()}). Each node resolves the probe factory through
 * {@code DataSourceModule.testConnection}, which uses its own lookup chain
 * ({@code sourceFactories}, then {@code storageProviderRegistry}, then {@code testConnectionSchemes}).
 * If a per-node system property (e.g. a GCS plugin flag) causes the two to diverge, the node
 * reports its {@link IllegalArgumentException} message ("No factory registered for data source type [..]") as the failure,
 * which is a 400 like any other node failure. The message holds only the type the caller sent, so it is not sanitized.
 * Aligning both registries behind a single source of truth is a follow-up.
 *
 * <p><b>Concurrency note.</b> Each node probe opens a storage client and blocks a GENERIC-pool
 * thread until the SDK call returns (which may be longer than {@link #PROBE_TIMEOUT} if the SDK
 * ignores the transport deadline). In a large cluster this means one GENERIC thread per data node
 * per call. Cancellation of the REST request does not propagate to node requests. A per-call
 * concurrency limit is a follow-up.
 */
public class TransportTestDataSourceConnectionAction extends HandledTransportAction<
    TestDataSourceConnectionAction.Request,
    TestDataSourceConnectionAction.Response> {

    static final String NODE_DID_NOT_RESPOND =
        "The connection test could not be completed on one or more nodes (timeout, or a node that does not support it)";

    private static final Logger logger = LogManager.getLogger(TransportTestDataSourceConnectionAction.class);

    /** Per-node probe deadline. Not configurable — a settings-driven timeout adds complexity with little benefit. */
    static final TimeValue PROBE_TIMEOUT = TimeValue.timeValueSeconds(30);

    private final TransportService transportService;
    private final ClusterService clusterService;
    private final DataSourceService dataSourceService;
    private final FederationLicense federationLicense;
    private final ExternalWorkerReadiness externalWorkerReadiness;

    @Inject
    public TransportTestDataSourceConnectionAction(
        TransportService transportService,
        ActionFilters actionFilters,
        ThreadPool threadPool,
        ClusterService clusterService,
        DataSourceService dataSourceService,
        FederationLicense federationLicense,
        ExternalWorkerReadiness externalWorkerReadiness
    ) {
        super(TestDataSourceConnectionAction.NAME, transportService, actionFilters, in -> {
            throw new UnsupportedOperationException("action [" + TestDataSourceConnectionAction.NAME + "] is local-only");
        }, threadPool.executor(ThreadPool.Names.GENERIC));
        this.transportService = transportService;
        this.clusterService = clusterService;
        this.dataSourceService = dataSourceService;
        this.federationLicense = federationLicense;
        this.externalWorkerReadiness = externalWorkerReadiness;
    }

    @Override
    protected void doExecute(
        Task task,
        TestDataSourceConnectionAction.Request request,
        ActionListener<TestDataSourceConnectionAction.Response> listener
    ) {
        if (federationLicense.isAllowed() == false) {
            listener.onFailure(EsqlLicenseChecker.invalidLicenseForFederationException(federationLicense.get()));
            return;
        }
        // --- Step 1: validate type against PUT registry (unknown type → 400) ---
        DataSourceValidator validator = dataSourceService.validatorFor(request.type());
        if (validator == null) {
            listener.onFailure(
                new ElasticsearchStatusException("Unknown data source type [" + request.type() + "]", RestStatus.BAD_REQUEST)
            );
            return;
        }

        // --- Step 2: validate settings structure (bad settings → 400, not soft failure) ---
        try {
            validator.validateDatasource(request.rawSettings());
        } catch (Exception e) {
            listener.onFailure(new ElasticsearchStatusException(e.getMessage(), RestStatus.BAD_REQUEST, e));
            return;
        }

        // --- Step 3: select eligible nodes and fan out ---
        // A node that has just joined and not yet applied the state that added it has no credentials to probe with; the
        // query path leaves it out until it has, and so does the probe.
        DiscoveryNodes allNodes = externalWorkerReadiness.readyNodes(clusterService.state().nodes());
        List<DiscoveryNode> dataNodes = NodeEligibilityStrategy.EXTERNAL_WORKER_NODES.eligibleNodes(allNodes);
        // Always include the coordinating node: schema resolution and dataset listing run there, so
        // egress blocked on the coordinator causes query failures even when all data nodes report success.
        DiscoveryNode localNode = allNodes.getLocalNode();
        List<DiscoveryNode> eligibleNodes;
        if (dataNodes.contains(localNode)) {
            eligibleNodes = dataNodes;
        } else {
            eligibleNodes = new ArrayList<>(dataNodes.size() + 1);
            eligibleNodes.addAll(dataNodes);
            eligibleNodes.add(localNode);
        }

        final int total = eligibleNodes.size();
        final AtomicArray<NodeResult> results = new AtomicArray<>(total);
        final AtomicInteger remaining = new AtomicInteger(total);

        Map<String, Object> probeSettings = probeSettings(request.type(), request.rawSettings());

        TestDataSourceNodeAction.NodeRequest nodeRequest = new TestDataSourceNodeAction.NodeRequest(request.type(), probeSettings);
        TransportRequestOptions options = TransportRequestOptions.timeout(PROBE_TIMEOUT);

        for (int i = 0; i < eligibleNodes.size(); i++) {
            final int idx = i;
            final DiscoveryNode node = eligibleNodes.get(i);
            transportService.sendRequest(
                node,
                TestDataSourceNodeAction.NAME,
                nodeRequest,
                options,
                new TransportResponseHandler<TestDataSourceNodeAction.NodeResponse>() {
                    @Override
                    public TestDataSourceNodeAction.NodeResponse read(org.elasticsearch.common.io.stream.StreamInput in)
                        throws IOException {
                        return new TestDataSourceNodeAction.NodeResponse(in);
                    }

                    @Override
                    public Executor executor() {
                        return TransportResponseHandler.TRANSPORT_WORKER;
                    }

                    @Override
                    public void handleResponse(TestDataSourceNodeAction.NodeResponse response) {
                        results.set(idx, new NodeResult(response.failure));
                        if (remaining.decrementAndGet() == 0) {
                            aggregate(results, listener);
                        }
                    }

                    @Override
                    public void handleException(TransportException exp) {
                        // Transport exceptions (no-handler on old nodes during rolling upgrade, timeout,
                        // or registry inconsistency) mean the probe did not run, which fails the call.
                        // The message is generic: cause messages contain internal strings (action names,
                        // node addresses, registry IAE text) that must not be surfaced in a public response.
                        logger.debug("test-connection probe on node [{}] did not complete: {}", node, exp.getMessage());
                        results.set(idx, new NodeResult(NODE_DID_NOT_RESPOND));
                        if (remaining.decrementAndGet() == 0) {
                            aggregate(results, listener);
                        }
                    }
                }
            );
        }
    }

    /**
     * Settings the nodes probe with. Queries ignore a data-source-level {@code region} (it is a dataset-level setting, see
     * {@code DatasetRewriter}), so it is stripped to keep the probe consistent with them, except for {@code s3}: the S3
     * probe has no dataset to take a region from, and without it the Security Token Service call is signed for
     * {@code us-east-1}, which rejects valid credentials from other AWS partitions (GovCloud, China).
     */
    static Map<String, Object> probeSettings(String type, Map<String, Object> rawSettings) {
        Map<String, Object> probeSettings = new HashMap<>(rawSettings);
        if ("s3".equals(type) == false) {
            probeSettings.remove("region");
        }
        return probeSettings;
    }

    /**
     * Aggregate rule: any failing node fails the call, with the first failure's message as an HTTP 400.
     * Only unanimous success returns the (empty) success response.
     */
    static void aggregate(AtomicArray<NodeResult> results, ActionListener<TestDataSourceConnectionAction.Response> listener) {
        for (NodeResult r : results.asList()) {
            if (r.failure() != null) {
                listener.onFailure(new ElasticsearchStatusException(r.failure(), RestStatus.BAD_REQUEST));
                return;
            }
        }
        listener.onResponse(TestDataSourceConnectionAction.Response.INSTANCE);
    }

    /** Outcome of the probe on one node; {@code failure} is {@code null} on success. */
    record NodeResult(@Nullable String failure) {}
}
