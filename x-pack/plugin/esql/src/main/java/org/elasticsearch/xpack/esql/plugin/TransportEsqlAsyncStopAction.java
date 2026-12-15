/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.search.ReservingResponseHandler;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.HandledTransportAction;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BlockFactoryProvider;
import org.elasticsearch.compute.operator.exchange.ExchangeService;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.injection.guice.Inject;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xpack.core.XPackPlugin;
import org.elasticsearch.xpack.core.async.AsyncExecutionId;
import org.elasticsearch.xpack.core.async.AsyncSearchSecurity;
import org.elasticsearch.xpack.core.async.AsyncStopRequest;
import org.elasticsearch.xpack.core.async.AsyncTaskIndexService;
import org.elasticsearch.xpack.core.async.GetAsyncResultRequest;
import org.elasticsearch.xpack.core.security.SecurityContext;
import org.elasticsearch.xpack.esql.action.EsqlAsyncStopAction;
import org.elasticsearch.xpack.esql.action.EsqlExecutionInfo;
import org.elasticsearch.xpack.esql.action.EsqlQueryResponse;
import org.elasticsearch.xpack.esql.action.EsqlQueryTask;

import java.io.IOException;

import static org.elasticsearch.xpack.core.ClientHelper.ASYNC_SEARCH_ORIGIN;

/**
 * This action will stop running async request and collect the results.
 * If the request is already finished, it will do the same thing as the regular async get.
 */
public class TransportEsqlAsyncStopAction extends HandledTransportAction<AsyncStopRequest, EsqlQueryResponse> {

    private final TransportEsqlQueryAction queryAction;
    private final TransportEsqlAsyncGetResultsAction getResultsAction;
    private final ExchangeService exchangeService;
    private final BlockFactory blockFactory;
    private final ClusterService clusterService;
    private final TransportService transportService;
    private final AsyncSearchSecurity security;
    private final CircuitBreaker circuitBreaker;

    private static final Logger logger = LogManager.getLogger(TransportEsqlAsyncStopAction.class);

    @Inject
    public TransportEsqlAsyncStopAction(
        TransportService transportService,
        ClusterService clusterService,
        ActionFilters actionFilters,
        TransportEsqlQueryAction queryAction,
        TransportEsqlAsyncGetResultsAction getResultsAction,
        Client client,
        ExchangeService exchangeService,
        BlockFactoryProvider blockFactoryProvider,
        CircuitBreakerService circuitBreakerService
    ) {
        // Charges the reply this node serializes for a relayed request until it is written.
        super(
            EsqlAsyncStopAction.NAME,
            true,
            transportService,
            actionFilters,
            AsyncStopRequest::new,
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            circuitBreakerService.getBreaker(CircuitBreaker.REQUEST)
        );
        this.queryAction = queryAction;
        this.getResultsAction = getResultsAction;
        this.exchangeService = exchangeService;
        this.blockFactory = blockFactoryProvider.blockFactory();
        this.transportService = transportService;
        this.clusterService = clusterService;
        this.circuitBreaker = circuitBreakerService.getBreaker(CircuitBreaker.REQUEST);
        this.security = new AsyncSearchSecurity(
            XPackPlugin.ASYNC_RESULTS_INDEX,
            new SecurityContext(clusterService.getSettings(), client.threadPool().getThreadContext()),
            client,
            ASYNC_SEARCH_ORIGIN
        );
    }

    @Override
    protected void doExecute(Task task, AsyncStopRequest request, ActionListener<EsqlQueryResponse> listener) {
        AsyncExecutionId searchId = AsyncExecutionId.decode(request.getId());
        DiscoveryNode node = clusterService.state().nodes().get(searchId.getTaskId().getNodeId());
        if (clusterService.localNode().getId().equals(searchId.getTaskId().getNodeId()) || node == null) {
            stopQueryAndReturnResult(task, searchId, listener);
        } else {
            transportService.sendRequest(
                node,
                EsqlAsyncStopAction.NAME,
                request,
                // Only reserves the response while it arrives, since the pages read from it are charged until it is released.
                new ReservingResponseHandler<>(
                    listener,
                    EsqlQueryResponse.reader(blockFactory),
                    EsExecutors.DIRECT_EXECUTOR_SERVICE,
                    circuitBreaker,
                    TransportEsqlAsyncGetResultsAction.RELAYED_RESPONSE_BREAKER_LABEL
                )
            );
        }
    }

    private void stopQueryAndReturnResult(Task task, AsyncExecutionId asyncId, ActionListener<EsqlQueryResponse> listener) {
        String asyncIdStr = asyncId.getEncoded();
        EsqlQueryTask asyncTask = getEsqlQueryTask(asyncId);
        GetAsyncResultRequest getAsyncResultRequest = new GetAsyncResultRequest(asyncIdStr);
        if (asyncTask == null) {
            // This should mean one of the two things: either bad request ID, or the query has already finished
            // In both cases, let regular async get deal with it.
            logger.debug("Async stop for task {}, no task present - passing to GetAsyncResultRequest", asyncIdStr);
            getResultsAction.execute(task, getAsyncResultRequest, listener);
            return;
        }
        String sessionId = asyncTask.sessionId();
        logger.debug("Async stop for task {} - stopping", asyncIdStr);
        final EsqlExecutionInfo esqlExecutionInfo = asyncTask.executionInfo();
        if (esqlExecutionInfo != null) {
            esqlExecutionInfo.markAsStopped();
        }
        // Fire per-task stop hooks before the exchange-close path so that any local driver that is not behind an
        // {@link org.elasticsearch.compute.operator.exchange.ExchangeSinkOperator} (today: coordinator-only EXTERNAL
        // reads) winds down too. Hooks return {@code true} only when they transitioned a driver from running to
        // finishing, so this gives us an honest signal of "STOP actually cut something" independent of the exchange
        // path. Hooks for distributed plans are redundant with the exchange-close cascade but idempotent, so they
        // never double-cut a driver.
        final boolean stopHookCutSomething = esqlExecutionInfo != null && esqlExecutionInfo.runStopHooks();
        Runnable getResults = () -> getResultsAction.execute(task, getAsyncResultRequest, listener);
        Runnable awaitAndGet = () -> {
            if (asyncTask.addCompletionListener(() -> ActionListener.running(getResults)) == false) {
                getResults.run();
            }
        };
        Runnable finishEarly = () -> finishSessionEarly(sessionId, asyncIdStr, esqlExecutionInfo, stopHookCutSomething, awaitAndGet);
        if (esqlExecutionInfo != null && esqlExecutionInfo.writesInto()) {
            // The nodes that write the rows of an INTO report what they wrote through the exchange, so it stays open while their
            // writes stop on their own. Where no write was stopped, the rows are written by this node, whose stop hooks have run,
            // or not at all, and the exchange is closed as for any query to end the reads.
            exchangeService.stopSessionInputs(sessionId, ActionListener.wrap(stoppedWrites -> {
                if (stoppedWrites) {
                    esqlExecutionInfo.markPartial();
                    awaitAndGet.run();
                } else {
                    finishEarly.run();
                }
            }, e -> finishEarly.run()));
            return;
        }
        finishEarly.run();
    }

    private void finishSessionEarly(
        String sessionId,
        String asyncIdStr,
        @Nullable EsqlExecutionInfo esqlExecutionInfo,
        boolean stopHookCutSomething,
        Runnable awaitAndGet
    ) {
        exchangeService.finishSessionEarly(sessionId, ActionListener.wrap(interrupted -> {
            // Mark the response partial when {@code STOP} provably interrupted execution: either {@code
            // finishSessionEarly} closed an active exchange source (distributed plans, CCS, ES-index reads), or a
            // task-local stop hook flipped a still-running driver into early-finishing (coordinator-only EXTERNAL
            // reads). Either condition is a hard signal that we truncated live dataflow; without it the task can be
            // in the async-store persistence window with a fully complete result, in which case flagging {@code
            // is_partial=true} would be a lie.
            //
            // A STOP that arrives before any exchange or hook exists (parse / field_caps / split discovery) also
            // leaves both signals false. Compute observes {@code execInfo.isStopped()} and completes empty via
            // {@code ComputeService.completeIfStopped}, which is what marks that response partial.
            final boolean cutLiveWork = Boolean.TRUE.equals(interrupted) || stopHookCutSomething;
            if (cutLiveWork && esqlExecutionInfo != null) {
                esqlExecutionInfo.markPartial();
            }
            awaitAndGet.run();
        }, e -> {
            // {@code finishSessionEarly} failing must not discard the user's buffered rows: the pre-refactor
            // {@link ActionListener#running} continued to fetch the async result on both success and failure. Keep
            // that behaviour — STOP already fired the local stop hooks a few lines above, so the pipeline is being
            // cut regardless. Still surface partial when we know hooks cut a running driver, since the exchange-side
            // signal is unknown.
            logger.debug(() -> "Async stop for task [" + asyncIdStr + "] failed during finishSessionEarly", e);
            if (stopHookCutSomething && esqlExecutionInfo != null) {
                esqlExecutionInfo.markPartial();
            }
            awaitAndGet.run();
        }));
    }

    private EsqlQueryTask getEsqlQueryTask(AsyncExecutionId asyncId) {
        try {
            return AsyncTaskIndexService.getTaskAndCheckAuthentication(taskManager, security, asyncId, EsqlQueryTask.class);
        } catch (IOException e) {
            return null;
        }
    }
}
