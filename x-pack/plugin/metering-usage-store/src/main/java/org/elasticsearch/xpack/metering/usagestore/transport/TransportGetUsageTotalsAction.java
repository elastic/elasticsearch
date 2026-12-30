/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.metering.usagestore.transport;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.TransportAction;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.injection.guice.Inject;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.transport.TransportService;

import java.util.Map;

/**
 * Answers the usage totals. Nothing is read yet: the answer names the cluster's own UUID and holds no instance groups.
 */
public class TransportGetUsageTotalsAction extends TransportAction<GetUsageTotalsAction.Request, GetUsageTotalsAction.Response> {

    private final ClusterService clusterService;

    @Inject
    public TransportGetUsageTotalsAction(TransportService transportService, ActionFilters actionFilters, ClusterService clusterService) {
        super(GetUsageTotalsAction.NAME, actionFilters, transportService.getTaskManager(), EsExecutors.DIRECT_EXECUTOR_SERVICE);
        this.clusterService = clusterService;
    }

    @Override
    protected void doExecute(Task task, GetUsageTotalsAction.Request request, ActionListener<GetUsageTotalsAction.Response> listener) {
        String clusterUuid = clusterService.state().metadata().clusterUUID();
        listener.onResponse(new GetUsageTotalsAction.Response(clusterUuid, request.since(), request.until(), Map.of()));
    }
}
