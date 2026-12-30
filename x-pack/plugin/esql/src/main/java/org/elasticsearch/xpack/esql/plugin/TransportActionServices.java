/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.action.bulk.BatchIndexingEnabled;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.metadata.IndexNameExpressionResolver;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.compute.data.BlockFactoryProvider;
import org.elasticsearch.compute.operator.exchange.ExchangeService;
import org.elasticsearch.compute.spill.QueryScopeRegistry;
import org.elasticsearch.iplocation.api.IpLocationService;
import org.elasticsearch.search.SearchService;
import org.elasticsearch.search.crossproject.CrossProjectModeDecider;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.usage.UsageService;
import org.elasticsearch.useragent.api.UserAgentParserRegistry;
import org.elasticsearch.xpack.esql.inference.InferenceService;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;

public record TransportActionServices(
    Client client,
    TransportService transportService,
    SearchService searchService,
    ExchangeService exchangeService,
    ClusterService clusterService,
    ProjectResolver projectResolver,
    IndexNameExpressionResolver indexNameExpressionResolver,
    UsageService usageService,
    InferenceService inferenceService,
    UserAgentParserRegistry userAgentParserRegistry,
    IpLocationService ipLocationService,
    BlockFactoryProvider blockFactoryProvider,
    PlannerSettings.Holder plannerSettings,
    CrossProjectModeDecider crossProjectModeDecider,
    BatchIndexingEnabled batchIndexingEnabled,
    NamedWriteableRegistry namedWriteableRegistry,
    QueryScopeRegistry queryScopes
) {}
