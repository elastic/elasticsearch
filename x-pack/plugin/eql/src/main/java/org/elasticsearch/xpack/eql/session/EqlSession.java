/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.eql.session;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.fieldcaps.FieldCapabilitiesResponse;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.action.search.ShardSearchFailure;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.client.internal.ParentTaskAssigningClient;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.index.store.DirectoryMetrics;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.xpack.eql.analysis.Analyzer;
import org.elasticsearch.xpack.eql.analysis.AnalyzerContext;
import org.elasticsearch.xpack.eql.analysis.PostAnalyzer;
import org.elasticsearch.xpack.eql.analysis.PreAnalyzer;
import org.elasticsearch.xpack.eql.analysis.Verifier;
import org.elasticsearch.xpack.eql.optimizer.Optimizer;
import org.elasticsearch.xpack.eql.parser.EqlParser;
import org.elasticsearch.xpack.eql.parser.ParserParams;
import org.elasticsearch.xpack.eql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.eql.planner.Planner;
import org.elasticsearch.xpack.ql.expression.UnresolvedAttribute;
import org.elasticsearch.xpack.ql.expression.function.FunctionRegistry;
import org.elasticsearch.xpack.ql.index.IndexResolver;
import org.elasticsearch.xpack.ql.plan.logical.LogicalPlan;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;

import static org.elasticsearch.xpack.ql.util.ActionListeners.map;
import static org.elasticsearch.xpack.ql.util.StringUtils.WILDCARD;

public class EqlSession {

    private final Client client;
    private final EqlConfiguration configuration;
    private final IndexResolver indexResolver;

    private final PreAnalyzer preAnalyzer;
    private final PostAnalyzer postAnalyzer;
    private final Analyzer analyzer;
    private final Optimizer optimizer;
    private final Planner planner;
    private final CircuitBreaker circuitBreaker;
    // accumulates per-query directory read metrics across all sub-searches issued during this session's execution
    private final AtomicReference<DirectoryMetrics> directoryMetrics = new AtomicReference<>(DirectoryMetrics.EMPTY);
    private final Map<String, List<ShardSearchFailure>> skippedClusters = new ConcurrentHashMap<>();

    public EqlSession(
        Client client,
        EqlConfiguration cfg,
        IndexResolver indexResolver,
        PreAnalyzer preAnalyzer,
        PostAnalyzer postAnalyzer,
        FunctionRegistry functionRegistry,
        Verifier verifier,
        Optimizer optimizer,
        Planner planner,
        CircuitBreaker circuitBreaker
    ) {

        this.client = new ParentTaskAssigningClient(client, cfg.getTaskId());
        this.configuration = cfg;
        this.indexResolver = indexResolver;
        this.preAnalyzer = preAnalyzer;
        this.postAnalyzer = postAnalyzer;
        this.analyzer = new Analyzer(new AnalyzerContext(cfg, functionRegistry), verifier);
        this.optimizer = optimizer;
        this.planner = planner;
        this.circuitBreaker = circuitBreaker;
    }

    public Client client() {
        return client;
    }

    public Optimizer optimizer() {
        return optimizer;
    }

    public EqlConfiguration configuration() {
        return configuration;
    }

    public CircuitBreaker circuitBreaker() {
        return circuitBreaker;
    }

    public void accumulateDirectoryMetrics(DirectoryMetrics metrics) {
        DirectoryMetrics.accumulate(directoryMetrics, metrics);
    }

    public DirectoryMetrics directoryMetrics() {
        return directoryMetrics.get();
    }

    public void recordSkippedClusters(SearchResponse.Clusters clusters) {
        for (String clusterAlias : clusters.getClusterAliases()) {
            SearchResponse.Cluster cluster = clusters.getCluster(clusterAlias);
            if (cluster.getStatus() == SearchResponse.Cluster.Status.SKIPPED) {
                // A cluster skipped because all its shards failed already reports them as shard failures of the search.
                List<ShardSearchFailure> failures = new ArrayList<>();
                for (ShardSearchFailure failure : cluster.getFailures()) {
                    if (failure.shard() == null) {
                        failures.add(failure);
                    }
                }
                if (failures.isEmpty() == false || cluster.getFailures().isEmpty()) {
                    skippedClusters.putIfAbsent(clusterAlias, List.copyOf(failures));
                }
            }
        }
    }

    public Map<String, List<ShardSearchFailure>> skippedClusters() {
        return Map.copyOf(skippedClusters);
    }

    public void eql(String eql, ParserParams params, ActionListener<Results> listener) {
        eqlExecutable(
            eql,
            params,
            listener.delegateFailureAndWrap(
                (l, e) -> e.execute(this, map(l, payload -> Results.fromPayload(payload, directoryMetrics(), skippedClusters())))
            )
        );
    }

    public void eqlExecutable(String eql, ParserParams params, ActionListener<PhysicalPlan> listener) {
        try {
            physicalPlan(doParse(eql, params), listener);
        } catch (Exception ex) {
            listener.onFailure(ex);
        }
    }

    public void physicalPlan(LogicalPlan optimized, ActionListener<PhysicalPlan> listener) {
        optimizedPlan(optimized, map(listener, planner::plan));
    }

    public void optimizedPlan(LogicalPlan verified, ActionListener<LogicalPlan> listener) {
        analyzedPlan(verified, map(listener, optimizer::optimize));
    }

    public void analyzedPlan(LogicalPlan parsed, ActionListener<LogicalPlan> listener) {
        if (parsed.analyzed()) {
            listener.onResponse(parsed);
            return;
        }

        preAnalyze(parsed, map(listener, p -> postAnalyze(analyzer.analyze(p))));
    }

    private <T> void preAnalyze(LogicalPlan parsed, ActionListener<LogicalPlan> listener) {
        String indexWildcard = configuration.indexAsWildcard();
        if (configuration.isCancelled()) {
            listener.onFailure(new TaskCancelledException("cancelled"));
            return;
        }
        // If the caller (e.g. the ES|QL EQL source command) already resolved the target pattern's merged field-caps on
        // the coordinator, reuse it instead of issuing a second _field_caps request. Runtime mappings change the mapping
        // the engine must plan against, so a request that defines them always self-resolves — the engine defends itself
        // here rather than relying on the caller to withhold the response.
        FieldCapabilitiesResponse preResolvedFieldCaps = configuration.preResolvedFieldCaps();
        Map<String, Object> runtimeMappings = configuration.runtimeMappings();
        if (preResolvedFieldCaps != null && (runtimeMappings == null || runtimeMappings.isEmpty())) {
            // Build the mapping directly from the coordinator-supplied response via the existing merge handler — no
            // second _field_caps. The instance overload uses this resolver's own type registry, so the reuse path
            // plans against the identical type system as the self-resolution path below.
            ActionListener.completeWith(
                map(listener, r -> preAnalyzer.preAnalyze(parsed, r)),
                () -> indexResolver.mergedMappings(indexWildcard, preResolvedFieldCaps)
            );
            return;
        }
        Set<String> fieldNames = fieldNames(parsed);
        indexResolver.resolveAsMergedMapping(
            indexWildcard,
            fieldNames,
            configuration.indicesOptions(),
            configuration.runtimeMappings(),
            configuration.crossProjectEnabled(),
            configuration.projectRouting(),
            map(listener, r -> preAnalyzer.preAnalyze(parsed, r))
        );
    }

    static Set<String> fieldNames(LogicalPlan parsed) {
        Set<String> fieldNames = new LinkedHashSet<>();
        parsed.forEachExpressionDown(UnresolvedAttribute.class, ua -> {
            fieldNames.add(ua.name());
            if (ua.name().endsWith(WILDCARD) == false) {
                fieldNames.add(ua.name() + ".*");
            }
        });
        return fieldNames.isEmpty() ? IndexResolver.ALL_FIELDS : fieldNames;
    }

    private LogicalPlan postAnalyze(LogicalPlan verified) {
        return postAnalyzer.postAnalyze(verified, configuration);
    }

    private static LogicalPlan doParse(String eql, ParserParams params) {
        return new EqlParser().createStatement(eql, params);
    }
}
