/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.sql.session;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.client.internal.ParentTaskAssigningClient;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.xpack.ql.analyzer.PreAnalyzer;
import org.elasticsearch.xpack.ql.analyzer.PreAnalyzer.PreAnalysis;
import org.elasticsearch.xpack.ql.analyzer.TableInfo;
import org.elasticsearch.xpack.ql.expression.function.FunctionRegistry;
import org.elasticsearch.xpack.ql.index.IndexResolution;
import org.elasticsearch.xpack.ql.index.IndexResolver;
import org.elasticsearch.xpack.ql.index.MappingException;
import org.elasticsearch.xpack.ql.plan.TableIdentifier;
import org.elasticsearch.xpack.ql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.ql.rule.RuleExecutor;
import org.elasticsearch.xpack.sql.analysis.analyzer.Analyzer;
import org.elasticsearch.xpack.sql.analysis.analyzer.AnalyzerContext;
import org.elasticsearch.xpack.sql.analysis.analyzer.Verifier;
import org.elasticsearch.xpack.sql.execution.PlanExecutor;
import org.elasticsearch.xpack.sql.index.IndexCompatibility;
import org.elasticsearch.xpack.sql.optimizer.Optimizer;
import org.elasticsearch.xpack.sql.parser.SqlParser;
import org.elasticsearch.xpack.sql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.sql.planner.Planner;
import org.elasticsearch.xpack.sql.proto.SqlTypedParamValue;
import org.elasticsearch.xpack.sql.session.Cursor.Page;

import java.util.List;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.elasticsearch.common.Strings.hasText;
import static org.elasticsearch.transport.RemoteClusterAware.buildRemoteIndexName;

public class SqlSession implements Session {

    private final Client client;

    private final FunctionRegistry functionRegistry;
    private final IndexResolver indexResolver;
    private final PreAnalyzer preAnalyzer;
    private final Verifier verifier;
    private final Optimizer optimizer;
    private final Planner planner;
    private final PlanExecutor planExecutor;

    private final SqlConfiguration configuration;

    public SqlSession(
        SqlConfiguration configuration,
        Client client,
        FunctionRegistry functionRegistry,
        IndexResolver indexResolver,
        PreAnalyzer preAnalyzer,
        Verifier verifier,
        Optimizer optimizer,
        Planner planner,
        PlanExecutor planExecutor
    ) {
        this.client = configuration.taskId() != null ? new ParentTaskAssigningClient(client, configuration.taskId()) : client;
        this.functionRegistry = functionRegistry;

        this.indexResolver = indexResolver;
        this.preAnalyzer = preAnalyzer;
        this.optimizer = optimizer;
        this.planner = planner;
        this.verifier = verifier;

        this.configuration = configuration;
        this.planExecutor = planExecutor;
    }

    public FunctionRegistry functionRegistry() {
        return functionRegistry;
    }

    public Client client() {
        return client;
    }

    public Planner planner() {
        return planner;
    }

    public IndexResolver indexResolver() {
        return indexResolver;
    }

    public Optimizer optimizer() {
        return optimizer;
    }

    public Verifier verifier() {
        return verifier;
    }

    public PlanExecutor planExecutor() {
        return planExecutor;
    }

    private LogicalPlan doParse(String sql, List<SqlTypedParamValue> params) {
        return new SqlParser().createStatement(sql, params, configuration.zoneId(), configuration.maxQueryLength());
    }

    public void analyzedPlan(LogicalPlan parsed, boolean verify, ActionListener<LogicalPlan> listener) {
        if (parsed.analyzed()) {
            listener.onResponse(parsed);
            return;
        }

        preAnalyze(parsed, r -> {
            AnalyzerContext context = new AnalyzerContext(
                configuration,
                functionRegistry,
                IndexCompatibility.compatible(r, configuration.version())
            );
            Analyzer analyzer = new Analyzer(context, verifier);
            return analyzer.analyze(parsed, verify);
        }, listener);
    }

    public void debugAnalyzedPlan(LogicalPlan parsed, ActionListener<RuleExecutor<LogicalPlan>.ExecutionInfo> listener) {
        if (parsed.analyzed()) {
            listener.onResponse(null);
            return;
        }

        preAnalyze(parsed, r -> {
            AnalyzerContext context = new AnalyzerContext(configuration, functionRegistry, r);
            Analyzer analyzer = new Analyzer(context, verifier);
            return analyzer.debugAnalyze(parsed);
        }, listener);
    }

    private <T> void preAnalyze(LogicalPlan parsed, Function<IndexResolution, T> action, ActionListener<T> listener) {
        if (configuration.task() != null && configuration.task().isCancelled()) {
            listener.onFailure(new TaskCancelledException("cancelled"));
            return;
        }

        PreAnalysis preAnalysis = preAnalyzer.preAnalyze(parsed);
        // Recorded before the indices are resolved, so that a query that fails to resolve them still reports what it asked for
        recordIndexPattern(preAnalysis.indices);
        // TODO we plan to support joins in the future when possible, but for now we'll just fail early if we see one
        if (preAnalysis.indices.size() > 1) {
            // Note: JOINs are not supported but we detect them when
            listener.onFailure(new MappingException("Queries with multiple indices are not supported"));
        } else if (preAnalysis.indices.size() == 1) {
            TableInfo tableInfo = preAnalysis.indices.get(0);
            String indexPattern = indexPattern(tableInfo.id());

            boolean includeFrozen = configuration.includeFrozen() || tableInfo.isFrozen();
            indexResolver.resolveAsMergedMapping(
                indexPattern,
                IndexResolver.ALL_FIELDS,
                includeFrozen,
                configuration.runtimeMappings(),
                configuration.crossProject(),
                configuration.projectRouting(),
                listener.delegateFailureAndWrap((l, indexResult) -> l.onResponse(action.apply(indexResult)))
            );
        } else {
            try {
                // occurs when dealing with local relations (SELECT 5+2)
                listener.onResponse(action.apply(IndexResolution.invalid("[none specified]")));
            } catch (Exception ex) {
                listener.onFailure(ex);
            }
        }
    }

    /** The index pattern of a table, qualified with its cluster unless that is the local one. */
    private String indexPattern(TableIdentifier table) {
        String cluster = table.cluster();
        cluster = hasText(cluster) ? cluster : configuration.catalog();

        return hasText(cluster) && cluster.equals(configuration.clusterName()) == false
            ? buildRemoteIndexName(cluster, table.index())
            : table.index();
    }

    /**
     * Records the index pattern the query reads from on its task, where query logging picks it up. A valid query reads a single
     * table, so this is that table's pattern; a query over several tables is about to be rejected, and reports all of them.
     */
    private void recordIndexPattern(List<TableInfo> tables) {
        if (configuration.task() == null || tables.isEmpty()) {
            return;
        }
        configuration.task().setIndexPattern(tables.stream().map(table -> indexPattern(table.id())).collect(Collectors.joining(",")));
    }

    public void optimizedPlan(LogicalPlan verified, ActionListener<LogicalPlan> listener) {
        analyzedPlan(verified, true, listener.delegateFailureAndWrap((l, v) -> l.onResponse(optimizer.optimize(v))));
    }

    public void physicalPlan(LogicalPlan optimized, boolean verify, ActionListener<PhysicalPlan> listener) {
        optimizedPlan(optimized, listener.delegateFailureAndWrap((l, o) -> l.onResponse(planner.plan(o, verify))));
    }

    public void sql(String sql, List<SqlTypedParamValue> params, ActionListener<Page> listener) {
        sqlExecutable(sql, params, listener.delegateFailureAndWrap((l, e) -> e.execute(this, l)));
    }

    public void sqlExecutable(String sql, List<SqlTypedParamValue> params, ActionListener<PhysicalPlan> listener) {
        try {
            physicalPlan(doParse(sql, params), true, listener);
        } catch (Exception ex) {
            listener.onFailure(ex);
        }
    }

    public SqlConfiguration configuration() {
        return configuration;
    }
}
