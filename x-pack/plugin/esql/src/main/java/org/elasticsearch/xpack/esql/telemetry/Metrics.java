/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.telemetry;

import org.elasticsearch.Build;
import org.elasticsearch.common.metrics.CounterMetric;
import org.elasticsearch.common.util.Maps;
import org.elasticsearch.xpack.core.watcher.common.stats.Counters;
import org.elasticsearch.xpack.esql.expression.function.EsqlFunctionRegistry;
import org.elasticsearch.xpack.esql.expression.function.FunctionDefinition;
import org.elasticsearch.xpack.esql.plan.QuerySettingDef;
import org.elasticsearch.xpack.esql.plan.QuerySettings;
import org.elasticsearch.xpack.esql.plan.ResolvedSettings;
import org.elasticsearch.xpack.esql.view.ViewQuerySettings;

import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Set;

/**
 * Class encapsulating the metrics collected for ESQL
 */
public class Metrics {

    private enum OperationType {
        FAILED,
        TOTAL;

        @Override
        public String toString() {
            return this.name().toLowerCase(Locale.ROOT);
        }
    }

    protected static final String QUERIES_PREFIX = "queries.";
    protected static final String REST_ORIGINS_PREFIX = "rest_origins.";
    protected static final String DIRECT_CLIENTS_PREFIX = "direct_clients.";
    protected static final String KIBANA_FEATURES_PREFIX = "kibana_features.";
    protected static final String SOURCE_COMMANDS_PREFIX = "source_commands.";
    protected static final String FEATURES_PREFIX = "features.";
    protected static final String SETTINGS_PREFIX = "settings.";
    protected static final String RESOLVED_SETTINGS_PREFIX = "resolved_settings.";
    protected static final String VIEW_SETTINGS_PREFIX = "view_settings.";
    protected static final String VIEW_RESOLVED_SETTINGS_PREFIX = "view_resolved_settings.";
    protected static final String FUNC_PREFIX = "functions.";
    protected static final String TOOK_PREFIX = "took.";
    protected static final String FILLNULL_PREFIX = "fillnull.";

    // map that holds total/failed counters for each client type (rest, kibana)
    private final Map<QueryMetric, Map<OperationType, CounterMetric>> opsByTypeMetrics;
    private final Map<RestOrigin, Map<OperationType, CounterMetric>> restOriginMetrics;
    private final Map<DirectClient, Map<OperationType, CounterMetric>> directClientMetrics;
    private final Map<KibanaFeature, Map<OperationType, CounterMetric>> kibanaFeatureMetrics;
    private final Map<QuerySourceCommand, Map<OperationType, CounterMetric>> sourceCommandMetrics;
    // map that holds one counter per esql query "feature" (eval, sort, limit, where....)
    private final Map<FeatureMetric, CounterMetric> featuresMetrics;
    // map that holds one counter per FILLNULL usage detail (target form, fill value, cap rejection)
    private final Map<FillNullMetric, CounterMetric> fillNullMetrics;
    // map that holds one counter per esql query setting (unmapped_fields, time_zone, etc.)
    private final Map<String, CounterMetric> settingsMetrics;
    // map that holds one counter per esql query setting's resolved value (e.g. unmapped_fields.nullify, approximation.true)
    private final Map<String, Map<String, CounterMetric>> resolvedSettingsMetrics;
    // the same two maps for the settings view definitions apply to their own bodies, counted apart from the caller's
    private final Map<String, CounterMetric> viewSettingsMetrics;
    private final Map<String, Map<String, CounterMetric>> viewResolvedSettingsMetrics;
    private final Map<String, CounterMetric> functionMetrics;
    private final TookMetrics tookMetrics = new TookMetrics();

    private final EsqlFunctionRegistry functionRegistry;
    private final List<QuerySettingDef<?>> applicableQuerySettings;
    private final List<QuerySettingDef<?>> applicableViewSettings;
    private final Map<Class<?>, String> classToFunctionName;

    /**
     * Creates a Metrics instance for production use.
     * Settings metrics are filtered based on the current build type (snapshot vs release)
     * and deployment mode (serverless vs stateful).
     */
    public Metrics(EsqlFunctionRegistry functionRegistry, boolean isServerless) {
        this(functionRegistry, Build.current().isSnapshot(), isServerless);
    }

    /**
     * Creates a Metrics instance with explicit environment flags.
     * This constructor is primarily for testing purposes.
     *
     * @param functionRegistry the function registry
     * @param isSnapshot whether this is a snapshot build
     * @param isServerless whether cross-project search is enabled (serverless mode)
     */
    public Metrics(EsqlFunctionRegistry functionRegistry, boolean isSnapshot, boolean isServerless) {
        this.functionRegistry = functionRegistry.snapshotRegistry();
        this.classToFunctionName = initClassToFunctionType();
        opsByTypeMetrics = initOperationMetrics(QueryMetric.values());
        restOriginMetrics = initOperationMetrics(RestOrigin.values());
        directClientMetrics = initOperationMetrics(DirectClient.values());
        kibanaFeatureMetrics = initOperationMetrics(KibanaFeature.values());
        sourceCommandMetrics = initOperationMetrics(QuerySourceCommand.values());

        Map<FeatureMetric, CounterMetric> fMap = Maps.newLinkedHashMapWithExpectedSize(FeatureMetric.values().length);
        for (FeatureMetric featureMetric : FeatureMetric.values()) {
            fMap.put(featureMetric, new CounterMetric());
        }
        featuresMetrics = Collections.unmodifiableMap(fMap);

        Map<FillNullMetric, CounterMetric> fnMap = Maps.newLinkedHashMapWithExpectedSize(FillNullMetric.values().length);
        for (FillNullMetric fillNullMetric : FillNullMetric.values()) {
            fnMap.put(fillNullMetric, new CounterMetric());
        }
        fillNullMetrics = Collections.unmodifiableMap(fnMap);

        this.applicableQuerySettings = QuerySettings.applicableIn(isSnapshot, isServerless);
        settingsMetrics = initSettingsMetrics(applicableQuerySettings);
        resolvedSettingsMetrics = initResolvedSettingsMetrics(applicableQuerySettings);

        this.applicableViewSettings = ViewQuerySettings.SETTINGS.stream().filter(applicableQuerySettings::contains).toList();
        viewSettingsMetrics = initSettingsMetrics(applicableViewSettings);
        viewResolvedSettingsMetrics = initResolvedSettingsMetrics(applicableViewSettings);

        functionMetrics = initFunctionMetrics();
    }

    private static <K> Map<K, Map<OperationType, CounterMetric>> initOperationMetrics(K[] keys) {
        Map<K, Map<OperationType, CounterMetric>> map = Maps.newLinkedHashMapWithExpectedSize(keys.length);
        for (K key : keys) {
            Map<OperationType, CounterMetric> metricsMap = Maps.newLinkedHashMapWithExpectedSize(OperationType.values().length);
            for (OperationType type : OperationType.values()) {
                metricsMap.put(type, new CounterMetric());
            }
            map.put(key, Collections.unmodifiableMap(metricsMap));
        }
        return Collections.unmodifiableMap(map);
    }

    private static Map<String, CounterMetric> initSettingsMetrics(List<QuerySettingDef<?>> settings) {
        Map<String, CounterMetric> sMap = Maps.newLinkedHashMapWithExpectedSize(settings.size());
        for (var def : settings) {
            sMap.put(def.name(), new CounterMetric());
        }
        return Collections.unmodifiableMap(sMap);
    }

    private static Map<String, Map<String, CounterMetric>> initResolvedSettingsMetrics(List<QuerySettingDef<?>> settings) {
        Map<String, Map<String, CounterMetric>> rsMap = Maps.newLinkedHashMapWithExpectedSize(settings.size());
        for (var def : settings) {
            Map<String, CounterMetric> valueMap = Maps.newLinkedHashMapWithExpectedSize(def.telemetryLabels().size());
            for (String label : def.telemetryLabels()) {
                valueMap.put(label, new CounterMetric());
            }
            rsMap.put(def.name(), Collections.unmodifiableMap(valueMap));
        }
        return Collections.unmodifiableMap(rsMap);
    }

    private Map<String, CounterMetric> initFunctionMetrics() {
        Map<String, CounterMetric> result = new LinkedHashMap<>();
        for (var entry : classToFunctionName.entrySet()) {
            result.put(entry.getValue(), new CounterMetric());
        }
        return Collections.unmodifiableMap(result);
    }

    private Map<Class<?>, String> initClassToFunctionType() {
        Map<Class<?>, String> tmp = new HashMap<>();
        for (FunctionDefinition func : functionRegistry.listFunctions()) {
            if (tmp.containsKey(func.clazz()) == false) {
                tmp.put(func.clazz(), func.name());
            }
        }
        return Collections.unmodifiableMap(tmp);
    }

    /**
     * Counts a query in both {@code queries.rest.total} and the {@code rest_origins} total of its {@code origin}.
     * This method should be called only once per query.
     */
    public void total(RestOrigin origin) {
        inc(origin, OperationType.TOTAL);
    }

    /**
     * Counts a failed query in both {@code queries.rest.failed} and the {@code rest_origins} failures of its {@code origin}.
     */
    public void failed(RestOrigin origin) {
        inc(origin, OperationType.FAILED);
    }

    private void inc(RestOrigin origin, OperationType op) {
        this.opsByTypeMetrics.get(QueryMetric.REST).get(op).inc();
        this.restOriginMetrics.get(origin).get(op).inc();
    }

    /**
     * Counts a started query under the client that sent it. Queries sent by Kibana are not counted.
     */
    public void incDirectClientTotal(RestOrigin origin, DirectClient client) {
        incDirectClient(origin, client, OperationType.TOTAL);
    }

    /**
     * Counts a failed query under the client that sent it. Queries sent by Kibana are not counted.
     */
    public void incDirectClientFailed(RestOrigin origin, DirectClient client) {
        incDirectClient(origin, client, OperationType.FAILED);
    }

    private void incDirectClient(RestOrigin origin, DirectClient client, OperationType op) {
        if (origin != RestOrigin.KIBANA) {
            directClientMetrics.get(client).get(op).inc();
        }
    }

    /**
     * Counts a started query under the Kibana feature that sent it. Queries that do not come from Kibana are not counted.
     */
    public void incKibanaFeatureTotal(RestOrigin origin, KibanaFeature feature) {
        incKibanaFeature(origin, feature, OperationType.TOTAL);
    }

    /**
     * Counts a failed query under the Kibana feature that sent it. Queries that do not come from Kibana are not counted.
     */
    public void incKibanaFeatureFailed(RestOrigin origin, KibanaFeature feature) {
        incKibanaFeature(origin, feature, OperationType.FAILED);
    }

    private void incKibanaFeature(RestOrigin origin, KibanaFeature feature, OperationType op) {
        if (origin == RestOrigin.KIBANA) {
            kibanaFeatureMetrics.get(feature).get(op).inc();
        }
    }

    /**
     * Counts a succeeded query under the source command it reads.
     */
    public void incSourceCommandSucceeded(QuerySourceCommand sourceCommand) {
        sourceCommandMetrics.get(sourceCommand).get(OperationType.TOTAL).inc();
    }

    /**
     * Counts a failed query under the source command it reads.
     */
    public void incSourceCommandFailed(QuerySourceCommand sourceCommand) {
        sourceCommandMetrics.get(sourceCommand).get(OperationType.TOTAL).inc();
        sourceCommandMetrics.get(sourceCommand).get(OperationType.FAILED).inc();
    }

    public void inc(FeatureMetric metric) {
        this.featuresMetrics.get(metric).inc();
    }

    /**
     * Counts, at most once per query and label, a FILLNULL usage detail: a target form or fill value from a successfully
     * verified query, or a {@link FillNullMetric#REJECTED} for a query the field-count cap turned away.
     */
    public void incFillNull(FillNullMetric metric) {
        this.fillNullMetrics.get(metric).inc();
    }

    public void incSetting(String settingName) {
        CounterMetric counter = this.settingsMetrics.get(settingName);
        if (counter != null) {
            counter.inc();
        }
    }

    public void incResolvedSettings(ResolvedSettings resolvedSettings) {
        for (QuerySettingDef<?> def : applicableQuerySettings) {
            var counters = resolvedSettingsMetrics.get(def.name());
            assert counters != null;
            var counter = counters.get(def.telemetryLabel(resolvedSettings));
            assert counter != null;
            counter.inc();
        }
    }

    /**
     * Counts, once per query, the settings of the views a query resolved, the way {@link #incSetting} and
     * {@link #incResolvedSettings} count the caller's: each setting some view's definition {@code SET}s explicitly, and
     * each value a view body resolved a setting to, whether its definition {@code SET} it or left it at its default.
     * The caller's own counters never include a view's.
     */
    public void incViewSettings(Collection<ViewQuerySettings> views) {
        Set<CounterMetric> counted = new HashSet<>();
        for (ViewQuerySettings view : views) {
            ResolvedSettings resolved = view.asResolvedSettings();
            for (QuerySettingDef<?> def : applicableViewSettings) {
                if (view.supplied().contains(def.name())) {
                    counted.add(viewSettingsMetrics.get(def.name()));
                }
                var counter = viewResolvedSettingsMetrics.get(def.name()).get(def.telemetryLabel(resolved));
                assert counter != null;
                counted.add(counter);
            }
        }
        counted.forEach(CounterMetric::inc);
    }

    public void incFunctionMetric(Class<?> functionType) {
        String functionName = classToFunctionName.get(functionType);
        if (functionName != null) {
            functionMetrics.get(functionName).inc();
        }
    }

    public void recordTook(long tookMillis) {
        tookMetrics.count(tookMillis);
    }

    public Counters stats() {
        Counters counters = new Counters();

        // queries metrics
        for (Entry<QueryMetric, Map<OperationType, CounterMetric>> entry : opsByTypeMetrics.entrySet()) {
            String metricName = entry.getKey().toString();

            for (OperationType type : OperationType.values()) {
                long metricCounter = entry.getValue().get(type).count();
                String operationTypeName = type.toString();

                counters.inc(QUERIES_PREFIX + metricName + "." + operationTypeName, metricCounter);
                counters.inc(QUERIES_PREFIX + "_all." + operationTypeName, metricCounter);
            }
        }

        for (Entry<RestOrigin, Map<OperationType, CounterMetric>> entry : restOriginMetrics.entrySet()) {
            for (OperationType type : OperationType.values()) {
                counters.inc(REST_ORIGINS_PREFIX + entry.getKey() + "." + type, entry.getValue().get(type).count());
            }
        }

        for (Entry<DirectClient, Map<OperationType, CounterMetric>> entry : directClientMetrics.entrySet()) {
            for (OperationType type : OperationType.values()) {
                counters.inc(DIRECT_CLIENTS_PREFIX + entry.getKey() + "." + type, entry.getValue().get(type).count());
            }
        }

        for (Entry<KibanaFeature, Map<OperationType, CounterMetric>> entry : kibanaFeatureMetrics.entrySet()) {
            for (OperationType type : OperationType.values()) {
                counters.inc(KIBANA_FEATURES_PREFIX + entry.getKey() + "." + type, entry.getValue().get(type).count());
            }
        }

        for (Entry<QuerySourceCommand, Map<OperationType, CounterMetric>> entry : sourceCommandMetrics.entrySet()) {
            String sourceCommand = entry.getKey().name().toLowerCase(Locale.ROOT);
            for (OperationType type : OperationType.values()) {
                counters.inc(SOURCE_COMMANDS_PREFIX + sourceCommand + "." + type, entry.getValue().get(type).count());
            }
        }

        // features metrics
        for (Entry<FeatureMetric, CounterMetric> entry : featuresMetrics.entrySet()) {
            counters.inc(FEATURES_PREFIX + entry.getKey().toString(), entry.getValue().count());
        }

        // FILLNULL usage detail
        for (Entry<FillNullMetric, CounterMetric> entry : fillNullMetrics.entrySet()) {
            counters.inc(FILLNULL_PREFIX + entry.getKey().label(), entry.getValue().count());
        }

        settingsCounters(counters, SETTINGS_PREFIX, settingsMetrics);
        resolvedSettingsCounters(counters, RESOLVED_SETTINGS_PREFIX, resolvedSettingsMetrics);
        settingsCounters(counters, VIEW_SETTINGS_PREFIX, viewSettingsMetrics);
        resolvedSettingsCounters(counters, VIEW_RESOLVED_SETTINGS_PREFIX, viewResolvedSettingsMetrics);

        // function metrics
        for (Entry<String, CounterMetric> entry : functionMetrics.entrySet()) {
            counters.inc(FUNC_PREFIX + entry.getKey(), entry.getValue().count());
        }

        tookMetrics.counters(TOOK_PREFIX, counters);

        return counters;
    }

    private static void settingsCounters(Counters counters, String prefix, Map<String, CounterMetric> metrics) {
        for (Entry<String, CounterMetric> entry : metrics.entrySet()) {
            counters.inc(prefix + entry.getKey(), entry.getValue().count());
        }
    }

    private static void resolvedSettingsCounters(Counters counters, String prefix, Map<String, Map<String, CounterMetric>> metrics) {
        for (Entry<String, Map<String, CounterMetric>> setting : metrics.entrySet()) {
            for (Entry<String, CounterMetric> value : setting.getValue().entrySet()) {
                counters.inc(prefix + setting.getKey() + "." + value.getKey(), value.getValue().count());
            }
        }
    }
}
