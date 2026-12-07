/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.ml.datafeed.extractor.esql;

import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.settings.Settings;

import java.util.function.Supplier;

/**
 * The most rows ML expects ES|QL to return for one datafeed query: the requested limit, lowered by both ES|QL result truncation
 * settings. ES|QL picks one setting from the query plan, so the lower one is never above the limit ES|QL applies. The settings belong
 * to the ES|QL plugin, so they are read by key at every call, from the cluster settings and then the node settings. A missing or
 * invalid value counts as the default.
 */
public final class EsqlRowLimit {

    static final String RESULT_TRUNCATION_MAX_SIZE_KEY = "esql.query.result_truncation_max_size";
    static final String TIMESERIES_RESULT_TRUNCATION_MAX_SIZE_KEY = "esql.query.timeseries_result_truncation_max_size";
    static final int DEFAULT_RESULT_TRUNCATION_MAX_SIZE = 10_000;
    static final int DEFAULT_TIMESERIES_RESULT_TRUNCATION_MAX_SIZE = 10_000_000;

    /** For contexts without cluster settings: the ES|QL defaults. */
    public static final EsqlRowLimit DEFAULT = new EsqlRowLimit(() -> Settings.EMPTY, () -> Settings.EMPTY);

    private final Supplier<Settings> nodeSettings;
    private final Supplier<Settings> clusterSettings;

    EsqlRowLimit(Supplier<Settings> nodeSettings, Supplier<Settings> clusterSettings) {
        this.nodeSettings = nodeSettings;
        this.clusterSettings = clusterSettings;
    }

    public static EsqlRowLimit of(ClusterService clusterService) {
        return new EsqlRowLimit(clusterService::getSettings, () -> clusterService.state().metadata().settings());
    }

    /**
     * A result with this many rows may be truncated. A lowered setting that does not apply to the query only makes a complete
     * result count as possibly truncated, never the reverse.
     */
    public long effective(long requested) {
        long regular = read(RESULT_TRUNCATION_MAX_SIZE_KEY, DEFAULT_RESULT_TRUNCATION_MAX_SIZE);
        long timeSeries = read(TIMESERIES_RESULT_TRUNCATION_MAX_SIZE_KEY, DEFAULT_TIMESERIES_RESULT_TRUNCATION_MAX_SIZE);
        return Math.min(requested, Math.min(regular, timeSeries));
    }

    private long read(String key, int defaultValue) {
        String value = clusterSettings.get().get(key);
        if (value == null) {
            value = nodeSettings.get().get(key);
        }
        if (value == null) {
            return defaultValue;
        }
        try {
            int parsed = Integer.parseInt(value);
            return parsed >= 1 ? parsed : defaultValue;
        } catch (NumberFormatException e) {
            return defaultValue;
        }
    }
}
