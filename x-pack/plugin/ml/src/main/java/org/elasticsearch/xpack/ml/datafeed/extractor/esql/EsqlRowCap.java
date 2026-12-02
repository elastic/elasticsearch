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
 * The most rows one ES|QL query returns for a datafeed chunk: the injected limit, lowered by the ES|QL result truncation settings.
 * <p>
 * ES|QL caps every result at {@code esql.query.result_truncation_max_size}, or at
 * {@code esql.query.timeseries_result_truncation_max_size} for time series plans. ML does not parse the query, so it cannot tell which
 * of the two applies and takes the smaller one. For a query that is not a time series this can only make chunks smaller, never lose rows.
 * <p>
 * The settings belong to the ES|QL plugin, so they are read by key from the node settings overlaid by the cluster settings, at every
 * call. A dynamic update applies to the next chunk. A missing or invalid value counts as the injected limit.
 */
public final class EsqlRowCap {

    static final String RESULT_TRUNCATION_MAX_SIZE_KEY = "esql.query.result_truncation_max_size";
    static final String TIMESERIES_RESULT_TRUNCATION_MAX_SIZE_KEY = "esql.query.timeseries_result_truncation_max_size";

    /** Cap for contexts without cluster settings: the injected limit. */
    public static final EsqlRowCap DEFAULT = new EsqlRowCap(() -> Settings.EMPTY, () -> Settings.EMPTY);

    private final Supplier<Settings> nodeSettings;
    private final Supplier<Settings> clusterSettings;

    EsqlRowCap(Supplier<Settings> nodeSettings, Supplier<Settings> clusterSettings) {
        this.nodeSettings = nodeSettings;
        this.clusterSettings = clusterSettings;
    }

    public static EsqlRowCap of(ClusterService clusterService) {
        return new EsqlRowCap(clusterService::getSettings, () -> clusterService.state().metadata().settings());
    }

    public long effective() {
        return Math.min(
            Math.min(EsqlDataExtractor.INJECTED_ROW_LIMIT, read(RESULT_TRUNCATION_MAX_SIZE_KEY)),
            read(TIMESERIES_RESULT_TRUNCATION_MAX_SIZE_KEY)
        );
    }

    private long read(String key) {
        String value = clusterSettings.get().get(key);
        if (value == null) {
            value = nodeSettings.get().get(key);
        }
        if (value == null) {
            return EsqlDataExtractor.INJECTED_ROW_LIMIT;
        }
        try {
            int parsed = Integer.parseInt(value);
            return parsed >= 1 ? parsed : EsqlDataExtractor.INJECTED_ROW_LIMIT;
        } catch (NumberFormatException e) {
            return EsqlDataExtractor.INJECTED_ROW_LIMIT;
        }
    }
}
