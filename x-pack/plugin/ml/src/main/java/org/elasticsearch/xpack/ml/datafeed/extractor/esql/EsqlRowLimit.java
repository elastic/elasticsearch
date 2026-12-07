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
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * The most rows ES|QL returns for one datafeed query: the requested limit, lowered by the ES|QL result truncation setting that applies
 * to the query. The settings belong to the ES|QL plugin, so they are read by key at every call, from the cluster settings and then the
 * node settings. A missing or invalid value counts as the default.
 */
public final class EsqlRowLimit {

    static final String RESULT_TRUNCATION_MAX_SIZE_KEY = "esql.query.result_truncation_max_size";
    static final String TIMESERIES_RESULT_TRUNCATION_MAX_SIZE_KEY = "esql.query.timeseries_result_truncation_max_size";
    static final int DEFAULT_RESULT_TRUNCATION_MAX_SIZE = 10_000;
    static final int DEFAULT_TIMESERIES_RESULT_TRUNCATION_MAX_SIZE = 10_000_000;

    private static final String SKIPPED = "(?:\\s++|//[^\\n]*+|(?>/\\*.*?\\*/))*+";
    private static final String QUOTED = "\"(?:[^\"\\\\]++|\\\\.)*+\"";
    private static final String TRIPLE_QUOTED = "\"\"\"[^\\r\\n]*?\"\"\"\"?\"?";
    private static final Pattern TIME_SERIES_SOURCE = Pattern.compile(
        SKIPPED + "(?:SET\\b(?:[^;\"]++|" + QUOTED + ")*+;" + SKIPPED + ")*+(?<source>TS|PROMQL)\\b",
        Pattern.CASE_INSENSITIVE | Pattern.DOTALL
    );
    // Comments and strings are matched as whole tokens, so a "| STATS" inside them is not a command.
    private static final Pattern STATS_COMMAND = Pattern.compile(
        "//[^\\n]*+|(?>/\\*.*?\\*/)|" + TRIPLE_QUOTED + "|" + QUOTED + "|(?<stats>\\|" + SKIPPED + "STATS\\b)",
        Pattern.CASE_INSENSITIVE | Pattern.DOTALL
    );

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
     * True when ES|QL caps the query with the time-series setting: the source command is {@code PROMQL}, or it is {@code TS} and the
     * query has a {@code STATS} command. A {@code TS} query without {@code STATS} uses the regular setting.
     */
    public static boolean isTimeSeriesAggregation(String esqlQuery) {
        Matcher source = TIME_SERIES_SOURCE.matcher(esqlQuery);
        if (source.lookingAt() == false) {
            return false;
        }
        if (source.group("source").equalsIgnoreCase("PROMQL")) {
            return true;
        }
        Matcher tokens = STATS_COMMAND.matcher(esqlQuery).region(source.end(), esqlQuery.length());
        while (tokens.find()) {
            if (tokens.group("stats") != null) {
                return true;
            }
        }
        return false;
    }

    public long effective(long requested, boolean timeSeriesAggregation) {
        long cap = timeSeriesAggregation
            ? read(TIMESERIES_RESULT_TRUNCATION_MAX_SIZE_KEY, DEFAULT_TIMESERIES_RESULT_TRUNCATION_MAX_SIZE)
            : read(RESULT_TRUNCATION_MAX_SIZE_KEY, DEFAULT_RESULT_TRUNCATION_MAX_SIZE);
        return Math.min(requested, cap);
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
