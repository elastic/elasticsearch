/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.querylog;

import org.elasticsearch.Build;
import org.elasticsearch.common.logging.ESLogMessage;
import org.elasticsearch.common.logging.activity.ActivityLogProducer;
import org.elasticsearch.common.logging.activity.QueryLogging;
import org.elasticsearch.common.logging.activity.QueryLogging.QueryLanguage;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.ActionLoggingFields;
import org.elasticsearch.index.mapper.DateFieldMapper;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xpack.esql.action.EsqlQueryProfile;
import org.elasticsearch.xpack.esql.action.TimeSpanMarker;
import org.elasticsearch.xpack.esql.plan.QuerySettingDef;
import org.elasticsearch.xpack.esql.plan.QuerySettings;
import org.elasticsearch.xpack.esql.plan.ResolvedSettings;
import org.elasticsearch.xpack.esql.view.ViewQuerySettings;

import java.util.Map;
import java.util.Optional;

public class EsqlLogProducer implements ActivityLogProducer<EsqlCaptureContext> {

    /**
     * The settings the query ran with. Only ES|QL has them, so they belong under {@link QueryLanguage#ESQL}; they predate that rule and
     * stay at the root until they are moved, which changes the query log schema.
     */
    public static final String SETTINGS_PREFIX = QueryLogging.ES_QUERY_FIELDS_PREFIX + "settings.";
    /**
     * The settings each resolved view's body runs with, as {@code {view: {setting: value}}}: what its definition
     * {@code SET}s, and the default for the rest. Only ES|QL has views, so this belongs under {@link QueryLanguage#ESQL}; it predates
     * that rule and stays at the root until it is moved, which changes the query log schema.
     */
    public static final String VIEW_SETTINGS_FIELD = QueryLogging.ES_QUERY_FIELDS_PREFIX + "view_settings";
    public static final String DATASETS_FIELD = QueryLanguage.ESQL.field("datasets");
    public static final String DATA_SOURCES_FIELD = QueryLanguage.ESQL.field("data_sources");
    public static final String VIEWS_FIELD = QueryLanguage.ESQL.field("views");
    public static final String PROFILE_PREFIX = QueryLanguage.ESQL.field("profile.");
    /**
     * The bounds of the {@code @timestamp} range the query asks for, through its request filter and the filters in the query itself,
     * with relative bounds resolved against the query's now. Each is absent if the query does not bound that end. Logged as dates rather
     * than as a length so that the length, the age of the data, or whether the range is in the past can all be derived. Only ES|QL
     * writes them, so they belong under {@link QueryLanguage#ESQL}; they predate that rule and stay at the root until they are moved,
     * which changes the query log schema.
     */
    public static final String TIME_RANGE_FILTER_FROM_FIELD = QueryLogging.ES_QUERY_FIELDS_PREFIX + "time_range_filter.from";
    public static final String TIME_RANGE_FILTER_TO_FIELD = QueryLogging.ES_QUERY_FIELDS_PREFIX + "time_range_filter.to";

    @Override
    public Optional<ESLogMessage> produce(
        EsqlCaptureContext context,
        ActionLoggingFields additionalFields,
        ToXContent.Params formatParams
    ) {
        ESLogMessage msg = produceCommon(context, QueryLogging.ES_QUERY_FIELDS_PREFIX, additionalFields);
        msg.field(QueryLogging.QUERY_FIELD_QUERY, context.getQuery(formatParams))
            .field(QueryLogging.QUERY_FIELD_RESULT_COUNT, context.getResultCount());
        msg.field(QueryLogging.QUERY_FIELD_INDICES, context.getIndices());
        msg.field(DATASETS_FIELD, context.getDatasets());
        msg.field(DATA_SOURCES_FIELD, context.getDataSources());
        msg.field(VIEWS_FIELD, context.getViews());
        context.getRequestedTimeRange().ifPresent(range -> {
            if (range.from() != null) {
                msg.field(TIME_RANGE_FILTER_FROM_FIELD, DateFieldMapper.DEFAULT_DATE_TIME_FORMATTER.format(range.from()));
            }
            if (range.to() != null) {
                msg.field(TIME_RANGE_FILTER_TO_FIELD, DateFieldMapper.DEFAULT_DATE_TIME_FORMATTER.format(range.to()));
            }
        });
        context.getQueryProfile().ifPresent(profile -> {
            for (TimeSpanMarker timeSpanMarker : profile.timeSpanMarkers()) {
                TimeValue timeTook = timeSpanMarker.timeTook();
                // A failure leaves the phase it failed in running: it is logged with the time it ran until now, without stopping it.
                if (timeTook == null && context.isSuccess() == false && timeSpanMarker.wasStarted()) {
                    timeTook = timeSpanMarker.timeSinceStarted();
                }
                if (timeTook != null) {
                    String namePrefix = PROFILE_PREFIX + timeSpanMarker.name();
                    msg.field(namePrefix + ".took", timeTook.nanos());
                }
            }
            // Written as the profile writes them: planning CPU always, each split discovery field only when it is not zero.
            msg.field(PROFILE_PREFIX + EsqlQueryProfile.PLANNING_CPU, profile.planningCpuNanos());
            if (profile.splitDiscoveryNanos() > 0) {
                msg.field(PROFILE_PREFIX + EsqlQueryProfile.SPLIT_DISCOVERY, profile.splitDiscoveryNanos());
            }
            if (profile.splitDiscoveryCpuNanos() > 0) {
                msg.field(PROFILE_PREFIX + EsqlQueryProfile.SPLIT_DISCOVERY_CPU, profile.splitDiscoveryCpuNanos());
            }
        });
        context.getResolvedSettings().ifPresent(settings -> addSettingsFields(msg, settings, Build.current().isSnapshot()));
        var viewSettings = ViewQuerySettings.logValues(context.getViewSettings());
        if (viewSettings.isEmpty() == false) {
            msg.field(VIEW_SETTINGS_FIELD, viewSettings);
        }
        context.getFilter(formatParams).ifPresent(filter -> msg.field(QueryLogging.QUERY_FIELD_FILTER, filter));

        var namedParams = context.namedParams();
        if (namedParams.isEmpty()) {
            var params = context.params();
            if (params.isEmpty() == false) {
                msg.field(QueryLogging.QUERY_FIELD_PARAMS, Map.of(QueryLogging.QUERY_FIELD_PARAM_POSITIONAL, params));
            }
        } else {
            msg.field(QueryLogging.QUERY_FIELD_PARAMS, namedParams);
        }

        // Query-level rollup counters from the response root, surfaced unconditionally so the slow
        // log carries the same I/O / row / CPU cost signal that {@code profile=true} would show
        // under the top-level {@code profile.*} keys. Field names mirror the JSON profile so log
        // and profile readers see the same vocabulary.
        context.getRollupCounters().ifPresent(rollup -> {
            msg.field(PROFILE_PREFIX + "documents_found", rollup.documentsFound());
            msg.field(PROFILE_PREFIX + "values_loaded", rollup.valuesLoaded());
            msg.field(PROFILE_PREFIX + "rows_emitted", rollup.rowsEmitted());
            msg.field(PROFILE_PREFIX + "bytes_read", rollup.bytesRead());
            msg.field(PROFILE_PREFIX + "read_nanos", rollup.readNanos());
            msg.field(PROFILE_PREFIX + "read_cpu_nanos", rollup.readCpuNanos());
            msg.field(PROFILE_PREFIX + "cpu_nanos", rollup.cpuNanos());
            msg.field(PROFILE_PREFIX + "driver_nanos", rollup.driverNanos());
            QueryLogging.addSearchLoad(msg, rollup.searchLoad());
        });
        var clusters = context.getClusters();
        var remotes = context.getRemoteClusterAliases(clusters);
        if (remotes.isEmpty() == false) {
            msg.field(QueryLogging.QUERY_FIELD_REMOTES, remotes);
            msg.field(QueryLogging.QUERY_FIELD_REMOTE_COUNT, remotes.size());
            // Count statuses
            msg.field(QueryLogging.QUERY_FIELD_REMOTE_STATUS + "total", clusters.size());
            context.getCountsByStatus(clusters)
                .forEach((status, count) -> msg.field(QueryLogging.QUERY_FIELD_REMOTE_STATUS + status, count));
        }
        return Optional.of(msg);
    }

    /**
     * @param isSnapshot whether this is a snapshot build: a snapshot-only setting doesn't exist on a release build, so its default
     *                   is not logged there
     */
    static void addSettingsFields(ESLogMessage msg, ResolvedSettings settings, boolean isSnapshot) {
        for (QuerySettingDef<?> def : QuerySettings.all()) {
            if (def.snapshotOnly() && isSnapshot == false) {
                continue;
            }
            Object value = def.get(settings);
            if (value != null) {
                msg.field(SETTINGS_PREFIX + def.name(), value.toString());
            }
        }
    }
}
