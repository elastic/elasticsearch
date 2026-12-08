/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.querylog;

import org.elasticsearch.Build;
import org.elasticsearch.common.logging.activity.ActivityLogProducer;
import org.elasticsearch.common.logging.activity.QueryLogMessage;
import org.elasticsearch.common.logging.activity.QueryLogging;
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
import java.util.function.BiConsumer;

/**
 * Logs ES|QL queries, and PromQL ones too: a PromQL query runs as an ES|QL query and is logged here, with {@code type} {@code promql}.
 */
public class EsqlLogProducer extends ActivityLogProducer<EsqlCaptureContext> {

    /**
     * The settings the query ran with.
     */
    private static final String SETTINGS = "settings";
    /**
     * The settings each resolved view's body runs with, as {@code {view: {setting: value}}}: what its definition
     * {@code SET}s, and the default for the rest.
     */
    private static final String VIEW_SETTINGS = "view_settings";
    private static final String DATASETS = "datasets";
    private static final String DATA_SOURCES = "data_sources";
    private static final String VIEWS = "views";
    private static final String PROFILE = "profile.";
    /**
     * The bounds of the {@code @timestamp} range the query asks for, through its request filter and the filters in the query itself,
     * with relative bounds resolved against the query's now. Each is absent if the query does not bound that end. Logged as dates rather
     * than as a length so that the length, the age of the data, or whether the range is in the past can all be derived.
     */
    private static final String TIME_RANGE_FILTER = "time_range_filter";

    public static final String SETTINGS_PREFIX = Namespace.ESQL.fieldName(SETTINGS + ".");
    public static final String VIEW_SETTINGS_FIELD = Namespace.ESQL.fieldName(VIEW_SETTINGS);
    public static final String DATASETS_FIELD = Namespace.ESQL.fieldName(DATASETS);
    public static final String DATA_SOURCES_FIELD = Namespace.ESQL.fieldName(DATA_SOURCES);
    public static final String VIEWS_FIELD = Namespace.ESQL.fieldName(VIEWS);
    public static final String PROFILE_PREFIX = Namespace.ESQL.fieldName(PROFILE);
    public static final String TIME_RANGE_FILTER_FROM_FIELD = Namespace.ESQL.fieldName(TIME_RANGE_FILTER + ".from");
    public static final String TIME_RANGE_FILTER_TO_FIELD = Namespace.ESQL.fieldName(TIME_RANGE_FILTER + ".to");

    // Where settings, view_settings and time_range_filter were written before they moved under esql. Still written: readers query them
    // there.
    private static final RootField SHIPPED_SETTINGS = Namespace.ROOT.field(SETTINGS);
    private static final RootField SHIPPED_VIEW_SETTINGS = Namespace.ROOT.field(VIEW_SETTINGS);
    private static final RootField SHIPPED_TIME_RANGE_FILTER = Namespace.ROOT.field(TIME_RANGE_FILTER);

    public EsqlLogProducer() {
        super(Namespace.ESQL);
    }

    @Override
    public Optional<QueryLogMessage> produce(
        EsqlCaptureContext context,
        ActionLoggingFields additionalFields,
        ToXContent.Params formatParams
    ) {
        QueryLogMessage msg = produceCommon(context, additionalFields);
        msg.field(QueryLogging.QUERY, context.getQuery(formatParams)).field(QueryLogging.RESULT_COUNT, context.getResultCount());
        msg.field(QueryLogging.INDICES, context.getIndices());
        msg.field(DATASETS, context.getDatasets());
        msg.field(DATA_SOURCES, context.getDataSources());
        msg.field(VIEWS, context.getViews());
        context.getRequestedTimeRange().ifPresent(range -> {
            if (range.from() != null) {
                String from = DateFieldMapper.DEFAULT_DATE_TIME_FORMATTER.format(range.from());
                msg.field(TIME_RANGE_FILTER + ".from", SHIPPED_TIME_RANGE_FILTER.sub("from"), from);
            }
            if (range.to() != null) {
                String to = DateFieldMapper.DEFAULT_DATE_TIME_FORMATTER.format(range.to());
                msg.field(TIME_RANGE_FILTER + ".to", SHIPPED_TIME_RANGE_FILTER.sub("to"), to);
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
                    String namePrefix = PROFILE + timeSpanMarker.name();
                    msg.field(namePrefix + ".took", timeTook.nanos());
                }
            }
            // Written as the profile writes them: planning CPU always, each split discovery field only when it is not zero.
            msg.field(PROFILE + EsqlQueryProfile.PLANNING_CPU, profile.planningCpuNanos());
            if (profile.splitDiscoveryNanos() > 0) {
                msg.field(PROFILE + EsqlQueryProfile.SPLIT_DISCOVERY, profile.splitDiscoveryNanos());
            }
            if (profile.splitDiscoveryCpuNanos() > 0) {
                msg.field(PROFILE + EsqlQueryProfile.SPLIT_DISCOVERY_CPU, profile.splitDiscoveryCpuNanos());
            }
        });
        context.getResolvedSettings()
            .ifPresent(
                settings -> addSettingsFields(
                    (name, value) -> msg.field(SETTINGS + "." + name, SHIPPED_SETTINGS.sub(name), value),
                    settings,
                    Build.current().isSnapshot()
                )
            );
        var viewSettings = ViewQuerySettings.logValues(context.getViewSettings());
        if (viewSettings.isEmpty() == false) {
            msg.field(VIEW_SETTINGS, SHIPPED_VIEW_SETTINGS, viewSettings);
        }
        context.getFilter(formatParams).ifPresent(filter -> msg.field(QueryLogging.FILTER, filter));

        var namedParams = context.namedParams();
        if (namedParams.isEmpty()) {
            var params = context.params();
            if (params.isEmpty() == false) {
                msg.field(QueryLogging.PARAMS, Map.of(QueryLogging.QUERY_FIELD_PARAM_POSITIONAL, params));
            }
        } else {
            msg.field(QueryLogging.PARAMS, namedParams);
        }

        // Query-level rollup counters from the response root, surfaced unconditionally so the slow
        // log carries the same I/O / row / CPU cost signal that {@code profile=true} would show
        // under the top-level {@code profile.*} keys. Field names mirror the JSON profile so log
        // and profile readers see the same vocabulary.
        context.getRollupCounters().ifPresent(rollup -> {
            msg.field(PROFILE + "documents_found", rollup.documentsFound());
            msg.field(PROFILE + "values_loaded", rollup.valuesLoaded());
            msg.field(PROFILE + "rows_emitted", rollup.rowsEmitted());
            msg.field(PROFILE + "bytes_read", rollup.bytesRead());
            msg.field(PROFILE + "read_nanos", rollup.readNanos());
            msg.field(PROFILE + "read_cpu_nanos", rollup.readCpuNanos());
            msg.field(PROFILE + "cpu_nanos", rollup.cpuNanos());
            msg.field(PROFILE + "driver_nanos", rollup.driverNanos());
            msg.searchLoad(rollup.searchLoad());
        });
        var clusters = context.getClusters();
        var remotes = context.getRemoteClusterAliases(clusters);
        if (remotes.isEmpty() == false) {
            msg.field(QueryLogging.REMOTES, remotes);
            msg.field(QueryLogging.REMOTE_COUNT, remotes.size());
            // Count statuses
            msg.field(QueryLogging.CLUSTERS.sub("total"), clusters.size());
            context.getCountsByStatus(clusters).forEach((status, count) -> msg.field(QueryLogging.CLUSTERS.sub(status), count));
        }
        return Optional.of(msg);
    }

    /**
     * Gives {@code setting} the name and value of each setting the query ran with.
     *
     * @param isSnapshot whether this is a snapshot build: a snapshot-only setting doesn't exist on a release build, so its default
     *                   is not logged there
     */
    static void addSettingsFields(BiConsumer<String, Object> setting, ResolvedSettings settings, boolean isSnapshot) {
        for (QuerySettingDef<?> def : QuerySettings.all()) {
            if (def.snapshotOnly() && isSnapshot == false) {
                continue;
            }
            Object value = def.get(settings);
            if (value != null) {
                setting.accept(def.name(), value.toString());
            }
        }
    }
}
