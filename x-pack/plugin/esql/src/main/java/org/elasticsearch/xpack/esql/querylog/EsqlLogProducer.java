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

    public static final String SETTINGS_PREFIX = Namespace.ESQL.field("settings.");
    /**
     * The settings each resolved view's body runs with, as {@code {view: {setting: value}}}: what its definition
     * {@code SET}s, and the default for the rest.
     */
    public static final String VIEW_SETTINGS_FIELD = Namespace.ESQL.field("view_settings");
    public static final String DATASETS_FIELD = Namespace.ESQL.field("datasets");
    public static final String DATA_SOURCES_FIELD = Namespace.ESQL.field("data_sources");
    public static final String VIEWS_FIELD = Namespace.ESQL.field("views");
    public static final String PROFILE_PREFIX = Namespace.ESQL.field("profile.");
    /**
     * The bounds of the {@code @timestamp} range the query asks for, through its request filter and the filters in the query itself,
     * with relative bounds resolved against the query's now. Each is absent if the query does not bound that end. Logged as dates rather
     * than as a length so that the length, the age of the data, or whether the range is in the past can all be derived.
     */
    public static final String TIME_RANGE_FILTER_FROM_FIELD = Namespace.ESQL.field("time_range_filter.from");
    public static final String TIME_RANGE_FILTER_TO_FIELD = Namespace.ESQL.field("time_range_filter.to");

    /**
     * ES|QL, and PromQL too: a PromQL query runs as an ES|QL query and is logged by this producer, with {@code type} {@code promql}.
     */
    @Override
    public Namespace namespace() {
        return Namespace.ESQL;
    }

    @Override
    public Optional<ESLogMessage> produce(
        EsqlCaptureContext context,
        ActionLoggingFields additionalFields,
        ToXContent.Params formatParams
    ) {
        ESLogMessage msg = produceCommon(context, additionalFields);
        msg.field(QueryLogging.QUERY_FIELD_QUERY, context.getQuery(formatParams))
            .field(QueryLogging.QUERY_FIELD_RESULT_COUNT, context.getResultCount());
        msg.field(QueryLogging.QUERY_FIELD_INDICES, context.getIndices());
        msg.field(namespace().field("datasets"), context.getDatasets());
        msg.field(namespace().field("data_sources"), context.getDataSources());
        msg.field(namespace().field("views"), context.getViews());
        context.getRequestedTimeRange().ifPresent(range -> {
            if (range.from() != null) {
                String from = DateFieldMapper.DEFAULT_DATE_TIME_FORMATTER.format(range.from());
                msg.field(namespace().field("time_range_filter.from"), from);
                // Also at the root, where it was written before it moved under esql: readers query it there.
                msg.field(Namespace.ROOT.field("time_range_filter.from"), from);
            }
            if (range.to() != null) {
                String to = DateFieldMapper.DEFAULT_DATE_TIME_FORMATTER.format(range.to());
                msg.field(namespace().field("time_range_filter.to"), to);
                msg.field(Namespace.ROOT.field("time_range_filter.to"), to);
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
                    String namePrefix = namespace().field("profile." + timeSpanMarker.name());
                    msg.field(namePrefix + ".took", timeTook.nanos());
                }
            }
            // Written as the profile writes them: planning CPU always, each split discovery field only when it is not zero.
            msg.field(namespace().field("profile." + EsqlQueryProfile.PLANNING_CPU), profile.planningCpuNanos());
            if (profile.splitDiscoveryNanos() > 0) {
                msg.field(namespace().field("profile." + EsqlQueryProfile.SPLIT_DISCOVERY), profile.splitDiscoveryNanos());
            }
            if (profile.splitDiscoveryCpuNanos() > 0) {
                msg.field(namespace().field("profile." + EsqlQueryProfile.SPLIT_DISCOVERY_CPU), profile.splitDiscoveryCpuNanos());
            }
        });
        context.getResolvedSettings().ifPresent(settings -> addSettingsFields(msg, settings, Build.current().isSnapshot()));
        var viewSettings = ViewQuerySettings.logValues(context.getViewSettings());
        if (viewSettings.isEmpty() == false) {
            msg.field(namespace().field("view_settings"), viewSettings);
            // Also at the root, where it was written before it moved under esql: readers query it there.
            msg.field(Namespace.ROOT.field("view_settings"), viewSettings);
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
            msg.field(namespace().field("profile.documents_found"), rollup.documentsFound());
            msg.field(namespace().field("profile.values_loaded"), rollup.valuesLoaded());
            msg.field(namespace().field("profile.rows_emitted"), rollup.rowsEmitted());
            msg.field(namespace().field("profile.bytes_read"), rollup.bytesRead());
            msg.field(namespace().field("profile.read_nanos"), rollup.readNanos());
            msg.field(namespace().field("profile.read_cpu_nanos"), rollup.readCpuNanos());
            msg.field(namespace().field("profile.cpu_nanos"), rollup.cpuNanos());
            msg.field(namespace().field("profile.driver_nanos"), rollup.driverNanos());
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
    void addSettingsFields(ESLogMessage msg, ResolvedSettings settings, boolean isSnapshot) {
        for (QuerySettingDef<?> def : QuerySettings.all()) {
            if (def.snapshotOnly() && isSnapshot == false) {
                continue;
            }
            Object value = def.get(settings);
            if (value != null) {
                msg.field(namespace().field("settings." + def.name()), value.toString());
                // Also at the root, where they were written before they moved under esql: readers query them there.
                msg.field(Namespace.ROOT.field("settings." + def.name()), value.toString());
            }
        }
    }
}
