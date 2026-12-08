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

import java.util.List;
import java.util.Map;
import java.util.Optional;

public class EsqlLogProducer implements ActivityLogProducer<EsqlCaptureContext> {

    /**
     * ES|QL, and PromQL too: a PromQL query runs as an ES|QL query and is logged by this producer, with {@code type} {@code promql}.
     */
    private static final Namespace NAMESPACE = Namespace.ESQL;

    public static final String SETTINGS_PREFIX = NAMESPACE.field("settings.");
    /**
     * The settings each resolved view's body runs with, as {@code {view: {setting: value}}}: what its definition
     * {@code SET}s, and the default for the rest.
     */
    public static final String VIEW_SETTINGS_FIELD = NAMESPACE.field("view_settings");
    public static final String DATASETS_FIELD = NAMESPACE.field("datasets");
    public static final String DATA_SOURCES_FIELD = NAMESPACE.field("data_sources");
    public static final String VIEWS_FIELD = NAMESPACE.field("views");
    /**
     * The prefix of the profile fields. Only the per-phase names are built from it per query; the fixed ones are below.
     */
    public static final String PROFILE_PREFIX = NAMESPACE.field("profile.");
    static final String PROFILE_PLANNING_CPU_FIELD = NAMESPACE.field("profile." + EsqlQueryProfile.PLANNING_CPU);
    static final String PROFILE_SPLIT_DISCOVERY_FIELD = NAMESPACE.field("profile." + EsqlQueryProfile.SPLIT_DISCOVERY);
    static final String PROFILE_SPLIT_DISCOVERY_CPU_FIELD = NAMESPACE.field("profile." + EsqlQueryProfile.SPLIT_DISCOVERY_CPU);
    static final String PROFILE_DOCUMENTS_FOUND_FIELD = NAMESPACE.field("profile.documents_found");
    static final String PROFILE_VALUES_LOADED_FIELD = NAMESPACE.field("profile.values_loaded");
    static final String PROFILE_ROWS_EMITTED_FIELD = NAMESPACE.field("profile.rows_emitted");
    static final String PROFILE_BYTES_READ_FIELD = NAMESPACE.field("profile.bytes_read");
    static final String PROFILE_READ_NANOS_FIELD = NAMESPACE.field("profile.read_nanos");
    static final String PROFILE_READ_CPU_NANOS_FIELD = NAMESPACE.field("profile.read_cpu_nanos");
    static final String PROFILE_CPU_NANOS_FIELD = NAMESPACE.field("profile.cpu_nanos");
    static final String PROFILE_DRIVER_NANOS_FIELD = NAMESPACE.field("profile.driver_nanos");
    /**
     * The bounds of the {@code @timestamp} range the query asks for, through its request filter and the filters in the query itself,
     * with relative bounds resolved against the query's now. Each is absent if the query does not bound that end. Logged as dates rather
     * than as a length so that the length, the age of the data, or whether the range is in the past can all be derived.
     */
    public static final String TIME_RANGE_FILTER_FROM_FIELD = NAMESPACE.field("time_range_filter.from");
    public static final String TIME_RANGE_FILTER_TO_FIELD = NAMESPACE.field("time_range_filter.to");

    /**
     * One field name per entry of {@link QuerySettings#all()}, in its order, so that logging a setting builds no name.
     */
    private static final String[] SETTINGS_FIELDS = settingsFields(SETTINGS_PREFIX);

    /**
     * The root names these fields were written under before they moved under {@code esql}. Readers query them there, so they are
     * still written.
     */
    static final class Legacy {
        static final String SETTINGS_PREFIX = Namespace.ROOT.field("settings.");
        static final String VIEW_SETTINGS_FIELD = Namespace.ROOT.field("view_settings");
        static final String TIME_RANGE_FILTER_FROM_FIELD = Namespace.ROOT.field("time_range_filter.from");
        static final String TIME_RANGE_FILTER_TO_FIELD = Namespace.ROOT.field("time_range_filter.to");
        private static final String[] SETTINGS_FIELDS = settingsFields(SETTINGS_PREFIX);
    }

    private static String[] settingsFields(String prefix) {
        return QuerySettings.all().stream().map(def -> prefix + def.name()).toArray(String[]::new);
    }

    @Override
    public Namespace namespace() {
        return NAMESPACE;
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
        msg.field(DATASETS_FIELD, context.getDatasets());
        msg.field(DATA_SOURCES_FIELD, context.getDataSources());
        msg.field(VIEWS_FIELD, context.getViews());
        context.getRequestedTimeRange().ifPresent(range -> {
            if (range.from() != null) {
                String from = DateFieldMapper.DEFAULT_DATE_TIME_FORMATTER.format(range.from());
                msg.field(TIME_RANGE_FILTER_FROM_FIELD, from);
                msg.field(Legacy.TIME_RANGE_FILTER_FROM_FIELD, from);
            }
            if (range.to() != null) {
                String to = DateFieldMapper.DEFAULT_DATE_TIME_FORMATTER.format(range.to());
                msg.field(TIME_RANGE_FILTER_TO_FIELD, to);
                msg.field(Legacy.TIME_RANGE_FILTER_TO_FIELD, to);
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
                    msg.field(PROFILE_PREFIX + timeSpanMarker.name() + ".took", timeTook.nanos());
                }
            }
            // Written as the profile writes them: planning CPU always, each split discovery field only when it is not zero.
            msg.field(PROFILE_PLANNING_CPU_FIELD, profile.planningCpuNanos());
            if (profile.splitDiscoveryNanos() > 0) {
                msg.field(PROFILE_SPLIT_DISCOVERY_FIELD, profile.splitDiscoveryNanos());
            }
            if (profile.splitDiscoveryCpuNanos() > 0) {
                msg.field(PROFILE_SPLIT_DISCOVERY_CPU_FIELD, profile.splitDiscoveryCpuNanos());
            }
        });
        context.getResolvedSettings().ifPresent(settings -> addSettingsFields(msg, settings, Build.current().isSnapshot()));
        var viewSettings = ViewQuerySettings.logValues(context.getViewSettings());
        if (viewSettings.isEmpty() == false) {
            msg.field(VIEW_SETTINGS_FIELD, viewSettings);
            msg.field(Legacy.VIEW_SETTINGS_FIELD, viewSettings);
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
            msg.field(PROFILE_DOCUMENTS_FOUND_FIELD, rollup.documentsFound());
            msg.field(PROFILE_VALUES_LOADED_FIELD, rollup.valuesLoaded());
            msg.field(PROFILE_ROWS_EMITTED_FIELD, rollup.rowsEmitted());
            msg.field(PROFILE_BYTES_READ_FIELD, rollup.bytesRead());
            msg.field(PROFILE_READ_NANOS_FIELD, rollup.readNanos());
            msg.field(PROFILE_READ_CPU_NANOS_FIELD, rollup.readCpuNanos());
            msg.field(PROFILE_CPU_NANOS_FIELD, rollup.cpuNanos());
            msg.field(PROFILE_DRIVER_NANOS_FIELD, rollup.driverNanos());
            QueryLogging.addSearchLoad(msg, rollup.searchLoad());
        });
        var clusters = context.getClusters();
        var remotes = context.getRemoteClusterAliases(clusters);
        if (remotes.isEmpty() == false) {
            msg.field(QueryLogging.QUERY_FIELD_REMOTES, remotes);
            msg.field(QueryLogging.QUERY_FIELD_REMOTE_COUNT, remotes.size());
            // Count statuses
            msg.field(QueryLogging.QUERY_FIELD_REMOTE_STATUS_TOTAL, clusters.size());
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
        List<QuerySettingDef<?>> defs = QuerySettings.all();
        for (int i = 0; i < defs.size(); i++) {
            QuerySettingDef<?> def = defs.get(i);
            if (def.snapshotOnly() && isSnapshot == false) {
                continue;
            }
            Object value = def.get(settings);
            if (value != null) {
                String logged = value.toString();
                msg.field(SETTINGS_FIELDS[i], logged);
                msg.field(Legacy.SETTINGS_FIELDS[i], logged);
            }
        }
    }
}
