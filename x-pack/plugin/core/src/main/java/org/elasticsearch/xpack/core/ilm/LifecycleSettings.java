/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.core.ilm;

import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.scheduler.SchedulerEngine;
import org.elasticsearch.common.scheduler.TimeValueSchedule;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.xpack.core.scheduler.Cron;
import org.elasticsearch.xpack.core.scheduler.CronSchedule;

import java.util.StringTokenizer;

/**
 * Class encapsulating settings related to Index Lifecycle Management X-Pack Plugin
 */
public class LifecycleSettings {
    public static final String LIFECYCLE_POLL_INTERVAL = "indices.lifecycle.poll_interval";
    public static final String LIFECYCLE_NAME = IndexMetadata.LIFECYCLE_NAME;
    public static final String LIFECYCLE_INDEXING_COMPLETE = "index.lifecycle.indexing_complete";
    public static final String LIFECYCLE_HISTORY_INDEX_ENABLED = "indices.lifecycle.history_index_enabled";
    public static final String LIFECYCLE_STEP_MASTER_TIMEOUT = "indices.lifecycle.step.master_timeout";
    public static final String LIFECYCLE_STEP_WAIT_TIME_THRESHOLD = "index.lifecycle.step.wait_time_threshold";
    public static final String LIFECYCLE_ROLLOVER_ONLY_IF_HAS_DOCUMENTS = "indices.lifecycle.rollover.only_if_has_documents";

    public static final String SLM_HISTORY_INDEX_ENABLED = "slm.history_index_enabled";
    public static final String SLM_RETENTION_SCHEDULE = "slm.retention_schedule";
    public static final String SLM_RETENTION_DURATION = "slm.retention_duration";
    public static final String SLM_MINIMUM_INTERVAL = "slm.minimum_interval";
    public static final String SLM_HEALTH_FAILED_SNAPSHOT_WARN_THRESHOLD = "slm.health.failed_snapshot_warn_threshold";

    // This is not a setting configuring ILM per se, but certain ILM actions need to validate the managed index is not
    // already mounted as a searchable snapshot. Those ILM actions will check if the index has this setting name configured.
    public static final String SNAPSHOT_INDEX_NAME = "index.store.snapshot.index_name";

    public static final Setting<TimeValue> LIFECYCLE_POLL_INTERVAL_SETTING = Setting.timeSetting(
        LIFECYCLE_POLL_INTERVAL,
        TimeValue.timeValueMinutes(10),
        TimeValue.timeValueSeconds(1),
        Setting.Property.Dynamic,
        Setting.Property.NodeScope
    );
    public static final Setting<String> LIFECYCLE_NAME_SETTING = Setting.simpleString(
        LIFECYCLE_NAME,
        Setting.Property.Dynamic,
        Setting.Property.IndexScope
    );
    public static final Setting<Boolean> LIFECYCLE_INDEXING_COMPLETE_SETTING = Setting.boolSetting(
        LIFECYCLE_INDEXING_COMPLETE,
        false,
        Setting.Property.Dynamic,
        Setting.Property.IndexScope
    );
    public static final Setting<Boolean> LIFECYCLE_HISTORY_INDEX_ENABLED_SETTING = Setting.boolSetting(
        LIFECYCLE_HISTORY_INDEX_ENABLED,
        true,
        Setting.Property.Dynamic,
        Setting.Property.NodeScope
    );
    public static final Setting<TimeValue> LIFECYCLE_STEP_MASTER_TIMEOUT_SETTING = Setting.positiveTimeSetting(
        LIFECYCLE_STEP_MASTER_TIMEOUT,
        TimeValue.timeValueSeconds(30),
        Setting.Property.Dynamic,
        Setting.Property.NodeScope,
        Setting.Property.DeprecatedWarning
    );
    // This setting configures how much time since step_time should ILM wait for a condition to be met. After the threshold wait time has
    // elapsed ILM will likely stop waiting and go to the next step.
    // Also see {@link org.elasticsearch.xpack.core.ilm.ClusterStateWaitUntilThresholdStep}
    public static final Setting<TimeValue> LIFECYCLE_STEP_WAIT_TIME_THRESHOLD_SETTING = Setting.timeSetting(
        LIFECYCLE_STEP_WAIT_TIME_THRESHOLD,
        TimeValue.timeValueHours(12),
        TimeValue.timeValueHours(1),
        Setting.Property.Dynamic,
        Setting.Property.IndexScope
    );
    public static final Setting<Boolean> LIFECYCLE_ROLLOVER_ONLY_IF_HAS_DOCUMENTS_SETTING = Setting.boolSetting(
        LIFECYCLE_ROLLOVER_ONLY_IF_HAS_DOCUMENTS,
        true,
        Setting.Property.Dynamic,
        Setting.Property.NodeScope,
        Setting.Property.DeprecatedWarning
    );

    public static final Setting<Boolean> SLM_HISTORY_INDEX_ENABLED_SETTING = Setting.boolSetting(
        SLM_HISTORY_INDEX_ENABLED,
        true,
        Setting.Property.Dynamic,
        Setting.Property.NodeScope
    );
    /**
     * Setting for when the SLM retention task runs. Like the {@code schedule} of an SLM policy, the value is either a cron expression
     * or an interval (e.g. {@code 1h}). An interval runs on a fixed grid of times whose offset is derived from the cluster UUID. The
     * schedule therefore does not restart when the master changes, and different clusters run at different times rather than all at the
     * same wall-clock time.
     */
    public static final Setting<String> SLM_RETENTION_SCHEDULE_SETTING = Setting.simpleString(
        SLM_RETENTION_SCHEDULE,
        // Default to 1:30am every day
        "0 30 1 * * ?",
        str -> {
            try {
                if (Strings.hasText(str)) {
                    // Test that the setting is a valid cron expression or interval
                    parseRetentionSchedule(str);
                }
            } catch (Exception e) {
                throw new IllegalArgumentException(
                    "invalid cron expression or interval [" + str + "] for SLM retention schedule [" + SLM_RETENTION_SCHEDULE + "]",
                    e
                );
            }
        },
        Setting.Property.Dynamic,
        Setting.Property.NodeScope
    );

    /**
     * A cron expression has at least this many fields (seconds, minutes, hours, day-of-month, month, day-of-week), and the cron parser
     * rejects anything shorter. An interval has at most two (a number and a unit, e.g. {@code 30 m}), so the field count tells the two
     * apart.
     */
    private static final int MIN_CRON_FIELDS = 6;

    /**
     * Parses a value of {@link #SLM_RETENTION_SCHEDULE_SETTING}: a cron expression if it has at least {@link #MIN_CRON_FIELDS}
     * fields, otherwise an interval such as {@code 1h}, mirroring how the schedule of an SLM policy is interpreted. Whichever it is
     * decided to be, only that parser's error is reported.
     * <p>
     * Fields are counted with {@link Cron#FIELD_SEPARATORS}, exactly as the cron parser splits them. This must stay so: every value
     * that was accepted as a cron expression before intervals were supported (e.g. one with a trailing newline as its last field) has
     * to keep being accepted, because a setting that is already in the cluster state and later fails validation stops a node from
     * applying cluster states.
     *
     * @throws IllegalArgumentException if the value is not a valid cron expression or a positive interval
     */
    public static SchedulerEngine.Schedule parseRetentionSchedule(String schedule) {
        if (new StringTokenizer(schedule, Cron.FIELD_SEPARATORS).countTokens() >= MIN_CRON_FIELDS) {
            return new CronSchedule(schedule);
        }
        return new TimeValueSchedule(TimeValue.parseTimeValue(schedule, SLM_RETENTION_SCHEDULE));
    }

    public static final Setting<TimeValue> SLM_RETENTION_DURATION_SETTING = Setting.timeSetting(
        SLM_RETENTION_DURATION,
        TimeValue.timeValueHours(1),
        TimeValue.timeValueMillis(500),
        Setting.Property.Dynamic,
        Setting.Property.NodeScope
    );
    public static final Setting<TimeValue> SLM_MINIMUM_INTERVAL_SETTING = Setting.positiveTimeSetting(
        SLM_MINIMUM_INTERVAL,
        TimeValue.timeValueMinutes(15),
        Setting.Property.Dynamic,
        Setting.Property.NodeScope
    );
    /**
     * The number of repeated failures allowed since the last successful SLM snapshot before a health warning is surfaced in the
     * health API.
     */
    public static final Setting<Long> SLM_HEALTH_FAILED_SNAPSHOT_WARN_THRESHOLD_SETTING = Setting.longSetting(
        SLM_HEALTH_FAILED_SNAPSHOT_WARN_THRESHOLD,
        5L,
        1L,
        Setting.Property.Dynamic,
        Setting.Property.NodeScope
    );
}
