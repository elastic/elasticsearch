/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.reindex;

import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.cluster.project.ProjectStateRegistry;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Setting.Property;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeUnit;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.IndexingPressure;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;

import java.util.Objects;
import java.util.function.LongSupplier;

/**
 * Holds reindex-related dynamic cluster settings
 */
public final class ReindexSettings {

    private static final Logger logger = LogManager.getLogger(ReindexSettings.class);

    /**
     * Keep-alive for point-in-time search contexts used during reindexing.
     * When scroll-based search is used, the scroll timeout comes from the search request.
     * If the scroll timeout is set but pit is used, the scroll timeout is ignored in favor of this.
     */
    public static final Setting<TimeValue> REINDEX_PIT_KEEP_ALIVE_SETTING = Setting.timeSetting(
        "cluster.reindex.pit.keep_alive",
        TimeValue.timeValueMinutes(15),
        TimeValue.timeValueMillis(1),
        Property.Dynamic,
        Property.NodeScope
    );

    /**
     * How many bytes must accumulate in a {@code BulkRequest} before reindex / update-by-query / delete-by-query
     * consult the REQUEST circuit breaker for the in-flight reservation. Setting this very high (e.g. {@code 1pb})
     * effectively disables the per-batch breaker check, which acts as a runtime escape hatch if the accounting
     * logic ever misbehaves in production.
     */
    public static final Setting<ByteSizeValue> REINDEX_MEMORY_ACCOUNTING_THRESHOLD_SETTING = Setting.byteSizeSetting(
        "cluster.reindex.memory_accounting_threshold",
        ByteSizeValue.of(1, ByteSizeUnit.MB),
        ByteSizeValue.of(1, ByteSizeUnit.KB),
        ByteSizeValue.ofBytes(Long.MAX_VALUE),
        Property.Dynamic,
        Property.NodeScope
    );

    private static final String REINDEX_BULK_MAX_SIZE_SETTING_KEY = "cluster.reindex.bulk_max_size";

    /**
     * Roughly the most bytes a worker puts into one bulk request. A search page that would build a bigger bulk is split into several, and a
     * single document over the value goes in a bulk of its own. The default of {@code -1} means no splitting. A project value overrides the
     * cluster-wide one, and both are capped at half the coordinating indexing pressure limit.
     */
    public static final Setting<ByteSizeValue> REINDEX_BULK_MAX_SIZE_SETTING = Setting.byteSizeSetting(
        REINDEX_BULK_MAX_SIZE_SETTING_KEY,
        settings -> ByteSizeValue.MINUS_ONE.getStringRep(),
        ReindexSettings::validateBulkMaxSize,
        Property.OperatorDynamic,
        Property.NodeScope,
        Property.ProjectScope
    );

    /**
     * The fixed bulk size for instances that don't read {@link #REINDEX_BULK_MAX_SIZE_SETTING}, which today means enrich reindex.
     */
    static final long FIXED_BULK_MAX_SIZE_IN_BYTES = ByteSizeValue.of(16, ByteSizeUnit.MB).getBytes();

    private static final long NO_SPLITTING = -1L;

    private static void validateBulkMaxSize(ByteSizeValue value) {
        long bytes = value.getBytes();
        if (bytes != NO_SPLITTING && bytes < 1) {
            throw new IllegalArgumentException(
                "["
                    + REINDEX_BULK_MAX_SIZE_SETTING_KEY
                    + "] must be -1 to turn off splitting, or at least 1b, but was ["
                    + value.getStringRep()
                    + "]"
            );
        }
    }

    private volatile TimeValue pitKeepAlive;
    private volatile long memoryAccountingThresholdInBytes;
    private final long ceilingInBytes;
    private volatile long clusterBulkMaxSizeInBytes;
    @Nullable
    private final ClusterService clusterService;
    @Nullable
    private final ProjectResolver projectResolver;

    /**
     * {@link ClusterSettings#initializeAndWatch} keeps the value of the settings updated.
     * The bulk size is the fixed {@link #FIXED_BULK_MAX_SIZE_IN_BYTES} with no ceiling, no watch and no project, so enrich reindex
     * ({@code TransportEnrichReindexAction}) splits pages at that size and ignores {@link #REINDEX_BULK_MAX_SIZE_SETTING}.
     */
    public ReindexSettings() {
        // For nodes that do not load ReindexPlugin, the TransportEnrichReindexAction constructor, and some tests,
        // still inject ReindexSettings for cross-module actions.
        // This uses the static default and skips dynamic updates.
        this.pitKeepAlive = REINDEX_PIT_KEEP_ALIVE_SETTING.get(Settings.EMPTY);
        this.memoryAccountingThresholdInBytes = REINDEX_MEMORY_ACCOUNTING_THRESHOLD_SETTING.get(Settings.EMPTY).getBytes();
        this.ceilingInBytes = Long.MAX_VALUE;
        this.clusterBulkMaxSizeInBytes = FIXED_BULK_MAX_SIZE_IN_BYTES;
        this.clusterService = null;
        this.projectResolver = null;
    }

    /**
     * {@link ClusterSettings#initializeAndWatch} keeps the value of the settings updated.
     * The bulk size is the fixed {@link #FIXED_BULK_MAX_SIZE_IN_BYTES} with no ceiling and no project, like {@link #ReindexSettings()}.
     */
    public ReindexSettings(ClusterSettings clusterSettings) {
        this.ceilingInBytes = Long.MAX_VALUE;
        this.clusterBulkMaxSizeInBytes = FIXED_BULK_MAX_SIZE_IN_BYTES;
        this.clusterService = null;
        this.projectResolver = null;
        clusterSettings.initializeAndWatch(REINDEX_PIT_KEEP_ALIVE_SETTING, this::setPitKeepAlive);
        clusterSettings.initializeAndWatch(REINDEX_MEMORY_ACCOUNTING_THRESHOLD_SETTING, this::setMemoryAccountingThreshold);
    }

    /**
     * Also watches the cluster-wide {@link #REINDEX_BULK_MAX_SIZE_SETTING}. {@link #bulkMaxSizeForCurrentProject()} reads a project
     * value from the cluster state of {@code clusterService} when {@code projectResolver} supports multiple projects, and caps
     * whichever value applies at half of the coordinating limit of {@code indexingPressure}.
     */
    public ReindexSettings(ClusterService clusterService, IndexingPressure indexingPressure, ProjectResolver projectResolver) {
        this.clusterService = Objects.requireNonNull(clusterService, "clusterService");
        this.projectResolver = Objects.requireNonNull(projectResolver, "projectResolver");
        this.ceilingInBytes = indexingPressure.coordinatingLimit() / 2;
        ClusterSettings clusterSettings = clusterService.getClusterSettings();
        clusterSettings.initializeAndWatch(REINDEX_PIT_KEEP_ALIVE_SETTING, this::setPitKeepAlive);
        clusterSettings.initializeAndWatch(REINDEX_MEMORY_ACCOUNTING_THRESHOLD_SETTING, this::setMemoryAccountingThreshold);
        clusterSettings.initializeAndWatch(REINDEX_BULK_MAX_SIZE_SETTING, this::setClusterBulkMaxSize);
    }

    /**
     * Keep-alive for point-in-time contexts during reindex when PIT-based pagination is used.
     */
    public TimeValue pitKeepAlive() {
        return pitKeepAlive;
    }

    private void setPitKeepAlive(TimeValue pitKeepAlive) {
        this.pitKeepAlive = pitKeepAlive;
    }

    /**
     * Byte threshold at which buildBulk consults the REQUEST circuit breaker during a batch.
     */
    public long getMemoryAccountingThresholdInBytes() {
        return memoryAccountingThresholdInBytes;
    }

    private void setMemoryAccountingThreshold(ByteSizeValue memoryAccountingThreshold) {
        this.memoryAccountingThresholdInBytes = memoryAccountingThreshold.getBytes();
    }

    /**
     * Binds the project of the calling thread, so the returned supplier can be read later from a thread that has no project context.
     * Must be called on the thread that carries the request's project. When the project can't be resolved the supplier uses the
     * cluster-wide value. The setting is read on each call so a change reaches a job that is already running.
     */
    public LongSupplier bulkMaxSizeForCurrentProject() {
        final ProjectId projectId = currentProjectId();
        return () -> bulkMaxSizeInBytes(projectId);
    }

    @Nullable
    private ProjectId currentProjectId() {
        if (projectResolver == null || projectResolver.supportsMultipleProjects() == false) {
            return null;
        }
        try {
            return projectResolver.getProjectId();
        } catch (Exception e) {
            logger.debug("could not resolve the project for [{}], using the cluster value", REINDEX_BULK_MAX_SIZE_SETTING.getKey(), e);
            return null;
        }
    }

    private void setClusterBulkMaxSize(ByteSizeValue bulkMaxSize) {
        this.clusterBulkMaxSizeInBytes = bulkMaxSize.getBytes();
    }

    /**
     * The configured size, capped at the ceiling. A project value wins over the cluster-wide one, and a configured {@code -1} gives
     * {@link Long#MAX_VALUE} so that a page is never split and the ceiling doesn't apply.
     */
    private long bulkMaxSizeInBytes(@Nullable ProjectId projectId) {
        long configured = settingValueInBytes(projectId);
        if (configured == NO_SPLITTING) {
            return Long.MAX_VALUE;
        }
        if (configured > ceilingInBytes) {
            logger.debug("[{}] of [{}] bytes is capped at [{}] bytes", REINDEX_BULK_MAX_SIZE_SETTING.getKey(), configured, ceilingInBytes);
            return ceilingInBytes;
        }
        return configured;
    }

    private long settingValueInBytes(@Nullable ProjectId projectId) {
        if (projectId != null) {
            try {
                Settings projectSettings = ProjectStateRegistry.getProjectSettings(projectId, clusterService.state());
                if (projectSettings.hasValue(REINDEX_BULK_MAX_SIZE_SETTING.getKey())) {
                    return REINDEX_BULK_MAX_SIZE_SETTING.get(projectSettings).getBytes();
                }
            } catch (Exception e) {
                logger.debug("could not read [{}] for project [{}]", REINDEX_BULK_MAX_SIZE_SETTING.getKey(), projectId, e);
            }
        }
        return clusterBulkMaxSizeInBytes;
    }
}
