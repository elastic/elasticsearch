/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.reindex;

import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Setting.Property;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeUnit;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.IndexingPressure;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;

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

    /**
     * Roughly the most bytes a single worker puts into one bulk request. A search page that would build a bigger bulk is split into
     * several bulks, so each stays well within what the coordinating node will admit. A bulk can pass the value by the per-entry
     * overhead, or by however much a script grows a document. The value is capped at half of the coordinating indexing pressure
     * limit, because a bulk is admitted on its real memory use, which is larger than the estimate used here. A single document over
     * the value still goes in a bulk of its own.
     */
    public static final Setting<ByteSizeValue> REINDEX_BULK_MAX_SIZE_SETTING = Setting.byteSizeSetting(
        "cluster.reindex.bulk_max_size",
        ByteSizeValue.of(32, ByteSizeUnit.MB),
        ByteSizeValue.ofBytes(1),
        ByteSizeValue.ofBytes(Long.MAX_VALUE),
        Property.Dynamic,
        Property.NodeScope
    );

    private volatile TimeValue pitKeepAlive;
    private volatile long memoryAccountingThresholdInBytes;
    private final long ceilingInBytes;
    private volatile long bulkBudgetInBytes;

    /**
     * {@link ClusterSettings#initializeAndWatch} keeps the value of the settings updated.
     * The bulk size is a fixed 32mb with no ceiling and no watch, so enrich reindex ({@code TransportEnrichReindexAction}) splits
     * pages at 32mb and ignores {@link #REINDEX_BULK_MAX_SIZE_SETTING}.
     */
    public ReindexSettings() {
        // For nodes that do not load ReindexPlugin, the TransportEnrichReindexAction constructor, and some tests,
        // still inject ReindexSettings for cross-module actions.
        // This uses the static default and skips dynamic updates.
        this.pitKeepAlive = REINDEX_PIT_KEEP_ALIVE_SETTING.get(Settings.EMPTY);
        this.memoryAccountingThresholdInBytes = REINDEX_MEMORY_ACCOUNTING_THRESHOLD_SETTING.get(Settings.EMPTY).getBytes();
        this.ceilingInBytes = Long.MAX_VALUE;
        this.bulkBudgetInBytes = REINDEX_BULK_MAX_SIZE_SETTING.get(Settings.EMPTY).getBytes();
    }

    /**
     * {@link ClusterSettings#initializeAndWatch} keeps the value of the settings updated.
     * The bulk size is a fixed 32mb with no ceiling and no watch, like {@link #ReindexSettings()}.
     */
    public ReindexSettings(ClusterSettings clusterSettings) {
        this.ceilingInBytes = Long.MAX_VALUE;
        this.bulkBudgetInBytes = REINDEX_BULK_MAX_SIZE_SETTING.get(Settings.EMPTY).getBytes();
        clusterSettings.initializeAndWatch(REINDEX_PIT_KEEP_ALIVE_SETTING, this::setPitKeepAlive);
        clusterSettings.initializeAndWatch(REINDEX_MEMORY_ACCOUNTING_THRESHOLD_SETTING, this::setMemoryAccountingThreshold);
    }

    /**
     * Also watches {@link #REINDEX_BULK_MAX_SIZE_SETTING}, capping it at half of the coordinating limit of {@code indexingPressure}.
     */
    public ReindexSettings(ClusterSettings clusterSettings, IndexingPressure indexingPressure) {
        // The ceiling must be set first because initializeAndWatch runs the bulk size consumer straight away.
        this.ceilingInBytes = indexingPressure.coordinatingLimit() / 2;
        clusterSettings.initializeAndWatch(REINDEX_PIT_KEEP_ALIVE_SETTING, this::setPitKeepAlive);
        clusterSettings.initializeAndWatch(REINDEX_MEMORY_ACCOUNTING_THRESHOLD_SETTING, this::setMemoryAccountingThreshold);
        clusterSettings.initializeAndWatch(REINDEX_BULK_MAX_SIZE_SETTING, this::setBulkMaxSize);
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
     * The most bytes a worker puts into one bulk request, which is the configured bulk size capped at the ceiling.
     * This is the only place the setting is read.
     */
    public long bulkBudgetInBytes() {
        return bulkBudgetInBytes;
    }

    private void setBulkMaxSize(ByteSizeValue bulkMaxSize) {
        long configured = bulkMaxSize.getBytes();
        if (configured > ceilingInBytes) {
            logger.debug("[{}] of [{}] bytes is capped at [{}] bytes", REINDEX_BULK_MAX_SIZE_SETTING.getKey(), configured, ceilingInBytes);
        }
        this.bulkBudgetInBytes = Math.min(configured, ceilingInBytes);
    }
}
