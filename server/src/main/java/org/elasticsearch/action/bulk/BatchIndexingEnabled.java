/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.bulk;

import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.util.FeatureFlag;

import static org.elasticsearch.common.settings.Setting.boolSetting;

/**
 * Tracks whether the batch-indexing code path is active. The underlying cluster setting
 * ({@code indices.batch_indexing}) is dynamic and {@code NodeScope}, so a single instance of this
 * class subscribes to updates via {@link ClusterSettings#initializeAndWatch} and exposes the
 * current value through {@link #isEnabled()}.
 *
 * <p>The cluster setting defaults to the feature-flag state. Producers of batches should check it, so that they can stop
 * building new ones when it is turned off. It does not take batches that were built before it was turned off out of the write
 * path: a bulk that already holds them is still routed, and the shards index their rows one document at a time, see
 * {@link ShardBatchIndexer#canUseBatchIndexing}. Whether {@code _bulk} converts XContent items into a batch is decided per index by
 * {@link org.elasticsearch.index.IndexSettings#BATCH_INDEXING}; producers of pre-built batches (e.g. the OTLP endpoint)
 * decide on their own and may have their own, additional switches.
 *
 * <p>This class is the single source of truth for both the setting and the feature flag gate.
 * Inject it wherever the batch-indexing eligibility check is needed rather than reading the
 * setting directly.
 */
public final class BatchIndexingEnabled {

    public static final FeatureFlag FEATURE_FLAG = new FeatureFlag("batch_indexing");

    /**
     * Makes {@code index.batch_indexing} default to {@code true} for time series indices. Separate from {@link #FEATURE_FLAG} so that
     * batch indexing can be made available in general (and by default for columnar indices) independently of turning it on by default
     * for TSDB. Has no effect unless {@link #FEATURE_FLAG} is enabled as well.
     */
    public static final FeatureFlag TSDB_FEATURE_FLAG = new FeatureFlag("tsdb_batch_indexing");

    public static final Setting<Boolean> BATCH_INDEXING = boolSetting("indices.batch_indexing", FEATURE_FLAG.isEnabled(), value -> {
        if (value && FEATURE_FLAG.isEnabled() == false) {
            throw new IllegalArgumentException(
                "[indices.batch_indexing] can only be enabled when the batch_indexing feature flag is enabled"
            );
        }
    }, Setting.Property.Dynamic, Setting.Property.NodeScope);

    private volatile boolean enabled;

    public BatchIndexingEnabled(ClusterSettings clusterSettings) {
        clusterSettings.initializeAndWatch(BATCH_INDEXING, this::setEnabled);
    }

    private void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    /**
     * Returns {@code true} when both the cluster setting and the feature flag are active.
     * The feature-flag check here is defence-in-depth: a node whose flag is off will never
     * enter the batch path even if the cluster setting was flipped on by a master whose flag
     * is on.
     */
    public boolean isEnabled() {
        return enabled && FEATURE_FLAG.isEnabled();
    }
}
