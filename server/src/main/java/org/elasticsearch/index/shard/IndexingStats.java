/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.shard;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.mapper.FieldMapper;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.ToXContentFragment;
import org.elasticsearch.xcontent.XContentBuilder;

import java.io.IOException;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

public class IndexingStats implements Writeable, ToXContentFragment {

    public static class Stats implements Writeable, ToXContentFragment {

        private static final TransportVersion INDEXING_STATS_INCLUDES_RECENT_WRITE_LOAD = TransportVersion.fromName(
            "indexing_stats_includes_recent_write_load"
        );
        private static final TransportVersion INDEX_STATS_AND_METADATA_INCLUDE_PEAK_WRITE_LOAD = TransportVersion.fromName(
            "index_stats_and_metadata_include_peak_write_load"
        );
        private static final TransportVersion WRITE_LOAD_INCLUDES_BUFFER_WRITES = TransportVersion.fromName(
            "write_load_includes_buffer_writes"
        );
        private static final TransportVersion INDEXING_STATS_INDEX_FAILED_DUE_TO_TOO_MANY_DOCS = TransportVersion.fromName(
            "indexing_stats_index_failed_due_to_too_many_docs"
        );
<<<<<<< HEAD
        private static final TransportVersion INDEXING_STATS_INDEX_FAILED_DUE_TO_IMMENSE_TERM = TransportVersion.fromName(
            "indexing_stats_index_failed_due_to_immense_term"
        );
=======
        // The in-place doc-values update stat ships with the updatable doc-values feature, so it rides that feature's transport version
        // rather than adding its own: a node that sends in-place updates also reports this stat.
        private static final TransportVersion DOC_VALUES_UPDATE = TransportVersion.fromName("doc_values_update");
>>>>>>> 53847fa48b61 (Add updatable doc-values fields (#157749))

        private long indexCount;
        private long indexTimeInMillis;
        private long indexCurrent;
        private long indexFailedCount;
        private long indexFailedDueToVersionConflictCount;
        private long indexFailedDueToTooManyDocsCount;
        private long indexFailedDueToImmenseTermCount;
        private long deleteCount;
        private long deleteTimeInMillis;
        private long deleteCurrent;
        private long noopUpdateCount;
        private long inPlaceDocValuesUpdateCount;
        private long throttleTimeInMillis;
        private boolean isThrottled;
        private long totalIndexingTimeSinceShardStartedInNanos;
        // This is different from totalIndexingTimeSinceShardStartedInNanos, as it also includes the time taken to write indexing buffers
        // to disk on the same thread as the indexing thread. This happens when we are running low on memory and want to push
        // back on indexing, see IndexingMemoryController#writePendingIndexingBuffers()
        private long totalIndexingExecutionTimeSinceShardStartedInNanos;
        private long totalActiveTimeInNanos;
        private double recentIndexingLoad;
        private double peakIndexingLoad;

        Stats() {}

        public Stats(StreamInput in) throws IOException {
            indexCount = in.readVLong();
            indexTimeInMillis = in.readVLong();
            indexCurrent = in.readVLong();
            indexFailedCount = in.readVLong();
            indexFailedDueToVersionConflictCount = in.readVLong();
            deleteCount = in.readVLong();
            deleteTimeInMillis = in.readVLong();
            deleteCurrent = in.readVLong();
            noopUpdateCount = in.readVLong();
            isThrottled = in.readBoolean();
            throttleTimeInMillis = in.readLong();
            totalIndexingTimeSinceShardStartedInNanos = in.readLong();
            totalActiveTimeInNanos = in.readLong();
            if (in.getTransportVersion().supports(INDEXING_STATS_INCLUDES_RECENT_WRITE_LOAD)) {
                recentIndexingLoad = in.readDouble();
            } else {
                // When getting stats from an older version which doesn't have the recent indexing load, better to fall back to the
                // unweighted write load, rather that assuming zero load:
                recentIndexingLoad = totalActiveTimeInNanos > 0
                    ? (double) totalIndexingTimeSinceShardStartedInNanos / totalActiveTimeInNanos
                    : 0;
            }
            if (in.getTransportVersion().supports(INDEX_STATS_AND_METADATA_INCLUDE_PEAK_WRITE_LOAD)) {
                peakIndexingLoad = in.readDouble();
            } else {
                // When getting stats from an older version which doesn't have the recent indexing load, better to fall back to the
                // unweighted write load, rather that assuming zero load:
                peakIndexingLoad = totalActiveTimeInNanos > 0
                    ? (double) totalIndexingTimeSinceShardStartedInNanos / totalActiveTimeInNanos
                    : 0;
            }
            if (in.getTransportVersion().supports(WRITE_LOAD_INCLUDES_BUFFER_WRITES)) {
                totalIndexingExecutionTimeSinceShardStartedInNanos = in.readLong();
            } else {
                // When getting stats from an older version which doesn't have the more accurate indexing execution time,
                // better to fall back to the indexing time, rather that assuming zero load:
                totalIndexingExecutionTimeSinceShardStartedInNanos = totalActiveTimeInNanos > 0
                    ? totalIndexingTimeSinceShardStartedInNanos
                    : 0;
            }
            if (in.getTransportVersion().supports(INDEXING_STATS_INDEX_FAILED_DUE_TO_TOO_MANY_DOCS)) {
                indexFailedDueToTooManyDocsCount = in.readVLong();
            }
<<<<<<< HEAD
            if (in.getTransportVersion().supports(INDEXING_STATS_INDEX_FAILED_DUE_TO_IMMENSE_TERM)) {
                indexFailedDueToImmenseTermCount = in.readVLong();
=======
            if (in.getTransportVersion().supports(DOC_VALUES_UPDATE)) {
                inPlaceDocValuesUpdateCount = in.readVLong();
>>>>>>> 53847fa48b61 (Add updatable doc-values fields (#157749))
            }
        }

        public Stats(
            long indexCount,
            long indexTimeInMillis,
            long indexCurrent,
            long indexFailedCount,
            long indexFailedDueToVersionConflictCount,
            long indexFailedDueToTooManyDocsCount,
            long deleteCount,
            long deleteTimeInMillis,
            long deleteCurrent,
            long noopUpdateCount,
            long inPlaceDocValuesUpdateCount,
            boolean isThrottled,
            long throttleTimeInMillis,
            long totalIndexingTimeSinceShardStartedInNanos,
            long totalIndexingExecutionTimeSinceShardStartedInNanos,
            long totalActiveTimeInNanos,
            double recentIndexingLoad,
            double peakIndexingLoad
        ) {
            this.indexCount = indexCount;
            this.indexTimeInMillis = indexTimeInMillis;
            this.indexCurrent = indexCurrent;
            this.indexFailedCount = indexFailedCount;
            this.indexFailedDueToVersionConflictCount = indexFailedDueToVersionConflictCount;
            this.indexFailedDueToTooManyDocsCount = indexFailedDueToTooManyDocsCount;
            this.deleteCount = deleteCount;
            this.deleteTimeInMillis = deleteTimeInMillis;
            this.deleteCurrent = deleteCurrent;
            this.noopUpdateCount = noopUpdateCount;
            this.inPlaceDocValuesUpdateCount = inPlaceDocValuesUpdateCount;
            this.isThrottled = isThrottled;
            this.throttleTimeInMillis = throttleTimeInMillis;
            // We store the raw unweighted write load values in order to avoid losing precision when we combine the shard stats
            this.totalIndexingTimeSinceShardStartedInNanos = totalIndexingTimeSinceShardStartedInNanos;
            this.totalIndexingExecutionTimeSinceShardStartedInNanos = totalIndexingExecutionTimeSinceShardStartedInNanos;
            this.totalActiveTimeInNanos = totalActiveTimeInNanos;
            // We store the weighted write load as a double because the calculation is inherently floating point
            this.recentIndexingLoad = recentIndexingLoad;
            this.peakIndexingLoad = peakIndexingLoad;
        }

        // Overload without the in-place doc-values update count, which is produced only by the real indexing path; other callers
        // (synthetic test stats, cross-node aggregation) do not set it.
        public Stats(
            long indexCount,
            long indexTimeInMillis,
            long indexCurrent,
            long indexFailedCount,
            long indexFailedDueToVersionConflictCount,
            long indexFailedDueToTooManyDocsCount,
            long deleteCount,
            long deleteTimeInMillis,
            long deleteCurrent,
            long noopUpdateCount,
            boolean isThrottled,
            long throttleTimeInMillis,
            long totalIndexingTimeSinceShardStartedInNanos,
            long totalIndexingExecutionTimeSinceShardStartedInNanos,
            long totalActiveTimeInNanos,
            double recentIndexingLoad,
            double peakIndexingLoad
        ) {
            this(
                indexCount,
                indexTimeInMillis,
                indexCurrent,
                indexFailedCount,
                indexFailedDueToVersionConflictCount,
                indexFailedDueToTooManyDocsCount,
<<<<<<< HEAD
                0,
=======
>>>>>>> 53847fa48b61 (Add updatable doc-values fields (#157749))
                deleteCount,
                deleteTimeInMillis,
                deleteCurrent,
                noopUpdateCount,
<<<<<<< HEAD
=======
                0L,
>>>>>>> 53847fa48b61 (Add updatable doc-values fields (#157749))
                isThrottled,
                throttleTimeInMillis,
                totalIndexingTimeSinceShardStartedInNanos,
                totalIndexingExecutionTimeSinceShardStartedInNanos,
                totalActiveTimeInNanos,
                recentIndexingLoad,
                peakIndexingLoad
            );
<<<<<<< HEAD
        }

        public Stats(
            long indexCount,
            long indexTimeInMillis,
            long indexCurrent,
            long indexFailedCount,
            long indexFailedDueToVersionConflictCount,
            long indexFailedDueToTooManyDocsCount,
            long indexFailedDueToImmenseTermCount,
            long deleteCount,
            long deleteTimeInMillis,
            long deleteCurrent,
            long noopUpdateCount,
            boolean isThrottled,
            long throttleTimeInMillis,
            long totalIndexingTimeSinceShardStartedInNanos,
            long totalIndexingExecutionTimeSinceShardStartedInNanos,
            long totalActiveTimeInNanos,
            double recentIndexingLoad,
            double peakIndexingLoad
        ) {
            this.indexCount = indexCount;
            this.indexTimeInMillis = indexTimeInMillis;
            this.indexCurrent = indexCurrent;
            this.indexFailedCount = indexFailedCount;
            this.indexFailedDueToVersionConflictCount = indexFailedDueToVersionConflictCount;
            this.indexFailedDueToTooManyDocsCount = indexFailedDueToTooManyDocsCount;
            this.indexFailedDueToImmenseTermCount = indexFailedDueToImmenseTermCount;
            this.deleteCount = deleteCount;
            this.deleteTimeInMillis = deleteTimeInMillis;
            this.deleteCurrent = deleteCurrent;
            this.noopUpdateCount = noopUpdateCount;
            this.isThrottled = isThrottled;
            this.throttleTimeInMillis = throttleTimeInMillis;
            // We store the raw unweighted write load values in order to avoid losing precision when we combine the shard stats
            this.totalIndexingTimeSinceShardStartedInNanos = totalIndexingTimeSinceShardStartedInNanos;
            this.totalIndexingExecutionTimeSinceShardStartedInNanos = totalIndexingExecutionTimeSinceShardStartedInNanos;
            this.totalActiveTimeInNanos = totalActiveTimeInNanos;
            // We store the weighted write load as a double because the calculation is inherently floating point
            this.recentIndexingLoad = recentIndexingLoad;
            this.peakIndexingLoad = peakIndexingLoad;
=======
>>>>>>> 53847fa48b61 (Add updatable doc-values fields (#157749))
        }

        public void add(Stats stats) {
            indexCount += stats.indexCount;
            indexTimeInMillis += stats.indexTimeInMillis;
            indexCurrent += stats.indexCurrent;
            indexFailedCount += stats.indexFailedCount;
            indexFailedDueToVersionConflictCount += stats.indexFailedDueToVersionConflictCount;
            indexFailedDueToTooManyDocsCount += stats.indexFailedDueToTooManyDocsCount;
            indexFailedDueToImmenseTermCount += stats.indexFailedDueToImmenseTermCount;

            deleteCount += stats.deleteCount;
            deleteTimeInMillis += stats.deleteTimeInMillis;
            deleteCurrent += stats.deleteCurrent;

            noopUpdateCount += stats.noopUpdateCount;
            inPlaceDocValuesUpdateCount += stats.inPlaceDocValuesUpdateCount;
            throttleTimeInMillis += stats.throttleTimeInMillis;
            if (isThrottled != stats.isThrottled) {
                isThrottled = true; // When combining if one is throttled set result to throttled.
            }
            totalIndexingTimeSinceShardStartedInNanos += stats.totalIndexingTimeSinceShardStartedInNanos;
            // N.B. getWriteLoad() returns the ratio of these sums, which is the average of the ratios weighted by active time:
            totalIndexingExecutionTimeSinceShardStartedInNanos += stats.totalIndexingExecutionTimeSinceShardStartedInNanos;
            totalActiveTimeInNanos += stats.totalActiveTimeInNanos;
            // We want getRecentWriteLoad() and getPeakWriteLoad() for the aggregated stats to also be the average weighted by active time,
            // so we use the updating formula for a weighted mean:
            if (totalActiveTimeInNanos > 0) {
                recentIndexingLoad += (stats.recentIndexingLoad - recentIndexingLoad) * stats.totalActiveTimeInNanos
                    / totalActiveTimeInNanos;
                peakIndexingLoad += (stats.peakIndexingLoad - peakIndexingLoad) * stats.totalActiveTimeInNanos / totalActiveTimeInNanos;
            }
        }

        /**
         * The total number of indexing operations
         */
        public long getIndexCount() {
            return indexCount;
        }

        /**
         * The number of failed indexing operations
         */
        public long getIndexFailedCount() {
            return indexFailedCount;
        }

        /**
         * The number of indexing operations that failed because of a version conflict (a subset of all index failed operations)
         */
        public long getIndexFailedDueToVersionConflictCount() {
            return indexFailedDueToVersionConflictCount;
        }

        /**
         * The number of indexing operations that failed because the shard reached the maximum number of documents
         * (a subset of all index failed operations)
         */
        public long getIndexFailedDueToTooManyDocsCount() {
            return indexFailedDueToTooManyDocsCount;
        }

        /**
         * The number of indexing operations that failed because a term was longer than Lucene's limit
         * (a subset of all index failed operations)
         */
        public long getIndexFailedDueToImmenseTermCount() {
            return indexFailedDueToImmenseTermCount;
        }

        /**
         * The total amount of time spend on executing index operations.
         */
        public TimeValue getIndexTime() {
            return new TimeValue(indexTimeInMillis);
        }

        /**
         * Returns the currently in-flight indexing operations.
         */
        public long getIndexCurrent() {
            return indexCurrent;
        }

        /**
         * Returns the number of delete operation executed
         */
        public long getDeleteCount() {
            return deleteCount;
        }

        /**
         * Returns if the index is under merge throttling control
         */
        public boolean isThrottled() {
            return isThrottled;
        }

        /**
         * Gets the amount of time in a TimeValue that the index has been under merge throttling control
         */
        public TimeValue getThrottleTime() {
            return new TimeValue(throttleTimeInMillis);
        }

        /**
         * The total amount of time spend on executing delete operations.
         */
        public TimeValue getDeleteTime() {
            return new TimeValue(deleteTimeInMillis);
        }

        /**
         * Returns the currently in-flight delete operations
         */
        public long getDeleteCurrent() {
            return deleteCurrent;
        }

        public long getNoopUpdateCount() {
            return noopUpdateCount;
        }

        /**
         * The number of in-place doc-values updates applied (as opposed to updates realized by reindexing the document).
         */
        public long getInPlaceDocValuesUpdateCount() {
            return inPlaceDocValuesUpdateCount;
        }

        /**
         * Returns a measurement of the write load.
         *
         * <p>If this {@link Stats} instance represents a single shard, this is ratio of the sum of the time taken by every index operations
         * since the shard started to the elapsed time since the shard started.
         *
         * <p>If this {@link Stats} instance represents multiple shards, this is the average of that ratio for each shard, weighted by
         * the elapsed time for each shard.
         */
        public double getWriteLoad() {
            return totalActiveTimeInNanos > 0 ? (double) totalIndexingExecutionTimeSinceShardStartedInNanos / totalActiveTimeInNanos : 0;
        }

        /**
         * Returns a measurement of the write load which favours more recent load.
         *
         * <p>If this {@link Stats} instance represents a single shard, this is an Exponentially Weighted Moving Rate based on the time
         * taken by indexing operations in this shard since the shard started.
         *
         * <p>If this {@link Stats} instance represents multiple shards, this is the average of that ratio for each shard, weighted by
         * the elapsed time for each shard.
         */
        public double getRecentWriteLoad() {
            return recentIndexingLoad;
        }

        /**
         * Returns a measurement of the peak write load.
         *
         * <p>If this {@link Stats} instance represents a single shard, this is the highest value that {@link #getRecentWriteLoad()} would
         * return for any of the instances created for this shard since it started (i.e. the highest value seen by any call to
         * {@link InternalIndexingStats#stats}).
         *
         * <p>If this {@link Stats} instance represents multiple shards, this is the average of that value for each shard, weighted by
         * the elapsed time for each shard. (N.B. This is the average of the peak values, <i>not</i> the peak of the average value.)
         */
        public double getPeakWriteLoad() {
            return peakIndexingLoad;
        }

        public long getTotalActiveTimeInMillis() {
            return TimeUnit.NANOSECONDS.toMillis(totalActiveTimeInNanos);
        }

        /**
         * The total amount of time spend on indexing plus writing indexing buffers.
         */
        public long getTotalIndexingExecutionTimeInMillis() {
            return TimeUnit.NANOSECONDS.toMillis(totalIndexingExecutionTimeSinceShardStartedInNanos);
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeVLong(indexCount);
            out.writeVLong(indexTimeInMillis);
            out.writeVLong(indexCurrent);
            out.writeVLong(indexFailedCount);
            out.writeVLong(indexFailedDueToVersionConflictCount);
            out.writeVLong(deleteCount);
            out.writeVLong(deleteTimeInMillis);
            out.writeVLong(deleteCurrent);
            out.writeVLong(noopUpdateCount);
            out.writeBoolean(isThrottled);
            out.writeLong(throttleTimeInMillis);
            out.writeLong(totalIndexingTimeSinceShardStartedInNanos);
            out.writeLong(totalActiveTimeInNanos);
            if (out.getTransportVersion().supports(INDEXING_STATS_INCLUDES_RECENT_WRITE_LOAD)) {
                out.writeDouble(recentIndexingLoad);
            }
            if (out.getTransportVersion().supports(INDEX_STATS_AND_METADATA_INCLUDE_PEAK_WRITE_LOAD)) {
                out.writeDouble(peakIndexingLoad);
            }
            if (out.getTransportVersion().supports(WRITE_LOAD_INCLUDES_BUFFER_WRITES)) {
                out.writeLong(totalIndexingExecutionTimeSinceShardStartedInNanos);
            }
            if (out.getTransportVersion().supports(INDEXING_STATS_INDEX_FAILED_DUE_TO_TOO_MANY_DOCS)) {
                out.writeVLong(indexFailedDueToTooManyDocsCount);
            }
<<<<<<< HEAD
            if (out.getTransportVersion().supports(INDEXING_STATS_INDEX_FAILED_DUE_TO_IMMENSE_TERM)) {
                out.writeVLong(indexFailedDueToImmenseTermCount);
            }
=======
            if (out.getTransportVersion().supports(DOC_VALUES_UPDATE)) {
                out.writeVLong(inPlaceDocValuesUpdateCount);
            }
        }

        /**
         * Whether to render the in-place doc-values update counter in the stats response: while the feature is enabled, so the field
         * ships with it, or whenever a nonzero count was aggregated, so a coordinating node that has the feature disabled still reports
         * counts gathered from feature-enabled shard nodes rather than dropping them. On release builds the feature is off everywhere, so
         * the count is always zero and the field stays absent, leaving the public stats response unchanged. Package-private so the gate can
         * be tested for both flag states without toggling the JVM-wide feature flag.
         */
        static boolean includeInPlaceDocValuesUpdateStat(boolean featureEnabled, long inPlaceDocValuesUpdateCount) {
            return featureEnabled || inPlaceDocValuesUpdateCount > 0;
>>>>>>> 53847fa48b61 (Add updatable doc-values fields (#157749))
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            builder.field(Fields.INDEX_TOTAL, indexCount);
            builder.humanReadableField(Fields.INDEX_TIME_IN_MILLIS, Fields.INDEX_TIME, getIndexTime());
            builder.field(Fields.INDEX_CURRENT, indexCurrent);
            builder.field(Fields.INDEX_FAILED, indexFailedCount);
            builder.field(Fields.INDEX_FAILED_DUE_TO_VERSION_CONFLICT, indexFailedDueToVersionConflictCount);
            builder.field(Fields.INDEX_FAILED_DUE_TO_TOO_MANY_DOCS, indexFailedDueToTooManyDocsCount);
            builder.field(Fields.INDEX_FAILED_DUE_TO_IMMENSE_TERM, indexFailedDueToImmenseTermCount);

            builder.field(Fields.DELETE_TOTAL, deleteCount);
            builder.humanReadableField(Fields.DELETE_TIME_IN_MILLIS, Fields.DELETE_TIME, getDeleteTime());
            builder.field(Fields.DELETE_CURRENT, deleteCurrent);

            builder.field(Fields.NOOP_UPDATE_TOTAL, noopUpdateCount);
            if (includeInPlaceDocValuesUpdateStat(FieldMapper.DOC_VALUES_UPDATABLE_FEATURE_FLAG.isEnabled(), inPlaceDocValuesUpdateCount)) {
                builder.field(Fields.IN_PLACE_DOC_VALUES_UPDATE_TOTAL, inPlaceDocValuesUpdateCount);
            }

            builder.field(Fields.IS_THROTTLED, isThrottled);
            builder.humanReadableField(Fields.THROTTLED_TIME_IN_MILLIS, Fields.THROTTLED_TIME, getThrottleTime());

            builder.field(Fields.WRITE_LOAD, getWriteLoad());
            builder.field(Fields.RECENT_WRITE_LOAD, getRecentWriteLoad());
            builder.field(Fields.PEAK_WRITE_LOAD, getPeakWriteLoad());
            return builder;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            Stats that = (Stats) o;
            return indexCount == that.indexCount
                && indexTimeInMillis == that.indexTimeInMillis
                && indexCurrent == that.indexCurrent
                && indexFailedCount == that.indexFailedCount
                && indexFailedDueToVersionConflictCount == that.indexFailedDueToVersionConflictCount
                && indexFailedDueToTooManyDocsCount == that.indexFailedDueToTooManyDocsCount
                && indexFailedDueToImmenseTermCount == that.indexFailedDueToImmenseTermCount
                && deleteCount == that.deleteCount
                && deleteTimeInMillis == that.deleteTimeInMillis
                && deleteCurrent == that.deleteCurrent
                && noopUpdateCount == that.noopUpdateCount
                && inPlaceDocValuesUpdateCount == that.inPlaceDocValuesUpdateCount
                && isThrottled == that.isThrottled
                && throttleTimeInMillis == that.throttleTimeInMillis
                && totalIndexingTimeSinceShardStartedInNanos == that.totalIndexingTimeSinceShardStartedInNanos
                && totalIndexingExecutionTimeSinceShardStartedInNanos == that.totalIndexingExecutionTimeSinceShardStartedInNanos
                && totalActiveTimeInNanos == that.totalActiveTimeInNanos
                && recentIndexingLoad == that.recentIndexingLoad
                && peakIndexingLoad == that.peakIndexingLoad;
        }

        @Override
        public int hashCode() {
            return Objects.hash(
                indexCount,
                indexTimeInMillis,
                indexCurrent,
                indexFailedCount,
                indexFailedDueToVersionConflictCount,
                indexFailedDueToTooManyDocsCount,
                indexFailedDueToImmenseTermCount,
                deleteCount,
                deleteTimeInMillis,
                deleteCurrent,
                noopUpdateCount,
                inPlaceDocValuesUpdateCount,
                isThrottled,
                throttleTimeInMillis,
                totalIndexingTimeSinceShardStartedInNanos,
                totalIndexingExecutionTimeSinceShardStartedInNanos,
                totalActiveTimeInNanos
            );
        }
    }

    private final Stats totalStats;

    public IndexingStats() {
        totalStats = new Stats();
    }

    public IndexingStats(StreamInput in) throws IOException {
        totalStats = new Stats(in);
    }

    public IndexingStats(Stats totalStats) {
        this.totalStats = totalStats;
    }

    public void add(IndexingStats indexingStats) {
        if (indexingStats == null) {
            return;
        }
        addTotals(indexingStats);
    }

    public void addTotals(IndexingStats indexingStats) {
        if (indexingStats == null) {
            return;
        }
        totalStats.add(indexingStats.totalStats);
    }

    public Stats getTotal() {
        return this.totalStats;
    }

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, ToXContent.Params params) throws IOException {
        builder.startObject(Fields.INDEXING);
        totalStats.toXContent(builder, params);
        builder.endObject();
        return builder;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        IndexingStats that = (IndexingStats) o;
        return Objects.equals(totalStats, that.totalStats);
    }

    @Override
    public int hashCode() {
        return Objects.hash(totalStats);
    }

    static final class Fields {
        static final String INDEXING = "indexing";
        static final String INDEX_TOTAL = "index_total";
        static final String INDEX_TIME = "index_time";
        static final String INDEX_TIME_IN_MILLIS = "index_time_in_millis";
        static final String INDEX_CURRENT = "index_current";
        static final String INDEX_FAILED = "index_failed";
        static final String INDEX_FAILED_DUE_TO_VERSION_CONFLICT = "index_failed_due_to_version_conflict";
        static final String INDEX_FAILED_DUE_TO_TOO_MANY_DOCS = "index_failed_due_to_too_many_docs";
        static final String INDEX_FAILED_DUE_TO_IMMENSE_TERM = "index_failed_due_to_immense_term";
        static final String DELETE_TOTAL = "delete_total";
        static final String DELETE_TIME = "delete_time";
        static final String DELETE_TIME_IN_MILLIS = "delete_time_in_millis";
        static final String DELETE_CURRENT = "delete_current";
        static final String NOOP_UPDATE_TOTAL = "noop_update_total";
        static final String IN_PLACE_DOC_VALUES_UPDATE_TOTAL = "in_place_doc_values_update_total";
        static final String IS_THROTTLED = "is_throttled";
        static final String THROTTLED_TIME_IN_MILLIS = "throttle_time_in_millis";
        static final String THROTTLED_TIME = "throttle_time";
        static final String WRITE_LOAD = "write_load";
        static final String RECENT_WRITE_LOAD = "recent_write_load";
        static final String PEAK_WRITE_LOAD = "peak_write_load";
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        totalStats.writeTo(out);
    }
}
