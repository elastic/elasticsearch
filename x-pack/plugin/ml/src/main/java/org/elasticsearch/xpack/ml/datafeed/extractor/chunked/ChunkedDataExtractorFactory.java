/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.ml.datafeed.extractor.chunked;

import org.elasticsearch.core.TimeValue;
import org.elasticsearch.xcontent.NamedXContentRegistry;
import org.elasticsearch.xpack.core.ml.datafeed.DatafeedConfig;
import org.elasticsearch.xpack.core.ml.job.config.Job;
import org.elasticsearch.xpack.core.ml.utils.Intervals;
import org.elasticsearch.xpack.ml.datafeed.extractor.DataExtractor;
import org.elasticsearch.xpack.ml.datafeed.extractor.DataExtractorFactory;

import java.util.Objects;

public class ChunkedDataExtractorFactory implements DataExtractorFactory {

    private static final long MAX_WINDOW_BUCKETS = 1000;

    private final DatafeedConfig datafeedConfig;
    private final Job job;
    private final DataExtractorFactory dataExtractorFactory;
    private final NamedXContentRegistry xContentRegistry;

    public ChunkedDataExtractorFactory(
        DatafeedConfig datafeedConfig,
        Job job,
        NamedXContentRegistry xContentRegistry,
        DataExtractorFactory dataExtractorFactory
    ) {
        this.datafeedConfig = Objects.requireNonNull(datafeedConfig);
        this.job = Objects.requireNonNull(job);
        this.dataExtractorFactory = Objects.requireNonNull(dataExtractorFactory);
        this.xContentRegistry = xContentRegistry;
    }

    public DataExtractorFactory getDelegate() {
        return dataExtractorFactory;
    }

    @Override
    public DataExtractor newExtractor(long start, long end) {
        ChunkedDataExtractorContext.TimeAligner timeAligner = newTimeAligner();
        long alignedStart = alignStart(timeAligner, start);
        // End rounds down so the still-open bucket at the window edge is never extracted (real-time relies on this).
        long alignedEnd = timeAligner.alignToFloor(end);
        boolean hasEsqlQuery = datafeedConfig.getEsqlQuery() != null;
        // DSL ceils start and floors end, so a window inside one histogram bucket inverts and is treated as empty.
        assert hasEsqlQuery == false || alignedStart <= alignedEnd
            : "window start [" + alignedStart + "] is after end [" + alignedEnd + "]";
        if (hasEsqlQuery && dataExtractorFactory.timeBucketMillis() > 0) {
            return newWindowedExtractor(alignedStart, alignedEnd);
        }
        ChunkedDataExtractorContext dataExtractorContext = new ChunkedDataExtractorContext(
            job.getId(),
            datafeedConfig.getScrollSize(),
            alignedStart,
            alignedEnd,
            datafeedConfig.getChunkingConfig().getTimeSpan(),
            timeAligner,
            datafeedConfig.hasAggregations(),
            datafeedConfig.hasAggregations() ? datafeedConfig.getHistogramIntervalMillis(xContentRegistry) : null,
            hasEsqlQuery,
            hasEsqlQuery ? singleChunkSpan() : 0L
        );
        return new ChunkedDataExtractor(dataExtractorFactory, dataExtractorContext);
    }

    /** Aggregated ES|QL reads bucket-aligned windows. A window longer than the frequency (lookback) may span several buckets. */
    private DataExtractor newWindowedExtractor(long start, long end) {
        long bucketSpanMs = job.getAnalysisConfig().getBucketSpan().millis();
        TimeValue timeSpan = datafeedConfig.getChunkingConfig().getTimeSpan();
        long maxSpanMs = timeSpan != null ? timeSpan.millis() : MAX_WINDOW_BUCKETS * bucketSpanMs;
        return dataExtractorFactory.newWindowedExtractor(start, end, bucketSpanMs, end - start > singleChunkSpan(), maxSpanMs);
    }

    /**
     * ES|QL floors start so the bucket containing an unaligned job start is kept (row time = bucket floor). DSL ceils start to skip
     * the partial first histogram bucket. Example: 10:30 start, 1h interval — ES|QL from 10:00, DSL from 11:00.
     */
    private long alignStart(ChunkedDataExtractorContext.TimeAligner timeAligner, long start) {
        return datafeedConfig.getEsqlQuery() != null ? timeAligner.alignToFloor(start) : timeAligner.alignToCeil(start);
    }

    /**
     * ES|QL windows up to the datafeed frequency are extracted in one query without a preceding summary: a realtime cycle spans at
     * most one frequency, so the summary would only cost a second query.
     */
    private long singleChunkSpan() {
        return datafeedConfig.getFrequencyOrDefault(job.getAnalysisConfig().getBucketSpan(), xContentRegistry, timeBucketMillis()).millis();
    }

    @Override
    public long esqlRowLimit() {
        return dataExtractorFactory.esqlRowLimit();
    }

    @Override
    public long timeBucketMillis() {
        return dataExtractorFactory.timeBucketMillis();
    }

    @Override
    public void excludeProject(String projectAlias) {
        dataExtractorFactory.excludeProject(projectAlias);
    }

    @Override
    public void includeProject(String projectAlias) {
        dataExtractorFactory.includeProject(projectAlias);
    }

    private ChunkedDataExtractorContext.TimeAligner newTimeAligner() {
        if (datafeedConfig.hasAggregations()) {
            // When the datafeed uses aggregations and in order to accommodate derivatives,
            // an extra bucket is queried at the beginning of each search. In order to avoid visiting
            // the same bucket twice, we need to search buckets aligned to the histogram interval.
            // This allows us to steer away from partial buckets, and thus avoid the problem of
            // dropping or duplicating data.
            return newIntervalTimeAligner(datafeedConfig.getHistogramIntervalMillis(xContentRegistry));
        }
        long timeBucketMillis = dataExtractorFactory.timeBucketMillis();
        if (timeBucketMillis > 0) {
            // ES|QL stamps rows with the bucket start when DESCRIBE reports a bucket interval for the time column. Raw rows keep source
            // timestamps, so their windows need no grid, and flooring a resume start would re-read posted rows.
            return newIntervalTimeAligner(timeBucketMillis);
        }
        return newIdentityTimeAligner();
    }

    static ChunkedDataExtractorContext.TimeAligner newIdentityTimeAligner() {
        return new ChunkedDataExtractorContext.TimeAligner() {
            @Override
            public long alignToFloor(long value) {
                return value;
            }

            @Override
            public long alignToCeil(long value) {
                return value;
            }
        };
    }

    static ChunkedDataExtractorContext.TimeAligner newIntervalTimeAligner(long interval) {
        return new ChunkedDataExtractorContext.TimeAligner() {
            @Override
            public long alignToFloor(long value) {
                return Intervals.alignToFloor(value, interval);
            }

            @Override
            public long alignToCeil(long value) {
                return Intervals.alignToCeil(value, interval);
            }
        };
    }
}
