/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.ml.datafeed.extractor.esql;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.xcontent.NamedXContentRegistry;
import org.elasticsearch.xpack.core.esql.action.EsqlQueryRequestBuilder.ExecutionMetadata;
import org.elasticsearch.xpack.core.ml.datafeed.DatafeedConfig;
import org.elasticsearch.xpack.core.ml.job.config.Job;
import org.elasticsearch.xpack.core.ml.utils.Intervals;
import org.elasticsearch.xpack.ml.datafeed.DatafeedTimingStatsReporter;
import org.elasticsearch.xpack.ml.datafeed.extractor.DataExtractor;
import org.elasticsearch.xpack.ml.datafeed.extractor.DataExtractorFactory;
import org.elasticsearch.xpack.ml.notifications.AnomalyDetectionAuditor;

import java.util.List;

/**
 * Creates extractors for an ES|QL datafeed. {@code timeColumn} is the time column as {@code DESCRIBE} reported it when the task
 * started: extractors filter the source on its name and align windows to its bucket interval. {@code extraFilters}, when not null,
 * is added to the request filter of every extractor query, as the DSL extractors add it to the search query. {@code projection} is
 * decided from the same {@code DESCRIBE} and applies to every extractor query of the task.
 */
public record EsqlDataExtractorFactory(
    Client client,
    DatafeedConfig datafeed,
    Job job,
    DatafeedTimingStatsReporter timingStatsReporter,
    TimeColumn timeColumn,
    @Nullable QueryBuilder extraFilters,
    EsqlColumnProjection projection
) implements DataExtractorFactory {

    private static final Logger LOGGER = LogManager.getLogger(EsqlDataExtractorFactory.class);

    /**
     * Runs the master's {@code DESCRIBE} checks again and keeps the time column it reports, for {@link #timeColumn}, and the columns
     * to project to. The remote sources are extracted on the master only. A failure of this {@code DESCRIBE} fails the task.
     */
    public static void create(
        Client client,
        DatafeedConfig datafeed,
        Job job,
        DatafeedTimingStatsReporter timingStatsReporter,
        @Nullable QueryBuilder extraFilters,
        @Nullable AnomalyDetectionAuditor auditor,
        ActionListener<DataExtractorFactory> factoryHandler
    ) {
        create(EsqlQueryRunner.DEFAULT, client, datafeed, job, timingStatsReporter, extraFilters, auditor, factoryHandler);
    }

    static void create(
        EsqlQueryRunner queryRunner,
        Client client,
        DatafeedConfig datafeed,
        Job job,
        DatafeedTimingStatsReporter timingStatsReporter,
        @Nullable QueryBuilder extraFilters,
        @Nullable AnomalyDetectionAuditor auditor,
        ActionListener<DataExtractorFactory> factoryHandler
    ) {
        String timeField = job.getDataDescription().getTimeField();
        String summaryCountField = EsqlDatafeedQueryValidator.requiredSummaryCountField(job);
        List<String> neededColumns = EsqlColumnProjection.neededColumns(job);
        queryRunner.executeAsync(
            client,
            EsqlColumnProjection.describeQuery(datafeed.getEsqlQuery(), neededColumns.size()),
            null,
            datafeed.getHeaders(),
            datafeed.getProjectRouting(),
            EsqlColumnProjection.describeParams(neededColumns),
            ExecutionMetadata.CCS_ONLY,
            factoryHandler.delegateFailureAndWrap((handler, response) -> {
                TimeColumn timeColumn = EsqlDatafeedQueryValidator.checkResponse(
                    response,
                    timeField,
                    summaryCountField,
                    job.getAnalysisConfig().getBucketSpan(),
                    datafeed.getFrequency(),
                    datafeed.getId()
                );
                var describedColumns = EsqlQueryDescription.from(response.response()).columnTypes().keySet();
                List<String> missingColumns = EsqlColumnProjection.missingColumns(neededColumns, describedColumns);
                if (missingColumns.isEmpty() == false) {
                    String message = "ES|QL query output lacks column(s) "
                        + missingColumns
                        + " of the job; extracting without a KEEP projection";
                    LOGGER.info("[{}] {}", datafeed.getId(), message);
                    if (auditor != null) {
                        auditor.warning(job.getId(), message);
                    }
                }
                EsqlColumnProjection projection = EsqlColumnProjection.of(neededColumns, describedColumns, job.getId(), auditor);
                handler.onResponse(
                    new EsqlDataExtractorFactory(client, datafeed, job, timingStatsReporter, timeColumn, extraFilters, projection)
                );
            })
        );
    }

    @Override
    public long timeBucketMillis() {
        return timeColumn.bucketMillis();
    }

    @Override
    public DataExtractor newExtractor(long start, long end) {
        Window window = windowOf(start, end);
        long bucketSpanMs = job.getAnalysisConfig().getBucketSpan().millis();
        TimeValue chunkSpan = datafeed.getChunkingConfig().getTimeSpan();
        long maxSpanMs = chunkSpan != null ? chunkSpan.millis() : 1000 * bucketSpanMs;
        // The rows of one ES|QL time bucket must come from one query. Raw rows may be read in windows down to 1 ms.
        long minWindowMs = timeColumn.bucketMillis() > 0 ? timeColumn.bucketMillis() : 1L;
        return new EsqlWindowedDataExtractor(
            newEsqlExtractor(window.start(), window.end()),
            bucketSpanMs,
            window.multiBucket(),
            maxSpanMs,
            minWindowMs,
            EsqlDataExtractor.INJECTED_ROW_LIMIT
        );
    }

    /** The span an extractor reads and whether it covers several buckets. */
    record Window(long start, long end, boolean multiBucket) {}

    Window windowOf(long start, long end) {
        long gridMs = timeColumn.bucketMillis();
        // Floors start so the bucket containing an unaligned job start is kept (row time = bucket floor). Raw rows keep source
        // timestamps, so they need no grid, and flooring a resume start would re-read posted rows. End rounds down so the
        // still-open bucket at the window edge is never extracted (real-time relies on this).
        long alignedStart = gridMs > 0 ? Intervals.alignToFloor(start, gridMs) : start;
        long alignedEnd = gridMs > 0 ? Intervals.alignToFloor(end, gridMs) : end;
        assert alignedStart <= alignedEnd : "window start [" + alignedStart + "] is after end [" + alignedEnd + "]";
        // A window up to the datafeed frequency is read as one bucket: a realtime cycle spans at most one frequency.
        long frequencyMs = datafeed.getFrequencyOrDefault(job.getAnalysisConfig().getBucketSpan(), NamedXContentRegistry.EMPTY, gridMs)
            .millis();
        return new Window(alignedStart, alignedEnd, alignedEnd - alignedStart > frequencyMs);
    }

    EsqlDataExtractor newEsqlExtractor(long start, long end) {
        EsqlDataExtractorContext ctx = new EsqlDataExtractorContext(
            job.getId(),
            datafeed.getEsqlQuery(),
            timeColumn.name(),
            start,
            end,
            datafeed.getHeaders(),
            EsqlDatafeedQueryValidator.requiredSummaryCountField(job),
            datafeed.getProjectRouting(),
            extraFilters,
            projection
        );
        return new EsqlDataExtractor(client, ctx, timingStatsReporter);
    }
}
