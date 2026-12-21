/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.planner;

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.datasources.AsyncExternalSourceOperatorFactory;
import org.elasticsearch.xpack.esql.datasources.FileSplit;
import org.elasticsearch.xpack.esql.datasources.ListingContinuation;
import org.elasticsearch.xpack.esql.datasources.PartitionMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSplit;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.ListingResume;
import org.elasticsearch.xpack.esql.datasources.spi.SimpleSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SourceOperatorContext;
import org.elasticsearch.xpack.esql.datasources.spi.SplitDiscoveryContext;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.plan.logical.local.EmptyLocalSupplier;
import org.elasticsearch.xpack.esql.plan.physical.ExternalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.FilterExec;
import org.elasticsearch.xpack.esql.plan.physical.LimitExec;
import org.elasticsearch.xpack.esql.plan.physical.LocalSourceExec;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.lessThan;

/**
 * Unit tests for {@link ExternalReadEstimate}.
 */
public class ExternalReadEstimateTests extends ESTestCase {

    public void testNoExternalSourceReturnsZero() {
        LocalSourceExec local = new LocalSourceExec(Source.EMPTY, List.of(attr()), EmptyLocalSupplier.EMPTY);
        assertThat(ExternalReadEstimate.of(local, pragmas(4), Settings.EMPTY, false), equalTo(0L));
    }

    public void testSplitCountAndConcurrencyScaleEstimate() {
        ExternalSourceExec oneSplit = source(splits(1));
        ExternalSourceExec manySplits = source(splits(8));

        long singleEstimate = ExternalReadEstimate.of(oneSplit, pragmas(4), Settings.EMPTY, false);
        long manyLowConcurrency = ExternalReadEstimate.of(manySplits, pragmas(2), Settings.EMPTY, false);
        long manyHighConcurrency = ExternalReadEstimate.of(manySplits, pragmas(4), Settings.EMPTY, false);

        // Even a single split can be subdivided across the per-reader open-segment window.
        long expectedSingle = 10L * LocalExecutionPlanner.EXTERNAL_SOURCE_PAGE_BYTES_BUDGET
            + (long) SourceOperatorContext.DEFAULT_MAX_CONCURRENT_OPEN_SEGMENTS * ExternalReadEstimate.FOOTER_ALLOWANCE_BYTES;
        assertThat(singleEstimate, equalTo(expectedSingle));
        assertThat(manyLowConcurrency, greaterThan(singleEstimate));
        assertThat(manyHighConcurrency, greaterThan(manyLowConcurrency));

        long expectedManyHigh = 4L * 10L * LocalExecutionPlanner.EXTERNAL_SOURCE_PAGE_BYTES_BUDGET + 4L
            * SourceOperatorContext.DEFAULT_MAX_CONCURRENT_OPEN_SEGMENTS * ExternalReadEstimate.FOOTER_ALLOWANCE_BYTES;
        assertThat(manyHighConcurrency, equalTo(expectedManyHigh));
    }

    public void testPushedLimitSkipsParallelWindowAndObservedLimitCapsSegmentWindow() {
        List<ExternalSplit> twentySplits = splits(20);
        ExternalSourceExec fullScan = source(twentySplits);
        ExternalSourceExec pushedLimit = fullScan.withPushedLimit(100);
        ExternalSourceExec pushedFilterLimit = fullScan.withPushedFilter(Literal.TRUE).withPushedLimit(100);
        LimitExec observedLimitOverFilter = new LimitExec(
            Source.EMPTY,
            new FilterExec(Source.EMPTY, fullScan, Literal.TRUE),
            new Literal(Source.EMPTY, 100, DataType.INTEGER),
            null
        );

        QueryPragmas p = pragmas(4);
        long fullEstimate = ExternalReadEstimate.of(fullScan, p, Settings.EMPTY, false);
        long limitEstimate = ExternalReadEstimate.of(pushedLimit, p, Settings.EMPTY, false);
        long pushedFilterLimitEstimate = ExternalReadEstimate.of(pushedFilterLimit, p, Settings.EMPTY, false);
        long observedLimitEstimate = ExternalReadEstimate.of(observedLimitOverFilter, p, Settings.EMPTY, false);

        assertThat(limitEstimate, lessThan(fullEstimate));
        // Pushed limit 100 reduces drivers to 1, buffer pages to 2, and skips parallel parsing (1 open segment).
        assertThat(
            limitEstimate,
            equalTo(2L * LocalExecutionPlanner.EXTERNAL_SOURCE_PAGE_BYTES_BUDGET + ExternalReadEstimate.FOOTER_ALLOWANCE_BYTES)
        );
        // Pushed filter + pushed LIMIT keeps 4 drivers and 10 buffer pages each, and still skips parallel parsing (4 * 1 open segments).
        assertThat(
            pushedFilterLimitEstimate,
            equalTo(4L * 10L * LocalExecutionPlanner.EXTERNAL_SOURCE_PAGE_BYTES_BUDGET + 4L * ExternalReadEstimate.FOOTER_ALLOWANCE_BYTES)
        );
        // Observed downstream LIMIT without pushdown (unpushed WHERE | LIMIT) uses FILTERED_LIMIT_SEGMENT_WINDOW per driver.
        long expectedObservedLimit = 4L * 10L * LocalExecutionPlanner.EXTERNAL_SOURCE_PAGE_BYTES_BUDGET + 4L
            * AsyncExternalSourceOperatorFactory.FILTERED_LIMIT_SEGMENT_WINDOW * ExternalReadEstimate.FOOTER_ALLOWANCE_BYTES;
        assertThat(observedLimitEstimate, equalTo(expectedObservedLimit));
        assertThat(observedLimitEstimate, lessThan(fullEstimate));
    }

    public void testPagedReducingScanWithZeroSplitsUsesTaskConcurrencyAndWindow() {
        SplitDiscoveryContext seed = new SplitDiscoveryContext(
            new SimpleSourceMetadata(List.of(), "parquet", "file:///test*.parquet"),
            FileList.EMPTY,
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of()
        ).withPagedListing(true);
        ExternalSourceExec pagedReducing = source(List.of()).withListingContinuation(
            new ListingContinuation(seed, new ListingResume("tok-1", 0, 0)).withReducing(true)
        );
        long estimate = ExternalReadEstimate.of(pagedReducing, pragmas(3), Settings.EMPTY, false);
        // 3 drivers, 10 buffer pages each, and refill feeds all 3 drivers up to the per-reader segment window.
        assertThat(
            estimate,
            equalTo(
                3L * 10L * LocalExecutionPlanner.EXTERNAL_SOURCE_PAGE_BYTES_BUDGET + 3L
                    * SourceOperatorContext.DEFAULT_MAX_CONCURRENT_OPEN_SEGMENTS * ExternalReadEstimate.FOOTER_ALLOWANCE_BYTES
            )
        );
        // Remote dynamic pull starts taskConcurrency drivers even with zero initial splits and no continuation.
        ExternalSourceExec dynamicWorker = source(List.of());
        assertThat(ExternalReadEstimate.of(dynamicWorker, pragmas(3), Settings.EMPTY, true), equalTo(estimate));
    }

    public void testEstimateCappedAtMaxEstimateBytes() {
        int manyDrivers = 64;
        int manySplits = manyDrivers * SourceOperatorContext.DEFAULT_MAX_CONCURRENT_OPEN_SEGMENTS * 2;
        ExternalSourceExec huge = source(splits(manySplits));
        assertThat(
            ExternalReadEstimate.of(huge, pragmas(manyDrivers), Settings.EMPTY, false),
            equalTo(ExternalReadEstimate.MAX_ESTIMATE_BYTES)
        );
    }

    public void testNonDefaultMaxConcurrentOpenSegmentsPragmaScalesFooterWindow() {
        List<ExternalSplit> twelveSplits = splits(12);
        ExternalSourceExec fullScan = source(twelveSplits);
        LimitExec observedFilteredLimit = new LimitExec(
            Source.EMPTY,
            new FilterExec(Source.EMPTY, fullScan, Literal.TRUE),
            new Literal(Source.EMPTY, 100, DataType.INTEGER),
            null
        );

        QueryPragmas lowCap = pragmas(2, 1);
        QueryPragmas highCap = pragmas(2, 6);
        long fullBufferBytes = 2L * 10L * LocalExecutionPlanner.EXTERNAL_SOURCE_PAGE_BYTES_BUDGET;
        assertThat(
            ExternalReadEstimate.of(fullScan, lowCap, Settings.EMPTY, false),
            equalTo(fullBufferBytes + 2L * ExternalReadEstimate.FOOTER_ALLOWANCE_BYTES)
        );
        assertThat(
            ExternalReadEstimate.of(fullScan, highCap, Settings.EMPTY, false),
            equalTo(fullBufferBytes + 12L * ExternalReadEstimate.FOOTER_ALLOWANCE_BYTES)
        );

        // Observed filtered LIMIT with 4 drivers scales the per-reader window across all 4 drivers: 4 * min(2, 1) = 4 and 4 * min(2, 8) =
        // 8.
        long filteredBufferBytes = 4L * 10L * LocalExecutionPlanner.EXTERNAL_SOURCE_PAGE_BYTES_BUDGET;
        assertThat(
            ExternalReadEstimate.of(observedFilteredLimit, pragmas(4, 1), Settings.EMPTY, false),
            equalTo(filteredBufferBytes + 4L * ExternalReadEstimate.FOOTER_ALLOWANCE_BYTES)
        );
        assertThat(
            ExternalReadEstimate.of(observedFilteredLimit, pragmas(4, 8), Settings.EMPTY, false),
            equalTo(
                filteredBufferBytes + 4L * AsyncExternalSourceOperatorFactory.FILTERED_LIMIT_SEGMENT_WINDOW
                    * ExternalReadEstimate.FOOTER_ALLOWANCE_BYTES
            )
        );
    }

    private static QueryPragmas pragmas(int taskConcurrency) {
        return new QueryPragmas(Settings.builder().put(QueryPragmas.TASK_CONCURRENCY.getKey(), taskConcurrency).build());
    }

    private static QueryPragmas pragmas(int taskConcurrency, int maxConcurrentOpenSegments) {
        return new QueryPragmas(
            Settings.builder()
                .put(QueryPragmas.TASK_CONCURRENCY.getKey(), taskConcurrency)
                .put(QueryPragmas.MAX_CONCURRENT_OPEN_SEGMENTS.getKey(), maxConcurrentOpenSegments)
                .build()
        );
    }

    private static FieldAttribute attr() {
        return new FieldAttribute(Source.EMPTY, "v", new EsField("v", DataType.LONG, Map.of(), false, EsField.TimeSeriesFieldType.NONE));
    }

    private static ExternalSourceExec source(List<ExternalSplit> splits) {
        return new ExternalSourceExec(Source.EMPTY, "file:///test.parquet", "file", List.of(attr()), Map.of(), Map.of(), null).withSplits(
            splits
        );
    }

    private static List<ExternalSplit> splits(int count) {
        List<ExternalSplit> list = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            list.add(new FileSplit("file", StoragePath.of("file:///part-" + i + ".parquet"), 0, 1024, "parquet", Map.of(), Map.of()));
        }
        return list;
    }
}
