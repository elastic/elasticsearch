/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;

/**
 * How many record-aligned cuts an unfiltered LIMIT is worth, and how many drivers will run them.
 * {@code LocalExecutionPlanner} and {@link FileSplitProvider} share this so a single-driver LIMIT
 * does not probe a wave of unused splits.
 */
public final class ExternalLimitSplits {

    /**
     * Default rows per page for external sources when no {@code page_size} pragma is set. Same number
     * {@code LocalExecutionPlanner.DEFAULT_EXTERNAL_SOURCE_PAGE_SIZE_ROWS} uses.
     * <p>
     * Larger than the 1,000 rows external readers used to emit because the per-page cost (block allocation,
     * breaker accounting, a driver iteration, an exchange message, megamorphic call sites in operators that see
     * many page shapes) is paid once per page, so small pages spend CPU on overhead rather than rows. It does not
     * change how many bytes a reader fetches from storage. 4,096 sits between DuckDB's 2,048-row vectors and Trino's
     * 8,192-row batches. The data-node planner lowers it for wide rows (down to the old 1,000) and after wide
     * {@code EVAL}s; see {@code LocalExecutionPlanner.externalSourcePageSize}. LIMIT driver and cut planning do not
     * depend on it (see {@link #MIN_ROWS_PER_LIMIT_DRIVER}).
     */
    public static final int DEFAULT_PAGE_SIZE_ROWS = 4096;

    /** Bytes per row when schema inference did not publish a sample width. */
    public static final int DEFAULT_ROW_BYTES = 4096;

    /**
     * Query-pragma default for {@code task_concurrency}: the search thread-pool size
     * ({@code 1.5P+1}) for {@code nodeSettings}' allocated processors. Pass {@link Settings#EMPTY}
     * only in tests.
     */
    public static int defaultTaskConcurrency(Settings nodeSettings) {
        return ThreadPool.searchOrGetThreadPoolSize(EsExecutors.allocatedProcessors(nodeSettings));
    }

    /**
     * Class-load default: {@link #defaultTaskConcurrency} on {@link Settings#EMPTY} (host JVM).
     * Production must pass node settings.
     */
    public static final int DEFAULT_TASK_CONCURRENCY = defaultTaskConcurrency(Settings.EMPTY);

    /**
     * Minimum rows of work each pushed-LIMIT driver must have, so first-byte skew cannot leave a sibling idle: the
     * shared limiter admits exactly {@code N} rows, and a driver whose share is a fraction of what one reader batch
     * delivers is mostly cut off before it contributes. Counted in rows, not pages, so the driver count (and the cuts
     * discovery plans for it) is the same whatever the page size, pragma or row width; 5,000 is the five 1,000-row pages
     * per driver evaluation found left no driver idle, before the page size grew.
     */
    public static final int MIN_ROWS_PER_LIMIT_DRIVER = 5_000;

    private ExternalLimitSplits() {}

    /**
     * Drivers the planner starts for an unfiltered pushed limit, before {@code min(splitCount)}: one per
     * {@link #MIN_ROWS_PER_LIMIT_DRIVER} rows of demand, capped by {@code taskConcurrency}.
     * {@link FormatReader#NO_LIMIT} is not a demand: the caller must not use this to size a full scan.
     */
    public static int driverCount(int rowLimit, int taskConcurrency) {
        if (rowLimit == FormatReader.NO_LIMIT || rowLimit <= 0) {
            throw new IllegalArgumentException("driverCount is only defined under a positive row demand");
        }
        int concurrency = Math.max(1, taskConcurrency);
        int fromBudget = (int) Math.ceilDiv((long) rowLimit, (long) MIN_ROWS_PER_LIMIT_DRIVER);
        return Math.min(Math.max(fromBudget, 1), concurrency);
    }

    /**
     * Splits worth cutting under demand: {@code min(drivers, ceil(rowLimit * rowBytes / stride))}.
     * Whole files already give that many starting points, so {@link #demandCuts} subtracts them.
     */
    public static int targetSplits(int rowLimit, int taskConcurrency, long strideBytes, long rowBytes) {
        int drivers = driverCount(rowLimit, taskConcurrency);
        long bytes = Math.multiplyExact((long) rowLimit, Math.max(1L, rowBytes));
        long stride = strideBytes > 0 ? strideBytes : 1L;
        long strideFits = Math.max(1L, Math.ceilDiv(bytes, stride));
        return (int) Math.min(drivers, Math.min(strideFits, Integer.MAX_VALUE));
    }

    /**
     * Stride cuts (not including file start 0) a demand-limited scan may issue, counting each
     * listed file as a starting point. Zero means every file stays whole-file.
     */
    public static int demandCuts(int rowLimit, int taskConcurrency, int fileCount, long strideBytes, long rowBytes) {
        if (rowLimit == FormatReader.NO_LIMIT || rowLimit <= 0) {
            return Integer.MAX_VALUE;
        }
        int target = targetSplits(rowLimit, taskConcurrency, strideBytes, rowBytes);
        return Math.max(0, target - Math.max(0, fileCount));
    }
}
