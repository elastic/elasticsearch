/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.planner;

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.xpack.esql.plan.physical.ExternalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;

import java.util.ArrayList;
import java.util.List;

/**
 * Estimates the data-node reader memory required for the {@link ExternalSourceExec} nodes in a
 * locally planned {@link PhysicalPlan}. Used for data-node admission before execution opens readers.
 */
public final class ExternalReadEstimate {

    /**
     * Per-open-segment allowance for footer and metadata scratch that readers allocate before emitting pages.
     */
    static final long FOOTER_ALLOWANCE_BYTES = ByteSizeValue.ofKb(64).getBytes();

    /**
     * Upper bound on the total estimated bytes across all external sources in a single compute plan.
     */
    static final long MAX_ESTIMATE_BYTES = ByteSizeValue.ofMb(256).getBytes();

    private ExternalReadEstimate() {}

    /**
     * Returns the estimated reader memory in bytes for {@code plan}, or {@code 0} when the plan
     * contains no {@link ExternalSourceExec} (for instance after stats-only metadata folding).
     */
    public static long of(PhysicalPlan plan, QueryPragmas pragmas, Settings settings, boolean hasDynamicSplitSource) {
        int taskConcurrency = pragmas.taskConcurrency(settings);
        int pragmaPageSize = pragmas.pageSize();
        int maxConcurrentOpenSegments = pragmas.maxConcurrentOpenSegments();
        boolean reducingExternalScan = LocalExecutionPlanner.isReducingExternalScan(plan);
        List<ExternalSourceExec> sources = new ArrayList<>();
        plan.forEachDown(ExternalSourceExec.class, sources::add);
        long total = 0L;
        for (ExternalSourceExec source : sources) {
            if (total >= MAX_ESTIMATE_BYTES) {
                break;
            }
            int pageSize = LocalExecutionPlanner.externalSourcePageSize(
                pragmaPageSize,
                source.estimatedRowSize(),
                pragmaPageSize > 0 ? null : LocalExecutionPlanner.externalReaderRowBytes(source)
            );
            LocalExecutionPlanner.ExternalScanShape shape = LocalExecutionPlanner.externalScanShape(
                source,
                taskConcurrency,
                reducingExternalScan,
                LocalExecutionPlanner.hasObservedExternalLimit(plan, source),
                pageSize,
                maxConcurrentOpenSegments,
                hasDynamicSplitSource
            );
            long bufferBytes = (long) shape.instanceCount() * shape.bufferPages() * LocalExecutionPlanner.EXTERNAL_SOURCE_PAGE_BYTES_BUDGET;
            // Initial split count does not bound open segments: ParallelParsingCoordinator subdivides a single split
            // up to the per-reader window, and paged continuations deliver refill splits to all active drivers.
            long footerBytes = shape.openSegmentWindow() * FOOTER_ALLOWANCE_BYTES;
            long perSource = Math.min(MAX_ESTIMATE_BYTES, bufferBytes + footerBytes);
            total = Math.min(MAX_ESTIMATE_BYTES, total + perSource);
        }
        return total;
    }
}
