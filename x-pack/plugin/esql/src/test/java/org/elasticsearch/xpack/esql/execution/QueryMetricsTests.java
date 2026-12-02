/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.execution;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.core.esql.QueryMetricsListener;
import org.elasticsearch.xpack.esql.action.EsqlQueryProfile;

import java.util.Map;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;

public class QueryMetricsTests extends ESTestCase {

    public void testCarriesEveryMeteredValue() {
        EsqlQueryProfile profile = new EsqlQueryProfile().start();
        profile.planning().start();
        profile.planning().stop();
        profile.planningCpuNanos(11);
        profile.addSplitDiscoveryNanos(13);
        profile.addSplitDiscoveryCpuNanos(17);

        Map<String, Long> metrics = QueryMetrics.of(profile, 19, 23, 29, 31, 37);

        assertThat(
            metrics,
            equalTo(
                Map.of(
                    QueryMetricsListener.PLANNING_NANOS,
                    profile.planning().timeSpan().durationInNanos(),
                    QueryMetricsListener.PLANNING_CPU_NANOS,
                    11L,
                    QueryMetricsListener.CPU_NANOS,
                    19L,
                    QueryMetricsListener.READ_CPU_NANOS,
                    23L,
                    QueryMetricsListener.DRIVER_NANOS,
                    29L,
                    QueryMetricsListener.READ_NANOS,
                    31L,
                    QueryMetricsListener.SPLIT_DISCOVERY_NANOS,
                    13L,
                    QueryMetricsListener.SPLIT_DISCOVERY_CPU_NANOS,
                    17L,
                    QueryMetricsListener.BYTES_READ,
                    37L
                )
            )
        );
        // planning + split discovery + execution + read CPU
        assertThat(QueryMetricsListener.totalCpuNanos(metrics), equalTo(11L + 17L + 19L + 23L));
    }

    /** A query that failed while it was planned never stopped the planning span: its wall time is measured up to now. */
    public void testPlanningNanosOfAPlanningThatNeverStopped() {
        EsqlQueryProfile profile = new EsqlQueryProfile().start();
        profile.planning().start();
        assertThat(QueryMetrics.planningNanos(profile), greaterThanOrEqualTo(0L));
    }

    public void testPlanningNanosOfAPlanningThatStopped() {
        EsqlQueryProfile profile = new EsqlQueryProfile().start();
        profile.planning().start();
        profile.planning().stop();
        assertThat(QueryMetrics.planningNanos(profile), equalTo(profile.planning().timeSpan().durationInNanos()));
    }

    /** A query that failed before planning started has no planning time. */
    public void testPlanningNanosOfAPlanningThatNeverStarted() {
        assertThat(QueryMetrics.planningNanos(new EsqlQueryProfile().start()), equalTo(0L));
    }
}
