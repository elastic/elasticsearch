/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.execution;

import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.telemetry.InstrumentType;
import org.elasticsearch.telemetry.Measurement;
import org.elasticsearch.telemetry.RecordingMeterRegistry;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.core.esql.QueryMetricsListener;
import org.elasticsearch.xpack.esql.action.QueryCpuCap;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalClientException;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalException;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.junit.Before;

import java.util.List;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;

/**
 * Wiring tests for {@link PlanExecutor#recordExternalSourceQuery}, the coordinator-side classification that turns a
 * completed query (its external-source flag, duration, partial flag and terminal failure) into the per-query
 * external-source metrics. They drive the real classification against a registry-backed {@link ExternalSourceMetrics}
 * (no mocks) and assert the observable registry output — mirroring the other telemetry wiring tests
 * ({@code ExternalSourceMetricsTests}, {@code AsyncExternalSourceOperatorTelemetryTests}).
 */
public class PlanExecutorExternalSourceMetricsTests extends ESTestCase {

    private RecordingMeterRegistry registry;
    private ExternalSourceMetrics metrics;

    @Before
    public void initMetrics() throws Exception {
        registry = new RecordingMeterRegistry();
        metrics = new ExternalSourceMetrics(registry);
    }

    public void testSuccessRecordsQueryTotalAndDurationWithOutcome() {
        PlanExecutor.recordExternalSourceQuery(
            metrics,
            new ExternalSourceMetrics.QueryLabels(ExternalSourceMetrics.CLIENT_KIBANA, null, null),
            true,
            340L,
            false,
            null
        );

        Measurement total = single(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.QUERIES_TOTAL);
        assertThat(total.getLong(), equalTo(1L));
        assertThat(total.attributes().get(ExternalSourceMetrics.CLIENT_ATTRIBUTE), equalTo(ExternalSourceMetrics.CLIENT_KIBANA));
        assertThat(total.attributes().get(ExternalSourceMetrics.OUTCOME_ATTRIBUTE), equalTo(ExternalSourceMetrics.OUTCOME_SUCCESS));

        Measurement duration = single(InstrumentType.LONG_HISTOGRAM, ExternalSourceMetrics.QUERY_DURATION);
        assertThat(duration.getLong(), equalTo(340L));
        // The duration histogram carries the same outcome dimension so latency can be split by outcome.
        assertThat(duration.attributes().get(ExternalSourceMetrics.OUTCOME_ATTRIBUTE), equalTo(ExternalSourceMetrics.OUTCOME_SUCCESS));

        // A plain success touches neither the cancelled counter nor the breaker counter.
        assertThat(measurements(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.QUERIES_CANCELLED_TOTAL), hasSize(0));
        assertThat(measurements(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.BREAKER_TRIPPED_TOTAL), hasSize(0));
    }

    public void testClientLabelIsPublishedOnTotalAndDurationForEveryOutcome() {
        // The client is resolved once by the caller from the request's origin header, so the same label is expected on the
        // success, failure and cancellation series alike.
        PlanExecutor.recordExternalSourceQuery(
            metrics,
            new ExternalSourceMetrics.QueryLabels(ExternalSourceMetrics.CLIENT_OTHER, null, null),
            true,
            10L,
            false,
            null
        );
        PlanExecutor.recordExternalSourceQuery(
            metrics,
            new ExternalSourceMetrics.QueryLabels(ExternalSourceMetrics.CLIENT_OTHER, null, null),
            true,
            20L,
            false,
            new IllegalStateException("boom")
        );
        PlanExecutor.recordExternalSourceQuery(
            metrics,
            new ExternalSourceMetrics.QueryLabels(ExternalSourceMetrics.CLIENT_OTHER, null, null),
            true,
            30L,
            false,
            new TaskCancelledException("c")
        );

        for (Measurement total : measurements(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.QUERIES_TOTAL)) {
            assertThat(total.attributes().get(ExternalSourceMetrics.CLIENT_ATTRIBUTE), equalTo(ExternalSourceMetrics.CLIENT_OTHER));
        }
        for (Measurement duration : measurements(InstrumentType.LONG_HISTOGRAM, ExternalSourceMetrics.QUERY_DURATION)) {
            assertThat(duration.attributes().get(ExternalSourceMetrics.CLIENT_ATTRIBUTE), equalTo(ExternalSourceMetrics.CLIENT_OTHER));
        }
        assertThat(measurements(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.QUERIES_TOTAL), hasSize(3));
    }

    public void testClientOfReadsOriginHeaderFromCallingContext() {
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        assertThat(PlanExecutor.clientOf(threadContext), equalTo(ExternalSourceMetrics.CLIENT_NONE));

        threadContext.putHeader(Task.X_ELASTIC_PRODUCT_ORIGIN_HTTP_HEADER, "kibana");
        assertThat(PlanExecutor.clientOf(threadContext), equalTo(ExternalSourceMetrics.CLIENT_KIBANA));
    }

    public void testClientOfMapsUnknownOriginToOther() {
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        threadContext.putHeader(Task.X_ELASTIC_PRODUCT_ORIGIN_HTTP_HEADER, "curl/8.4.0");
        assertThat(PlanExecutor.clientOf(threadContext), equalTo(ExternalSourceMetrics.CLIENT_OTHER));
    }

    /** A missing thread context, as supplied by callers and mocks that do not wire one, has no origin and so is {@code none}. */
    public void testClientOfNullContextIsNone() {
        assertThat(PlanExecutor.clientOf(null), equalTo(ExternalSourceMetrics.CLIENT_NONE));
    }

    public void testPartialSuccessBumpsPartialCounter() {
        // A successful external-source query that returned partial results: outcome stays success, and the
        // partial flag drives queries.partial.total. This closes the coordinator-wiring gap for the partial
        // counter (the other outcomes are covered above; the holder-level partial path is covered by
        // ExternalSourceMetricsTests#testRecordQueryPartialAlsoBumpsPartialCounter).
        PlanExecutor.recordExternalSourceQuery(
            metrics,
            new ExternalSourceMetrics.QueryLabels(ExternalSourceMetrics.CLIENT_KIBANA, null, null),
            true,
            77L,
            true,
            null
        );

        Measurement total = single(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.QUERIES_TOTAL);
        assertThat(total.getLong(), equalTo(1L));
        assertThat(total.attributes().get(ExternalSourceMetrics.OUTCOME_ATTRIBUTE), equalTo(ExternalSourceMetrics.OUTCOME_SUCCESS));

        assertThat(single(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.QUERIES_PARTIAL_TOTAL).getLong(), equalTo(1L));
        // Partial is orthogonal to cancellation and breaker trips.
        assertThat(measurements(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.QUERIES_CANCELLED_TOTAL), hasSize(0));
        assertThat(measurements(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.BREAKER_TRIPPED_TOTAL), hasSize(0));
    }

    public void testCancellationClassifiesAsCancelled() {
        // A TaskCancelledException anywhere in the cause chain classifies the query as cancelled.
        Throwable failure = new RuntimeException("wrapped", new TaskCancelledException("task cancelled"));
        PlanExecutor.recordExternalSourceQuery(
            metrics,
            new ExternalSourceMetrics.QueryLabels(ExternalSourceMetrics.CLIENT_KIBANA, null, null),
            true,
            12L,
            false,
            failure
        );

        Measurement total = single(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.QUERIES_TOTAL);
        assertThat(total.attributes().get(ExternalSourceMetrics.OUTCOME_ATTRIBUTE), equalTo(ExternalSourceMetrics.OUTCOME_CANCELLED));
        assertThat(single(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.QUERIES_CANCELLED_TOTAL).getLong(), equalTo(1L));
        // Cancellation is not a breaker trip.
        assertThat(measurements(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.BREAKER_TRIPPED_TOTAL), hasSize(0));
    }

    public void testCircuitBreakerFailureBumpsBreakerTripped() {
        // A failure that unwraps to a CircuitBreakingException classifies as failure AND bumps breaker.tripped.
        Throwable failure = new ElasticsearchException(
            "wrapped",
            new CircuitBreakingException("es_datasource breaker tripped", CircuitBreaker.Durability.TRANSIENT)
        );
        PlanExecutor.recordExternalSourceQuery(
            metrics,
            new ExternalSourceMetrics.QueryLabels(ExternalSourceMetrics.CLIENT_KIBANA, null, null),
            true,
            55L,
            false,
            failure
        );

        Measurement total = single(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.QUERIES_TOTAL);
        assertThat(total.attributes().get(ExternalSourceMetrics.OUTCOME_ATTRIBUTE), equalTo(ExternalSourceMetrics.OUTCOME_FAILURE));
        assertThat(single(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.BREAKER_TRIPPED_TOTAL).getLong(), equalTo(1L));
        // A non-cancellation failure does not touch the cancelled counter.
        assertThat(measurements(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.QUERIES_CANCELLED_TOTAL), hasSize(0));
    }

    public void testFailureCarriesErrorTypeAndStatusOnQueryMetrics() {
        Throwable failure = new RuntimeException(
            "wrapped",
            new ExternalClientException(
                ExternalException.Condition.ACCESS_DENIED,
                StoragePath.of("s3://bucket/key.parquet"),
                "HTTP 403",
                ""
            )
        );
        PlanExecutor.recordExternalSourceQuery(
            metrics,
            new ExternalSourceMetrics.QueryLabels(ExternalSourceMetrics.CLIENT_KIBANA, null, null),
            true,
            55L,
            false,
            failure
        );

        Measurement total = single(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.QUERIES_TOTAL);
        assertThat(total.attributes().get(ExternalSourceMetrics.OUTCOME_ATTRIBUTE), equalTo(ExternalSourceMetrics.OUTCOME_FAILURE));
        assertThat(total.attributes().get(ExternalSourceMetrics.ERROR_TYPE_ATTRIBUTE), equalTo("storage_auth"));
        assertThat(total.attributes().get(ExternalSourceMetrics.STATUS_ATTRIBUTE), equalTo("400"));
        Measurement duration = single(InstrumentType.LONG_HISTOGRAM, ExternalSourceMetrics.QUERY_DURATION);
        assertThat(duration.attributes().get(ExternalSourceMetrics.ERROR_TYPE_ATTRIBUTE), equalTo("storage_auth"));
        assertThat(duration.attributes().get(ExternalSourceMetrics.STATUS_ATTRIBUTE), equalTo("400"));
    }

    public void testCircuitBreakerFailureIsClassifiedAsCircuitBreaker() {
        PlanExecutor.recordExternalSourceQuery(
            metrics,
            new ExternalSourceMetrics.QueryLabels(ExternalSourceMetrics.CLIENT_KIBANA, null, null),
            true,
            55L,
            false,
            new CircuitBreakingException("es_datasource breaker tripped", CircuitBreaker.Durability.TRANSIENT)
        );

        Measurement total = single(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.QUERIES_TOTAL);
        assertThat(total.attributes().get(ExternalSourceMetrics.ERROR_TYPE_ATTRIBUTE), equalTo("circuit_breaker"));
        assertThat(total.attributes().get(ExternalSourceMetrics.STATUS_ATTRIBUTE), equalTo("429"));
        assertThat(single(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.BREAKER_TRIPPED_TOTAL).getLong(), equalTo(1L));
    }

    public void testSuccessAndCancellationCarryNoFailureAttributes() {
        PlanExecutor.recordExternalSourceQuery(
            metrics,
            new ExternalSourceMetrics.QueryLabels(ExternalSourceMetrics.CLIENT_KIBANA, null, null),
            true,
            1L,
            false,
            null
        );
        PlanExecutor.recordExternalSourceQuery(
            metrics,
            new ExternalSourceMetrics.QueryLabels(ExternalSourceMetrics.CLIENT_KIBANA, null, null),
            true,
            1L,
            false,
            new TaskCancelledException("cancelled")
        );

        List<Measurement> totals = measurements(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.QUERIES_TOTAL);
        assertThat(totals, hasSize(2));
        for (Measurement total : totals) {
            assertThat(total.attributes().containsKey(ExternalSourceMetrics.ERROR_TYPE_ATTRIBUTE), equalTo(false));
            assertThat(total.attributes().containsKey(ExternalSourceMetrics.STATUS_ATTRIBUTE), equalTo(false));
        }
    }

    public void testNonExternalSourceQueryRecordsNothing() {
        // Not an external-source query: the whole external-source metric family stays untouched, whatever the outcome.
        PlanExecutor.recordExternalSourceQuery(
            metrics,
            new ExternalSourceMetrics.QueryLabels(ExternalSourceMetrics.CLIENT_KIBANA, null, null),
            false,
            999L,
            false,
            null
        );
        PlanExecutor.recordExternalSourceQuery(
            metrics,
            new ExternalSourceMetrics.QueryLabels(ExternalSourceMetrics.CLIENT_KIBANA, null, null),
            false,
            999L,
            false,
            new CircuitBreakingException("ignored", CircuitBreaker.Durability.TRANSIENT)
        );

        assertThat(measurements(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.QUERIES_TOTAL), hasSize(0));
        assertThat(measurements(InstrumentType.LONG_HISTOGRAM, ExternalSourceMetrics.QUERY_DURATION), hasSize(0));
        assertThat(measurements(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.QUERIES_CANCELLED_TOTAL), hasSize(0));
        assertThat(measurements(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.BREAKER_TRIPPED_TOTAL), hasSize(0));
    }

    private List<Measurement> measurements(InstrumentType type, String name) {
        return registry.getRecorder().getMeasurements(type, name);
    }

    private Measurement single(InstrumentType type, String name) {
        List<Measurement> found = measurements(type, name);
        assertThat("expected exactly one measurement for [" + name + "]", found, hasSize(1));
        return found.get(0);
    }

    /**
     * The outcome the metering listener is called with and the one the by_outcome counters are published with are classified by the
     * same method, see {@link PlanExecutor#outcomeOf}. They can still differ for a query cancelled after its compute completed: the
     * by_outcome counters are published when the session completes, before the cancellation is seen, so they count it as a success,
     * while the metering listener, which is called when the response is built, reports it as cancelled.
     */
    public void testOutcomeOf() {
        assertThat(PlanExecutor.outcomeOf(null), equalTo(QueryMetricsListener.Outcome.SUCCESS));
        assertThat(PlanExecutor.outcomeOf(new IllegalStateException("broken")), equalTo(QueryMetricsListener.Outcome.FAILED));
        assertThat(
            PlanExecutor.outcomeOf(new CircuitBreakingException("too big", CircuitBreaker.Durability.PERMANENT)),
            equalTo(QueryMetricsListener.Outcome.FAILED)
        );
        assertThat(PlanExecutor.outcomeOf(new TaskCancelledException("cancelled")), equalTo(QueryMetricsListener.Outcome.CANCELLED));
        // a cancellation reaches the coordinator wrapped, for example by the transport of the node that was cancelled
        assertThat(
            PlanExecutor.outcomeOf(new ElasticsearchException("wrapped", new TaskCancelledException("cancelled"))),
            equalTo(QueryMetricsListener.Outcome.CANCELLED)
        );
        // a query cut by the cap on its CPU time did not fail: it was cancelled, whichever node noticed
        assertThat(PlanExecutor.outcomeOf(QueryCpuCap.exceeded(1, 2)), equalTo(QueryMetricsListener.Outcome.CANCELLED));
        assertThat(
            PlanExecutor.outcomeOf(new ElasticsearchException("remote", QueryCpuCap.exceeded(1, 2))),
            equalTo(QueryMetricsListener.Outcome.CANCELLED)
        );
    }
}
