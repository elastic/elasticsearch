/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.threadpool.Scheduler;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceSettings;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicLong;

import static org.hamcrest.Matchers.arrayContaining;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;

public class QueryCpuCapTests extends ESTestCase {

    public void testExceededNamesTheSettingAndTheCap() {
        ElasticsearchStatusException e = QueryCpuCap.exceeded(2_000_000_000L, 3_000_000_000L);
        assertThat(e.status(), equalTo(RestStatus.BAD_REQUEST));
        assertThat(e.getMessage(), containsString(ExternalSourceSettings.MAX_QUERY_CPU_TIME.getKey()));
        assertThat(e.getMessage(), containsString("2s"));
        assertThat(e.getMessage(), containsString("3s"));
        assertTrue(QueryCpuCap.isExceeded(e));
    }

    /** The cap reaches the coordinator as the failure of a data node, whose exception is read back from the wire. */
    public void testExceededSurvivesTheWire() throws IOException {
        ElasticsearchStatusException sent = QueryCpuCap.exceeded(1_000_000L, 2_000_000L);
        BytesStreamOutput out = new BytesStreamOutput();
        out.writeException(sent);
        try (StreamInput in = out.bytes().streamInput()) {
            Exception received = in.readException();
            assertThat(received, instanceOf(ElasticsearchStatusException.class));
            assertThat(((ElasticsearchStatusException) received).status(), equalTo(RestStatus.BAD_REQUEST));
            assertThat(received.getMessage(), equalTo(sent.getMessage()));
            assertTrue(QueryCpuCap.isExceeded(received));
        }
    }

    public void testIsExceededLooksThroughWrappersAndSuppressed() {
        ElasticsearchStatusException exceeded = QueryCpuCap.exceeded(1, 2);
        assertTrue(QueryCpuCap.isExceeded(new ElasticsearchException("remote", exceeded)));
        Exception cancelled = new TaskCancelledException("cancelled");
        cancelled.addSuppressed(exceeded);
        assertTrue(QueryCpuCap.isExceeded(cancelled));
    }

    public void testIsExceededIsFalseForOtherFailures() {
        assertFalse(QueryCpuCap.isExceeded(null));
        assertFalse(QueryCpuCap.isExceeded(new TaskCancelledException("cancelled")));
        assertFalse(QueryCpuCap.isExceeded(new ElasticsearchStatusException("other", RestStatus.BAD_REQUEST)));
        assertFalse(QueryCpuCap.isExceeded(new IllegalStateException("broken")));
    }

    /** The exception of a cancelled query is not deterministic: the failure that names the cap is the one that is reported. */
    public void testResolveReportsTheCapWhenTheQueryWasCancelledByIt() {
        EsqlExecutionInfo info = new EsqlExecutionInfo(clusterAlias -> false, EsqlExecutionInfo.IncludeExecutionMetadata.NEVER);
        Exception cancelled = new TaskCancelledException("cancelled on failure");
        assertThat(QueryCpuCap.resolve(cancelled, info), sameInstance(cancelled));
        Exception wrapped = new ElasticsearchException("wrapped", cancelled);
        assertThat(QueryCpuCap.resolve(wrapped, info), sameInstance(wrapped));
        assertThat(info.cpuCapFailure(), nullValue());

        ElasticsearchStatusException exceeded = QueryCpuCap.exceeded(1, 2);
        info.recordCpuCapExceeded(exceeded);
        assertThat(info.cpuCapFailure(), notNullValue());
        assertThat(QueryCpuCap.resolve(cancelled, info), sameInstance(exceeded));
    }

    /** A cap that a data node enforced is known to the coordinator only from the failure, which is recorded on the query. */
    public void testResolveRecordsACapThatARemoteNodeEnforced() {
        EsqlExecutionInfo info = new EsqlExecutionInfo(clusterAlias -> false, EsqlExecutionInfo.IncludeExecutionMetadata.NEVER);
        ElasticsearchStatusException exceeded = QueryCpuCap.exceeded(1, 2);
        Exception remote = new ElasticsearchException("remote", exceeded);
        assertThat(
            "the failure that names the cap is reported, not its wrapper",
            QueryCpuCap.resolve(remote, info),
            sameInstance(exceeded)
        );
        assertThat(info.cpuCapFailure(), notNullValue());
    }

    /** A cancel that the cap caused can be what a query ends with, with the cap only suppressed: the cap is still what is reported. */
    public void testResolveReportsTheCapWhenACancelSuppressesIt() {
        EsqlExecutionInfo info = new EsqlExecutionInfo(clusterAlias -> false, EsqlExecutionInfo.IncludeExecutionMetadata.NEVER);
        ElasticsearchStatusException exceeded = QueryCpuCap.exceeded(1, 2);
        Exception cancelled = new TaskCancelledException("cancelled on failure");
        cancelled.addSuppressed(exceeded);
        assertThat(QueryCpuCap.resolve(cancelled, info), sameInstance(exceeded));
        assertThat(info.cpuCapFailure(), notNullValue());
    }

    public void testTheFirstFailureRecordedStays() {
        EsqlExecutionInfo info = new EsqlExecutionInfo(clusterAlias -> false, EsqlExecutionInfo.IncludeExecutionMetadata.NEVER);
        ElasticsearchStatusException first = QueryCpuCap.exceeded(1, 2);
        info.recordCpuCapExceeded(first);
        info.recordCpuCapExceeded(QueryCpuCap.exceeded(1, 3));
        assertThat(info.cpuCapFailure(), sameInstance(first));
    }

    public void testBaselineAddsPlanningSplitDiscoveryAndFinishedComputes() {
        EsqlExecutionInfo info = new EsqlExecutionInfo(clusterAlias -> false, EsqlExecutionInfo.IncludeExecutionMetadata.NEVER);
        assertThat(info.cpuBaselineNanos(), equalTo(0L));
        info.queryProfile().planningCpuNanos(100);
        info.queryProfile().addSplitDiscoveryCpuNanos(20);
        assertThat(info.cpuBaselineNanos(), equalTo(120L));
        info.trackPhaseCpu(() -> 3);
        assertThat(info.cpuBaselineNanos(), equalTo(123L));
    }

    public void testTheCpuOfAPhaseStaysInTheBaselineWhenItEnds() {
        EsqlExecutionInfo info = new EsqlExecutionInfo(clusterAlias -> false, EsqlExecutionInfo.IncludeExecutionMetadata.NEVER);
        AtomicLong first = new AtomicLong(5);
        AtomicLong second = new AtomicLong(7);
        Releasable firstPhase = info.trackPhaseCpu(first::get);
        Releasable secondPhase = info.trackPhaseCpu(second::get);
        assertThat("phases that overlap each count", info.cpuBaselineNanos(), equalTo(12L));

        first.set(6);
        firstPhase.close();
        first.set(1000); // what the phase reports after it ended is not read again
        assertThat("an ended phase keeps what it used", info.cpuBaselineNanos(), equalTo(13L));
        firstPhase.close();
        assertThat("closing twice adds it once", info.cpuBaselineNanos(), equalTo(13L));

        second.set(10);
        secondPhase.close();
        assertThat(info.cpuBaselineNanos(), equalTo(16L));
    }

    /** The pool refuses the check while the node shuts down; the compute that is being watched has already started. */
    public void testStartDoesNotThrowWhenThePoolRejectsTheCheck() {
        ThreadPool rejecting = new TestThreadPool(getTestName()) {
            @Override
            public Scheduler.Cancellable scheduleWithFixedDelay(Runnable command, TimeValue interval, Executor executor) {
                throw new EsRejectedExecutionException("scheduler already shut down", true);
            }
        };
        try {
            List<ElasticsearchStatusException> fired = new ArrayList<>();
            QueryCpuCap.Watcher watcher = new QueryCpuCap.Watcher(1, () -> 0, () -> 0, fired::add);

            watcher.start(rejecting, TimeValue.timeValueMillis(10));
            watcher.close();

            assertThat(fired, empty());
        } finally {
            terminate(rejecting);
        }
    }

    public void testTheCpuOfAFinishedComputeThatIsNotAPhaseStaysInTheBaseline() {
        EsqlExecutionInfo info = new EsqlExecutionInfo(clusterAlias -> false, EsqlExecutionInfo.IncludeExecutionMetadata.NEVER);
        AtomicLong phase = new AtomicLong(5);
        Releasable tracked = info.trackPhaseCpu(phase::get);

        info.addFinishedComputeCpuNanos(40);
        assertThat(info.cpuBaselineNanos(), equalTo(45L));

        tracked.close();
        assertThat(info.cpuBaselineNanos(), equalTo(45L));
        info.addFinishedComputeCpuNanos(2);
        assertThat(info.cpuBaselineNanos(), equalTo(47L));
    }

    public void testResolveKeepsTheFailureThatCameBeforeTheCap() {
        EsqlExecutionInfo info = new EsqlExecutionInfo(clusterAlias -> false, EsqlExecutionInfo.IncludeExecutionMetadata.NEVER);
        ElasticsearchStatusException cap = QueryCpuCap.exceeded(1, 2);
        info.recordCpuCapExceeded(cap);
        Exception other = new ElasticsearchStatusException("access denied", RestStatus.FORBIDDEN);

        Exception resolved = QueryCpuCap.resolve(other, info);

        assertThat(resolved, sameInstance(cap));
        assertThat(resolved.getSuppressed(), arrayContaining(sameInstance(other)));
    }

    public void testResolveDoesNotKeepACancelAsSuppressed() {
        EsqlExecutionInfo info = new EsqlExecutionInfo(clusterAlias -> false, EsqlExecutionInfo.IncludeExecutionMetadata.NEVER);
        ElasticsearchStatusException cap = QueryCpuCap.exceeded(1, 2);
        info.recordCpuCapExceeded(cap);

        Exception resolved = QueryCpuCap.resolve(new TaskCancelledException("cancelled"), info);

        assertThat(resolved, sameInstance(cap));
        assertThat(resolved.getSuppressed().length, equalTo(0));
    }

    public void testWatcherFiresOnceWhenTheDriversAndTheBaselineExceedTheCap() {
        AtomicLong drivers = new AtomicLong();
        List<ElasticsearchStatusException> fired = new ArrayList<>();
        QueryCpuCap.Watcher watcher = new QueryCpuCap.Watcher(100, () -> 30, drivers::get, fired::add);

        drivers.set(70);
        watcher.check();
        assertThat("30 and 70 is exactly the cap, which is not more than it", fired, empty());

        drivers.set(71);
        watcher.check();
        assertThat(fired, hasSize(1));
        assertThat(fired.get(0).getMessage(), containsString("101nanos"));

        drivers.set(1000);
        watcher.check();
        assertThat("it fires once", fired, hasSize(1));
    }

    public void testWatcherDoesNothingBelowTheCap() {
        List<ElasticsearchStatusException> fired = new ArrayList<>();
        QueryCpuCap.Watcher watcher = new QueryCpuCap.Watcher(100, () -> 0, () -> 100, fired::add);
        watcher.check();
        assertThat(fired, empty());
    }

    /** A check that runs after the watcher was closed could count the drivers a second time, once they are in the baseline. */
    public void testWatcherDoesNothingOnceClosed() {
        List<ElasticsearchStatusException> fired = new ArrayList<>();
        QueryCpuCap.Watcher watcher = new QueryCpuCap.Watcher(100, () -> 0, () -> 1000, fired::add);
        watcher.close();
        watcher.check();
        assertThat(fired, empty());
    }

    /** The baseline is read before the drivers, so that the CPU a check adds up is never more than what was measured when it began. */
    public void testWatcherReadsTheBaselineBeforeTheDrivers() {
        List<String> reads = new ArrayList<>();
        QueryCpuCap.Watcher watcher = new QueryCpuCap.Watcher(100, () -> {
            reads.add("baseline");
            return 0;
        }, () -> {
            reads.add("drivers");
            return 0;
        }, e -> fail("under the cap"));
        watcher.check();
        assertThat(reads, contains("baseline", "drivers"));
    }
}
