/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.Driver;
import org.elasticsearch.compute.operator.DriverCompletionInfo;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.compute.operator.PlanTimeProfile;
import org.elasticsearch.compute.test.CannedSourceOperator;
import org.elasticsearch.compute.test.ComputeTestCase;
import org.elasticsearch.compute.test.TestDriverFactory;
import org.elasticsearch.compute.test.TestResultPageSinkOperator;
import org.elasticsearch.search.scheduling.QueryLoad;
import org.elasticsearch.xcontent.XContentBuilder;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;

/**
 * The cap on the CPU time of a query adds up the CPU of the drivers with {@link QueryCpuCap#executionCpuNanos}, and the usage that
 * is billed adds it up in {@link DriverCompletionInfo}. They have to agree: if the billed terms change and the cap does not follow,
 * the cap would measure something other than what the customer pays for. These tests pin one against the other.
 */
public class QueryCpuCapBilledCpuTests extends ComputeTestCase {

    private record ReadStatus(long readCpuNanos) implements Operator.Status {
        @Override
        public String getWriteableName() {
            return "read_status";
        }

        @Override
        public TransportVersion getMinimalSupportedVersion() {
            return TransportVersion.current();
        }

        @Override
        public void writeTo(StreamOutput out) {
            throw new UnsupportedOperationException("not serialized in this test");
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            return builder.startObject().field("read_cpu_nanos", readCpuNanos).endObject();
        }
    }

    /** Stands for an external source operator: it reports the CPU its format reader spent. */
    private static class ReadingSourceOperator extends CannedSourceOperator {
        private final ReadStatus status;

        ReadingSourceOperator(DriverContext driverContext, ReadStatus status) {
            super(List.of(new Page(driverContext.blockFactory().newConstantIntBlockWith(1, 1))).iterator());
            this.status = status;
        }

        @Override
        public Status status() {
            return status;
        }
    }

    private Driver finishedDriver(long readCpuNanos) {
        DriverContext driverContext = new DriverContext(nonBreakingBigArrays(), blockFactory(), null);
        Driver driver = TestDriverFactory.create(
            driverContext,
            new ReadingSourceOperator(driverContext, new ReadStatus(readCpuNanos)),
            List.of(),
            new TestResultPageSinkOperator(Page::releaseBlocks)
        );
        PlainActionFuture<Void> done = new PlainActionFuture<>();
        Driver.start(new ThreadContext(Settings.EMPTY), EsExecutors.DIRECT_EXECUTOR_SERVICE, driver, Integer.MAX_VALUE, done);
        done.actionGet(10, TimeUnit.SECONDS);
        assertThat(driver.status().status(), equalTo(org.elasticsearch.compute.operator.DriverStatus.Status.DONE));
        return driver;
    }

    private List<Driver> finishedDrivers() {
        List<Driver> drivers = new ArrayList<>();
        for (int i = between(1, 4); i > 0; i--) {
            drivers.add(finishedDriver(randomLongBetween(1, 1_000_000)));
        }
        return drivers;
    }

    private static long billed(DriverCompletionInfo info) {
        return info.cpuNanos() + info.readCpuNanos();
    }

    public void testTheCapAddsUpWhatIsBilledForFinishedDrivers() {
        List<Driver> drivers = finishedDrivers();
        long expectedReadCpu = drivers.stream().mapToLong(d -> d.status().completedOperators().get(0).readCpuNanos()).sum();

        DriverCompletionInfo excluding = DriverCompletionInfo.excludingProfiles(drivers, 0, new QueryLoad(), 0L, false);
        DriverCompletionInfo including = DriverCompletionInfo.includingProfiles(
            drivers,
            "test",
            "cluster",
            "node",
            "plan",
            "logical",
            new PlanTimeProfile(),
            0,
            new QueryLoad(),
            0L,
            false,
            null,
            null
        );

        assertThat("the readers are part of what is billed", expectedReadCpu, greaterThan(0L));
        assertThat(excluding.readCpuNanos(), equalTo(expectedReadCpu));
        assertThat(QueryCpuCap.executionCpuNanos(drivers), equalTo(billed(excluding)));
        assertThat(QueryCpuCap.executionCpuNanos(drivers), equalTo(billed(including)));
        assertThat(QueryCpuCap.executionCpuNanos(including), equalTo(QueryCpuCap.executionCpuNanos(drivers)));
    }

    public void testTheAccumulatorTheCoordinatorReadsAddsUpWhatIsBilled() {
        List<Driver> drivers = finishedDrivers();
        DriverCompletionInfo.AtomicAccumulator accumulator = new DriverCompletionInfo.AtomicAccumulator();
        long billed = 0;
        for (Driver driver : drivers) {
            DriverCompletionInfo info = DriverCompletionInfo.excludingProfiles(List.of(driver), 0, new QueryLoad(), 0L, false);
            accumulator.accumulate(info);
            billed += billed(info);
        }

        assertThat(accumulator.executionCpuNanos(), equalTo(billed));
        assertThat(accumulator.executionCpuNanos(), equalTo(QueryCpuCap.executionCpuNanos(drivers)));
        assertThat(billed(accumulator.finish()), equalTo(billed));
    }
}
