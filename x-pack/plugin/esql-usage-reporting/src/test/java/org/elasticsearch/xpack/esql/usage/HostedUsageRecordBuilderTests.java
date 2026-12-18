/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.usage;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.core.LogEvent;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.xpack.core.esql.QueryMetricsListener.Outcome;

import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;

public class HostedUsageRecordBuilderTests extends ESTestCase {

    static final SourceIdentity IDENTITY = new SourceIdentity("node-1", "deployment-1", "cluster-1", "aws", "eu-west-1");
    static final Instant DRAIN_TIME = Instant.parse("2026-11-23T10:05:00.123Z");
    static final Instant CREATION_TIME = Instant.parse("2026-11-23T10:05:00.456Z");
    static final Duration PERIOD = Duration.ofMinutes(5);

    private final HostedUsageRecordBuilder builder = new HostedUsageRecordBuilder(PERIOD);

    /** The metadata of a record built with {@link #PERIOD} and {@link #DRAIN_TIME}: the components, and the window of the drain. */
    private static Map<String, String> withWindow(Map<String, String> components) {
        Map<String, String> metadata = new LinkedHashMap<>(components);
        metadata.put("period_start", "2026-11-23T10:00:00.123Z");
        metadata.put("window_seconds", "300");
        return metadata;
    }

    private static CpuComponents execution(long nanos) {
        return new CpuComponents(0, 0, nanos, 0);
    }

    private List<UsageRecord> build(Map<Outcome, CpuComponents> byOutcome) {
        return builder.build(new UsageSnapshot(DRAIN_TIME, byOutcome), IDENTITY, PERIOD, CREATION_TIME);
    }

    public void testBilledRecordFields() {
        List<UsageRecord> records = build(Map.of(Outcome.SUCCESS, new CpuComponents(1_000_000, 2_000_000, 3_000_000_000L, 4_000_000)));
        assertThat(records, hasSize(1));
        UsageRecord record = records.get(0);
        assertThat(record.id(), equalTo("es_esql_external_sources_cpu:node-1:deployment-1:2026-11-23T10:05:00Z"));
        assertThat(record.usageTimestamp(), equalTo(DRAIN_TIME));
        assertThat(record.creationTimestamp(), equalTo(CREATION_TIME));
        assertThat(record.usageType(), equalTo(UsageTypes.EXTERNAL_SOURCES_CPU));
        assertThat(record.quantityMillis(), equalTo(3007L));
        assertThat(record.periodSeconds(), equalTo(300L));
        assertThat(record.exemption(), nullValue());
        assertThat(record.source(), equalTo(IDENTITY));
        assertThat(record.metadata().get("period_start"), equalTo("2026-11-23T10:00:00.123Z"));
        assertThat(record.metadata().get("window_seconds"), equalTo("300"));
    }

    public void testIdIsStableForEqualInputsAndDiffersAfterAnotherDrainTime() {
        Map<Outcome, CpuComponents> usage = Map.of(Outcome.SUCCESS, execution(5_000_000));
        String id = build(usage).get(0).id();
        assertThat(build(usage).get(0).id(), equalTo(id));
        // the creation time is when the record is built, so a retried record does not depend on it
        UsageSnapshot snapshot = new UsageSnapshot(DRAIN_TIME, usage);
        assertThat(builder.build(snapshot, IDENTITY, PERIOD, CREATION_TIME.plusSeconds(60)).get(0).id(), equalTo(id));

        UsageSnapshot later = new UsageSnapshot(DRAIN_TIME.plusSeconds(300), usage);
        String laterId = builder.build(later, IDENTITY, PERIOD, CREATION_TIME).get(0).id();
        assertThat(laterId, not(equalTo(id)));

        // a different node id, as on a node with a new data path
        SourceIdentity restarted = new SourceIdentity("node-2", "deployment-1", "cluster-1", "aws", "eu-west-1");
        assertThat(builder.build(snapshot, restarted, PERIOD, CREATION_TIME).get(0).id(), not(equalTo(id)));
    }

    public void testTimestampsHaveMillisecondPrecisionAndTheIdHasSeconds() {
        Instant drainTime = Instant.parse("2026-11-23T10:05:00Z").plusNanos(7_654_321);
        UsageSnapshot snapshot = new UsageSnapshot(drainTime, Map.of(Outcome.SUCCESS, execution(5_000_000)));
        UsageRecord record = builder.build(snapshot, IDENTITY, PERIOD, CREATION_TIME).get(0);
        // the id has the time truncated to the second, as Instant#toString prints it
        assertThat(record.id(), equalTo("es_esql_external_sources_cpu:node-1:deployment-1:2026-11-23T10:05:00Z"));
        assertThat(record.usageTimestamp(), equalTo(Instant.parse("2026-11-23T10:05:00.007Z")));
        assertThat(record.metadata().get("period_start"), equalTo("2026-11-23T10:00:00.007Z"));
        // drains in the same second have the same id: the reporter keeps them a second apart
        UsageSnapshot sameSecond = new UsageSnapshot(
            Instant.parse("2026-11-23T10:05:00.999Z"),
            Map.of(Outcome.SUCCESS, execution(1_000_000))
        );
        assertThat(builder.build(sameSecond, IDENTITY, PERIOD, CREATION_TIME).get(0).id(), equalTo(record.id()));
        UsageSnapshot nextSecond = new UsageSnapshot(Instant.parse("2026-11-23T10:05:01Z"), Map.of(Outcome.SUCCESS, execution(1_000_000)));
        assertThat(
            builder.build(nextSecond, IDENTITY, PERIOD, CREATION_TIME).get(0).id(),
            equalTo("es_esql_external_sources_cpu:node-1:deployment-1:2026-11-23T10:05:01Z")
        );
    }

    /** As on Serverless: the last minutes of a day are stamped with the drain time, which is in the next day. */
    public void testUsageTimestampIsTheDrainTime() {
        Instant midnight = Instant.parse("2026-11-24T00:00:00Z");
        UsageSnapshot snapshot = new UsageSnapshot(midnight, Map.of(Outcome.SUCCESS, execution(5_000_000)));
        UsageRecord record = builder.build(snapshot, IDENTITY, PERIOD, CREATION_TIME).get(0);
        assertThat(record.usageTimestamp(), equalTo(midnight));
        assertThat(record.metadata().get("period_start"), equalTo("2026-11-23T23:55:00.000Z"));
    }

    /** A short window (the first drain after a start, the final one) keeps the configured period_seconds and says its own length. */
    public void testPartialWindowKeepsTheConfiguredPeriodAndSaysItsOwnLength() {
        Instant drainTime = Instant.parse("2026-12-01T00:01:00Z");
        UsageSnapshot snapshot = new UsageSnapshot(drainTime, Map.of(Outcome.SUCCESS, execution(5_000_000)));
        UsageRecord record = builder.build(snapshot, IDENTITY, Duration.ofMinutes(1), CREATION_TIME).get(0);
        assertThat(record.usageTimestamp(), equalTo(drainTime));
        assertThat(record.periodSeconds(), equalTo(300L));
        assertThat(record.metadata().get("period_start"), equalTo("2026-12-01T00:00:00.000Z"));
        assertThat(record.metadata().get("window_seconds"), equalTo("60"));
        assertThat(record.id(), equalTo("es_esql_external_sources_cpu:node-1:deployment-1:2026-12-01T00:01:00Z"));
        // a delayed drain covers a longer window, and period_seconds is still the configured one
        record = builder.build(snapshot, IDENTITY, Duration.ofMinutes(15), CREATION_TIME).get(0);
        assertThat(record.periodSeconds(), equalTo(300L));
        assertThat(record.metadata().get("window_seconds"), equalTo("900"));
    }

    public void testPeriodSecondsIsTheConfiguredPeriod() {
        UsageSnapshot snapshot = new UsageSnapshot(DRAIN_TIME, Map.of(Outcome.SUCCESS, execution(5_000_000)));
        UsageRecord record = new HostedUsageRecordBuilder(Duration.ofMinutes(1)).build(snapshot, IDENTITY, PERIOD, CREATION_TIME).get(0);
        assertThat(record.periodSeconds(), equalTo(60L));
    }

    public void testQuantityDropsTheRemainder() {
        assertThat(build(Map.of(Outcome.SUCCESS, execution(1_999_999))).get(0).quantityMillis(), equalTo(1L));
        assertThat(build(Map.of(Outcome.SUCCESS, execution(2_000_000))).get(0).quantityMillis(), equalTo(2L));
        // the remainder is dropped from the sum, not from each component
        assertThat(build(Map.of(Outcome.SUCCESS, new CpuComponents(600_000, 600_000, 0, 0))).get(0).quantityMillis(), equalTo(1L));
    }

    public void testZeroQuantityBuildsNothing() {
        assertThat(build(Map.of()), empty());
        assertThat(build(Map.of(Outcome.SUCCESS, CpuComponents.ZERO)), empty());
        assertThat(build(Map.of(Outcome.SUCCESS, execution(999_999))), empty());
        assertThat(build(Map.of(Outcome.FAILED, execution(999_999), Outcome.CANCELLED, CpuComponents.ZERO)), empty());
    }

    public void testNegativeValuesAreNeverReported() {
        assertThat(build(Map.of(Outcome.SUCCESS, execution(-5_000_000))), empty());
        UsageRecord record = build(Map.of(Outcome.SUCCESS, new CpuComponents(-1_000_000, 0, 5_000_000, 0))).get(0);
        assertThat(record.metadata(), equalTo(withWindow(Map.of("cpu_nanos", "5000000"))));
        // the negative component does not reduce what the others counted
        assertThat(record.quantityMillis(), equalTo(5L));
    }

    public void testFactoryBuildsTheHostedBuilder() {
        UsageRecordBuilder built = UsageComponents.newRecordBuilder(UsageReportingSettings.of(Settings.EMPTY));
        assertThat(built, instanceOf(HostedUsageRecordBuilder.class));
        UsageSnapshot snapshot = new UsageSnapshot(DRAIN_TIME, Map.of(Outcome.SUCCESS, execution(5_000_000)));
        // the configured period of the settings (5 minutes by default) is the period_seconds of the records
        assertThat(built.build(snapshot, IDENTITY, Duration.ofSeconds(7), CREATION_TIME).get(0).periodSeconds(), equalTo(300L));
    }

    public void testMetadataHasOnlyTheNonZeroComponents() {
        UsageRecord record = build(Map.of(Outcome.SUCCESS, new CpuComponents(0, 0, 5_000_000, 0))).get(0);
        assertThat(record.metadata(), equalTo(withWindow(Map.of("cpu_nanos", "5000000"))));

        record = build(Map.of(Outcome.SUCCESS, new CpuComponents(1_000_000, 0, 0, 4_000_000))).get(0);
        assertThat(record.metadata(), equalTo(withWindow(Map.of("planning_cpu_nanos", "1000000", "read_cpu_nanos", "4000000"))));

        record = build(Map.of(Outcome.SUCCESS, new CpuComponents(1_000_000, 2_000_000, 3_000_000, 4_000_000))).get(0);
        assertThat(
            record.metadata(),
            equalTo(
                withWindow(
                    Map.of(
                        "planning_cpu_nanos",
                        "1000000",
                        "split_discovery_cpu_nanos",
                        "2000000",
                        "cpu_nanos",
                        "3000000",
                        "read_cpu_nanos",
                        "4000000"
                    )
                )
            )
        );
    }

    public void testOneRecordPerOutcomeAndExemptUsageIsNeverSummedIntoBilledUsage() {
        List<UsageRecord> records = build(
            Map.of(Outcome.SUCCESS, execution(10_000_000), Outcome.FAILED, execution(20_000_000), Outcome.CANCELLED, execution(30_000_000))
        );
        assertThat(records, hasSize(3));
        UsageRecord billed = records.get(0);
        UsageRecord failed = records.get(1);
        UsageRecord cancelled = records.get(2);

        assertThat(billed.exemption(), nullValue());
        assertThat(billed.quantityMillis(), equalTo(10L));
        assertThat(failed.exemption(), equalTo(new UsageRecord.Exemption("failed")));
        assertThat(failed.quantityMillis(), equalTo(20L));
        assertThat(cancelled.exemption(), equalTo(new UsageRecord.Exemption("cancelled")));
        assertThat(cancelled.quantityMillis(), equalTo(30L));

        // as on Serverless, the outcome is part of the key, not the end of the id
        assertThat(billed.id(), equalTo("es_esql_external_sources_cpu:node-1:deployment-1:2026-11-23T10:05:00Z"));
        assertThat(failed.id(), equalTo("es_esql_external_sources_cpu:node-1_failed:deployment-1:2026-11-23T10:05:00Z"));
        assertThat(cancelled.id(), equalTo("es_esql_external_sources_cpu:node-1_cancelled:deployment-1:2026-11-23T10:05:00Z"));
    }

    public void testOnlyExemptUsageBuildsOnlyExemptRecords() {
        List<UsageRecord> records = build(Map.of(Outcome.FAILED, execution(20_000_000)));
        assertThat(records, hasSize(1));
        assertThat(records.get(0).exemption(), notNullValue());
    }

    public void testRecordOrderDoesNotDependOnTheMap() {
        Map<Outcome, CpuComponents> usage = Map.of(
            Outcome.CANCELLED,
            execution(30_000_000),
            Outcome.FAILED,
            execution(20_000_000),
            Outcome.SUCCESS,
            execution(10_000_000)
        );
        assertThat(build(usage).stream().map(UsageRecord::quantityMillis).toList(), equalTo(List.of(10L, 20L, 30L)));
    }

    /** Every drain that is lost is logged, with the quantity of the usage that was dropped. */
    public void testIncompleteIdentityBuildsNothingAndLogsEveryLostDrain() {
        Map<Outcome, CpuComponents> usage = Map.of(Outcome.SUCCESS, execution(5_000_000));
        UsageSnapshot snapshot = new UsageSnapshot(DRAIN_TIME, usage);
        SourceIdentity noCluster = new SourceIdentity("node-1", "deployment-1", null, "aws", "eu-west-1");
        SourceIdentity noClusterNoRegion = new SourceIdentity("node-1", "deployment-1", " ", "aws", null);

        ErrorCounter first = new ErrorCounter(
            "usage-reporting identity-incomplete: deployment=\"deployment-1\" missing=\"cluster id\" quantity_ms=\"5\" "
                + "detail=\"usage records are not built and the usage of this drain is lost\"",
            3
        );
        ErrorCounter second = new ErrorCounter(
            "usage-reporting identity-incomplete: deployment=\"deployment-1\" missing=\"cluster id, region\" quantity_ms=\"5\" "
                + "detail=\"usage records are not built and the usage of this drain is lost\"",
            3
        );
        try (MockLog mockLog = MockLog.capture(HostedUsageRecordBuilder.class)) {
            mockLog.addExpectation(first);
            mockLog.addExpectation(second);
            for (int i = 0; i < 3; i++) {
                assertThat(builder.build(snapshot, noCluster, PERIOD, CREATION_TIME), empty());
            }
            for (int i = 0; i < 3; i++) {
                assertThat(builder.build(snapshot, noClusterNoRegion, PERIOD, CREATION_TIME), empty());
            }
            mockLog.assertAllExpectationsMatched();
        }
    }

    public void testRecoveredIdentityBuildsAgain() {
        UsageSnapshot snapshot = new UsageSnapshot(DRAIN_TIME, Map.of(Outcome.SUCCESS, execution(5_000_000)));
        SourceIdentity incomplete = new SourceIdentity("node-1", "deployment-1", null, "aws", "eu-west-1");

        assertThat(builder.build(snapshot, incomplete, PERIOD, CREATION_TIME), empty());
        assertThat(builder.build(snapshot, IDENTITY, PERIOD, CREATION_TIME), hasSize(1));
        assertThat(builder.build(snapshot, incomplete, PERIOD, CREATION_TIME), empty());
    }

    /** Counts the error events whose message contains a text: {@link MockLog} can say that an event was seen, not how often. */
    private static class ErrorCounter implements MockLog.LoggingExpectation {
        final AtomicInteger count = new AtomicInteger();
        private final String text;
        private final int expected;

        ErrorCounter(String text, int expected) {
            this.text = text;
            this.expected = expected;
        }

        @Override
        public void match(LogEvent event) {
            if (event.getLevel() == Level.ERROR && event.getMessage().getFormattedMessage().contains(text)) {
                count.incrementAndGet();
            }
        }

        @Override
        public void assertMatched() {
            assertThat("errors containing [" + text + "]", count.get(), equalTo(expected));
        }
    }

    /** The local flavor is complete with the node id alone, and the store needs nothing else to attribute a record. */
    public void testLocalIdentityBuildsRecordsFromTheNodeIdAlone() {
        SourceIdentity local = SourceIdentity.local("node-1");
        assertThat(local.isComplete(), equalTo(true));
        UsageSnapshot snapshot = new UsageSnapshot(DRAIN_TIME, Map.of(Outcome.SUCCESS, execution(5_000_000)));
        List<UsageRecord> records = builder.build(snapshot, local, PERIOD, CREATION_TIME);
        assertThat(records, hasSize(1));
        // a local identity has no deployment: the node id takes its place
        assertThat(records.get(0).id(), equalTo("es_esql_external_sources_cpu:node-1:node-1:2026-11-23T10:05:00Z"));
        assertThat(records.get(0).quantityMillis(), equalTo(5L));
        assertThat(records.get(0).exemption(), nullValue());
        assertThat(records.get(0).source(), equalTo(local));
    }

    public void testLocalIdentityNeedsTheNodeId() {
        assertThat(SourceIdentity.local(null).isComplete(), equalTo(false));
        assertThat(SourceIdentity.local(" ").isComplete(), equalTo(false));
    }

    /** A hosted identity with only a node id is not a local one: the flavor is explicit, so a missing Cloud value is still caught. */
    public void testHostedIdentityWithOnlyTheNodeIdIsStillIncomplete() {
        assertThat(new SourceIdentity("node-1", null, null, null, null).isComplete(), equalTo(false));
        assertThat(new SourceIdentity("node-1", null, null, null, null).local(), equalTo(false));
        UsageSnapshot snapshot = new UsageSnapshot(DRAIN_TIME, Map.of(Outcome.SUCCESS, execution(5_000_000)));
        try (MockLog mockLog = MockLog.capture(HostedUsageRecordBuilder.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "identity incomplete",
                    HostedUsageRecordBuilder.class.getCanonicalName(),
                    Level.ERROR,
                    "usage-reporting identity-incomplete:*"
                )
            );
            assertThat(builder.build(snapshot, new SourceIdentity("node-1", null, null, null, null), PERIOD, CREATION_TIME), empty());
            mockLog.assertAllExpectationsMatched();
        }
    }

    /** The store has no exemption field, so failed and cancelled usage is not built for it, billed usage still is. */
    public void testLocalIdentityNeverBuildsExemptRecords() {
        SourceIdentity local = SourceIdentity.local("node-1");
        Map<Outcome, CpuComponents> usage = Map.of(
            Outcome.SUCCESS,
            execution(5_000_000),
            Outcome.FAILED,
            execution(6_000_000),
            Outcome.CANCELLED,
            execution(7_000_000)
        );
        List<UsageRecord> records = builder.build(new UsageSnapshot(DRAIN_TIME, usage), local, PERIOD, CREATION_TIME);
        assertThat(records, hasSize(1));
        assertThat(records.get(0).exemption(), nullValue());
        assertThat(
            builder.build(
                new UsageSnapshot(DRAIN_TIME, Map.of(Outcome.FAILED, execution(6_000_000), Outcome.CANCELLED, execution(7_000_000))),
                local,
                PERIOD,
                CREATION_TIME
            ),
            empty()
        );
    }

    /** The label of the log lines is the deployment id when hosted and the node id when local, so a node's lines join. */
    public void testLogLabel() {
        assertThat(IDENTITY.logLabel(), equalTo("deployment-1"));
        assertThat(SourceIdentity.local("node-1").logLabel(), equalTo("node-1"));
    }

    /** A local identity has no Cloud values, so a blank node id is the only thing that can be missing, and the line says so. */
    public void testIncompleteLocalIdentityListsOnlyTheNodeId() {
        UsageSnapshot snapshot = new UsageSnapshot(DRAIN_TIME, Map.of(Outcome.SUCCESS, execution(5_000_000)));
        try (MockLog mockLog = MockLog.capture(HostedUsageRecordBuilder.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "identity incomplete",
                    HostedUsageRecordBuilder.class.getCanonicalName(),
                    Level.ERROR,
                    "usage-reporting identity-incomplete: deployment=\"unknown\" missing=\"node id\" quantity_ms=\"5\" "
                        + "detail=\"usage records are not built and the usage of this drain is lost\""
                )
            );
            assertThat(builder.build(snapshot, SourceIdentity.local(" "), PERIOD, CREATION_TIME), empty());
            mockLog.assertAllExpectationsMatched();
        }
    }
}
