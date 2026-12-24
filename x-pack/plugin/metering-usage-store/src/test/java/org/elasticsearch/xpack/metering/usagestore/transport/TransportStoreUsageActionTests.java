/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.metering.usagestore.transport;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.core.LogEvent;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.test.MockUtils;
import org.elasticsearch.xpack.metering.usagestore.StoreUsageAction;
import org.elasticsearch.xpack.metering.usagestore.storage.UsageRecordStore;

import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;

public class TransportStoreUsageActionTests extends ESTestCase {

    /**
     * Internal callers are trusted: nothing but {@link StoreUsageAction.UsageRecord#violation()} is checked, the REST rules don't apply.
     */
    public void testRecordsOutsideTheRestRulesPassThrough() throws Exception {
        List<StoreUsageAction.UsageRecord> records = new ArrayList<>();
        records.add(new StoreUsageAction.UsageRecord("negative", Instant.now(), "workflows", null, -1));
        records.add(new StoreUsageAction.UsageRecord("ancient", Instant.EPOCH, "workflows", null, 1));
        records.add(new StoreUsageAction.UsageRecord("far-ahead", Instant.parse("2999-01-01T00:00:00Z"), "workflows", null, 1));
        records.add(new StoreUsageAction.UsageRecord("empty-type", Instant.now(), "", null, 1));
        records.add(new StoreUsageAction.UsageRecord("sub-typed", Instant.now(), "workflows", "managed", 1));
        for (int i = records.size(); i < 1001; i++) {
            records.add(new StoreUsageAction.UsageRecord("id-" + i, Instant.now(), "workflows", null, i));
        }
        CapturingStore store = new CapturingStore();
        assertThat(execute(store, records), sameInstance(ActionResponse.Empty.INSTANCE));
        assertThat(store.written, equalTo(records));
        // without a violation, the batch is passed on as is, not copied
        assertThat(TransportStoreUsageAction.indexableRecords(records), sameInstance(records));
    }

    /** A violation is a bug of the caller: with assertions enabled it throws, and nothing reaches the store. */
    public void testAViolationOfTheRulesTripsAnAssertion() {
        Map<StoreUsageAction.UsageRecord.Violation, StoreUsageAction.UsageRecord> violations = Map.of(
            StoreUsageAction.UsageRecord.Violation.EMPTY_ID,
            new StoreUsageAction.UsageRecord("", Instant.now(), "workflows", null, 1),
            StoreUsageAction.UsageRecord.Violation.ID_TOO_LONG,
            new StoreUsageAction.UsageRecord("a".repeat(513), Instant.now(), "workflows", null, 1),
            StoreUsageAction.UsageRecord.Violation.TYPE_TOO_LONG,
            new StoreUsageAction.UsageRecord("id-1", Instant.now(), "a".repeat(32767), null, 1),
            StoreUsageAction.UsageRecord.Violation.EMPTY_SUB_TYPE,
            new StoreUsageAction.UsageRecord("id-1", Instant.now(), "workflows", "", 1),
            StoreUsageAction.UsageRecord.Violation.SUB_TYPE_TOO_LONG,
            new StoreUsageAction.UsageRecord("id-1", Instant.now(), "workflows", "a".repeat(32767), 1)
        );
        assertThat(violations.keySet(), equalTo(Set.of(StoreUsageAction.UsageRecord.Violation.values())));
        violations.forEach((violation, invalid) -> {
            CapturingStore store = new CapturingStore();
            List<StoreUsageAction.UsageRecord> records = List.of(
                new StoreUsageAction.UsageRecord("valid", Instant.now(), "workflows", null, 1),
                invalid
            );
            AssertionError e = expectThrows(AssertionError.class, () -> execute(store, records));
            assertThat(e.getMessage(), containsString(violation.description()));
            assertThat(store.written, nullValue());
        });
    }

    /** Without assertions, records with a violation are dropped, logged in one WARN per batch. */
    public void testAViolationIsDroppedWithOneWarnPerBatch() {
        StoreUsageAction.UsageRecord valid = new StoreUsageAction.UsageRecord("valid", Instant.now(), "workflows", null, 1);
        StoreUsageAction.UsageRecord validAfterAViolation = new StoreUsageAction.UsageRecord(
            "valid-2",
            Instant.now(),
            "workflows",
            "managed",
            1
        );
        List<StoreUsageAction.UsageRecord> records = List.of(
            valid,
            new StoreUsageAction.UsageRecord("", Instant.now(), "workflows", null, 1),
            new StoreUsageAction.UsageRecord("a".repeat(513), Instant.now(), "workflows", null, 1),
            new StoreUsageAction.UsageRecord("id-1", Instant.now(), "workflows", "", 1),
            new StoreUsageAction.UsageRecord("id-2", Instant.now(), "workflows", "a".repeat(32767), 1),
            validAfterAViolation,
            new StoreUsageAction.UsageRecord("id-1", Instant.now(), "a".repeat(32767), null, 1)
        );
        String droppedPerType = "{"
            + "a".repeat(50)
            + "...={TYPE_TOO_LONG=1}, workflows={EMPTY_ID=1, ID_TOO_LONG=1, EMPTY_SUB_TYPE=1, SUB_TYPE_TOO_LONG=1}}";
        String expected = "dropped [5] of [7] usage records that cannot be indexed, counted per type and reason: " + droppedPerType;
        try (MockLog mockLog = MockLog.capture(TransportStoreUsageAction.class)) {
            mockLog.addExpectation(new MockLog.LoggingExpectation() {
                private final List<String> warnings = new ArrayList<>();

                @Override
                public void match(LogEvent event) {
                    if (event.getLevel() == Level.WARN) {
                        warnings.add(event.getMessage().getFormattedMessage());
                    }
                }

                @Override
                public void assertMatched() {
                    assertThat(warnings, equalTo(List.of(expected)));
                }
            });
            assertThat(TransportStoreUsageAction.indexableRecords(records), equalTo(List.of(valid, validAfterAViolation)));
            mockLog.assertAllExpectationsMatched();
        }
    }

    public void testAFailureOfTheStoreFailsTheBatch() {
        RuntimeException failure = new RuntimeException("simulated");
        UsageRecordStore store = new UsageRecordStore() {
            @Override
            public void write(List<StoreUsageAction.UsageRecord> records, ActionListener<Void> listener) {
                listener.onFailure(failure);
            }

            @Override
            public void read(
                LocalDate since,
                LocalDate until,
                ActionListener<Map<String, Map<String, GetUsageTotalsAction.UsageTotal>>> listener
            ) {
                throw new UnsupportedOperationException();
            }
        };
        ExecutionException e = expectThrows(
            ExecutionException.class,
            () -> execute(store, List.of(new StoreUsageAction.UsageRecord("id-1", Instant.now(), "workflows", null, 1)))
        );
        assertThat(e.getCause(), sameInstance(failure));
    }

    private static ActionResponse.Empty execute(UsageRecordStore store, List<StoreUsageAction.UsageRecord> records) throws Exception {
        TransportStoreUsageAction action = new TransportStoreUsageAction(
            MockUtils.setupTransportServiceWithThreadpoolExecutor(),
            new ActionFilters(Set.of()),
            store
        );
        PlainActionFuture<ActionResponse.Empty> future = new PlainActionFuture<>();
        action.doExecute(null, new StoreUsageAction.Request(records), future);
        return future.get();
    }

    private static class CapturingStore implements UsageRecordStore {
        private List<StoreUsageAction.UsageRecord> written;

        @Override
        public void write(List<StoreUsageAction.UsageRecord> records, ActionListener<Void> listener) {
            assertThat("one write per batch", written, nullValue());
            written = records;
            listener.onResponse(null);
        }

        @Override
        public void read(
            LocalDate since,
            LocalDate until,
            ActionListener<Map<String, Map<String, GetUsageTotalsAction.UsageTotal>>> listener
        ) {
            throw new UnsupportedOperationException();
        }
    }
}
