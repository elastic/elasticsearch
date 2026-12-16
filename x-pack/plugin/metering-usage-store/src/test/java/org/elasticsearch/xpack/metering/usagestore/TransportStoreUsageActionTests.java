/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.metering.usagestore;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.MockUtils;

import java.time.Instant;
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

    /** Internal callers are trusted: nothing but {@link UsageRecord#violation()} is checked, the REST rules don't apply. */
    public void testRecordsOutsideTheRestRulesPassThrough() throws Exception {
        List<UsageRecord> records = new ArrayList<>();
        records.add(new UsageRecord("workflows", "negative", Instant.now(), -1));
        records.add(new UsageRecord("workflows", "ancient", Instant.EPOCH, 1));
        records.add(new UsageRecord("workflows", "far-ahead", Instant.parse("2999-01-01T00:00:00Z"), 1));
        records.add(new UsageRecord("", "empty-type", Instant.now(), 1));
        for (int i = records.size(); i < 1001; i++) {
            records.add(new UsageRecord("workflows", "id-" + i, Instant.now(), i));
        }
        CapturingStore store = new CapturingStore();
        assertThat(execute(store, records), sameInstance(ActionResponse.Empty.INSTANCE));
        assertThat(store.written, equalTo(records));
    }

    /** A violation is a bug of the caller: with assertions enabled it throws, and nothing reaches the store. */
    public void testAViolationOfTheRulesTripsAnAssertion() {
        Map<UsageRecord.Violation, UsageRecord> violations = Map.of(
            UsageRecord.Violation.EMPTY_ID,
            new UsageRecord("workflows", "", Instant.now(), 1),
            UsageRecord.Violation.ID_TOO_LONG,
            new UsageRecord("workflows", "a".repeat(503), Instant.now(), 1),
            UsageRecord.Violation.TYPE_TOO_LONG,
            new UsageRecord("a".repeat(32767), "id-1", Instant.now(), 1),
            UsageRecord.Violation.INVALID_ID,
            new UsageRecord("workflows", "id-€", Instant.now(), 1),
            UsageRecord.Violation.INVALID_TYPE,
            new UsageRecord("workflows-€", "id-1", Instant.now(), 1)
        );
        assertThat(violations.keySet(), equalTo(Set.of(UsageRecord.Violation.values())));
        violations.forEach((violation, invalid) -> {
            CapturingStore store = new CapturingStore();
            List<UsageRecord> records = List.of(new UsageRecord("workflows", "valid", Instant.now(), 1), invalid);
            AssertionError e = expectThrows(AssertionError.class, () -> execute(store, records));
            assertThat(e.getMessage(), containsString(violation.description()));
            assertThat(store.written, nullValue());
        });
    }

    public void testAFailureOfTheStoreFailsTheBatch() {
        RuntimeException failure = new RuntimeException("simulated");
        UsageRecordStore store = (records, listener) -> listener.onFailure(failure);
        ExecutionException e = expectThrows(
            ExecutionException.class,
            () -> execute(store, List.of(new UsageRecord("workflows", "id-1", Instant.now(), 1)))
        );
        assertThat(e.getCause(), sameInstance(failure));
    }

    private static ActionResponse.Empty execute(UsageRecordStore store, List<UsageRecord> records) throws Exception {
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
        private List<UsageRecord> written;

        @Override
        public void write(List<UsageRecord> records, ActionListener<Void> listener) {
            assertThat("one write per batch", written, nullValue());
            written = records;
            listener.onResponse(null);
        }
    }
}
