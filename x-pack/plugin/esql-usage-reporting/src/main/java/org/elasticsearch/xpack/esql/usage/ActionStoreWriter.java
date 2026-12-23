/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.usage;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.client.internal.OriginSettingClient;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.xpack.metering.usagestore.StoreUsageAction;

import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

/**
 * Writes to the on-prem usage store by calling its local-only transport action with the metering origin, which is what lets a
 * scheduler thread of this plugin pass the store's authorization.
 * <p>
 * The store says a batch was taken by answering, and anything else by failing: the batch may or may not have been stored, so the
 * caller resends all of it with the same ids. A failure that means "not ready, try later" (429 or 503) is reported as
 * {@link Outcome#RETRY}, which the publisher treats as the expected state of a store that is not open yet at node start; any other
 * failure is thrown and is a retry as well, but a warning from the first time. A wait that times out is thrown as a
 * {@link java.util.concurrent.TimeoutException} (it is not an answer of the store).
 */
final class ActionStoreWriter implements StoreWriter {

    private final Client meteringClient;

    ActionStoreWriter(Client client) {
        this.meteringClient = new OriginSettingClient(client, StoreUsageAction.METERING_ORIGIN);
    }

    @Override
    public Outcome write(List<StoreRecord> records, TimeValue timeout) throws Exception {
        List<StoreUsageAction.UsageRecord> storeRecords = records.stream()
            .map(r -> new StoreUsageAction.UsageRecord(r.id(), r.usageTimestamp(), r.type(), null, r.quantityMillis()))
            .toList();
        PlainActionFuture<ActionResponse.Empty> future = new PlainActionFuture<>();
        meteringClient.execute(StoreUsageAction.INSTANCE, new StoreUsageAction.Request(storeRecords), future);
        try {
            // Blocks the reporter thread, never a transport or search thread. A wait that times out throws a TimeoutException and an
            // interrupt throws an InterruptedException: both go to the publisher, which counts and handles them as such.
            future.get(timeout.millis(), TimeUnit.MILLISECONDS);
            return Outcome.DONE;
        } catch (ExecutionException e) {
            Throwable failure = ExceptionsHelper.unwrapCause(e.getCause());
            RestStatus status = ExceptionsHelper.status(failure);
            if (status == RestStatus.TOO_MANY_REQUESTS || status == RestStatus.SERVICE_UNAVAILABLE) {
                return Outcome.RETRY;
            }
            if (failure instanceof Exception exception) {
                throw exception;
            }
            throw e;
        }
    }
}
