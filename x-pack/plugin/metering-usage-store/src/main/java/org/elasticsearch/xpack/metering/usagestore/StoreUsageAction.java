/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.metering.usagestore;

import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.ActionRequestValidationException;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.support.TransportAction;
import org.elasticsearch.common.io.stream.StreamOutput;

import java.util.List;
import java.util.Objects;

/**
 * Writes a batch of usage records to the on-prem usage store, on the local node only. On failure, resend the whole batch.
 * <p>
 * Internal callers extend this plugin and must use the {@link #METERING_ORIGIN metering origin}:
 * <pre>{@code
 * Client meteringClient = new OriginSettingClient(client, StoreUsageAction.METERING_ORIGIN);
 * meteringClient.execute(StoreUsageAction.INSTANCE, new StoreUsageAction.Request(records), listener);
 * }</pre>
 */
public class StoreUsageAction extends ActionType<ActionResponse.Empty> {

    public static final String NAME = "cluster:admin/xpack/metering/usage/write";
    public static final StoreUsageAction INSTANCE = new StoreUsageAction();

    /** The origin of internal callers, run as the internal {@code _xpack} user. Repeated in the security plugin's AuthorizationUtils. */
    public static final String METERING_ORIGIN = "metering";

    private StoreUsageAction() {
        super(NAME);
    }

    public static class Request extends ActionRequest {

        private final List<UsageRecord> records;

        public Request(List<UsageRecord> records) {
            this.records = List.copyOf(Objects.requireNonNull(records, "records"));
        }

        public List<UsageRecord> records() {
            return records;
        }

        /** Internal callers are trusted, see {@link UsageRecord#violation()}. */
        @Override
        public ActionRequestValidationException validate() {
            return null;
        }

        @Override
        public void writeTo(StreamOutput out) {
            TransportAction.localOnly();
        }
    }
}
