/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.metering.usagestore.storage;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.metering.usagestore.StoreUsageAction;
import org.elasticsearch.xpack.metering.usagestore.transport.GetUsageTotalsAction;

import java.time.LocalDate;
import java.util.List;
import java.util.Map;

/**
 * The store behind the usage record actions.
 */
public interface UsageRecordStore {

    /**
     * Stores a batch of records that passed validation.
     * In case of failures, the whole batch should be resent.
     */
    void write(List<StoreUsageAction.UsageRecord> records, ActionListener<Void> listener);

    /**
     * Totals and first usage per instance group id and usage type, of all time or of the UTC day range
     * {@code [since, until)}. An empty or missing index is no usage.
     */
    void read(
        @Nullable LocalDate since,
        @Nullable LocalDate until,
        ActionListener<Map<String, Map<String, GetUsageTotalsAction.UsageTotal>>> listener
    );
}
