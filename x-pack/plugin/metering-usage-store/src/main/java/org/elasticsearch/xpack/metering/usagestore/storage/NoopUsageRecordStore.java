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
 * The store where the on-prem usage store is disabled: the APIs stay available, but nothing is stored.
 */
public enum NoopUsageRecordStore implements UsageRecordStore {
    INSTANCE;

    @Override
    public void write(List<StoreUsageAction.UsageRecord> records, ActionListener<Void> listener) {
        listener.onResponse(null);
    }

    @Override
    public void read(
        @Nullable LocalDate since,
        @Nullable LocalDate until,
        ActionListener<Map<String, Map<String, GetUsageTotalsAction.UsageTotal>>> listener
    ) {
        listener.onResponse(Map.of());
    }
}
