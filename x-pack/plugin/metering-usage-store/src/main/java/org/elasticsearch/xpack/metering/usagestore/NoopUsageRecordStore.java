/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.metering.usagestore;

import org.elasticsearch.action.ActionListener;

import java.util.List;

/**
 * The store where the on-prem usage store is disabled: the APIs stay available, but nothing is stored.
 */
enum NoopUsageRecordStore implements UsageRecordStore {
    INSTANCE;

    @Override
    public void write(List<UsageRecord> records, ActionListener<Void> listener) {
        listener.onResponse(null);
    }
}
