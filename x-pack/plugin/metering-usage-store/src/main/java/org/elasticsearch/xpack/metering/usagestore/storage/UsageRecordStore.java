/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.metering.usagestore.storage;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.xpack.metering.usagestore.StoreUsageAction;

import java.util.List;

/**
 * The store behind the usage record actions.
 */
public interface UsageRecordStore {

    /**
     * Stores a batch of records that passed validation.
     * In case of failures, the whole batch should be resent.
     */
    void write(List<StoreUsageAction.UsageRecord> records, ActionListener<Void> listener);
}
