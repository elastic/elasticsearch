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
import org.elasticsearch.action.support.TransportAction;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.injection.guice.Inject;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.transport.TransportService;

import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Writes usage records to the {@link UsageRecordStore}. Records with a {@link UsageRecord#violation()} are a caller bug:
 * they trip an assertion, or are dropped and logged.
 */
public class TransportStoreUsageAction extends TransportAction<StoreUsageAction.Request, ActionResponse.Empty> {

    private static final Logger logger = LogManager.getLogger(TransportStoreUsageAction.class);

    /** A type that is too long is logged by its start only. */
    private static final int MAX_LOGGED_TYPE_LENGTH = 100;

    private final UsageRecordStore store;

    @Inject
    public TransportStoreUsageAction(TransportService transportService, ActionFilters actionFilters, UsageRecordStore store) {
        super(StoreUsageAction.NAME, actionFilters, transportService.getTaskManager(), EsExecutors.DIRECT_EXECUTOR_SERVICE);
        this.store = store;
    }

    @Override
    protected void doExecute(Task task, StoreUsageAction.Request request, ActionListener<ActionResponse.Empty> listener) {
        store.write(indexableRecords(request.records()), listener.map(ignored -> ActionResponse.Empty.INSTANCE));
    }

    private static List<UsageRecord> indexableRecords(List<UsageRecord> records) {
        List<UsageRecord> indexable = new ArrayList<>(records.size());
        Map<String, Map<UsageRecord.Violation, Integer>> dropped = new TreeMap<>();
        for (UsageRecord record : records) {
            UsageRecord.Violation violation = record.violation();
            assert violation == null : "usage record of type [" + loggedType(record.type()) + "]: " + violation.description();
            if (violation == null) {
                indexable.add(record);
            } else {
                dropped.computeIfAbsent(loggedType(record.type()), t -> new EnumMap<>(UsageRecord.Violation.class))
                    .merge(violation, 1, Integer::sum);
            }
        }
        if (dropped.isEmpty() == false) {
            logger.warn(
                "dropped [{}] of [{}] usage records that cannot be indexed, counted per type and reason: {}",
                records.size() - indexable.size(),
                records.size(),
                dropped
            );
        }
        return indexable;
    }

    private static String loggedType(String type) {
        return type.length() <= MAX_LOGGED_TYPE_LENGTH ? type : type.substring(0, MAX_LOGGED_TYPE_LENGTH) + "...";
    }
}
