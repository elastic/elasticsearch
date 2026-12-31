/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.metering.usagestore.storage;

import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.action.bulk.BulkItemResponse;
import org.elasticsearch.action.bulk.BulkRequest;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.support.TransportActions;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.client.internal.OriginSettingClient;
import org.elasticsearch.cluster.ClusterChangedEvent;
import org.elasticsearch.cluster.ClusterStateListener;
import org.elasticsearch.cluster.block.ClusterBlockException;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.xpack.metering.usagestore.StoreUsageAction;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * The store over {@link StoreUsageAction#USAGE_INDEX}.
 * <p>
 * Writes a batch of usage records as one bulk, deduplicated by id.
 * Bulks run under {@link StoreUsageAction#METERING_ORIGIN} to grant access to the system index.
 */
public class IndexUsageRecordStore implements UsageRecordStore, ClusterStateListener {

    static final TimeValue WRITE_TIMEOUT = TimeValue.timeValueSeconds(30);

    private static final Logger logger = LogManager.getLogger(IndexUsageRecordStore.class);
    private static final int MAX_LOGGED_TYPE_LENGTH = 50;

    private final Client client;
    private final ClusterService clusterService;

    // records are stamped with the current cluster's uuid, restored snapshots might reference different clusters
    private volatile String clusterUUID;

    public IndexUsageRecordStore(Client client, ClusterService clusterService) {
        this.client = new OriginSettingClient(client, StoreUsageAction.METERING_ORIGIN);
        this.clusterService = clusterService;
        clusterService.addListener(this);
    }

    @Override
    public void clusterChanged(ClusterChangedEvent event) {
        // TODO(OPMS-6): also require min transport version metering_usage_store before turning the store ready.
        // Without that, a mixed-cluster old master can auto-create .metering-usage as a plain index.
        if (event.state().metadata().clusterUUIDCommitted()) {
            clusterUUID = event.state().metadata().clusterUUID();
            clusterService.removeListener(this);
        }
    }

    boolean ready() {
        return clusterUUID != null;
    }

    @Override
    public void write(List<StoreUsageAction.UsageRecord> records, ActionListener<Void> listener) {
        if (records.isEmpty()) {
            listener.onResponse(null);
            return;
        }
        String instanceGroupId = clusterUUID;
        if (instanceGroupId == null) {
            listener.onFailure(new ElasticsearchStatusException("store not ready, resend later", RestStatus.SERVICE_UNAVAILABLE));
            return;
        }
        BulkRequest bulk = new BulkRequest();
        bulk.timeout(WRITE_TIMEOUT);
        for (StoreUsageAction.UsageRecord record : records) {
            bulk.add(
                new IndexRequest(StoreUsageAction.USAGE_INDEX).id(record.id())
                    .opType(DocWriteRequest.OpType.CREATE)
                    .source(source(record, instanceGroupId))
            );
        }
        client.bulk(bulk, new ActionListener<>() {
            @Override
            public void onResponse(BulkResponse response) {
                completeBatch(records, response, listener);
            }

            @Override
            public void onFailure(Exception e) {
                listener.onFailure(retryTheBatch(e));
            }
        });
    }

    private static Map<String, Object> source(StoreUsageAction.UsageRecord record, String instanceGroupId) {
        Map<String, Object> source = new HashMap<>();
        source.put(UsageStoreIndex.USAGE_TYPE_FIELD, record.type());
        if (record.subType() != null) {
            source.put(UsageStoreIndex.SUB_TYPE_FIELD, record.subType());
        }
        source.put(UsageStoreIndex.USAGE_TIMESTAMP_FIELD, record.timestamp().toEpochMilli());
        source.put(UsageStoreIndex.QUANTITY_FIELD, record.quantity());
        source.put(UsageStoreIndex.INSTANCE_GROUP_ID_FIELD, instanceGroupId);
        return source;
    }

    /**
     * The outcome of the batch is one of:
     * <ul>
     *  <li>success: every record is stored, a duplicate (409), or dropped
     *  <li>retryable failure: fails the whole batch
     *  <li>permanent item failure (mapping, security): a store bug; the record is dropped and logged (aggregated)
     * </ul>
     */
    private static void completeBatch(List<StoreUsageAction.UsageRecord> records, BulkResponse response, ActionListener<Void> listener) {
        BulkItemResponse.Failure retryable = null;
        BulkItemResponse.Failure firstDropped = null;
        int droppedCount = 0;
        Map<String, Map<String, Integer>> dropped = new TreeMap<>();
        for (BulkItemResponse item : response.getItems()) {
            if (item.isFailed() == false) {
                continue;
            }
            BulkItemResponse.Failure failure = item.getFailure();
            if (failure.getStatus() == RestStatus.CONFLICT) {
                continue; // a duplicate
            }
            if (isRetryable(failure)) {
                if (retryable == null) {
                    retryable = failure;
                }
            } else {
                droppedCount++;
                if (firstDropped == null) {
                    firstDropped = failure;
                }
                String type = loggedType(records.get(item.getItemId()).type());
                dropped.computeIfAbsent(type, t -> new TreeMap<>())
                    .merge(ExceptionsHelper.unwrapCause(failure.getCause()).getClass().getSimpleName(), 1, Integer::sum);
            }
        }
        if (droppedCount > 0) {
            logger.warn(
                "dropped [{}] of [{}] usage records that the usage store rejected: {}; first failure: [{}]",
                droppedCount,
                records.size(),
                dropped,
                firstDropped.getMessage()
            );
        }
        if (retryable != null) {
            listener.onFailure(retryTheBatch(retryable.getCause()));
        } else {
            listener.onResponse(null);
        }
    }

    /**
     * Whether the failed record may succeed on a resend.
     */
    static boolean isRetryable(BulkItemResponse.Failure failure) {
        Throwable cause = ExceptionsHelper.unwrapCause(failure.getCause());
        if (TransportActions.isShardNotAvailableException(cause) || cause instanceof ClusterBlockException) {
            return true;
        }
        RestStatus status = failure.getStatus();
        return status == RestStatus.TOO_MANY_REQUESTS || status.getStatus() >= 500;
    }

    private static ElasticsearchStatusException retryTheBatch(Throwable cause) {
        return new ElasticsearchStatusException("failed to store usage, resend later", RestStatus.TOO_MANY_REQUESTS, cause);
    }

    private static String loggedType(String type) {
        return type.length() <= MAX_LOGGED_TYPE_LENGTH ? type : type.substring(0, MAX_LOGGED_TYPE_LENGTH) + "...";
    }
}
