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
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.action.support.TransportActions;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.client.internal.OriginSettingClient;
import org.elasticsearch.cluster.ClusterChangedEvent;
import org.elasticsearch.cluster.ClusterStateListener;
import org.elasticsearch.cluster.block.ClusterBlockException;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.index.query.RangeQueryBuilder;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.search.aggregations.AggregationBuilders;
import org.elasticsearch.search.aggregations.bucket.terms.Terms;
import org.elasticsearch.search.aggregations.bucket.terms.TermsAggregationBuilder;
import org.elasticsearch.search.aggregations.metrics.Min;
import org.elasticsearch.search.aggregations.metrics.Sum;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.xpack.metering.usagestore.StoreUsageAction;
import org.elasticsearch.xpack.metering.usagestore.transport.GetUsageTotalsAction;

import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * The store over {@link StoreUsageAction#USAGE_INDEX}.
 * <p>
 * Writes a batch of usage records as one bulk, deduplicated by id.
 * Reads totals and first usage per instance group and usage type via aggregations.
 * Bulks and searches run under {@link StoreUsageAction#METERING_ORIGIN} to grant access to the system index.
 */
public class IndexUsageRecordStore implements UsageRecordStore, ClusterStateListener {

    static final TimeValue WRITE_TIMEOUT = TimeValue.timeValueSeconds(30);
    static final TimeValue READ_TIMEOUT = TimeValue.timeValueSeconds(30);

    static final int MAX_INSTANCE_GROUPS = 10;
    static final int MAX_USAGE_TYPES = 50;

    static final String INSTANCE_GROUPS_AGG = "instance_groups";
    static final String USAGE_TYPES_AGG = "usage_types";
    static final String TOTAL_AGG = "total";
    static final String FIRST_USAGE_AGG = "first_usage";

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

    @Override
    public void read(
        @Nullable LocalDate since,
        @Nullable LocalDate until,
        ActionListener<Map<String, Map<String, GetUsageTotalsAction.UsageTotal>>> listener
    ) {
        if (clusterUUID == null) {
            listener.onFailure(new ElasticsearchStatusException("store not ready, try later", RestStatus.SERVICE_UNAVAILABLE));
            return;
        }
        client.search(totalsSearch(since, until), new ActionListener<>() {
            @Override
            public void onResponse(SearchResponse response) {
                // the search action releases the response after onResponse returns (ActionListener.respondAndRelease)
                Map<String, Map<String, GetUsageTotalsAction.UsageTotal>> totals;
                try {
                    totals = parseTotals(response);
                } catch (Exception e) {
                    listener.onFailure(e);
                    return;
                }
                listener.onResponse(totals);
            }

            @Override
            public void onFailure(Exception e) {
                if (ExceptionsHelper.unwrapCause(e) instanceof IndexNotFoundException) {
                    listener.onResponse(Map.of());
                } else {
                    listener.onFailure(new ElasticsearchStatusException("failed to read usage totals", RestStatus.SERVICE_UNAVAILABLE, e));
                }
            }
        });
    }

    static SearchRequest totalsSearch(@Nullable LocalDate since, @Nullable LocalDate until) {
        SearchSourceBuilder source = new SearchSourceBuilder().size(0).trackTotalHits(false).timeout(READ_TIMEOUT);
        if (since != null || until != null) {
            RangeQueryBuilder range = QueryBuilders.rangeQuery(UsageStoreIndex.USAGE_TIMESTAMP_FIELD);
            if (since != null) {
                range.gte(since.atStartOfDay(ZoneOffset.UTC).toInstant().toEpochMilli());
            }
            if (until != null) {
                range.lt(until.atStartOfDay(ZoneOffset.UTC).toInstant().toEpochMilli());
            }
            source.query(range);
        }
        TermsAggregationBuilder usageTypes = AggregationBuilders.terms(USAGE_TYPES_AGG)
            .field(UsageStoreIndex.USAGE_TYPE_FIELD)
            .size(MAX_USAGE_TYPES)
            .subAggregation(AggregationBuilders.sum(TOTAL_AGG).field(UsageStoreIndex.QUANTITY_FIELD))
            .subAggregation(AggregationBuilders.min(FIRST_USAGE_AGG).field(UsageStoreIndex.USAGE_TIMESTAMP_FIELD));
        source.aggregation(
            AggregationBuilders.terms(INSTANCE_GROUPS_AGG)
                .field(UsageStoreIndex.INSTANCE_GROUP_ID_FIELD)
                .size(MAX_INSTANCE_GROUPS)
                .subAggregation(usageTypes)
        );
        SearchRequest request = new SearchRequest(StoreUsageAction.USAGE_INDEX);
        request.source(source);
        request.allowPartialSearchResults(false);
        return request;
    }

    static Map<String, Map<String, GetUsageTotalsAction.UsageTotal>> parseTotals(SearchResponse response) {
        if (response.getAggregations() == null) {
            return Map.of();
        }
        Terms instanceGroups = response.getAggregations().get(INSTANCE_GROUPS_AGG);
        if (instanceGroups == null) {
            return Map.of();
        }
        requireNoOtherBuckets(instanceGroups, "instance groups");
        Map<String, Map<String, GetUsageTotalsAction.UsageTotal>> totals = new HashMap<>();
        for (Terms.Bucket instanceGroup : instanceGroups.getBuckets()) {
            Terms usageTypes = instanceGroup.getAggregations().get(USAGE_TYPES_AGG);
            requireNoOtherBuckets(usageTypes, "usage types");
            Map<String, GetUsageTotalsAction.UsageTotal> byType = new HashMap<>();
            for (Terms.Bucket usageType : usageTypes.getBuckets()) {
                Sum total = usageType.getAggregations().get(TOTAL_AGG);
                Min firstUsage = usageType.getAggregations().get(FIRST_USAGE_AGG);
                byType.put(usageType.getKeyAsString(), new GetUsageTotalsAction.UsageTotal((long) total.value(), utcDay(firstUsage)));
            }
            totals.put(instanceGroup.getKeyAsString(), byType);
        }
        return totals;
    }

    private static void requireNoOtherBuckets(Terms terms, String level) {
        if (terms.getSumOfOtherDocCounts() > 0) {
            throw new ElasticsearchStatusException(
                "too many distinct {}; the usage store can report at most [{}] instance groups and [{}] usage types",
                RestStatus.BAD_REQUEST,
                level,
                MAX_INSTANCE_GROUPS,
                MAX_USAGE_TYPES
            );
        }
    }

    private static LocalDate utcDay(Min min) {
        return Instant.ofEpochMilli((long) min.value()).atZone(ZoneOffset.UTC).toLocalDate();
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
