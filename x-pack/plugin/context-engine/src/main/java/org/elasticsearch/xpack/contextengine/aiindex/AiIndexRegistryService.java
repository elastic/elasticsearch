/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.contextengine.aiindex;

import org.elasticsearch.Build;
import org.elasticsearch.ResourceNotFoundException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.action.DocWriteResponse;
import org.elasticsearch.action.delete.DeleteRequest;
import org.elasticsearch.action.delete.DeleteResponse;
import org.elasticsearch.action.get.GetRequest;
import org.elasticsearch.action.get.GetResponse;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.client.internal.OriginSettingClient;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.IndexNotFoundException;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.indices.ExecutorNames;
import org.elasticsearch.indices.SystemIndexDescriptor;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.aggregations.AggregationBuilders;
import org.elasticsearch.search.aggregations.bucket.SingleBucketAggregation;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.search.sort.SortOrder;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.function.LongSupplier;

import static org.elasticsearch.xcontent.XContentFactory.jsonBuilder;
import static org.elasticsearch.xpack.core.ClientHelper.CONTEXT_ENGINE_ORIGIN;

/**
 * Reads and writes the AI index registry, which is a managed system index that only this plugin can access.
 */
public class AiIndexRegistryService {

    public static final String AI_INDICES_ALIAS_NAME = ".context-engine-ai-indices";
    public static final String AI_INDICES_CONCRETE_INDEX_NAME = AI_INDICES_ALIAS_NAME + "-1";
    public static final String AI_INDICES_INDEX_NAME_PATTERN = AI_INDICES_ALIAS_NAME + "-*";

    private static final int INDEX_FORMAT = 1;
    private static final int MAPPINGS_VERSION = 1;

    /** A list returns every record in a space, up to the default {@code index.max_result_window}. */
    static final int MAX_LIST_SIZE = 10_000;

    private final Client clientWithOrigin;
    private final LongSupplier currentTimeMillis;

    public AiIndexRegistryService(Client client) {
        this(client, System::currentTimeMillis);
    }

    AiIndexRegistryService(Client client, LongSupplier currentTimeMillis) {
        this.clientWithOrigin = new OriginSettingClient(client, CONTEXT_ENGINE_ORIGIN);
        this.currentTimeMillis = currentTimeMillis;
    }

    public static SystemIndexDescriptor getSystemIndexDescriptor() {
        return SystemIndexDescriptor.builder()
            .setIndexPattern(AI_INDICES_INDEX_NAME_PATTERN)
            .setPrimaryIndex(AI_INDICES_CONCRETE_INDEX_NAME)
            .setAliasName(AI_INDICES_ALIAS_NAME)
            .setDescription("Contains the Context Engine AI index registry")
            .setMappings(getIndexMappings())
            .setSettings(getIndexSettings())
            .setIndexFormat(INDEX_FORMAT)
            .setOrigin(CONTEXT_ENGINE_ORIGIN)
            .setThreadPools(ExecutorNames.DEFAULT_SYSTEM_INDEX_THREAD_POOLS)
            .build();
    }

    private static Settings getIndexSettings() {
        return Settings.builder()
            .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
            .put(IndexMetadata.SETTING_AUTO_EXPAND_REPLICAS, "0-1")
            .put(IndexMetadata.SETTING_PRIORITY, 100)
            .put(IndexMetadata.INDEX_FORMAT_SETTING.getKey(), INDEX_FORMAT)
            .build();
    }

    static XContentBuilder getIndexMappings() {
        try {
            final XContentBuilder builder = jsonBuilder();
            builder.startObject();
            {
                builder.startObject("_meta");
                builder.field("version", Build.current().version());
                builder.field(SystemIndexDescriptor.VERSION_META_KEY, MAPPINGS_VERSION);
                builder.endObject();

                builder.field("dynamic", "strict");
                builder.startObject("properties");
                {
                    field(builder, AiIndex.ID_FIELD.getPreferredName(), "keyword");
                    field(builder, AiIndex.SPACE_FIELD.getPreferredName(), "keyword");
                    field(builder, AiIndexProperties.DESCRIPTION_FIELD.getPreferredName(), "text");
                    field(builder, AiIndexProperties.MANAGED_FIELD.getPreferredName(), "boolean");
                    field(builder, AiIndexProperties.MEMORY_ENABLED_FIELD.getPreferredName(), "boolean");
                    field(builder, AiIndex.DATE_CREATED_FIELD.getPreferredName(), "date");
                    field(builder, AiIndex.DATE_MODIFIED_FIELD.getPreferredName(), "date");
                    reference(builder, AiIndexProperties.DEST_FIELD.getPreferredName());
                    reference(builder, AiIndexProperties.AUTOMATIONS_FIELD.getPreferredName());
                    reference(builder, AiIndexProperties.SOURCES_FIELD.getPreferredName());
                    reference(builder, AiIndexProperties.TRACES_FIELD.getPreferredName());

                    builder.startObject(AiIndexProperties.FEEDBACK_ANALYSIS_FIELD.getPreferredName());
                    builder.startObject("properties");
                    {
                        field(builder, AiIndexFeedbackAnalysis.ENABLED_FIELD.getPreferredName(), "boolean");
                        field(builder, AiIndexFeedbackAnalysis.AGENT_ID_FIELD.getPreferredName(), "keyword");

                        builder.startObject(AiIndexFeedbackAnalysis.SCHEDULE_FIELD.getPreferredName());
                        builder.startObject("properties");
                        field(builder, AiIndexFeedbackAnalysis.INTERVAL_FIELD.getPreferredName(), "keyword");
                        builder.endObject();
                        builder.endObject();

                        builder.startObject(AiIndexFeedbackAnalysis.SIGNAL_TIME_RANGE_FIELD.getPreferredName());
                        builder.startObject("properties");
                        field(builder, AiIndexFeedbackAnalysis.TYPE_FIELD.getPreferredName(), "keyword");
                        field(builder, AiIndexFeedbackAnalysis.FROM_FIELD.getPreferredName(), "keyword");
                        builder.endObject();
                        builder.endObject();

                        builder.startObject(AiIndexFeedbackAnalysis.SIGNAL_FILTER_FIELD.getPreferredName());
                        builder.field("type", "keyword");
                        builder.field("index", false);
                        builder.field("doc_values", false);
                        builder.endObject();

                        field(builder, AiIndexFeedbackAnalysis.ALLOWED_ACTIONS_FIELD.getPreferredName(), "keyword");
                    }
                    builder.endObject();
                    builder.endObject();

                    builder.startObject(AiIndexProperties.DREAMING_FIELD.getPreferredName());
                    builder.field("type", "object");
                    builder.field("enabled", false);
                    builder.endObject();
                }
                builder.endObject();
            }
            builder.endObject();
            return builder;
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to build " + AI_INDICES_CONCRETE_INDEX_NAME + " index mappings", e);
        }
    }

    private static void field(XContentBuilder builder, String name, String type) throws IOException {
        builder.startObject(name);
        builder.field("type", type);
        builder.endObject();
    }

    private static void reference(XContentBuilder builder, String name) throws IOException {
        builder.startObject(name);
        builder.startObject("properties");
        field(builder, AiIndexReference.TYPE_FIELD.getPreferredName(), "keyword");
        field(builder, AiIndexReference.VALUE_FIELD.getPreferredName(), "keyword");
        builder.endObject();
        builder.endObject();
    }

    /**
     * Returns the record for {@code id} in {@code space}, or fails with a {@link ResourceNotFoundException}.
     */
    public void get(String id, String space, ActionListener<AiIndex> listener) {
        getDocument(id, space, listener.delegateFailureAndWrap((delegate, getResponse) -> {
            if (getResponse == null) {
                delegate.onFailure(notFound(id, space));
                return;
            }
            delegate.onResponse(parse(getResponse.getSourceAsBytesRef()));
        }));
    }

    /**
     * Creates or replaces the record for {@code id} in {@code space}. A replaced record keeps its creation date. With
     * {@code create} the request fails with a version conflict when the record already exists, as it also does when another
     * request writes the record at the same time.
     */
    public void put(
        String id,
        String space,
        AiIndexProperties properties,
        boolean create,
        ActionListener<DocWriteResponse.Result> listener
    ) {
        if (create) {
            index(id, space, properties, null, listener);
            return;
        }
        getDocument(
            id,
            space,
            listener.delegateFailureAndWrap((delegate, getResponse) -> index(id, space, properties, getResponse, delegate))
        );
    }

    private void index(
        String id,
        String space,
        AiIndexProperties properties,
        @Nullable GetResponse existing,
        ActionListener<DocWriteResponse.Result> listener
    ) {
        try {
            final Instant now = Instant.ofEpochMilli(currentTimeMillis.getAsLong());
            final Instant dateCreated = existing == null ? now : parse(existing.getSourceAsBytesRef()).dateCreated();
            final AiIndex aiIndex = new AiIndex(id, space, properties, dateCreated, now);
            final IndexRequest indexRequest = new IndexRequest(AI_INDICES_ALIAS_NAME).id(AiIndex.docId(id, space))
                .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE)
                .source(aiIndex.toXContent(jsonBuilder(), ToXContent.EMPTY_PARAMS));
            if (existing == null) {
                indexRequest.opType(DocWriteRequest.OpType.CREATE);
            } else {
                indexRequest.setIfSeqNo(existing.getSeqNo()).setIfPrimaryTerm(existing.getPrimaryTerm());
            }
            clientWithOrigin.index(indexRequest, listener.map(DocWriteResponse::getResult));
        } catch (Exception e) {
            listener.onFailure(e);
        }
    }

    /**
     * Lists the records in {@code space}, ordered by id.
     */
    public void list(String space, ActionListener<List<AiIndex>> listener) {
        final SearchSourceBuilder source = new SearchSourceBuilder().size(MAX_LIST_SIZE)
            .query(QueryBuilders.termQuery(AiIndex.SPACE_FIELD.getPreferredName(), space))
            .sort(AiIndex.ID_FIELD.getPreferredName(), SortOrder.ASC);
        clientWithOrigin.search(new SearchRequest(AI_INDICES_ALIAS_NAME).source(source), new ActionListener<>() {
            @Override
            public void onResponse(SearchResponse searchResponse) {
                ActionListener.completeWith(listener, () -> {
                    final List<AiIndex> aiIndices = new ArrayList<>();
                    for (SearchHit hit : searchResponse.getHits().getHits()) {
                        aiIndices.add(parse(hit.getSourceRef()));
                    }
                    return aiIndices;
                });
            }

            @Override
            public void onFailure(Exception e) {
                if (e instanceof IndexNotFoundException) {
                    listener.onResponse(List.of());
                    return;
                }
                listener.onFailure(e);
            }
        });
    }

    /**
     * Deletes the record for {@code id} in {@code space}, or fails with a {@link ResourceNotFoundException}.
     */
    public void delete(String id, String space, ActionListener<Void> listener) {
        final DeleteRequest deleteRequest = new DeleteRequest(AI_INDICES_ALIAS_NAME).id(AiIndex.docId(id, space))
            .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
        clientWithOrigin.delete(deleteRequest, new ActionListener<>() {
            @Override
            public void onResponse(DeleteResponse deleteResponse) {
                if (deleteResponse.getResult() == DocWriteResponse.Result.NOT_FOUND) {
                    listener.onFailure(notFound(id, space));
                    return;
                }
                listener.onResponse(null);
            }

            @Override
            public void onFailure(Exception e) {
                if (e instanceof IndexNotFoundException) {
                    listener.onFailure(notFound(id, space));
                    return;
                }
                listener.onFailure(e);
            }
        });
    }

    /** The number of records in the registry across all spaces, by whether they are managed. */
    public record Counts(long user, long managed) {}

    /**
     * Counts the records in the registry across all spaces.
     */
    public void counts(ActionListener<Counts> listener) {
        final String managedField = AiIndexProperties.MANAGED_FIELD.getPreferredName();
        final SearchSourceBuilder source = new SearchSourceBuilder().size(0)
            .trackTotalHits(true)
            .aggregation(AggregationBuilders.filter(managedField, QueryBuilders.termQuery(managedField, true)));
        clientWithOrigin.search(new SearchRequest(AI_INDICES_ALIAS_NAME).source(source), new ActionListener<>() {
            @Override
            public void onResponse(SearchResponse searchResponse) {
                final long total = searchResponse.getHits().getTotalHits().value();
                final SingleBucketAggregation managed = searchResponse.getAggregations().get(managedField);
                listener.onResponse(new Counts(total - managed.getDocCount(), managed.getDocCount()));
            }

            @Override
            public void onFailure(Exception e) {
                if (e instanceof IndexNotFoundException) {
                    listener.onResponse(new Counts(0, 0));
                    return;
                }
                listener.onFailure(e);
            }
        });
    }

    /** Responds with {@code null} when the document, or the registry itself, does not exist yet. */
    private void getDocument(String id, String space, ActionListener<GetResponse> listener) {
        final GetRequest getRequest = new GetRequest(AI_INDICES_ALIAS_NAME).id(AiIndex.docId(id, space)).realtime(true);
        clientWithOrigin.get(getRequest, new ActionListener<>() {
            @Override
            public void onResponse(GetResponse getResponse) {
                listener.onResponse(getResponse.isExists() ? getResponse : null);
            }

            @Override
            public void onFailure(Exception e) {
                if (e instanceof IndexNotFoundException) {
                    listener.onResponse(null);
                    return;
                }
                listener.onFailure(e);
            }
        });
    }

    private static AiIndex parse(BytesReference source) throws IOException {
        try (
            XContentParser parser = XContentHelper.createParserNotCompressed(XContentParserConfiguration.EMPTY, source, XContentType.JSON)
        ) {
            return AiIndex.fromXContent(parser);
        }
    }

    private static ResourceNotFoundException notFound(String id, String space) {
        return new ResourceNotFoundException("AI index [" + id + "] not found in space [" + space + "]");
    }
}
