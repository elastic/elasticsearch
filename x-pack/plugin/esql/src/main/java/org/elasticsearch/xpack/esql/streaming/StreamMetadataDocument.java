/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.streaming;

import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.common.Strings;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.core.esql.action.ColumnInfo;
import org.elasticsearch.xpack.esql.action.ColumnInfoImpl;

import java.io.IOException;
import java.time.Instant;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xcontent.XContentFactory.jsonBuilder;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.INDEX;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.PAGE_SEQ_FIELD;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.STREAM_COLUMNS;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.STREAM_EXPIRATION_TIME_FIELD;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.STREAM_FAILURE;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.STREAM_HEADERS;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.STREAM_ID_FIELD;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.STREAM_PARTIAL;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.STREAM_STATUS;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.STREAM_TASK;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.STREAM_TOOK;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.STREAM_TOTAL_PAGES;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.STREAM_TOTAL_ROWS;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.STREAM_WARNINGS;
import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.STREAM_ZONE_ID;

final class StreamMetadataDocument {

    private static final int METADATA_PAGE_SEQ = -1;

    private StreamMetadataDocument() {}

    static IndexRequest indexRequest(StreamMetadata metadata) throws IOException {
        return new IndexRequest(INDEX).id(metadata.streamId()).routing(metadata.streamId()).source(toSource(metadata));
    }

    static XContentBuilder toSource(StreamMetadata metadata) throws IOException {
        XContentBuilder columns = jsonBuilder().startArray();
        for (ColumnInfo column : metadata.columns()) {
            column.toXContent(columns, ToXContent.EMPTY_PARAMS);
        }
        columns.endArray();

        XContentBuilder source = jsonBuilder().startObject()
            .field(STREAM_ID_FIELD, metadata.streamId())
            .field(PAGE_SEQ_FIELD, METADATA_PAGE_SEQ)
            .field(STREAM_TASK, metadata.taskId().toString())
            .field(STREAM_EXPIRATION_TIME_FIELD, metadata.expiration().toEpochMilli())
            .field(STREAM_ZONE_ID, metadata.zoneId().getId())
            .field(STREAM_STATUS, metadata.status().name())
            .field(STREAM_COLUMNS, Strings.toString(columns))
            .field(STREAM_HEADERS, Strings.toString(jsonBuilder().map(metadata.headers())))
            .field(STREAM_WARNINGS, Strings.toString(jsonBuilder().value(metadata.warnings())));
        StreamMetadata.StreamCompletionInfo completion = metadata.completionInfo();
        if (completion != null) {
            completionFields(source, completion);
        }
        return source.endObject();
    }

    static XContentBuilder finalStatusUpdate(StreamMetadata finalStatus) throws IOException {
        StreamMetadata.StreamCompletionInfo completion = finalStatus.completionInfo();
        if (finalStatus.status() == StreamMetadata.Status.RUNNING || completion == null) {
            throw new IllegalArgumentException("stream [" + finalStatus.streamId() + "] has no final status");
        }
        XContentBuilder source = jsonBuilder().startObject().field(STREAM_STATUS, finalStatus.status().name());
        completionFields(source, completion);
        return source.endObject();
    }

    private static void completionFields(XContentBuilder source, StreamMetadata.StreamCompletionInfo completion) throws IOException {
        source.field(STREAM_PARTIAL, completion.partial())
            .field(STREAM_TOOK, completion.tookMillis())
            .field(STREAM_TOTAL_PAGES, completion.pages())
            .field(STREAM_TOTAL_ROWS, completion.rows());
        if (completion.failure() != null) {
            source.field(STREAM_FAILURE, failureToJson(completion.failure()));
        }
    }

    @Nullable
    static StreamMetadata fromSource(Map<String, Object> source) throws IOException {
        if ((source.get(PAGE_SEQ_FIELD) instanceof Number seq && seq.longValue() == METADATA_PAGE_SEQ) == false) {
            return null;
        }
        StreamMetadata.StreamCompletionInfo completion = null;
        if (source.containsKey(STREAM_PARTIAL)) {
            completion = new StreamMetadata.StreamCompletionInfo(
                (Boolean) source.get(STREAM_PARTIAL),
                ((Number) source.get(STREAM_TOOK)).longValue(),
                ((Number) source.get(STREAM_TOTAL_PAGES)).longValue(),
                ((Number) source.get(STREAM_TOTAL_ROWS)).longValue(),
                source.get(STREAM_FAILURE) instanceof String failure ? failureFromJson(failure) : null
            );
        }

        List<ColumnInfo> columns = new ArrayList<>();
        try (XContentParser parser = jsonParser((String) source.get(STREAM_COLUMNS))) {
            while (parser.nextToken() == XContentParser.Token.START_OBJECT) {
                columns.add(ColumnInfoImpl.fromXContent(parser));
            }
        }

        Map<String, String> headers;
        try (XContentParser parser = jsonParser((String) source.get(STREAM_HEADERS))) {
            headers = parser.mapStrings();
        }

        List<String> warnings = new ArrayList<>();
        try (XContentParser parser = jsonParser((String) source.get(STREAM_WARNINGS))) {
            while (parser.nextToken() == XContentParser.Token.VALUE_STRING) {
                warnings.add(parser.text());
            }
        }

        return new StreamMetadata(
            (String) source.get(STREAM_ID_FIELD),
            new TaskId((String) source.get(STREAM_TASK)),
            Instant.ofEpochMilli(((Number) source.get(STREAM_EXPIRATION_TIME_FIELD)).longValue()),
            ZoneId.of((String) source.get(STREAM_ZONE_ID)),
            columns,
            headers,
            warnings,
            StreamMetadata.Status.valueOf((String) source.get(STREAM_STATUS)),
            completion
        );
    }

    private static String failureToJson(StreamMetadata.StreamFailure failure) throws IOException {
        return Strings.toString(
            jsonBuilder().startObject()
                .field("type", failure.type())
                .field("reason", failure.reason())
                .field("status", failure.status().getStatus())
                .endObject()
        );
    }

    private static StreamMetadata.StreamFailure failureFromJson(String json) throws IOException {
        try (XContentParser parser = jsonParser(json)) {
            Map<String, Object> failure = parser.map();
            return new StreamMetadata.StreamFailure(
                (String) failure.get("type"),
                (String) failure.get("reason"),
                RestStatus.fromCode((Integer) failure.get("status"))
            );
        }
    }

    private static XContentParser jsonParser(String json) throws IOException {
        XContentParser parser = JsonXContent.jsonXContent.createParser(XContentParserConfiguration.EMPTY, json);
        parser.nextToken();
        return parser;
    }

    static XContentBuilder expirationUpdate(Instant expiration) throws IOException {
        return jsonBuilder().startObject().field(STREAM_EXPIRATION_TIME_FIELD, expiration.toEpochMilli()).endObject();
    }

}
