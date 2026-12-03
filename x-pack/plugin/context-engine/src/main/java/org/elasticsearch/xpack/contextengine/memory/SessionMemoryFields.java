/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.contextengine.memory;

import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.bulk.BulkItemResponse;
import org.elasticsearch.common.Strings;
import org.elasticsearch.index.mapper.DateFieldMapper;
import org.elasticsearch.index.query.BoolQueryBuilder;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.xcontent.ParseField;

/**
 * Field names and helpers shared by the Context Engine memory actions.
 */
public final class SessionMemoryFields {

    public static final ParseField ID = new ParseField("id");
    public static final ParseField IDS = new ParseField("ids");
    public static final ParseField SPACE = new ParseField("space");
    public static final ParseField USER_ID = new ParseField("user_id");
    public static final ParseField SESSION_ID = new ParseField("session_id");
    public static final ParseField SESSION_IDS = new ParseField("session_ids");
    public static final ParseField AI_INDEX_IDS = new ParseField("ai_index_ids");
    public static final ParseField CONTENT = new ParseField("content");
    public static final ParseField ATTRIBUTES = new ParseField("attributes");
    public static final ParseField EVENTS = new ParseField("events");
    public static final ParseField RESULT = new ParseField("result");
    public static final ParseField RESULTS = new ParseField("results");
    public static final ParseField ERROR = new ParseField("error");

    public static final String TIMESTAMP_FIELD = "@timestamp";
    public static final String AI_INDEX_ID_FIELD = "ai_index_id";
    public static final String DELETED_AT_FIELD = "deleted_at";
    public static final String SEMANTIC_CONTENT_FIELD = "content.semantic_text";

    private SessionMemoryFields() {}

    static boolean isBlank(String value) {
        return Strings.hasText(value) == false;
    }

    static boolean isDate(String value) {
        if (isBlank(value)) {
            return false;
        }
        try {
            DateFieldMapper.DEFAULT_DATE_TIME_FORMATTER.parseMillis(value);
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    /**
     * Every read and forget goes through this filter, so a memory in another space or of another user behaves exactly like one that does
     * not exist.
     */
    static BoolQueryBuilder scopeFilter(String space, String userId) {
        return QueryBuilders.boolQuery()
            .filter(QueryBuilders.termQuery(SPACE.getPreferredName(), space))
            .filter(QueryBuilders.termQuery(USER_ID.getPreferredName(), userId));
    }

    /**
     * The plugin reads and writes with its own identity, so a 401 or 403 never means that the caller is not authenticated or not
     * allowed. It comes from something the request depends on, such as an inference endpoint that rejects its credentials. Reporting
     * it as it is would tell the client, and a browser behind it, to authenticate again.
     */
    static <T> ActionListener<T> dependencyFailureListener(ActionListener<T> listener) {
        return listener.delegateResponse((l, e) -> {
            RestStatus status = ExceptionsHelper.status(e);
            if (status == RestStatus.UNAUTHORIZED || status == RestStatus.FORBIDDEN) {
                l.onFailure(
                    new ElasticsearchStatusException(
                        "A service this request depends on rejected it: {}",
                        RestStatus.FAILED_DEPENDENCY,
                        e,
                        e.getMessage()
                    )
                );
            } else {
                l.onFailure(e);
            }
        });
    }

    static String failureMessage(BulkItemResponse.Failure failure) {
        Throwable cause = failure.getCause();
        if (cause == null) {
            return failure.getMessage();
        }
        return cause.getCause() == null ? cause.getMessage() : cause.getMessage() + ": " + cause.getCause().getMessage();
    }
}
