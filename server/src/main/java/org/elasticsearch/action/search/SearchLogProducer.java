/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.search;

import org.apache.lucene.search.TotalHits;
import org.elasticsearch.common.logging.ESLogMessage;
import org.elasticsearch.common.logging.activity.ActivityLogProducer;
import org.elasticsearch.common.logging.activity.QueryLogging;
import org.elasticsearch.index.ActionLoggingFields;
import org.elasticsearch.xcontent.ToXContent;

import java.util.Arrays;
import java.util.Optional;

public class SearchLogProducer implements ActivityLogProducer<SearchCaptureContext> {

    public static final String[] NEVER_MATCH = new String[] { "*", "-*" };
    public static final String QUERY_FIELD_HAS_AGGREGATIONS = Namespace.DSL.field("has_aggregations");
    public static final String QUERY_FIELD_SEARCH_HITS = Namespace.DSL.field("total_count");
    public static final String QUERY_FIELD_SEARCH_HITS_GTE = Namespace.DSL.field("total_count_partial");
    /**
     * Whether the search came from another cluster, as one cluster's part of a cross-cluster search.
     */
    public static final String QUERY_FIELD_IS_REMOTE = Namespace.DSL.field("is_remote");

    @Override
    public Namespace namespace() {
        return Namespace.DSL;
    }

    @Override
    public Optional<ESLogMessage> produce(
        SearchCaptureContext context,
        ActionLoggingFields additionalFields,
        ToXContent.Params formatParams
    ) {
        if (Arrays.equals(NEVER_MATCH, context.getIndexNames())) {
            // Exclude no-match pattern searches, there's not much use in them
            return Optional.empty();
        }
        ESLogMessage msg = produceCommon(context, additionalFields);
        msg.field(QueryLogging.QUERY_FIELD_QUERY, context.getQuery(formatParams));
        msg.field(QueryLogging.QUERY_FIELD_INDICES, context.getIndices());
        msg.field(QueryLogging.QUERY_FIELD_RESULT_COUNT, context.getResultCount());
        if (context.hasAggregations()) {
            msg.field(namespace().field("has_aggregations"), true);
            // Also at the root, where it was written before it moved under dsl: readers query it there.
            msg.field(Namespace.ROOT.field("has_aggregations"), true);
        }
        var totalHits = context.getTotalHits();
        if (totalHits != null) {
            msg.field(namespace().field("total_count"), totalHits.value());
            if (totalHits.relation() != TotalHits.Relation.EQUAL_TO) {
                msg.field(namespace().field("total_count_partial"), true);
            }
        }

        var searchLoad = context.getSearchLoad();
        if (searchLoad != null) {
            QueryLogging.addSearchLoad(msg, searchLoad);
        }

        var clusters = context.getClusters();
        var remotes = context.getRemoteClusterAliases(clusters);
        if (remotes.isEmpty() == false) {
            msg.field(QueryLogging.QUERY_FIELD_REMOTES, remotes);
            msg.field(QueryLogging.QUERY_FIELD_REMOTE_COUNT, remotes.size());
            // Count statuses
            msg.field(QueryLogging.QUERY_FIELD_REMOTE_STATUS + "total", clusters.size());
            context.getCountsByStatus(clusters)
                .forEach((status, count) -> msg.field(QueryLogging.QUERY_FIELD_REMOTE_STATUS + status, count));
        }
        if (context.isFromRemote()) {
            msg.field(namespace().field("is_remote"), true);
            // Also at the root, where it was written before it moved under dsl: readers query it there.
            msg.field(Namespace.ROOT.field("is_remote"), true);
        }
        return Optional.of(msg);
    }

}
