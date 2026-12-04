/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.ml.datafeed.extractor.esql;

import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.xpack.core.esql.action.ColumnInfo;
import org.elasticsearch.xpack.core.esql.action.EsqlQueryRequestBuilder.EsqlQueryParam;
import org.elasticsearch.xpack.ml.datafeed.LinkedClusterState;

import java.io.IOException;
import java.util.Iterator;
import java.util.List;

/** Reads rows through the synchronous query API of an {@link EsqlDataExtractor}, which owns retry, cancel and remote cluster checks. */
final class EsqlSyncRowSource implements EsqlRowSource {

    private final EsqlDataExtractor extractor;
    private final String timeField;

    EsqlSyncRowSource(EsqlDataExtractor extractor, String timeField) {
        this.extractor = extractor;
        this.timeField = timeField;
    }

    @Override
    public long read(String query, QueryBuilder filter, List<EsqlQueryParam> params, RowConsumer consumer) throws IOException {
        return extractor.withResponse(query, filter, params, response -> {
            List<? extends ColumnInfo> columns = response.columns();
            consumer.columns(columns);
            Iterator<Object> times = response.column(indexOfTimeColumn(columns)).iterator();
            long seen = 0;
            for (Iterable<Object> row : response.rows()) {
                seen++;
                if (consumer.row(row, times.hasNext() ? times.next() : null) == false) {
                    break;
                }
            }
            return seen;
        });
    }

    private int indexOfTimeColumn(List<? extends ColumnInfo> columns) {
        for (int i = 0; i < columns.size(); i++) {
            if (timeField.equals(columns.get(i).name())) {
                return i;
            }
        }
        throw new IllegalStateException("missing time column [" + timeField + "]");
    }

    @Override
    public List<LinkedClusterState> linkedClusterStates() {
        return extractor.getLinkedClusterStates();
    }

    @Override
    public void cancel() {
        extractor.cancel();
    }
}
