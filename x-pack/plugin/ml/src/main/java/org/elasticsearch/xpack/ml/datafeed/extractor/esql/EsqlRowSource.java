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
import java.util.List;

/** Runs one ES|QL query and hands its rows to a consumer. */
interface EsqlRowSource {

    interface RowConsumer {
        void columns(List<? extends ColumnInfo> columns) throws IOException;

        /** The row values are valid only during the call. Returns false to stop reading. */
        boolean row(Iterable<Object> row, Object time) throws IOException;
    }

    /** Returns the number of rows passed to the consumer. */
    long read(String query, QueryBuilder filter, List<EsqlQueryParam> params, RowConsumer consumer) throws IOException;

    /** The remote cluster states of the latest read, also when it failed. */
    default List<LinkedClusterState> linkedClusterStates() {
        return List.of();
    }

    default void cancel() {}
}
