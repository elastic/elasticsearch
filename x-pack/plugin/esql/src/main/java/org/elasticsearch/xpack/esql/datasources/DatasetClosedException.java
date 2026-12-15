/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.VerificationException;

/**
 * A query named a dataset that an admin closed, or whose data source an admin closed. It is a client error (400). A closed
 * index fails a query through a cluster block (403); a dataset has no block, so this is an error of its own. It is a type of
 * its own so failure telemetry can file it apart from a user's query mistakes and from {@code other}. For a registered
 * dataset the message names the dataset only: reading it needs {@code read} on the dataset, so the caller may not be allowed
 * to learn the name of its data source. A dataset written in the query has no name, and its refusal names the data source
 * instead, which the query itself named.
 * <p>
 * An older data node raises the same refusal when it starts its part of a query after the close: an
 * {@link ElasticsearchStatusException} with status 400 marked by {@link #DATA_NODE_REFUSAL_METADATA_KEY}. A class does not
 * survive the trip back to the coordinator, so a metadata entry marks it, and {@link #isClosedRefusal} recognizes both
 * while such nodes remain in the cluster. A current data node executes the read it was given and does not check closed state.
 */
public final class DatasetClosedException extends VerificationException {

    /** Metadata that marks a closed-dataset refusal raised on a data node; metadata crosses a node boundary, the class does not. */
    public static final String DATA_NODE_REFUSAL_METADATA_KEY = "es.dataset_closed";

    private final String dataset;
    private final String dataSource;

    public DatasetClosedException(String dataset) {
        this("dataset [{}] is closed", dataset, dataset, null);
    }

    private DatasetClosedException(String message, String named, @Nullable String dataset, @Nullable String dataSource) {
        super(message, named);
        this.dataset = dataset;
        this.dataSource = dataSource;
    }

    /** The refusal for a dataset written in the query, which has no name of its own: the data source it reads through is closed. */
    public static DatasetClosedException ofDataSource(String dataSource) {
        return new DatasetClosedException("data source [{}] is closed", dataSource, null, dataSource);
    }

    /** The registered dataset refused, or {@code null} when the read was written in the query. */
    @Nullable
    public String dataset() {
        return dataset;
    }

    /** The closed data source a dataset written in the query reads through, or {@code null} for a registered dataset. */
    @Nullable
    public String dataSource() {
        return dataSource;
    }

    /** Whether {@code t} is a closed-dataset refusal, from the coordinator or, after crossing a node boundary, from a data node. */
    public static boolean isClosedRefusal(Throwable t) {
        return t instanceof DatasetClosedException
            || (t instanceof ElasticsearchException e && e.getMetadata(DATA_NODE_REFUSAL_METADATA_KEY) != null);
    }
}
