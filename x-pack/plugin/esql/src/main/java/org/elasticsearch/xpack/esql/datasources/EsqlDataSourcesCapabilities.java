/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

/** REST-handler capability constants for the ES|QL data source + dataset CRUD API. */
public final class EsqlDataSourcesCapabilities {
    /** Advertises that this node exposes the data_sources + datasets CRUD endpoints. */
    public static final String DATA_SOURCES = "data_sources";

    /** The dataset PUT body accepts a declared `mappings` block (types, path renames, format). */
    public static final String DATASET_DECLARED_SCHEMA = "dataset_declared_schema";

    /**
     * {@code region} is accepted on a dataset PUT (S3 plugin).
     * A data-source PUT with {@code region} still succeeds but emits a deprecation warning.
     */
    public static final String DATASET_REGION = "dataset_region";

    /**
     * Signals that the data_source/dataset CRUD routes ({@code PUT/GET/DELETE /_query/data_source/{name}} and
     * {@code PUT/GET/DELETE /_query/dataset/{name}}) are exposed with {@code @ServerlessScope(Scope.PUBLIC)}.
     * Old nodes in a mixed cluster predate this annotation and will not report this capability via
     * {@code /_capabilities}, so any mixed cluster containing such a node correctly returns {@code supported=false}.
     */
    public static final String DATA_SOURCES_SERVERLESS_SCOPE = "data_sources_serverless_scope";

    /**
     * Advertises that this node exposes {@code POST /_query/data_source/_test}.
     * Only reported when the handler is registered (federation available and
     * {@code esql_data_source_test_connection} FeatureFlag enabled).
     */
    public static final String DATA_SOURCE_TEST_CONNECTION = "data_source_test_connection";

    /**
     * {@code POST /_query/data_source/_test} answers {@code 200 {}} on success and a {@code 400} error on failure, instead of
     * a {@code status} of {@code success}, {@code failure} or {@code untestable}. Gates YAML tests that assert the new
     * answers, because the suite also runs mixed-cluster, where an older node still answers with {@code status}.
     */
    public static final String DATA_SOURCE_TEST_CONNECTION_SUCCESS_OR_ERROR = "data_source_test_connection_success_or_error";

    /**
     * Advertises that the {@code local} data source type is registered on this node
     * (i.e. the {@code esql_external_datasources_local} feature flag is enabled).
     * Guards YAML tests that send {@code type: "local"} and expect a successful (empty) test response.
     */
    public static final String DATA_SOURCE_LOCAL_TYPE = "data_source_local_type";

    /**
     * The data-source warning texts were rewritten (the {@code region} deprecation among them). Guards YAML tests that
     * assert those texts, so a mixed cluster with an older node does not assert its older texts.
     */
    public static final String EXTERNAL_DATASET_MESSAGES = "external_dataset_messages";

    /**
     * Registration rejects a column declared {@code text}. Gates the yaml pin on that rejection, because the suite
     * also runs mixed-cluster, where a node without this capability accepts the declaration and answers 200.
     */
    public static final String DATASET_TEXT_TYPE_NOT_DECLARABLE = "dataset_text_type_not_declarable";

    /**
     * Registration rejects an {@code _id} mappings block. Gates the yaml pin on that rejection, because the suite also
     * runs mixed-cluster, where a node without this capability parses the block and answers on the data source instead.
     */
    public static final String DATASET_ID_NOT_DECLARABLE = "dataset_id_not_declarable";

    /**
     * Data source and dataset PUTs reject a {@code description} longer than {@link DataSourceLimits#MAX_DESCRIPTION_LENGTH}.
     * Gates the yaml pins on that rejection, because the suite also runs mixed-cluster, where a node without this capability
     * does not reject it.
     */
    public static final String DATA_SOURCE_DESCRIPTION_LENGTH_LIMIT = "data_source_description_length_limit";

    /**
     * Signals that this node exposes open/close endpoints for data sources
     * ({@code POST /_query/data_source/{name}/_open|_close}). The same change adds a {@code state} field to GET responses for
     * data sources; that field has no capability of its own, so a client that reads it should check this one on the open or
     * close endpoint.
     */
    public static final String DATA_SOURCE_OPEN_CLOSE = "data_source_open_close";

    /**
     * Signals that this node exposes open/close endpoints for datasets
     * ({@code POST /_query/dataset/{name}/_open|_close}), that GET responses for datasets include a {@code state} field and
     * an {@code effective_state} field, and that a dataset can be closed on its own, not only through its data source.
     */
    public static final String DATASET_OPEN_CLOSE = "dataset_open_close";

    private EsqlDataSourcesCapabilities() {}
}
