/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.core.transform;

public class TransformDeprecations {

    public static final TransformConfigVersion MIN_TRANSFORM_VERSION = TransformConfigVersion.V_7_5_0;

    public static final String UPGRADE_TRANSFORM_URL = "https://ela.st/es-8-upgrade-transforms";

    public static final String QUERY_BREAKING_CHANGES_URL = "https://ela.st/es-deprecation-8-transform-query-options";

    public static final String AGGS_BREAKING_CHANGES_URL = "https://ela.st/es-deprecation-8-transform-aggregation-options";

    public static final String ACTION_UPGRADE_TRANSFORMS_API =
        "This transform configuration uses obsolete syntax which will be unsupported after the next upgrade. "
            + "Use [/_transform/_upgrade] to upgrade all transforms to the latest format.";

    public static final String ACTION_MAX_PAGE_SEARCH_SIZE_IS_DEPRECATED =
        "Remove [max_page_search_size] from the pivot and configure [max_page_search_size] in the transform settings. "
            + "Alternatively use [/_transform/_upgrade] to upgrade all transforms to the latest format.";

    public static final String MAX_PAGE_SEARCH_SIZE_BREAKING_CHANGES_URL = "https://ela.st/es-deprecation-7-transform-max-page-search-size";

    public static final String UPDATE_TRANSFORM_URL =
        "https://www.elastic.co/docs/api/doc/elasticsearch/operation/operation-transform-update-transform";

    public static final String ACTION_STORE_TRANSFORM_CREDENTIALS =
        "This transform has no stored user credentials and runs as the internal transform user. Starting in 10.0, transforms without "
            + "stored user credentials will fail to start. Call [/_transform/<id>/_update] as a user with the privileges the transform "
            + "needs to store that user's credentials.";

    private TransformDeprecations() {}
}
