/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.core.analytics.mapper;

import org.elasticsearch.sourcebatch.SourceSchema;
import org.elasticsearch.test.ESTestCase;

import static org.hamcrest.Matchers.equalTo;

public class TDigestEscfSchemaTests extends ESTestCase {

    public void testFields() {
        SourceSchema schema = new SourceSchema();
        int metrics = schema.appendNonLeaf("metrics", 0);
        TDigestEscfSchema digest = schema.getSubSchema(metrics, "latency", TDigestEscfSchema.FACTORY);
        assertThat(schema.leafCount(), equalTo(5));
        assertThat(schema.getFullPath(digest.centroidsColIdx()), equalTo("metrics.latency.centroids"));
        assertThat(schema.getFullPath(digest.countsColIdx()), equalTo("metrics.latency.counts"));
        assertThat(schema.getFullPath(digest.sumColIdx()), equalTo("metrics.latency.sum"));
        assertThat(schema.getFullPath(digest.minColIdx()), equalTo("metrics.latency.min"));
        assertThat(schema.getFullPath(digest.maxColIdx()), equalTo("metrics.latency.max"));
    }
}
