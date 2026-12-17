/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.expression.function.scalar.nested;

/**
 * {@link NestedExpandChildDocsTests} over parents spread over several segments of several shards, each of which numbers its
 * documents differently.
 */
public class NestedExpandChildDocsAcrossSegmentsAndShardsTests extends NestedExpandChildDocsTests {
    @Override
    protected int parentsPerSegment() {
        return 7;
    }

    @Override
    protected int shardCount() {
        return 3;
    }
}
