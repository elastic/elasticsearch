/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.io.stream;

import org.elasticsearch.index.mapper.MapperServiceTestCase;
import org.elasticsearch.search.internal.MaxClauseCountQueryVisitor;

import java.io.IOException;

import static org.elasticsearch.index.query.QueryBuilders.boolQuery;
import static org.elasticsearch.index.query.QueryBuilders.termQuery;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_CFG;

public class PlanStreamWrapperQueryBuilderTests extends MapperServiceTestCase {
    public void testCountsNestedClauseOnce() throws IOException {
        var mapperService = createMapperService(mapping(b -> b.startObject("tag").field("type", "keyword").endObject()));
        var context = createSearchExecutionContext(mapperService);
        var wrapped = new PlanStreamWrapperQueryBuilder(TEST_CFG, termQuery("tag", "second"));
        var query = boolQuery().filter(termQuery("tag", "first")).filter(wrapped);
        var visitor = new MaxClauseCountQueryVisitor(10);
        query.toQuery(context, visitor);
        assertEquals(2, visitor.getNumClauses());
    }
}
