/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.eql.action;

import java.util.Map;
import java.util.function.ToIntFunction;

import static org.elasticsearch.index.query.QueryBuilders.rangeQuery;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;

public class RuntimeMappingsFilterIT extends AbstractEqlIntegTestCase {
    public void testFilterOverRuntimeField() {
        assertAcked(indicesAdmin().prepareCreate("test").setMapping("""
            {
              "dynamic": false,
              "properties": {
                "@timestamp": { "type": "date" },
                "value": { "type": "long" },
                "key": { "type": "keyword" }
              }
            }"""));
        for (int i = 1; i <= 3; i++) {
            prepareIndex("test").setSource("@timestamp", i * 1000L, "value", i, "key", "a", "runtime_value", i).get();
        }
        refresh("test");

        String sequence = "sequence [any where value == 1] [any where value == 2]";
        String sample = "sample by key [any where value == 1] [any where value == 2]";
        Map<String, Object> mappings = Map.of("runtime_value", Map.of("type", "long"));

        ToIntFunction<EqlSearchResponse.Hits> sequences = hits -> hits.sequences().size();
        assertEquals(1, countMatches(sequence, "runtime_value", mappings, 2, sequences));
        assertEquals(1, countMatches(sample, "runtime_value", mappings, 2, sequences));
        assertEquals(2, countMatches("any where true", "runtime_value", mappings, 2, hits -> hits.events().size()));
        assertEquals(0, countMatches(sequence, "runtime_value", mappings, 1, sequences));
        assertEquals(0, countMatches(sample, "runtime_value", mappings, 1, sequences));
        assertEquals(1, countMatches(sequence, "value", Map.of(), 2, sequences));
    }

    private int countMatches(
        String query,
        String field,
        Map<String, Object> mappings,
        int upperBound,
        ToIntFunction<EqlSearchResponse.Hits> count
    ) {
        EqlSearchRequest request = new EqlSearchRequest().indices("test")
            .query(query)
            .filter(rangeQuery(field).lte(upperBound))
            .runtimeMappings(mappings);
        EqlSearchResponse response = client().execute(EqlSearchAction.INSTANCE, request).actionGet();
        try {
            return count.applyAsInt(response.hits());
        } finally {
            response.decRef();
        }
    }
}
