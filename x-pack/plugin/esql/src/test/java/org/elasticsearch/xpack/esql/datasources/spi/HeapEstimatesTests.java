/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.type.DataType;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.hamcrest.Matchers.greaterThanOrEqualTo;

public class HeapEstimatesTests extends ESTestCase {

    private static Map<String, Object> metadataWithLeaves(int leaves) {
        Map<String, DataType> leafTypes = new LinkedHashMap<>();
        for (int i = 0; i < leaves; i++) {
            leafTypes.put("leaf_" + i, DataType.KEYWORD);
        }
        return new HashMap<>(Map.of(SourceMetadata.NESTED_SCHEMAS_KEY, SourceMetadata.stampNestedSchemas(Map.of("answers", leafTypes))));
    }

    public void testNestedSchemasAreChargedPerLeaf() {
        long none = HeapEstimates.mapBytes(metadataWithLeaves(0));
        long wide = HeapEstimates.mapBytes(metadataWithLeaves(1_000));
        assertThat("each leaf of a nested schema is an entry", wide - none, greaterThanOrEqualTo(1_000L * 100));
    }

    public void testTwoLevelMapsKeepTheirCharge() {
        Map<String, Object> stripes = new HashMap<>();
        stripes.put("_stats.stripe.0", Map.of("rows", 10L, "name", "abc"));
        assertEquals(100L + 100L * 2 + HeapEstimates.stringBytes("abc"), HeapEstimates.mapBytes(stripes));
    }
}
