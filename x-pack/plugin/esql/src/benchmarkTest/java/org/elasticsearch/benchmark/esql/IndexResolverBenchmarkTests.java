/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.benchmark.esql;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.type.DataType;

import static org.hamcrest.Matchers.equalTo;

public class IndexResolverBenchmarkTests extends ESTestCase {

    public void testEveryScenarioResolvesTheCollection() {
        for (String mappings : new String[] { "wide", "shared", "distinct" }) {
            for (boolean nestedScope : new boolean[] { false, true }) {
                IndexResolverBenchmark benchmark = new IndexResolverBenchmark();
                benchmark.mappings = mappings;
                benchmark.nestedScope = nestedScope;
                benchmark.setup();
                var items = benchmark.mergedMappings().get().mapping().get("items");
                assertThat(
                    mappings + " " + nestedScope,
                    items.getDataType(),
                    equalTo(nestedScope ? DataType.NESTED : DataType.UNSUPPORTED)
                );
            }
        }
    }
}
