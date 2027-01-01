/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.eql.planner;

import org.elasticsearch.xpack.eql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.eql.plan.physical.SampleExec;
import org.elasticsearch.xpack.eql.plan.physical.SequenceExec;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.instanceOf;

public class QueryTranslatorTests extends AbstractQueryTranslatorTestCase {

    public void testLikeExactEqualsNoOptimization() throws Exception {
        PhysicalPlan plan = plan("process where process_name == \"*\" ");
        assertThat(asQuery(plan), containsString("\"term\":{\"process_name\""));
    }

    public void testLikeOptimization() throws Exception {
        PhysicalPlan plan = plan("process where process_name : \"*\" ");
        assertThat(asQuery(plan), containsString("\"exists\":{\"field\":\"process_name\""));
    }

    /**
     * https://github.com/elastic/elasticsearch/issues/160366
     */
    public void testMandatoryKeyAndMissingOptionalKeyInDifferentQueries() throws Exception {
        for (String q : new String[] {
            "sequence [process where true] by process_name [process where true] by ?missing_field",
            "sample [process where ?process_name != null] by ?process_name [process where true] by ?missing_field" }) {
            assertThat(q, plan(q), instanceOf(q.startsWith("sample") ? SampleExec.class : SequenceExec.class));
        }
    }

    private static String asQuery(PhysicalPlan plan) {
        return plan.toString().replaceAll("\\s+", "");
    }
}
