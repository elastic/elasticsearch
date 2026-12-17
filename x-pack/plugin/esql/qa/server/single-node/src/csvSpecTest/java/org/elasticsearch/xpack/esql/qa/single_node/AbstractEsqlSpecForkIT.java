/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.qa.single_node;

import org.elasticsearch.xpack.esql.CsvSpecReader.CsvTestCase;
import org.elasticsearch.xpack.esql.qa.rest.EsqlSpecTestCase;
import org.elasticsearch.xpack.esql.qa.rest.generative.ForkTestUtils;

import java.io.IOException;
import java.util.List;

/**
 * Abstract base for the generated {@code EsqlSpecFork<Category>IT} classes. Wraps every csv-spec test case with a
 * {@code FORK} suffix, exercising the FORK command with the same expected results
 * as the original spec.
 */
public abstract class AbstractEsqlSpecForkIT extends AbstractEsqlSpecIT {

    protected AbstractEsqlSpecForkIT(
        String fileName,
        String groupName,
        String testName,
        Integer lineNumber,
        CsvTestCase testCase,
        String instructions
    ) {
        super(fileName, groupName, testName, lineNumber, testCase, instructions);
    }

    /**
     * Keeps the test cases that can run with a FORK suffix. Hides {@link EsqlSpecTestCase#readCategory(String)}.
     */
    protected static List<Object[]> readCategory(String category) throws Exception {
        // Dataset-backed specs are covered by the external-source suites.
        return readCategory(category, testCase -> testCase.datasetSources.isEmpty() && ForkTestUtils.forkSkipReason(testCase) == null);
    }

    @Override
    protected void doTest() throws Throwable {
        // We add a LIMIT in one of the branches to prevent filter pushdown from removing one of the branches.
        String query = testCase.query + " | FORK (WHERE true | LIMIT 300) (WHERE true) | LIMIT 300 | WHERE _fork == \"fork1\" | DROP _fork";
        doTest(query);
    }

    @Override
    protected void shouldSkipTest(String testName) throws IOException {
        super.shouldSkipTest(testName);
        ForkTestUtils.shouldSkipForkTest(testCase, adminClient());
    }
}
