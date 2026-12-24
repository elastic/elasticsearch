/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.qa.rest.generative;

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.xpack.esql.CsvTestsDataLoader;
import org.elasticsearch.xpack.esql.generator.AllowedGeneratorFailureException;
import org.elasticsearch.xpack.esql.generator.EsqlQueryGenerator;
import org.elasticsearch.xpack.esql.generator.LookupIdx;
import org.elasticsearch.xpack.esql.generator.QueryExecuted;
import org.elasticsearch.xpack.esql.generator.command.CommandGenerator;
import org.elasticsearch.xpack.esql.generator.command.source.FromGenerator;
import org.elasticsearch.xpack.esql.qa.rest.RestEsqlTestCase;
import org.junit.Before;

import java.io.IOException;
import java.util.Collection;
import java.util.List;
import java.util.Set;

/**
 * A generative test for {@code INTO} alone: every step of a random pipeline that can be compared goes through an
 * {@link IntoRoundTrip}, and not one in a few as in the generative tests of the other features, which also run it. It runs fewer
 * pipelines than they do, since a round trip runs three more queries and creates an index.
 */
public abstract class IntoGenerativeRestRunner extends GenerativeRestTest {

    static final int INTO_ITERATIONS = Integer.parseInt(System.getProperty("tests.into.generative.iterations", "40"));

    private IntoRoundTrip into;

    @Before
    public void requiresInto() throws IOException {
        assumeTrue("INTO command required", RestEsqlTestCase.hasCapabilities(client(), List.of("into_command")));
        // INTO writes with batch indexing, and test clusters randomly start with the setting off
        updateClusterSettings(Settings.builder().put("indices.batch_indexing", true).build());
        into = new IntoRoundTrip(this, 1);
    }

    @Override
    public void test() throws IOException {
        List<String> indices = availableIndices();
        List<LookupIdx> lookupIndices = lookupIndices();
        Collection<CsvTestsDataLoader.EnrichConfig> policies = CsvTestsDataLoader.ENRICH_POLICIES.values();
        Set<String> viewNames = CsvTestsDataLoader.VIEW_CONFIGS.keySet();
        CommandGenerator.QuerySchema mappingInfo = new CommandGenerator.QuerySchema(indices, lookupIndices, policies, viewNames);

        for (int i = 0; i < INTO_ITERATIONS; i++) {
            var exec = executor();
            try {
                EsqlQueryGenerator.generatePipeline(
                    MAX_DEPTH,
                    sourceCommand(),
                    mappingInfo,
                    exec,
                    requiresTimeSeries(),
                    this,
                    rootGenerationContext()
                );
            } catch (Exception e) {
                if (e instanceof AllowedGeneratorFailureException == false && isAllowedError(e.getMessage()) == false) {
                    String previousQuery = exec.previousResult == null ? null : exec.previousResult.query();
                    throw new AssertionError(
                        "Generative tests, error generating new command\n" + failureReport(previousQuery, e.getMessage()),
                        e
                    );
                }
            }
        }
        into.assertRefusalsBounded();
        assertTrue("the run compared nothing, so it tested nothing", into.compared() > 0);
    }

    /** Not approximated: two runs of an approximated query do not return the same rows, so no step of it would be compared. */
    @Override
    protected CommandGenerator sourceCommand() {
        return new FromGenerator() {
            @Override
            protected String randomQueryApproximationSettings() {
                return "";
            }
        };
    }

    @Override
    protected QueryExecuted runCommand(QueryExecuted previousResult, CommandGenerator.CommandDescription current) {
        QueryExecuted result = super.runCommand(previousResult, current);
        try {
            into.afterStep(previousResult, current, result);
        } catch (IOException e) {
            throw new AssertionError(failureReport(result.query(), e.getMessage()), e);
        }
        return result;
    }
}
