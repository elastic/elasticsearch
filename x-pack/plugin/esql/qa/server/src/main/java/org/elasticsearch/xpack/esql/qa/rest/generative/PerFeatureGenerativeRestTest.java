/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.qa.rest.generative;

import com.carrotsearch.randomizedtesting.annotations.ParametersFactory;

import org.elasticsearch.xpack.esql.generator.GenerativeFeature;
import org.elasticsearch.xpack.esql.generator.QueryExecuted;
import org.elasticsearch.xpack.esql.generator.command.CommandGenerator;
import org.elasticsearch.xpack.esql.qa.rest.RestEsqlTestCase;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/**
 * {@link GenerativeRestTest} parameterized once per {@link GenerativeFeature} (including
 * {@link GenerativeFeature#BASELINE}).
 * <p>
 * Each case can be muted independently in CI.
 */
public abstract class PerFeatureGenerativeRestTest extends GenerativeRestTest {

    @ParametersFactory(argumentFormatting = "feature:%1$s")
    public static List<Object[]> parameters() {
        List<Object[]> args = new ArrayList<>();
        for (GenerativeFeature feature : GenerativeFeature.values()) {
            args.add(new Object[] { feature });
        }
        return args;
    }

    private final Set<GenerativeFeature> features;

    protected PerFeatureGenerativeRestTest(GenerativeFeature feature) {
        this.features = Set.of(feature);
    }

    @Override
    protected Set<GenerativeFeature> enabledFeatures() {
        return features;
    }

    /**
     * Whether some of the steps are also written with {@code INTO} and read back, which needs a cluster that has batch indexing
     * on. Because this is part of the feature's own case, muting a feature also mutes what {@code INTO} does after its queries.
     */
    protected boolean roundTripThroughInto() {
        return false;
    }

    private IntoRoundTrip into;

    @Before
    public void setupIntoRoundTrip() throws IOException {
        // INTO does not take EQL or external datasets as a source yet, and the analyzer rejects it with unmapped_fields="load_all".
        boolean supported = roundTripThroughInto()
            && isFeatureEnabled(GenerativeFeature.EQL) == false
            && isFeatureEnabled(GenerativeFeature.PARQUET_DATASET) == false
            && isFeatureEnabled(GenerativeFeature.UNMAPPED_FIELDS_LOAD_ALL) == false
            && RestEsqlTestCase.hasCapabilities(client(), List.of("into_command"));
        into = supported ? new IntoRoundTrip(this) : null;
    }

    @After
    public void checkIntoRefusals() {
        if (into != null) {
            into.assertRefusalsBounded();
        }
    }

    @Override
    protected QueryExecuted runCommand(QueryExecuted previousResult, CommandGenerator.CommandDescription current) {
        QueryExecuted result = super.runCommand(previousResult, current);
        if (into != null) {
            try {
                into.afterStep(previousResult, current, result);
            } catch (IOException e) {
                throw new AssertionError(failureReport(result.query(), e.getMessage()), e);
            }
        }
        return result;
    }
}
