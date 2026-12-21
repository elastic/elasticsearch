/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.multiproject.test;

import com.carrotsearch.randomizedtesting.annotations.Name;
import com.carrotsearch.randomizedtesting.annotations.ParametersFactory;

import org.elasticsearch.common.util.set.Sets;
import org.elasticsearch.test.rest.yaml.ClientYamlTestCandidate;

/**
 * The x-pack YAML directories that no other subclass of {@link AbstractXpackWithMultipleProjectsClientYamlTestSuiteIT} runs.
 */
public class XpackWithMultipleProjectsClientYamlTestSuiteIT extends AbstractXpackWithMultipleProjectsClientYamlTestSuiteIT {

    public XpackWithMultipleProjectsClientYamlTestSuiteIT(@Name("yaml") ClientYamlTestCandidate testCandidate) {
        super(testCandidate);
    }

    @ParametersFactory
    public static Iterable<Object[]> parameters() throws Exception {
        return parameters(Sets.union(ESQL_DIRS, SECURITY_AND_ML_DIRS), false);
    }
}
