/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.multiproject.test;

import com.carrotsearch.randomizedtesting.annotations.Name;
import com.carrotsearch.randomizedtesting.annotations.ParametersFactory;

import org.elasticsearch.test.rest.yaml.ClientYamlTestCandidate;

/**
 * The ES|QL x-pack YAML tests in multi-project mode, the longest directory, in a class of their own.
 */
public class XpackWithMultipleProjectsEsqlClientYamlTestSuiteIT extends AbstractXpackWithMultipleProjectsClientYamlTestSuiteIT {

    public XpackWithMultipleProjectsEsqlClientYamlTestSuiteIT(@Name("yaml") ClientYamlTestCandidate testCandidate) {
        super(testCandidate);
    }

    @ParametersFactory
    public static Iterable<Object[]> parameters() throws Exception {
        return parameters(ESQL_DIRS, true);
    }
}
