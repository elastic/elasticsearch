/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.inference.services.sagemaker.schema.openai;

import org.elasticsearch.xpack.inference.services.sagemaker.schema.SageMakerStoredTaskSchema;

/**
 * Test bridge for tests outside this package: {@link SageMakerOpenAiTaskSettings} is
 * package-private, so cross-package tests build one through here instead of production
 * code carrying test-only constructors.
 */
public class TestSageMakerTaskSchemas {

    private TestSageMakerTaskSchemas() {}

    public static SageMakerStoredTaskSchema openAiWithUser(String user) {
        return new SageMakerOpenAiTaskSettings(user);
    }
}
