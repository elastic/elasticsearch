/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.parser;

import org.elasticsearch.Build;
import org.elasticsearch.xpack.esql.expression.function.EsqlFunctionRegistry;
import org.elasticsearch.xpack.esql.plugin.EsqlPlugin;

public class EsqlConfig {

    // versioning information
    private final boolean isDevVersion;
    private final boolean isNestedEnabled;
    private final EsqlFunctionRegistry functionRegistry;

    public EsqlConfig(boolean isDevVersion, boolean isNestedEnabled, EsqlFunctionRegistry functionRegistry) {
        this.isDevVersion = isDevVersion;
        this.isNestedEnabled = isNestedEnabled;
        this.functionRegistry = functionRegistry;
    }

    /**
     * A config in which nested is enabled exactly when {@code isDevVersion} is.
     */
    public EsqlConfig(boolean isDevVersion, EsqlFunctionRegistry functionRegistry) {
        this(isDevVersion, isDevVersion, functionRegistry);
    }

    public EsqlConfig(EsqlFunctionRegistry functionRegistry) {
        this(Build.current().isSnapshot(), EsqlPlugin.NESTED_FEATURE_FLAG.isEnabled(), functionRegistry);
    }

    public boolean isDevVersion() {
        return isDevVersion;
    }

    public boolean isNestedEnabled() {
        return isNestedEnabled;
    }

    public EsqlFunctionRegistry functionRegistry() {
        return functionRegistry;
    }
}
