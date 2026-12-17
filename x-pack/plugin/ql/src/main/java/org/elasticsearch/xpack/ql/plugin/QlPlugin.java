/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.ql.plugin;

import org.antlr.v4.runtime.misc.Interval;
import org.elasticsearch.plugins.ExtensiblePlugin;
import org.elasticsearch.plugins.Plugin;

public class QlPlugin extends Plugin implements ExtensiblePlugin {

    static {
        // Interval.of publishes its cached intervals unsafely, so a concurrent first use can read (0, 0).
        // Fill it before any query runs: the plugins extending this one (eql, sql, esql) share its ANTLR runtime.
        // Fixed upstream but unreleased: antlr/antlr4#4901
        for (int i = 0; i <= Interval.INTERVAL_POOL_MAX_VALUE; i++) {
            Interval.of(i, i);
        }
    }
}
