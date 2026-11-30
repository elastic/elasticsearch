/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.pass;

import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.pass.SourcePass;

/**
 * What a source operator needs to run a pass over the docs its Lucene query matches: how to build the pass for a driver and a shard,
 * how many docs one window holds, and a description for the profile.
 */
public record PassSource(Builder builder, int windowSize, String description) {
    public PassSource {
        if (windowSize <= 0) {
            throw new IllegalArgumentException("window size must be positive, got [" + windowSize + "]");
        }
    }

    public PassSource(Builder builder, int windowSize) {
        this(builder, windowSize, "pass");
    }

    @FunctionalInterface
    public interface Builder {
        /** The pass for {@code driverContext} over the docs of shard {@code shardIndex}. Its stages only narrow the docs Lucene matched. */
        SourcePass build(DriverContext driverContext, int shardIndex);
    }
}
