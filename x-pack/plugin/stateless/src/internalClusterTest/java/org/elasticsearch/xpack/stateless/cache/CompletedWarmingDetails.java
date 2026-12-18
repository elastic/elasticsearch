/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.cache;

import org.elasticsearch.xpack.stateless.cache.SharedBlobCacheWarmingService.Type;
import org.elasticsearch.xpack.stateless.commits.StatelessCompoundCommit;

/// The details of the warming that just completed
public record CompletedWarmingDetails(Type type, StatelessCompoundCommit commit) {}
