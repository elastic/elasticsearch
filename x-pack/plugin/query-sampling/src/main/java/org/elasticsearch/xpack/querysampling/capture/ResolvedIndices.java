/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.querysampling.capture;

/**
 * The indices that a search ran on.
 *
 * @param concrete    the concrete index names
 * @param constrained whether an alias in the request narrows the documents that are searched, with a filter or a search routing.
 */
public record ResolvedIndices(String[] concrete, boolean constrained) {}
