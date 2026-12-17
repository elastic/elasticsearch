/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

/**
 * A pushed filter holding {@code NESTED_ANY} predicates the reader runs over the elements of a list. They read element fields
 * that no pushed expression names, so the planner counts them here: a predicate it took out of a {@code FilterExec} has to be
 * one of them, or nothing evaluates it and the plan is refused.
 */
public interface NestedPredicateFilter {

    /** How many {@code NESTED_ANY} predicates this filter holds. */
    int nestedPredicateCount();
}
