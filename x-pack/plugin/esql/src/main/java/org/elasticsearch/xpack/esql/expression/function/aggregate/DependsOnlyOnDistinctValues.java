/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.aggregate;

/**
 * Marks an aggregate function whose result in a group depends only on the distinct values it is given, not on how often
 * each one occurs. Repeating input rows, or folding repeats into one row, does not change it.
 * <p>
 * Optimizer rules that repeat or drop duplicate rows under an aggregate rely on this. A function that is not marked is
 * treated as depending on how often each value occurs.
 */
public interface DependsOnlyOnDistinctValues {}
