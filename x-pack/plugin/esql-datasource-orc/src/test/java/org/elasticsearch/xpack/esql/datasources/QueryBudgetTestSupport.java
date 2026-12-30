/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;

/**
 * Test-only bridge exposing package-private {@link QueryBudgetedStorageObject} and
 * {@link QueryConcurrencyBudget} to {@code esql-datasource-orc} unit tests without widening
 * production visibility.
 */
public final class QueryBudgetTestSupport implements AutoCloseable {

    private final QueryConcurrencyBudget budget;
    private final QueryBudgetedStorageObject object;

    private QueryBudgetTestSupport(QueryConcurrencyBudget budget, QueryBudgetedStorageObject object) {
        this.budget = budget;
        this.object = object;
    }

    public static QueryBudgetTestSupport wrap(StorageObject delegate, int maxPermits, long acquireTimeoutMs) {
        QueryConcurrencyBudget budget = new QueryConcurrencyBudget(maxPermits, acquireTimeoutMs, null);
        return new QueryBudgetTestSupport(budget, new QueryBudgetedStorageObject(delegate, budget));
    }

    public StorageObject object() {
        return object;
    }

    public int inFlight() {
        return budget.inFlight();
    }

    @Override
    public void close() {
        budget.close();
    }
}
