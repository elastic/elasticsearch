/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

/**
 * A list that cannot be expanded because of what the file holds. Its message says which column of which file it is, so
 * {@link ParquetReadFailures#wrap} gives it back as it is: whichever call of the read finds the damage, the failure is the
 * same. A read that knows the row group puts that in front.
 */
final class ListExpansionException extends IllegalArgumentException implements ParquetReadFailures.Placed {
    ListExpansionException(String message, IllegalArgumentException cause) {
        super(message, cause);
    }

    @Override
    public RuntimeException failure() {
        return this;
    }
}
