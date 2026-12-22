/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.parquet.io.ParquetDecodingException;

/** As {@link ListExpansionException}, for a page of the list that cannot be decoded, such as one that does not decompress. */
final class ListDecodingException extends ParquetDecodingException implements ParquetReadFailures.Placed {
    ListDecodingException(String message, ParquetDecodingException cause) {
        super(message, cause);
    }

    @Override
    public RuntimeException failure() {
        return this;
    }
}
