/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.columnar.indexed;

import org.apache.lucene.util.IOSupplier;
import org.elasticsearch.columnar.string.ColumnarStringBinaryDocValues;
import org.elasticsearch.columnar.string.StringColumnReader;
import org.elasticsearch.columnar.substrate.ColumnIterator;

/**
 * An indexed column at the {@code BINARY} surface. Its values are served as those of any string column, since the column is
 * a dictionary column over the terms of its index; what this adds is the index itself, through {@link #indexed()}.
 */
public final class ColumnarIndexedBinaryDocValues extends ColumnarStringBinaryDocValues implements IndexedColumnSource {

    private final IndexedColumnReader indexed;

    public ColumnarIndexedBinaryDocValues(
        StringColumnReader reader,
        ColumnIterator iterator,
        boolean singleValued,
        IOSupplier<StringColumnReader> prefetchColumn,
        IndexedColumnReader indexed
    ) {
        super(reader, iterator, singleValued, prefetchColumn);
        this.indexed = indexed;
    }

    @Override
    public IndexedColumnReader indexed() {
        return indexed;
    }
}
