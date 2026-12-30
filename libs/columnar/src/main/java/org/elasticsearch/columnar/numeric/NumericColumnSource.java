/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.columnar.numeric;

import org.apache.lucene.index.DocValuesSkipper;
import org.apache.lucene.search.DocIdSetIterator;

import java.io.IOException;

/**
 * Binary doc values that hold a numeric column, which can find the documents in a range and hand out its skip index
 * without reading a value for every document.
 *
 * <p>Doc values reach a search through whatever wraps them, and what a caller holds is not always the
 * instance the format made. Asking for this rather than for that instance lets anything standing in front
 * of a column offer what the column can do, by implementing this and answering from what it wraps.
 * Doc values that do not offer it are read a document at a time, which every binary doc values answers.
 */
public interface NumericColumnSource {

    /**
     * The documents whose value falls within {@code [lowerValue, upperValue]}, or null when the column
     * cannot answer the range itself and the caller has to read the values.
     */
    DocIdSetIterator rangeIterator(long lowerValue, long upperValue) throws IOException;

    /**
     * A new cursor over the column's values, read straight off the column a block at a time. For a
     * column that {@link #rangeIterator} cannot answer, this lets a caller test the values of each
     * document without a copy per document.
     */
    NumericColumnValues directValues();

    /** A new skipper over the column's values, or {@code null} if the column has no skip index. */
    DocValuesSkipper skipper() throws IOException;
}
