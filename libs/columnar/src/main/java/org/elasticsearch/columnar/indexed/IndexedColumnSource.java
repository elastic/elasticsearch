/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.columnar.indexed;

/**
 * Doc values that can hand over the inverted index of the indexed column behind them, so a search reads the documents of a
 * term rather than matching the term against every value. As for {@code StringColumnSource}, what a caller holds is not
 * always the instance the format made, so it asks for this rather than for that instance.
 */
public interface IndexedColumnSource {

    /** The inverted index of the column behind these values. */
    IndexedColumnReader indexed();
}
