/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.sourcebatch;

/**
 * A column that carries its own window over backing data. Slicing yields new instances sharing the same backing data but
 * adjusted to a sub-range — no copying occurs.
 *
 * <p>Implementations that can also produce Lucene fields for indexing should extend
 * {@link LuceneColumn}.
 */
public interface SliceableColumn {

    /** A {@link Slicer} that cuts consecutive windows off this column, front to back, sharing its backing data. */
    Slicer<? extends SliceableColumn> slicer();
}
