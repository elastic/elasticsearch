/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

/**
 * Checks that field values are indexed and read back correctly, under the combinations of index settings and mapping parameters chosen
 * by a t-way covering array. Each test case is one row of that array: an index mode and source mode, followed by one value of every
 * index-time parameter.
 * <p>
 * Every test class runs every row of {@link org.elasticsearch.index.mapper.coveringarray.CoveringArrayParameters#rows()}, so a row has
 * the same name in every class and a mute or reproduce line means the same thing everywhere. Each class is one oracle and decides itself
 * how it builds an index, or whether it builds one at all:
 * <ul>
 *     <li>{@link org.elasticsearch.index.mapper.coveringarray.SourceRoundTripCoveringArrayTests}: the source rebuilt from the index
 *     matches the input.</li>
 *     <li>{@link org.elasticsearch.index.mapper.coveringarray.BlockLoaderCoveringArrayTests}: the block loaders return the parsed
 *     values.</li>
 *     <li>{@link org.elasticsearch.index.mapper.coveringarray.BatchPathParityCoveringArrayTests}: the batch (columnar) parse path
 *     writes the same Lucene fields as the row parse path.</li>
 *     <li>{@link org.elasticsearch.index.mapper.coveringarray.IndexSortCoveringArrayTests}: an index sorted on the field holds its
 *     documents in the field's order.</li>
 * </ul>
 * What the classes have in common: {@link org.elasticsearch.index.mapper.coveringarray.CoveringArrayField} (the field a row maps, and what
 * more than one class needs to know about it), {@link org.elasticsearch.index.mapper.coveringarray.CoveringArrayIndex} (the row's settings
 * and mapping, and writing its documents to a Lucene index) and {@link org.elasticsearch.index.mapper.coveringarray.CoveringArrayDocuments}
 * (one document per value shape, with random contents and a predicted outcome).
 * <p>
 * The strength defaults to 4 and can be changed with {@code -Dtests.covering.strength}. Under {@code -Dtests.iters} there are no tests
 * unless the strength is given.
 */
package org.elasticsearch.index.mapper.coveringarray;
