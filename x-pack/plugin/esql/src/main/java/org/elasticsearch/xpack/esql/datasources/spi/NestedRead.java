/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.datasources.spi;

import org.elasticsearch.xpack.esql.core.type.DataType;

import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Asks a format reader for the elements of one collection of the file (a list of structures) beside the row's own
 * columns, so a dataset's {@code NESTED_EXPAND} costs one pass over the file. Only a reader whose
 * {@link FormatReader#supportsNestedRead()} says so may be handed one.
 * <p>
 * The read stays one row per file row: filters, row drops, the row limit, statistics and row positions mean what they
 * mean on any read. The elements travel in {@link #blocks()} extra blocks at the end of each page, one position per
 * row, in the layout {@link NestedElementColumns} defines and reads; the expansion into element rows happens above the
 * reader, as it does for an index.
 * <p>
 * The leaves are named rather than the element as a whole, so a wide element costs the read only what is asked of it.
 * The list may be empty: the elements are then only counted, which a query that reads none of their fields still needs
 * to repeat each row the right number of times.
 * <p>
 * The {@code path} is the collection's name in the files, as schema discovery recorded it from their metadata, and not
 * a column name of the dataset: a declared rename does not apply to it.
 *
 * @param path   the collection's dotted name in the file's schema
 * @param leaves the leaves to read, by name relative to {@code path}, in block order
 */
public record NestedRead(String path, List<Leaf> leaves) {

    public NestedRead {
        if (path == null || path.isEmpty()) {
            throw new IllegalArgumentException("a nested read needs the path of the collection to read");
        }
        leaves = List.copyOf(leaves);
        Set<String> names = new HashSet<>();
        for (Leaf leaf : leaves) {
            if (leaf.name() == null || leaf.name().isEmpty()) {
                throw new IllegalArgumentException("a leaf of [" + path + "] needs a name");
            }
            if (names.add(leaf.name()) == false) {
                throw new IllegalArgumentException("leaf [" + leaf.name() + "] of [" + path + "] is requested twice");
            }
        }
    }

    /** The blocks this read adds to each page: the element counts, then a values and a counts block per leaf. */
    public int blocks() {
        return NestedElementColumns.blocks(leaves.size());
    }

    /** The blocks {@code reads} add to each page together, in read order. */
    public static int blocks(List<NestedRead> reads) {
        int blocks = 0;
        for (NestedRead read : reads) {
            blocks += read.blocks();
        }
        return blocks;
    }

    /**
     * One leaf of an element.
     *
     * @param name relative to the collection's path; a structure inside the element is dotted
     * @param type the type to read the leaf as: the type schema discovery merged across the files, so each file stores
     *             it or a type that widens to it ({@link TypeWidening#join}). A file whose type does not widen to it
     *             reads the leaf as null, with a warning, as an inferred column whose type a file does not match does
     */
    public record Leaf(String name, DataType type) {}
}
