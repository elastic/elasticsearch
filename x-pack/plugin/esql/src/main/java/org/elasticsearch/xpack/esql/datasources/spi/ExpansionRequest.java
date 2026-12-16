/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import java.util.Collections;
import java.util.SortedMap;
import java.util.TreeMap;

/**
 * A list of structs to expand into one row per element, checked and named in the same way for every format.
 *
 * @param column   the list's name
 * @param children the values to read from each element, by the name a projection uses: {@code <column>.<path>}
 */
public record ExpansionRequest(String column, SortedMap<String, DatasetField> children) {

    /**
     * @param list the list, with only the children to read
     * @throws UnsupportedOperationException when {@code list} is not a list of structs, or a child is itself a list or a map
     * @throws IllegalArgumentException      when two children have the same path
     */
    public static ExpansionRequest of(DatasetField list) {
        DatasetField element = list.element();
        if (element == null || element.kind() != DatasetField.Kind.STRUCT) {
            throw new UnsupportedOperationException("cannot expand [" + list.name() + "]: only a list of structs can be expanded");
        }
        SortedMap<String, DatasetField> children = new TreeMap<>();
        element.leaves().forEach((path, child) -> {
            String name = list.name() + "." + path;
            if (child.kind() != DatasetField.Kind.VALUE) {
                throw new UnsupportedOperationException("cannot expand [" + list.name() + "]: [" + name + "] is a list or a map");
            }
            children.put(name, child.withName(name));
        });
        return new ExpansionRequest(list.name(), Collections.unmodifiableSortedMap(children));
    }

    /** Whether {@code name} is the list or a child to read, which only an expanding read can produce. */
    public boolean produces(String name) {
        return name.equals(column) || children.containsKey(name);
    }
}
