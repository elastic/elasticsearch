/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import org.elasticsearch.core.Nullable;

import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SortedMap;
import java.util.TreeMap;

/**
 * A list of structs to expand into one row per element, checked and named in one way, whichever format reads it. Its element can
 * hold one more list of structs to expand, and that one another, which gives a chain.
 */
public final class ExpansionRequest {

    private final String column;
    private final SortedMap<String, DatasetField> children;
    @Nullable
    private final ExpansionRequest inner;
    private final SortedMap<String, DatasetField> allChildren;

    private ExpansionRequest(String column, SortedMap<String, DatasetField> children, @Nullable ExpansionRequest inner) {
        this.column = column;
        this.children = Collections.unmodifiableSortedMap(children);
        this.inner = inner;
        SortedMap<String, DatasetField> all = new TreeMap<>(children);
        if (inner != null) {
            all.putAll(inner.allChildren);
        }
        this.allChildren = Collections.unmodifiableSortedMap(all);
    }

    /**
     * @param list the list, with only the children to read; a child that is a list of structs is expanded too
     * @throws IllegalArgumentException when {@code list} is not a list of structs, a child is a list of anything else or a map,
     *                                  an element holds two lists of structs, or two children have the same path
     */
    public static ExpansionRequest of(DatasetField list) {
        ExpansionRequest request = chain(list);
        Set<String> names = new HashSet<>();
        for (ExpansionRequest step = request; step != null; step = step.inner) {
            checkOnce(list, step.column, names);
            for (String child : step.children.keySet()) {
                checkOnce(list, child, names);
            }
        }
        return request;
    }

    /** A child of an inner list has the path of a field of an outer element when that field has a dot in its name. */
    private static void checkOnce(DatasetField list, String name, Set<String> names) {
        if (names.add(name) == false) {
            throw new IllegalArgumentException("cannot expand [" + list.name() + "]: more than one field has the path [" + name + "]");
        }
    }

    private static ExpansionRequest chain(DatasetField list) {
        DatasetField element = list.element();
        if (element == null || element.kind() != DatasetField.Kind.STRUCT) {
            throw new IllegalArgumentException("cannot expand [" + list.name() + "]: only a list of structs can be expanded");
        }
        SortedMap<String, DatasetField> children = new TreeMap<>();
        ExpansionRequest inner = null;
        for (Map.Entry<String, List<DatasetField>> leaf : element.leaves().entrySet()) {
            String name = list.name() + "." + leaf.getKey();
            if (leaf.getValue().size() > 1) {
                throw new IllegalArgumentException("cannot expand [" + list.name() + "]: more than one field has the path [" + name + "]");
            }
            DatasetField child = leaf.getValue().getFirst();
            if (child.kind() == DatasetField.Kind.VALUE) {
                children.put(name, child.withName(name));
            } else if (isListOfStructs(child) == false) {
                throw new IllegalArgumentException("cannot expand [" + list.name() + "]: [" + name + "] is a list or a map");
            } else if (inner != null) {
                // One row per pair of their elements is a cross product, which no order of the file's entries gives.
                throw new IllegalArgumentException(
                    "cannot expand [" + list.name() + "]: [" + inner.column + "] and [" + name + "] are both lists of structs"
                );
            } else {
                inner = chain(child.withName(name));
            }
        }
        return new ExpansionRequest(list.name(), children, inner);
    }

    private static boolean isListOfStructs(DatasetField field) {
        return field.element() != null && field.element().kind() == DatasetField.Kind.STRUCT;
    }

    /** The list's name. */
    public String column() {
        return column;
    }

    /** The values to read from each element of this list, by the name a projection uses: {@code <column>.<path>}. */
    public SortedMap<String, DatasetField> children() {
        return children;
    }

    /** The list to expand inside each element of this one, named {@code <column>.<path>}, or {@code null}. */
    @Nullable
    public ExpansionRequest inner() {
        return inner;
    }

    /** The {@link #children()} of this list and of every list inside it. */
    public SortedMap<String, DatasetField> allChildren() {
        return allChildren;
    }

    /**
     * Whether {@code name} is a list of the chain or a child to read, which only an expanding read can produce. Narrower than
     * {@link #covers}: a name that one covers and this does not produce is a field of an element that was not asked for, which
     * a read refuses.
     */
    public boolean produces(String name) {
        for (ExpansionRequest step = this; step != null; step = step.inner) {
            if (name.equals(step.column)) {
                return true;
            }
        }
        return allChildren.containsKey(name);
    }

    /**
     * Whether {@code name} is the list or a name below it, read or not. A name below the list means a field of an element,
     * so nothing outside the expanding read can answer for it, not even a column of the file that has that name.
     */
    public boolean covers(String name) {
        return name.equals(column) || name.startsWith(column + ".");
    }
}
