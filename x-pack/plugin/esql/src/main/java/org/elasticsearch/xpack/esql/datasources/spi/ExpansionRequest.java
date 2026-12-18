/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.SortedMap;
import java.util.TreeMap;

/** A list of structs to expand into one row per element, checked and named in one way, whichever format reads it. */
public final class ExpansionRequest {

    private final String column;
    private final SortedMap<String, DatasetField> children;

    private ExpansionRequest(String column, SortedMap<String, DatasetField> children) {
        this.column = column;
        this.children = Collections.unmodifiableSortedMap(children);
    }

    /**
     * @param list the list, with only the children to read
     * @throws IllegalArgumentException when {@code list} is not a list of structs, a child is itself a list or a map, or two
     *                                  children have the same path
     */
    public static ExpansionRequest of(DatasetField list) {
        if (list.isListOfStructs() == false) {
            throw new IllegalArgumentException("cannot expand [" + list.name() + "]: only a list of structs can be expanded");
        }
        SortedMap<String, DatasetField> children = new TreeMap<>();
        list.childFields().forEach((path, fields) -> {
            String name = list.name() + "." + path;
            if (fields.size() > 1) {
                throw new IllegalArgumentException("cannot expand [" + list.name() + "]: more than one field has the path [" + name + "]");
            }
            if (canRead(fields) == false) {
                throw new IllegalArgumentException("cannot expand [" + list.name() + "]: [" + name + "] is a list or a map");
            }
            children.put(name, fields.getFirst().withName(name));
        });
        return new ExpansionRequest(list.name(), children);
    }

    /**
     * Returns {@code list} with only the children {@link #of} accepts: values reached through structs, such as
     * {@code meta.code}, whose path no other field shares. A list or a map inside the element, or a path two fields share, is
     * left out, because no reader can read it from an element.
     */
    public static DatasetField readable(DatasetField list) {
        SortedMap<String, List<DatasetField>> children = list.childFields();
        return list.withChildFields(path -> canRead(children.get(path)));
    }

    /** Whether a reader can read the fields at one path of an element: a single value. */
    private static boolean canRead(List<DatasetField> fields) {
        return fields.size() == 1 && fields.getFirst().kind() == DatasetField.Kind.VALUE;
    }

    /**
     * This request with only the children that {@code names} has: what a read of those columns decodes. The list is still
     * expanded when none is left.
     */
    public ExpansionRequest reading(Collection<String> names) {
        // By name and not by retaining: names may be a list, and a list is searched for each child.
        SortedMap<String, DatasetField> read = new TreeMap<>();
        for (String name : names) {
            DatasetField child = children.get(name);
            if (child != null) {
                read.put(name, child);
            }
        }
        return new ExpansionRequest(column, read);
    }

    /** The list's name. */
    public String column() {
        return column;
    }

    /** The values to read from each element, by the name a projection uses: {@code <column>.<path>}. */
    public SortedMap<String, DatasetField> children() {
        return children;
    }

    /**
     * Whether {@code name} is the list or a child to read, which only an expanding read can produce. Narrower than
     * {@link #covers}: a name that one covers and this does not produce is a field of an element that was not asked for, which
     * a read refuses.
     */
    public boolean produces(String name) {
        return name.equals(column) || children.containsKey(name);
    }

    /**
     * Whether {@code name} is the list or a name below it, read or not. A name below the list means a field of an element,
     * so nothing outside the expanding read can answer for it, not even a column of the file that has that name.
     */
    public boolean covers(String name) {
        return covers(column, name);
    }

    /** Whether {@code name} is the list named {@code column} or a name below it. The planner asks the same question as the reader. */
    public static boolean covers(String column, String name) {
        return name.equals(column) || name.startsWith(column + ".");
    }
}
