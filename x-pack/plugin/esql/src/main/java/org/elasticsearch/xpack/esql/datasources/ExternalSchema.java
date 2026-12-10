/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.xpack.esql.core.expression.Attribute;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Coordinator-only carrier for the four-schema-model units (File, Unified, Query, Per-file Query —
 * see {@link SchemaReconciliation}) inside the datasources subsystem. Pairs a positional
 * {@code List<Attribute>} with a name set built eagerly at construction for O(1) membership tests
 * at the prune / skip / map-filter seams. Not a wire form — schemas that travel across nodes go
 * through their own paths (post-prune {@code attributes} on {@code ExternalSourceExec} via the
 * planner contract, and {@code FileSplit.readSchema} via primitive {@code (name, type, nullable)}
 * tuples).
 */
public final class ExternalSchema implements Iterable<Attribute> {

    public static final ExternalSchema EMPTY = new ExternalSchema(List.of());

    /**
     * {@code attributes} without the Hive-style partition columns named in {@code partitionColumnNames}, relative order
     * preserved. Partition values come from the file path, not the file body, so the reader never produces them; dropping
     * them keeps the data-only width in agreement with the file-backed {@code ColumnMapping}, including when a partition
     * key shadows a same-named physical column (the path-derived value wins, matching Spark and DuckDB). By name only:
     * the planner's virtual columns are dropped first by {@code PushdownPredicates#dataAttributesOf(List, Set)}.
     */
    public static ExternalSchema withoutPartitionColumns(List<Attribute> attributes, Set<String> partitionColumnNames) {
        List<Attribute> data = new ArrayList<>(attributes.size());
        for (Attribute attr : attributes) {
            if (partitionColumnNames.contains(attr.name()) == false) {
                data.add(attr);
            }
        }
        return new ExternalSchema(data);
    }

    private final List<Attribute> attributes;
    private final Set<String> names;

    public ExternalSchema(List<Attribute> attributes) {
        this.attributes = List.copyOf(attributes);
        this.names = this.attributes.stream().map(Attribute::name).collect(Collectors.toUnmodifiableSet());
    }

    public List<Attribute> attributes() {
        return attributes;
    }

    public Set<String> names() {
        return names;
    }

    public int size() {
        return attributes.size();
    }

    public boolean isEmpty() {
        return attributes.isEmpty();
    }

    public Attribute get(int index) {
        return attributes.get(index);
    }

    @Override
    public Iterator<Attribute> iterator() {
        return attributes.iterator();
    }

    /** By each column's name, type and nullability, not by attribute id. */
    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        ExternalSchema schema = (ExternalSchema) o;
        return SchemaAttributeBridge.sameColumns(attributes, schema.attributes);
    }

    @Override
    public int hashCode() {
        return Objects.hash(SchemaAttributeBridge.columnsHashCode(attributes));
    }

    @Override
    public String toString() {
        return "ExternalSchema" + attributes;
    }
}
