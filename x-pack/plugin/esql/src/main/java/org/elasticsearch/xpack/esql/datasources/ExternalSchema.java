/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.expression.VirtualAttribute;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.pushdown.PushdownPredicates;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Coordinator-only carrier for the four-schema-model units (File, Unified, Query, Per-file Query —
 * see {@link SchemaReconciliation}) inside the datasources subsystem. Pairs a positional
 * {@code List<DatasetField>} with a name set built eagerly at construction for O(1) membership tests
 * at the prune / skip / map-filter seams. Not a wire form — schemas that travel across nodes go
 * through their own paths (post-prune {@code attributes} on {@code ExternalSourceExec} via the
 * planner contract, and {@code FileSplit.readSchema} via primitive {@code (name, type, nullable)}
 * tuples). It also hosts {@link #fieldsOf}, the stateless conversion of schema attributes to
 * {@link DatasetField}s.
 */
public final class ExternalSchema implements Iterable<DatasetField> {

    public static final ExternalSchema EMPTY = new ExternalSchema(List.of());

    /**
     * Returns the data-attribute view of {@code attributes} as an {@link ExternalSchema}: the
     * input list with virtual columns filtered out (relative order preserved). Equivalent to
     * {@link #dataAttributesOf(List, Set)} with an empty partition-column set; callers that track
     * Hive-style partition columns must use that overload so the resulting width agrees with the
     * file-backed {@code ColumnMapping}.
     */
    public static ExternalSchema dataAttributesOf(List<Attribute> attributes) {
        return dataAttributesOf(attributes, Set.of());
    }

    /**
     * Returns the data-attribute view of {@code attributes} as an {@link ExternalSchema}: the
     * input list with virtual columns <em>and</em> Hive-style partition columns filtered out
     * (relative order preserved). Used by external-source operator factories on the data node to
     * derive the data-only schema once at construction rather than re-slicing per page, and on the
     * coordinator by {@code SplitDiscoveryPhase} (through the single-argument overload) to build the
     * Query schema handed to split discovery.
     * <p>
     * Two classes of column are excluded because the format reader never produces them in the
     * data channel — both are appended on the producer thread by {@code VirtualColumnIterator}:
     * <ul>
     *   <li>Virtual columns ({@link MetadataAttribute} for ES document metadata, any
     *   {@link VirtualAttribute} for engine-synthesized columns like {@code _file.*}).</li>
     *   <li>Hive-style partition columns — real
     *   {@link org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute}s whose name is in
     *   {@code partitionColumnNames}. Their values are derived from the file path, not the file
     *   body. Excluding them keeps the data-only width in agreement with the file-backed
     *   {@code ColumnMapping}; otherwise the {@code SchemaAdaptingIterator} size-vs-width guard
     *   misfires whenever a partition key shadows a same-named physical column (the path-derived
     *   value wins and the physical column is hidden, matching Spark and DuckDB).</li>
     * </ul>
     */
    public static ExternalSchema dataAttributesOf(List<Attribute> attributes, Set<String> partitionColumnNames) {
        List<Attribute> data = new ArrayList<>(attributes.size());
        for (Attribute attr : attributes) {
            if (PushdownPredicates.isVirtualColumn(attr) == false && partitionColumnNames.contains(attr.name()) == false) {
                data.add(attr);
            }
        }
        return new ExternalSchema(fieldsOf(data));
    }

    /**
     * {@code fields} without the Hive-style partition columns named in {@code partitionColumnNames}, relative order
     * preserved: the {@link #dataAttributesOf(List, Set)} filter for a source's own schema, which holds no virtual columns.
     */
    public static ExternalSchema withoutPartitionColumns(List<DatasetField> fields, Set<String> partitionColumnNames) {
        List<DatasetField> data = new ArrayList<>(fields.size());
        for (DatasetField field : fields) {
            if (partitionColumnNames.contains(field.name()) == false) {
                data.add(field);
            }
        }
        return new ExternalSchema(data);
    }

    /**
     * The schema fields for {@code attributes}, one per attribute, in order. A field is nullable unless its attribute
     * says {@link Nullability#FALSE}. A {@link DataType#NESTED} column, a list of structs, is {@link DataType#UNSUPPORTED}, the type
     * the source gives it, so that a reader gives null for it.
     */
    public static List<DatasetField> fieldsOf(List<? extends Attribute> attributes) {
        List<DatasetField> fields = new ArrayList<>(attributes.size());
        for (Attribute attr : attributes) {
            DataType type = attr.dataType() == DataType.NESTED ? DataType.UNSUPPORTED : attr.dataType();
            fields.add(DatasetField.value(attr.name(), type, attr.nullable() != Nullability.FALSE));
        }
        return fields;
    }

    private final List<DatasetField> attributes;
    private final Set<String> names;

    public ExternalSchema(List<DatasetField> attributes) {
        this.attributes = List.copyOf(attributes);
        this.names = this.attributes.stream().map(DatasetField::name).collect(Collectors.toUnmodifiableSet());
    }

    public List<DatasetField> attributes() {
        return attributes;
    }

    public Set<String> names() {
        return names;
    }

    /** Names of the columns that are unsupported. */
    Set<String> unsupportedNames() {
        return attributes.stream().filter(c -> c.dataType() == DataType.UNSUPPORTED).map(DatasetField::name).collect(Collectors.toSet());
    }

    /**
     * This file's schema with the columns in {@code names} unsupported, which is how files that disagree on what a column is
     * have it merged. A reader gives null for such a column whatever the file holds.
     */
    ExternalSchema withUnsupported(Set<String> names) {
        if (attributes.stream().noneMatch(c -> c.dataType() != DataType.UNSUPPORTED && names.contains(c.name()))) {
            return this;
        }
        return new ExternalSchema(
            attributes.stream()
                .map(c -> names.contains(c.name()) ? DatasetField.value(c.name(), DataType.UNSUPPORTED, c.nullable()) : c)
                .toList()
        );
    }

    public int size() {
        return attributes.size();
    }

    public boolean isEmpty() {
        return attributes.isEmpty();
    }

    public DatasetField get(int index) {
        return attributes.get(index);
    }

    @Override
    public Iterator<DatasetField> iterator() {
        return attributes.iterator();
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        ExternalSchema schema = (ExternalSchema) o;
        return attributes.equals(schema.attributes);
    }

    @Override
    public int hashCode() {
        return Objects.hash(attributes);
    }

    @Override
    public String toString() {
        return "ExternalSchema" + attributes;
    }
}
