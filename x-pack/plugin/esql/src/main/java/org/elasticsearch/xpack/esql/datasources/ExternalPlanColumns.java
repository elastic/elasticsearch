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
import org.elasticsearch.xpack.esql.datasources.pushdown.PushdownPredicates;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/**
 * The plan's columns of an external relation, as the read side needs them. The planner works with attributes; a reader is
 * told which columns to read as {@link DatasetField}s, the way an index read is told with {@code FieldInfo}s rather than
 * attributes. This is where the plan's attributes become fields, and where the columns a reader never produces are
 * dropped, which needs the attribute's class and so has to happen before the conversion.
 */
public final class ExternalPlanColumns {

    private ExternalPlanColumns() {}

    /** The field a reader reads for {@code attribute}. */
    public static DatasetField field(Attribute attribute) {
        return DatasetField.value(attribute.name(), attribute.dataType(), attribute.nullable() == Nullability.TRUE);
    }

    /** {@link #field} of each attribute, in order. */
    public static List<DatasetField> fields(List<? extends Attribute> attributes) {
        List<DatasetField> fields = new ArrayList<>(attributes.size());
        for (Attribute attribute : attributes) {
            fields.add(field(attribute));
        }
        return fields;
    }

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
     *   <li>Hive-style partition columns, dropped by name through
     *   {@link ExternalSchema#withoutPartitionColumns(List, Set)}.</li>
     * </ul>
     */
    public static ExternalSchema dataAttributesOf(List<Attribute> attributes, Set<String> partitionColumnNames) {
        List<Attribute> data = new ArrayList<>(attributes.size());
        for (Attribute attr : attributes) {
            if (PushdownPredicates.isVirtualColumn(attr) == false) {
                data.add(attr);
            }
        }
        return ExternalSchema.withoutPartitionColumns(data, partitionColumnNames);
    }
}
