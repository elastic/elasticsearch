/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.index;

import org.elasticsearch.action.fieldcaps.IndexFieldCapabilities;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.type.DataType;

import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.SortedSet;
import java.util.TreeSet;

/**
 * What the mappings say about how a field should be used, merged across the indices of a pattern, or what a dataset
 * schema says about one of its columns.
 * <p>
 * Built from field caps or a dataset schema on the coordinator and never serialized. It backs {@code DESCRIBE} and the
 * {@code _meta.field} column metadata, so agents can tell a counter from a gauge, a dimension from a
 * free-text field, and read units, without a second API.
 *
 * @param field        the field name in the mapping or the dataset schema
 * @param role         how the field is meant to be used, see {@link Role}
 * @param metricType   {@code counter}, {@code gauge} or {@code histogram} when the mapping declares {@code time_series_metric}
 * @param units        every {@code meta.unit} of the field; more than one when the indices disagree
 * @param descriptions every {@code meta.description} of the field; more than one when the indices disagree.
 *                     Units and descriptions are collected independently and are not aligned by position.
 * @param origin       whether the field is mapped in an index or a column of a dataset
 * @param anySemantic  whether at least one index maps the field as {@code semantic_text}, which {@link Role#MIXED} hides
 */
public record FieldSemantics(
    String field,
    Role role,
    @Nullable String metricType,
    SortedSet<String> units,
    SortedSet<String> descriptions,
    Origin origin,
    boolean anySemantic
) {

    /**
     * How a field is meant to be used. Declared roles ({@link #DIMENSION}, {@link #METRIC}) come from
     * time-series mappings; the others are inferred from the field type.
     */
    public enum Role {
        TIME,
        DIMENSION,
        METRIC,
        ATTRIBUTE,
        NUMERIC,
        TEXT,
        SEMANTIC,
        VECTOR,
        METADATA,
        OTHER,
        /** The indices disagree on the role. */
        MIXED;

        public String label() {
            return name().toLowerCase(Locale.ROOT);
        }
    }

    /**
     * Where a field comes from.
     */
    public enum Origin {
        MAPPED,
        DATASET;

        public String label() {
            return name().toLowerCase(Locale.ROOT);
        }
    }

    public FieldSemantics {
        Objects.requireNonNull(field);
        Objects.requireNonNull(role);
        Objects.requireNonNull(origin);
        units = Collections.unmodifiableSortedSet(new TreeSet<>(units));
        descriptions = Collections.unmodifiableSortedSet(new TreeSet<>(descriptions));
    }

    public FieldSemantics(
        String field,
        Role role,
        @Nullable String metricType,
        SortedSet<String> units,
        SortedSet<String> descriptions,
        Origin origin
    ) {
        this(field, role, metricType, units, descriptions, origin, role == Role.SEMANTIC);
    }

    /**
     * Merges the field caps of one field across every index it is mapped in.
     */
    public static FieldSemantics from(String field, List<IndexFieldCapabilities> fcs) {
        Role role = null;
        boolean anySemantic = false;
        String metricType = null;
        TreeSet<String> units = new TreeSet<>();
        TreeSet<String> descriptions = new TreeSet<>();
        for (IndexFieldCapabilities fc : fcs) {
            Role next = role(field, fc);
            role = role == null || role == next ? next : Role.MIXED;
            anySemantic |= next == Role.SEMANTIC;
            if (fc.metricType() != null) {
                String type = fc.metricType().toString();
                metricType = metricType == null || metricType.equals(type) ? type : "mixed";
            }
            addMeta(fc.meta(), "unit", units);
            addMeta(fc.meta(), "description", descriptions);
        }
        return new FieldSemantics(field, role == null ? Role.OTHER : role, metricType, units, descriptions, Origin.MAPPED, anySemantic);
    }

    /**
     * The semantics of a dataset column. A dataset schema declares no roles, units or descriptions, so the column's role
     * follows from its type, as an index field's does when its mapping declares no role.
     */
    public static FieldSemantics from(String field, DataType type) {
        return new FieldSemantics(
            field,
            typeRole(field, type.esType()),
            null,
            Collections.emptySortedSet(),
            Collections.emptySortedSet(),
            Origin.DATASET
        );
    }

    /**
     * Merges the semantics of one field read by two branches of a query, as {@link #from(String, List)} merges indices.
     * Returns null when the branches read different fields, or one reads an index and the other a dataset.
     */
    @Nullable
    public static FieldSemantics merge(FieldSemantics a, FieldSemantics b) {
        if (a.field.equals(b.field) == false || a.origin != b.origin) {
            return null;
        }
        Role role = a.role == b.role ? a.role : Role.MIXED;
        String metricType = a.metricType == null ? b.metricType
            : b.metricType == null || a.metricType.equals(b.metricType) ? a.metricType
            : "mixed";
        return new FieldSemantics(
            a.field,
            role,
            metricType,
            union(a.units, b.units),
            union(a.descriptions, b.descriptions),
            a.origin,
            a.anySemantic || b.anySemantic
        );
    }

    private static SortedSet<String> union(SortedSet<String> a, SortedSet<String> b) {
        TreeSet<String> values = new TreeSet<>(a);
        values.addAll(b);
        return values;
    }

    private static Role role(String field, IndexFieldCapabilities fc) {
        if (fc.isMetadatafield()) {
            return Role.METADATA;
        }
        if (fc.isDimension()) {
            return Role.DIMENSION;
        }
        if (fc.metricType() != null) {
            return Role.METRIC;
        }
        if (fc.isInference()) {
            return Role.SEMANTIC;
        }
        return typeRole(field, fc.type());
    }

    /**
     * The role a field of type {@code esType}, as field caps spell it, has when nothing declares one.
     */
    private static Role typeRole(String field, @Nullable String esType) {
        if (esType == null) {
            return Role.OTHER;
        }
        return switch (esType) {
            case "date", "date_nanos" -> MetadataAttribute.TIMESTAMP_FIELD.equals(field) ? Role.TIME : Role.ATTRIBUTE;
            case "keyword", "constant_keyword", "wildcard", "ip", "boolean", "version", "geo_point", "geo_shape" -> Role.ATTRIBUTE;
            case "long", "integer", "short", "byte", "double", "float", "half_float", "scaled_float", "unsigned_long",
                "aggregate_metric_double", "histogram", "exponential_histogram" -> Role.NUMERIC;
            case "text", "match_only_text", "pattern_text" -> Role.TEXT;
            case "semantic_text" -> Role.SEMANTIC;
            case "dense_vector", "sparse_vector", "rank_vectors" -> Role.VECTOR;
            default -> Role.OTHER;
        };
    }

    private static void addMeta(Map<String, String> meta, String key, TreeSet<String> into) {
        if (meta == null) {
            return;
        }
        String value = meta.get(key);
        if (value != null && value.isBlank() == false) {
            into.add(value);
        }
    }

    /**
     * A single value as is, or every value as a list, as ES|QL reports a multi-valued column.
     */
    public static Object singleOrList(Collection<String> values) {
        return values.size() == 1 ? values.iterator().next() : List.copyOf(values);
    }
}
