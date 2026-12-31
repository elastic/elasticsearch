/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import org.elasticsearch.xpack.esql.core.type.DataType;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Leading sort key (and optional subsequent contiguous partition sort keys) for best-first
 * ordering of Hive or TEMPLATE partition levels and coordinator-side skip of strictly dominated
 * outer folder slots.
 *
 * <p>Derived strictly from a global {@code TopNExec} whose leading sort expressions are
 * unmodified source {@code Attribute}s matching detected partition columns by id.
 * {@code TopNByExec} (per-group) and transformed/reconciled keys are excluded.
 */
public record PartitionSortKey(
    String columnName,
    DataType dataType,
    boolean ascending,
    boolean nullsFirst,
    List<PartitionSortKey> secondaryKeys,
    boolean holdEligible,
    int holdLimit
) {

    public PartitionSortKey(String columnName, DataType dataType, boolean ascending, boolean nullsFirst) {
        this(columnName, dataType, ascending, nullsFirst, List.of(), false, FormatReader.NO_LIMIT);
    }

    public PartitionSortKey(
        String columnName,
        DataType dataType,
        boolean ascending,
        boolean nullsFirst,
        List<PartitionSortKey> secondaryKeys
    ) {
        this(columnName, dataType, ascending, nullsFirst, secondaryKeys, false, FormatReader.NO_LIMIT);
    }

    public PartitionSortKey {
        Objects.requireNonNull(columnName, "columnName");
        Objects.requireNonNull(dataType, "dataType");
        secondaryKeys = secondaryKeys == null || secondaryKeys.isEmpty() ? List.of() : List.copyOf(secondaryKeys);
        if (holdEligible == false || holdLimit <= 0) {
            holdEligible = false;
            holdLimit = FormatReader.NO_LIMIT;
        }
    }

    /** Returns this key followed by any contiguous secondary partition sort keys. */
    public List<PartitionSortKey> hierarchy() {
        if (secondaryKeys.isEmpty()) {
            return List.of(this);
        }
        List<PartitionSortKey> all = new ArrayList<>(1 + secondaryKeys.size());
        all.add(this);
        all.addAll(secondaryKeys);
        return all;
    }

    /**
     * Whether {@code dataType} has a faithful typed order matching {@code HivePartitionDetector.castValue}.
     */
    public static boolean supports(DataType dataType) {
        return dataType == DataType.INTEGER
            || dataType == DataType.LONG
            || dataType == DataType.UNSIGNED_LONG
            || dataType == DataType.DOUBLE
            || dataType == DataType.BOOLEAN
            || dataType == DataType.KEYWORD;
    }
}
