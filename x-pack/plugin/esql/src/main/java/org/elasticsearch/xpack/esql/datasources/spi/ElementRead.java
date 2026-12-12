/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import java.util.List;
import java.util.Objects;

/**
 * Asks a reader to read the element fields of a list-of-objects column into that column's channel, packed as
 * {@link NestedElements} describes. Field {@code i} of {@link #fields} is element field {@code i} of the packed block.
 *
 * @param column the physical name of the list column
 * @param fields the element fields to read: each {@code name} is the child name as {@link DatasetField#children()} keys it,
 *               and each {@code dataType} the type to read it as. Empty when only the element counts are needed.
 */
public record ElementRead(String column, List<DatasetField> fields) {
    public ElementRead {
        Objects.requireNonNull(column, "column");
        fields = List.copyOf(fields);
    }
}
