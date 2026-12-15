/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import java.util.List;

/**
 * Asks a reader to read the element fields of a list-of-structs column into that column's channel, packed as
 * {@link NestedElements} describes. Field {@code i} of {@link #fields} is element field {@code i} of the packed block.
 *
 * @param column the physical name of the list column
 * @param fields the element fields to read: each {@code name} names a value below the list's
 *               {@link DatasetField#element()}, one inside a struct by its dotted path, and each {@code dataType} is the
 *               type to read it as. Empty when only the element counts are needed.
 */
public record ElementRead(String column, List<DatasetField> fields) {
    public ElementRead {
        fields = List.copyOf(fields);
    }
}
