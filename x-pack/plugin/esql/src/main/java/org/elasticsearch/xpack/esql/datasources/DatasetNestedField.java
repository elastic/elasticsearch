/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.type.NestedField;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;

/**
 * A list column of a dataset, or a field of its elements, as the nested commands see it. Built from the column's
 * {@link DatasetField#children()}; the element type of a {@link Kind#VALUE} is the data type of the attribute carrying it.
 *
 * @param column for a {@link Kind#COLLECTION}, the id of the relation's column that holds the elements; {@code null} otherwise
 */
public record DatasetNestedField(Kind kind, String path, @Nullable String conflict, @Nullable NameId column) implements NestedField {}
