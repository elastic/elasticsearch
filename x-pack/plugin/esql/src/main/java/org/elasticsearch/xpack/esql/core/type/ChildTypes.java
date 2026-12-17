/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.core.type;

import org.elasticsearch.core.Nullable;

/**
 * Something that knows which children a value has and of what type: the schema of a column whose children a schema defines,
 * or a data type whose values hold children.
 */
public interface ChildTypes {

    /**
     * The type of the child at {@code path}, or {@code null} when there is no child of that name. A child that exists and that
     * a query cannot read as a value is {@link DataType#UNSUPPORTED}.
     */
    @Nullable
    DataType childType(String path);
}
