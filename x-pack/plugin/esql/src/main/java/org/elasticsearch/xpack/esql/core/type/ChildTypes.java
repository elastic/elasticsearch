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
     * The type of the child at {@code path}, or {@code null} when there is no child of that name. It is the type the child
     * has as a column. A child that is no value has the type that says so for its source: {@link DataType#UNSUPPORTED} for a
     * field a query cannot use and for a list of values or a map below an element, and {@link DataType#NESTED} for a nested
     * object or a list of structs below a nested column's element.
     */
    @Nullable
    DataType childType(String path);
}
