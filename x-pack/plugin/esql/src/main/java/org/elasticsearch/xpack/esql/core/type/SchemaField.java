/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.core.type;

import java.util.Map;

/**
 * One field of a source's schema: a name, a type, whether it can be null, and the fields under it.
 *
 * @param <F> the source's own field class, so a tree holds fields of one kind of source
 */
public interface SchemaField<F extends SchemaField<F>> {

    /** The field's name under its parent. */
    String name();

    /** The type a query sees when it reads this field. */
    DataType dataType();

    /** Whether the field can be null within its parent. */
    boolean nullable();

    /** The fields under this one, keyed by name, in no particular order. */
    Map<String, F> children();

    /** Whether the field holds a collection of objects that a nested command can read. */
    boolean isCollection();
}
