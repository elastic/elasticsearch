/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.core.type;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.expression.Nullability;

import java.util.Map;

/**
 * One field of a source's schema, before any query exists. Each kind of source derives its own field class, so a tree
 * holds fields of one source only; code that works on any source takes {@code SchemaField<?>}. Not a plan object: attributes
 * are made from it per query and carry what belongs to the query (source text, plan identity, qualifier).
 *
 * @param <F> the source's own field class
 */
public interface SchemaField<F extends SchemaField<F>> {

    /** This field's own name under its parent; the full name is the path of names from the root. */
    String name();

    /** The type a query sees when it reads this field. */
    DataType type();

    /** Whether a row can hold null for this field. */
    Nullability nullability();

    /**
     * Whether this field's children live on repeated elements rather than on the row: an index's {@code nested} field, a
     * Parquet list of structs. The type cannot say so, because a query reads such a field as unsupported.
     */
    boolean collection();

    /** The fields under this one, by their own names. Any field can have children, a value included. */
    Map<String, F> children();

    /**
     * How the sources merged into this schema disagree about this field, when no rule settled it. {@code null} when they
     * agree.
     */
    @Nullable
    SchemaConflict conflict();
}
