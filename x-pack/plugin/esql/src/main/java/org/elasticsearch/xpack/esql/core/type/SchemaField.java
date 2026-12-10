/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.core.type;

import java.util.Map;

/**
 * One field of a source's schema: what the source says a field is, before any query plans over it. A query makes its own
 * attributes from these fields.
 *
 * @param <F> the source's own field class, so a tree holds fields of one kind of source
 */
public interface SchemaField<F extends SchemaField<F>> {

    /** The field's name. */
    String name();

    /** The type a query sees when it reads this field. */
    DataType type();

    /** Whether the field can be null. */
    boolean nullable();

    /** The fields under this one, keyed by name. */
    Map<String, F> children();
}
