/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.expression.function.scalar.nested;

import org.elasticsearch.core.Releasable;

/**
 * The rows of a page of parents with their nested objects, at most a bounded number per {@link #next}: one row per object in
 * parent order, and one row of nulls for a parent without objects. {@link NestedChildren} reads them from the child documents
 * and {@link ValueChildRows} from the value of the nested column.
 */
interface ChildRows extends Releasable {
    boolean hasNext();

    NestedChildren.Rows next();
}
