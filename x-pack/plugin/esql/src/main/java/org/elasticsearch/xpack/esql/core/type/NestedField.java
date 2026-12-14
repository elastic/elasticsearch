/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.core.type;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.NestedScopeAttribute;

/**
 * A field of a collection of objects, or the collection itself, as the nested commands see it, whatever the source describes it
 * with. It is carried by a synthetic attribute named {@link #PREFIX} followed by the field's name.
 */
public interface NestedField {
    String NAMESPACE = "$$nested_scope";
    String PREFIX = NAMESPACE + ".";

    /** How a field relates to the collection whose elements hold it. */
    enum Kind {
        /** The collection itself. */
        COLLECTION,
        /** An object inside the elements that is not itself a collection. */
        OBJECT,
        /** A leaf of the elements. */
        VALUE
    }

    Kind kind();

    /** The collection whose elements hold this field; for a {@link Kind#COLLECTION}, its own path. */
    String path();

    /** Why a {@code NESTED_EXPAND} that reads this field fails, or {@code null} if it can read it. */
    @Nullable
    String conflict();

    /** The nested field {@code attribute} carries, or {@code null} if it carries none. */
    @Nullable
    static NestedField of(Attribute attribute) {
        if (attribute instanceof FieldAttribute field && field.field() instanceof NestedScopeField scope) {
            return scope;
        }
        return attribute instanceof NestedScopeAttribute scope ? scope.field() : null;
    }
}
