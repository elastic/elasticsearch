/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis;

import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedAttribute;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.scalar.map.ChildRead;
import org.elasticsearch.xpack.esql.expression.function.scalar.map.MapLike;

/**
 * What a dotted name that no column has means under a map-like column, see {@link MapLike}: an expression on the most specific
 * map-like column in scope whose name is a prefix of it, which is what {@link Scope#meaning} finds.
 * {@code RENAME attrs AS a | WHERE a.host == "x"} reads the key
 * {@code host} of {@code a}.
 * <p>
 * {@link Analyzer.ResolveRefs} asks for the read where a command takes an expression and no column has the name. A command that
 * takes the name of a column, such as {@code KEEP}, does not take a child, and the name stays an unknown column there, in every
 * mode of {@code unmapped_fields}: a name that a map-like column answers is never an unmapped field.
 */
public final class ChildReads {

    private ChildReads() {}

    /**
     * Whether a name under a map-like column is a child of it.
     */
    public static boolean enabled(AnalyzerContext context) {
        return context.configuration() != null && context.configuration().flattenedKeys(context.minimumVersion());
    }

    /**
     * The read of {@code name}, which {@link Scope#meaning} found to be {@code child}.
     */
    public static Expression read(UnresolvedAttribute name, Scope.Child child) {
        // The map was picked because its type has this child
        DataType childType = MapLike.of(child.map().dataType()).childType(child.path());
        return new ChildRead(name.source(), child.map(), child.path(), childType);
    }
}
