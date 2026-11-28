/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.test;

import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockUtils;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.core.Booleans;

import java.util.List;
import java.util.Set;

/**
 * Builds test input holding {@code null} elements, for the harnesses that run every function and every operator over
 * such input to find the readers not yet taught.
 */
public final class NullElementTestUtils {
    private NullElementTestUtils() {}

    private static final Set<ElementType> TYPES = Set.of(
        ElementType.INT,
        ElementType.LONG,
        ElementType.DOUBLE,
        ElementType.FLOAT,
        ElementType.BOOLEAN,
        ElementType.BYTES_REF
    );

    /** Whether the null-element harnesses run: off unless {@code -Dtests.esql.null_elements=true}, until every reader is taught. */
    public static boolean harnessEnabled() {
        return Booleans.parseBoolean(System.getProperty("tests.esql.null_elements", "false"));
    }

    /** Whether blocks of {@code type} can hold {@code null} elements. */
    public static boolean canHoldNullElements(ElementType type) {
        return TYPES.contains(type);
    }

    /**
     * Appends position {@code p} of {@code source} to {@code builder} with a {@code null} element after its values, or a
     * null if the position is null.
     */
    public static void appendWithNullElement(Block.Builder builder, Block source, int p) {
        if (source.isNull(p)) {
            builder.appendNull();
            return;
        }
        builder.beginPositionEntry();
        Object value = BlockUtils.toJavaObject(source, p);
        for (Object v : value instanceof List<?> list ? list : List.of(value)) {
            BlockUtils.appendValue(builder, v, source.elementType());
        }
        builder.appendNullElement();
        builder.endPositionEntry();
    }
}
