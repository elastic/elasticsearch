/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper;

import org.elasticsearch.index.query.RangeQueryBuilder;
import org.elasticsearch.sourcebatch.ObjectField;
import org.elasticsearch.sourcebatch.ObjectFieldSink;
import org.elasticsearch.sourcebatch.SourceSchema;

/**
 * The columns of a range field value, such as <code>{"gte": ..., "lt": ...}</code>, within a {@link SourceSchema}. Writers
 * that build source batches directly, rather than through XContent, use it to share one definition of the layout the range
 * mappers parse.
 *
 * <p>A range has one field for each bound, whose name says whether the bound is included. A writer includes or excludes
 * the bounds of every value of a field in the same way, so it picks the two fields once, with {@link #factory}, and only
 * those are registered. A value without one of its bounds leaves that field absent, which the mappers read as unbounded.
 *
 * @param lowerColIdx the leaf holding the lower bound
 * @param upperColIdx the leaf holding the upper bound
 */
public record RangeEscfSchema(int lowerColIdx, int upperColIdx) {

    public static final String GT_FIELD = RangeQueryBuilder.GT_FIELD.getPreferredName();
    public static final String GTE_FIELD = RangeQueryBuilder.GTE_FIELD.getPreferredName();
    public static final String LT_FIELD = RangeQueryBuilder.LT_FIELD.getPreferredName();
    public static final String LTE_FIELD = RangeQueryBuilder.LTE_FIELD.getPreferredName();

    // The fields of a range value, for an ObjectFieldSink
    private static final ObjectField GT = new ObjectField(GT_FIELD, 0);
    private static final ObjectField GTE = new ObjectField(GTE_FIELD, 1);
    private static final ObjectField LT = new ObjectField(LT_FIELD, 2);
    private static final ObjectField LTE = new ObjectField(LTE_FIELD, 3);

    // One factory for each pair of fields, as a factory is a cache key by identity
    private static final SourceSchema.SubSchemaFactory<RangeEscfSchema> GT_LT = factory(GT_FIELD, LT_FIELD);
    private static final SourceSchema.SubSchemaFactory<RangeEscfSchema> GT_LTE = factory(GT_FIELD, LTE_FIELD);
    private static final SourceSchema.SubSchemaFactory<RangeEscfSchema> GTE_LT = factory(GTE_FIELD, LT_FIELD);
    private static final SourceSchema.SubSchemaFactory<RangeEscfSchema> GTE_LTE = factory(GTE_FIELD, LTE_FIELD);

    /**
     * Returns what registers the fields of a range value whose lower and upper bounds are included or not, see
     * {@link SourceSchema#getSubSchema}.
     */
    public static SourceSchema.SubSchemaFactory<RangeEscfSchema> factory(boolean includeLower, boolean includeUpper) {
        if (includeLower) {
            return includeUpper ? GTE_LTE : GTE_LT;
        }
        return includeUpper ? GT_LTE : GT_LT;
    }

    /** The name of the field of a lower bound that is included or not. */
    public static String lowerField(boolean include) {
        return include ? GTE_FIELD : GT_FIELD;
    }

    /** The name of the field of an upper bound that is included or not. */
    public static String upperField(boolean include) {
        return include ? LTE_FIELD : LT_FIELD;
    }

    /**
     * The field of a lower bound that is included or not, for an {@link ObjectFieldSink}. A bound of any type is written to
     * it, and a range without the bound leaves it absent or writes a null to it.
     */
    public static ObjectField lower(boolean include) {
        return include ? GTE : GT;
    }

    /** The field of an upper bound that is included or not, see {@link #lower}. */
    public static ObjectField upper(boolean include) {
        return include ? LTE : LT;
    }

    private static SourceSchema.SubSchemaFactory<RangeEscfSchema> factory(String lowerField, String upperField) {
        return (schema, parentIdx, name) -> {
            int range = schema.appendNonLeaf(name, parentIdx);
            int lower = schema.appendLeaf(lowerField, range);
            int upper = schema.appendLeaf(upperField, range);
            return new RangeEscfSchema(lower, upper);
        };
    }
}
