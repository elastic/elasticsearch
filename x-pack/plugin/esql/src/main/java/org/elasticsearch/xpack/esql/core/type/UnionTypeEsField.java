/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.core.type;

import org.elasticsearch.common.util.Maps;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.AbstractConvertFunction;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ConvertFunction;

import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public abstract sealed class UnionTypeEsField extends EsField permits MultiTypeEsField, CompactMultiTypeEsField {
    public UnionTypeEsField(
        String name,
        DataType esDataType,
        Map<String, EsField> properties,
        boolean aggregatable,
        TimeSeriesFieldType timeSeriesFieldType
    ) {
        super(name, esDataType, properties, aggregatable, timeSeriesFieldType);
    }

    /**
     * Returns a copy of this field that holds the given sub-fields. Only the children of a {@link NestedEsField} are read from the field
     * that holds them, so only a union among those has any. They are for the analysis on the coordinator and are not serialized.
     */
    @Override
    public abstract UnionTypeEsField withProperties(Map<String, EsField> newProperties);

    /**
     * Conversion expression to apply when the field is unmapped in the index (treating it as {@link DataType#KEYWORD}) or {@code null} if
     * there is no such conversion (i.e., unmapped indices should produce {@code null}).
     */
    @Nullable
    public abstract Expression getUnmappedConversionExpression();

    public abstract Collection<Expression> getConversionExpressions();

    /**
     * Whether some conversion is {@code null} for the type it converts from, because it doesn't convert that type. The values of the
     * field are then not the values of the index: they can't be searched through the field.
     */
    public boolean hasAlwaysNullConversions() {
        return getConversionExpressions().stream().anyMatch(e -> e instanceof ConvertFunction convert && convert.convertsInput() == false);
    }

    /**
     * Replaces an existing union-type field's per-(index|type) conversions with another conversion expression: each conversion is
     * {@code convertExpression} over the field as the type that conversion reads, <em>not</em> over the previous conversion. So when
     * the new conversion doesn't convert one of the types, the conversion of that type is {@code null}, whatever the previous
     * conversion of the type did.
     */
    public abstract UnionTypeEsField rewrapWithCast(Expression convertExpression);

    /**
     * Returns a copy of this field with the given unmapped conversion expression.
     */
    public abstract UnionTypeEsField withPotentiallyUnmappedExpression(Expression unmappedExpression);

    // Utility functions used by implementors.
    static <K> Map<K, Expression> replaceChildrenWithExpressionField(Map<K, Expression> map, Expression expression) {
        return Maps.transformValues(map, e -> expression.replaceChildren(List.of(((AbstractConvertFunction) e).field())));
    }

    record Resolution(DataType resolvedDataType, Map<DataType, Expression> typeToExpr) {}

    static Resolution resolve(TypeConflictedField field, Map<String, Expression> typesToConversionExpressions) {
        DataType resolvedDataType = DataType.UNSUPPORTED;
        Map<DataType, Expression> typeToExpr = new HashMap<>();
        for (String typeName : field.getTypesToIndices().keySet()) {
            Expression convertExpr = typesToConversionExpressions.get(typeName);
            if (resolvedDataType == DataType.UNSUPPORTED) {
                resolvedDataType = convertExpr.dataType();
            } else if (resolvedDataType != convertExpr.dataType()) {
                throw new IllegalArgumentException("Resolved data type mismatch: " + resolvedDataType + " != " + convertExpr.dataType());
            }
            typeToExpr.put(DataType.fromTypeName(typeName), convertExpr);
        }
        return new Resolution(resolvedDataType, typeToExpr);
    }
}
