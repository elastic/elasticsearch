/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.plan.logical;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.UnsupportedAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.InvalidMappedField;
import org.elasticsearch.xpack.esql.core.type.PotentiallyUnmappedSingleTypeEsField;
import org.elasticsearch.xpack.esql.core.type.UnsupportedEsField;
import org.elasticsearch.xpack.esql.plan.logical.local.EmptyLocalSupplier;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.referenceAttribute;
import static org.elasticsearch.xpack.esql.core.type.DataType.INTEGER;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.sameInstance;

public class MergePlanOutputUnionTests extends ESTestCase {

    private static final String NAME = "x";

    public void testUnionTypeReplacesPlainUnsupportedType() {
        UnsupportedAttribute plain = plainUnsupported("ip_range");
        FieldAttribute union = unionType();
        assertThat(outputUnion(plain, union), contains(sameInstance(union)));
    }

    public void testUnionTypeAttributeReplacesPlainUnsupportedType() {
        UnsupportedAttribute plain = plainUnsupported("ip_range");
        UnsupportedAttribute union = unionTypeAttribute();
        assertThat(outputUnion(plain, union), contains(sameInstance(union)));
    }

    public void testPlainUnsupportedTypeDoesNotReplaceUnionType() {
        FieldAttribute union = unionType();
        UnsupportedAttribute plain = plainUnsupported("ip_range");
        assertThat(outputUnion(union, plain), contains(sameInstance(union)));
    }

    public void testPlainUnsupportedTypesKeepTheFirst() {
        UnsupportedAttribute first = plainUnsupported("ip_range");
        UnsupportedAttribute second = plainUnsupported("integer_range");
        assertThat(outputUnion(first, second), contains(sameInstance(first)));
    }

    public void testTypeConflictedSupportedColumnDoesNotReplaceEarlierColumn() {
        Attribute first = referenceAttribute(NAME, INTEGER);
        FieldAttribute potentiallyUnmapped = new FieldAttribute(
            Source.EMPTY,
            NAME,
            new PotentiallyUnmappedSingleTypeEsField(
                new EsField(NAME, INTEGER, Map.of(), true, EsField.TimeSeriesFieldType.NONE),
                Set.of("index1")
            )
        );
        assertThat(outputUnion(first, potentiallyUnmapped), contains(sameInstance(first)));
    }

    private static List<Attribute> outputUnion(Attribute first, Attribute second) {
        return MergePlan.outputUnion(List.of(relation(first), relation(second)));
    }

    private static LogicalPlan relation(Attribute attribute) {
        return new LocalRelation(Source.EMPTY, List.of(attribute), EmptyLocalSupplier.EMPTY);
    }

    private static UnsupportedAttribute plainUnsupported(String originalType) {
        return new UnsupportedAttribute(Source.EMPTY, NAME, new UnsupportedEsField(NAME, List.of(originalType)));
    }

    private static FieldAttribute unionType() {
        InvalidMappedField field = new InvalidMappedField(
            NAME,
            new TreeMap<>(Map.of("integer", Set.of("index1"), "long", Set.of("index2")))
        );
        return new FieldAttribute(Source.EMPTY, NAME, field);
    }

    private static UnsupportedAttribute unionTypeAttribute() {
        return (UnsupportedAttribute) unionType().flagTypeConflicts();
    }
}
