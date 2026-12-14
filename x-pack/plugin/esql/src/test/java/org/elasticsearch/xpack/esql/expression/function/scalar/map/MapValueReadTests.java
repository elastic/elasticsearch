/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.map;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;

import java.util.Map;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;

public class MapValueReadTests extends ESTestCase {

    public void testReadsAKeyOfAFlattenedValue() {
        assertThat(read(flattened("{\"host\":\"a\",\"host.name\":\"b\"}"), "host").fold(FoldContext.small()), equalTo(new BytesRef("a")));
        assertThat(
            read(flattened("{\"host\":\"a\",\"host.name\":\"b\"}"), "host.name").fold(FoldContext.small()),
            equalTo(new BytesRef("b"))
        );
        assertThat(read(flattened("{\"host\":\"a\"}"), "host").dataType(), equalTo(DataType.KEYWORD));
    }

    /**
     * A key that the value does not hold is {@code null} and no failure, so the test, which fails on a warning that it does not
     * expect, sees none.
     */
    public void testAMissingKeyIsNullWithoutAWarning() {
        assertThat(read(flattened("{\"host\":\"a\"}"), "port").fold(FoldContext.small()), nullValue());
        assertThat(read(flattened("{}"), "port").fold(FoldContext.small()), nullValue());
    }

    public void testANullMapHasANullChild() {
        MapValueRead read = read(new Literal(Source.EMPTY, null, DataType.FLATTENED), "host");
        assertThat(read.fold(FoldContext.small()), nullValue());
        assertThat(read(Literal.NULL, "host").typeResolved().resolved(), equalTo(true));
    }

    public void testOnlyAMapHasChildren() {
        assertThat(read(Literal.keyword(Source.EMPTY, "x"), "host").typeResolved().resolved(), equalTo(false));
        assertThat(read(flattened("{}"), "host").typeResolved().resolved(), equalTo(true));
    }

    public void testReadsOfDifferentChildrenAreDifferent() {
        Expression map = field("attrs");
        assertThat(read(map, "host"), equalTo(read(map, "host")));
        assertThat(read(map, "host"), not(equalTo(read(map, "port"))));
        assertThat(read(map, "host").hashCode(), not(equalTo(read(map, "port").hashCode())));
    }

    private static MapValueRead read(Expression map, String path) {
        return new MapValueRead(Source.EMPTY, map, path);
    }

    private static Literal flattened(String json) {
        return new Literal(Source.EMPTY, new BytesRef(json), DataType.FLATTENED);
    }

    private static FieldAttribute field(String name) {
        return new FieldAttribute(
            Source.EMPTY,
            name,
            new EsField(name, DataType.FLATTENED, Map.of(), true, EsField.TimeSeriesFieldType.NONE)
        );
    }
}
