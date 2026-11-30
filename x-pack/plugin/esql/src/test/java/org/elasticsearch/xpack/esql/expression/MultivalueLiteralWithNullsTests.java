/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.tree.AbstractNodeTestCase;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static java.util.Collections.emptyList;

public class MultivalueLiteralWithNullsTests extends AbstractNodeTestCase<MultivalueLiteralWithNulls, Expression> {

    /** A random literal: at least one value and at least one null element, all of one type. */
    public static MultivalueLiteralWithNulls randomMultivalueLiteralWithNulls() {
        DataType type = randomFrom(DataType.INTEGER, DataType.LONG, DataType.DOUBLE, DataType.BOOLEAN, DataType.KEYWORD);
        return new MultivalueLiteralWithNulls(Source.EMPTY, randomValues(type), type);
    }

    private static List<Object> randomValues(DataType type) {
        List<Object> values = new ArrayList<>();
        values.add(randomValue(type));
        values.add(null);
        for (int i = between(0, 4); i > 0; i--) {
            values.add(randomBoolean() ? null : randomValue(type));
        }
        Collections.shuffle(values, random());
        return values;
    }

    private static Object randomValue(DataType type) {
        return switch (type) {
            case INTEGER -> randomInt();
            case LONG -> randomLong();
            case DOUBLE -> randomDouble();
            case BOOLEAN -> randomBoolean();
            case KEYWORD -> new BytesRef(randomAlphaOfLength(3));
            default -> throw new AssertionError("unexpected " + type);
        };
    }

    public static MultivalueLiteralWithNulls mutateLiteral(MultivalueLiteralWithNulls instance) {
        List<Object> values = randomValueOtherThan(instance.values(), () -> randomValues(instance.dataType()));
        return new MultivalueLiteralWithNulls(instance.source(), values, instance.dataType());
    }

    @Override
    protected MultivalueLiteralWithNulls randomInstance() {
        return randomMultivalueLiteralWithNulls();
    }

    @Override
    protected MultivalueLiteralWithNulls copy(MultivalueLiteralWithNulls instance) {
        return new MultivalueLiteralWithNulls(instance.source(), instance.values(), instance.dataType());
    }

    @Override
    protected MultivalueLiteralWithNulls mutate(MultivalueLiteralWithNulls instance) {
        return mutateLiteral(instance);
    }

    @Override
    public void testTransform() {
        MultivalueLiteralWithNulls literal = randomInstance();
        List<Object> newValues = randomValueOtherThan(literal.values(), () -> randomValues(literal.dataType()));
        assertEquals(
            new MultivalueLiteralWithNulls(literal.source(), newValues, literal.dataType()),
            literal.transformPropertiesOnly(Object.class, p -> p.equals(literal.values()) ? newValues : p)
        );
    }

    @Override
    public void testReplaceChildren() {
        Exception e = expectThrows(UnsupportedOperationException.class, () -> randomInstance().replaceChildrenSameSize(emptyList()));
        assertEquals("this type of node doesn't have any children to replace", e.getMessage());
    }

    public void testToStringRendersKeywordsAsText() {
        var literal = new MultivalueLiteralWithNulls(Source.EMPTY, Arrays.asList(new BytesRef("ab"), null), DataType.KEYWORD);
        assertEquals("[ab, null]", literal.toString());
    }
}
