/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.fulltext;

import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.MapExpression;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.AbstractExpressionSerializationTests;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

public class RuntimeQueryStringSerializationTests extends AbstractExpressionSerializationTests<RuntimeQueryString> {
    @Override
    protected RuntimeQueryString createTestInstance() {
        return new RuntimeQueryString(randomSource(), randomChild(), randomOptions(), randomColumns(), configuration());
    }

    @Override
    protected RuntimeQueryString mutateInstance(RuntimeQueryString instance) throws IOException {
        Expression query = instance.query();
        Expression options = instance.options();
        List<Attribute> columns = instance.columns();
        switch (between(0, 2)) {
            case 0 -> query = randomValueOtherThan(query, AbstractExpressionSerializationTests::randomChild);
            case 1 -> options = randomValueOtherThan(options, this::randomOptions);
            case 2 -> columns = randomValueOtherThan(columns, this::randomColumns);
        }
        return new RuntimeQueryString(instance.source(), query, options, columns, configuration());
    }

    private Expression randomOptions() {
        if (randomBoolean()) {
            return null;
        }
        List<Expression> entries = new ArrayList<>();
        entries.add(Literal.keyword(Source.EMPTY, "default_operator"));
        entries.add(Literal.keyword(Source.EMPTY, randomFrom("and", "or")));
        return new MapExpression(Source.EMPTY, entries);
    }

    private List<Attribute> randomColumns() {
        List<Attribute> columns = new ArrayList<>();
        for (int i = 0; i < between(1, 4); i++) {
            columns.add(
                new ReferenceAttribute(Source.EMPTY, "items.c" + randomAlphaOfLength(5), randomFrom(DataType.TEXT, DataType.KEYWORD))
            );
        }
        return columns;
    }
}
