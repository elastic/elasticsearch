/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.fulltext;

import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.AbstractExpressionSerializationTests;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import static org.elasticsearch.xpack.esql.core.util.TestUtils.getFieldAttribute;

public class ChildQueryStringSerializationTests extends AbstractExpressionSerializationTests<ChildQueryString> {
    @Override
    protected ChildQueryString createTestInstance() {
        return new ChildQueryString(
            randomSource(),
            Literal.keyword(Source.EMPTY, randomAlphaOfLength(8)),
            null,
            randomColumns(),
            null,
            configuration()
        );
    }

    @Override
    protected ChildQueryString mutateInstance(ChildQueryString instance) throws IOException {
        Source source = instance.source();
        Expression query = instance.query();
        List<Expression> columns = instance.columns();
        switch (between(0, 1)) {
            case 0 -> query = randomValueOtherThan(query, () -> Literal.keyword(Source.EMPTY, randomAlphaOfLength(8)));
            case 1 -> columns = randomValueOtherThan(columns, ChildQueryStringSerializationTests::randomColumns);
        }
        return new ChildQueryString(source, query, instance.options(), columns, instance.queryBuilder(), configuration());
    }

    private static List<Expression> randomColumns() {
        List<Expression> columns = new ArrayList<>();
        int count = randomIntBetween(1, 3);
        for (int i = 0; i < count; i++) {
            columns.add(getFieldAttribute("items." + randomAlphaOfLength(5), randomFrom(DataType.KEYWORD, DataType.TEXT, DataType.LONG)));
        }
        return columns;
    }
}
