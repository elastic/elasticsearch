/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.blockloader;

import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;

/**
 * Marks a function that reads much more than it returns, like {@code V_COSINE} over a vector. After a cut, a call of it runs on
 * the data nodes, below the global cut. Only its result crosses the exchange.
 * <p>
 * A data node evaluates the rows of its own cut, which include rows the global cut drops, so a call that fails on such a row can
 * fail the query.
 */
public interface EvaluatedOnDataNodes {
    /** Whether {@code expression} is a call of a marked function over one field and constants, which a field loader evaluates. */
    static boolean hoistable(Expression expression) {
        if (expression instanceof EvaluatedOnDataNodes == false || expression instanceof BlockLoaderExpression == false) {
            return false;
        }
        int fields = 0;
        for (Expression child : expression.children()) {
            if (child instanceof FieldAttribute) {
                fields++;
            } else if (child instanceof Literal == false) {
                return false;
            }
        }
        return fields == 1;
    }
}
