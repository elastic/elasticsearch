/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression;

import org.elasticsearch.common.util.Maps;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class NamedExpressions {
    /**
     * Calculates the actual output of a command given the new attributes plus the existing inputs that are emitted as outputs
     * @param fields the fields added by the command
     * @param childOutput the command input that has to be propagated as output
     * @return
     */
    public static List<Attribute> mergeOutputAttributes(
        List<? extends NamedExpression> fields,
        List<? extends NamedExpression> childOutput
    ) {
        return Expressions.asAttributes(mergeOutputExpressions(fields, childOutput));
    }

    /**
     * Merges output expressions of a command given the new attributes plus the existing inputs that are emitted as outputs.
     * As a general rule, child output will come first in the list, followed by the new fields.
     * In case of name collisions, only the last entry is preserved (previous expressions with the same name are discarded)
     * and the new attributes have precedence over the child output.
     * @param fields the fields added by the command
     * @param childOutput the command input that has to be propagated as output
     * @return
     */
    public static List<NamedExpression> mergeOutputExpressions(
        List<? extends NamedExpression> fields,
        List<? extends NamedExpression> childOutput
    ) {
        Map<String, Integer> lastPositions = Maps.newHashMapWithExpectedSize(fields.size());
        for (int i = 0; i < fields.size(); i++) {
            lastPositions.put(fields.get(i).name(), i);
        }
        List<NamedExpression> output = new ArrayList<>(childOutput.size() + fields.size());
        for (NamedExpression childAttr : childOutput) {
            if (lastPositions.containsKey(childAttr.name()) == false) {
                output.add(childAttr);
            }
        }
        // do not add duplicate fields multiple times, only last one matters as output
        for (int i = 0; i < fields.size(); i++) {
            NamedExpression field = fields.get(i);
            if (lastPositions.get(field.name()) == i) {
                output.add(field);
            }
        }
        return output;
    }

    /**
     * Appends to {@code fields} the {@code additions} whose names {@code fields} does not already use. Unlike
     * {@link #mergeOutputExpressions}, {@code fields} keep their positions and win name collisions, so this passes columns through a
     * command whose own output is already fixed, such as a {@code Project}.
     * @param fields the command's own output, kept as is
     * @param additions the expressions to pass through unless one of {@code fields} shadows them
     */
    public static List<NamedExpression> appendUnshadowedExpressions(
        List<? extends NamedExpression> fields,
        List<? extends NamedExpression> additions
    ) {
        Set<String> names = new HashSet<>(Expressions.names(fields));
        List<NamedExpression> output = new ArrayList<>(fields);
        for (NamedExpression addition : additions) {
            if (names.contains(addition.name()) == false) {
                output.add(addition);
            }
        }
        return output;
    }
}
