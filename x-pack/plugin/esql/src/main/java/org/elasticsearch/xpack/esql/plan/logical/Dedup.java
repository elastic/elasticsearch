/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.plan.logical;

import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.xpack.esql.capabilities.PostAnalysisVerificationAware;
import org.elasticsearch.xpack.esql.capabilities.TelemetryAware;
import org.elasticsearch.xpack.esql.common.Failures;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.UnsupportedAttribute;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import static org.elasticsearch.xpack.esql.common.Failure.fail;

/**
 * Removes duplicate rows from the result set (similar in spirit to SQL {@code DISTINCT}).
 * <p>
 * Implemented as a {@link SurrogateLogicalPlan} that rewrites to
 * {@code LIMIT 1 BY <child.output()>} during the optimizer's substitutions phase.
 * The node itself does not need to escape the coordinator, so it is not registered
 * with the {@code NamedWriteableRegistry}.
 */
public class Dedup extends UnaryPlan implements SurrogateLogicalPlan, TelemetryAware, PostAnalysisVerificationAware, DocPreserving {

    public Dedup(Source source, LogicalPlan child) {
        super(source, child);
    }

    @Override
    public Dedup replaceChild(LogicalPlan newChild) {
        return new Dedup(source(), newChild);
    }

    @Override
    public boolean expressionsResolved() {
        return true;
    }

    @Override
    protected NodeInfo<Dedup> info() {
        return NodeInfo.create(this, Dedup::new, child());
    }

    @Override
    public String telemetryLabel() {
        return "DEDUP";
    }

    @Override
    public LogicalPlan surrogate() {
        Literal one = new Literal(source(), 1, DataType.INTEGER);
        List<Expression> groupings = new ArrayList<>();
        for (Attribute attr : child().output()) {
            if (isDedupKey(attr)) {
                groupings.add(attr);
            }
        }
        if (groupings.isEmpty()) {
            return new Limit(source(), one, child());
        }
        return new LimitBy(source(), one, child(), groupings);
    }

    /**
     * The columns DEDUP compares, each checked as if it were listed in {@code LIMIT 1 BY}. Synthetic attributes
     * (e.g. union-type conversions pushed into UnionAll branches) are dropped before the final output, so the user
     * never dedups on them. A column that is always null, such as one of an unsupported type, cannot tell rows apart
     * and is ignored. Any other {@link UnsupportedAttribute}, such as a union-type column (one with different types
     * across the indices or subqueries it is read from) or a time-series role conflict, is a key and fails
     * verification like it does in {@code LIMIT 1 BY}. The {@code _unmapped_fields} column that {@code LOAD_ALL}
     * adds is a key like any other: rows that differ only in unmapped fields are different rows. {@code _doc} is
     * internal and implicitly dropped.
     */
    private static boolean isDedupKey(Attribute attr) {
        if (attr.dataType() == DataType.DOC_DATA_TYPE || attr.synthetic()) {
            return false;
        }
        if (attr instanceof UnsupportedAttribute ua) {
            return isAlwaysNull(ua) == false;
        }
        return true;
    }

    /**
     * Whether the column is {@code null} in every row: its type is unsupported, or every type merged into it from the subqueries of a
     * {@code FROM} is unsupported or {@code null}. A column that is unusable because of a conflict or a restriction, such as a field
     * mapped to different types across indices, carries a custom message and is not always null.
     */
    private static boolean isAlwaysNull(UnsupportedAttribute ua) {
        if (ua.hasCustomMessage() == false) {
            return true;
        }
        List<String> types = ua.originalTypes();
        return types.isEmpty() == false
            && types.stream().allMatch(type -> type.equals(DataType.UNSUPPORTED.typeName()) || type.equals(DataType.NULL.typeName()));
    }

    @Override
    public void postAnalysisVerification(Failures failures) {
        for (Attribute attr : child().output()) {
            if (isDedupKey(attr) == false) {
                continue;
            }
            if (attr instanceof UnsupportedAttribute ua) {
                failures.add(fail(ua, ua.unresolvedMessage()));
            } else if (Aggregate.isUnsupportedGrouping(attr)) {
                failures.add(
                    fail(
                        attr,
                        "cannot dedup on [{}] type for column [{}]; use a groupable type or drop it",
                        attr.dataType().typeName(),
                        attr.name()
                    )
                );
            }
        }
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        throw new UnsupportedOperationException("doesn't escape the coordinator node");
    }

    @Override
    public String getWriteableName() {
        throw new UnsupportedOperationException("doesn't escape the coordinator node");
    }
}
