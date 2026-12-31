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
import org.elasticsearch.xpack.esql.core.capabilities.Resolvables;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.TypeConflictedField;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * Removes duplicate rows from the result set (similar in spirit to SQL {@code DISTINCT}).
 * <p>
 * Its {@link #keys() keys} are the columns the user sees, and the verifier checks them the way it checks the keys of
 * {@code LIMIT 1 BY}. It is a {@link SurrogateLogicalPlan} that rewrites to {@code LIMIT 1 BY <keys>} during the optimizer's
 * substitutions phase. The node itself does not need to escape the coordinator, so it is not registered with the
 * {@code NamedWriteableRegistry}.
 */
public class Dedup extends UnaryPlan implements SurrogateLogicalPlan, TelemetryAware, PostAnalysisVerificationAware, DocPreserving {

    private final List<Attribute> keys;
    private List<Attribute> lazyOutput;

    public Dedup(Source source, LogicalPlan child) {
        this(source, child, visibleColumns(source, child));
    }

    public Dedup(Source source, LogicalPlan child, List<Attribute> keys) {
        super(source, child);
        this.keys = keys;
    }

    /**
     * The columns of {@code child} that can tell two rows apart. Synthetic attributes (e.g. union-type conversions pushed into
     * UnionAll branches) are dropped before the final output, {@code _doc} is internal, and an
     * {@link Attribute#isAlwaysNull() always null} column is {@code null} in every row. Every other column is a key,
     * whatever its type: the verifier checks it as it checks a {@code LIMIT BY} key, and reports it at the position of the
     * command, under the name of the column. While {@code child} is unresolved its output is not known yet, so there are none.
     */
    private static List<Attribute> visibleColumns(Source source, LogicalPlan child) {
        if (child.resolved() == false) {
            return List.of();
        }
        List<Attribute> columns = new ArrayList<>();
        for (Attribute childAttr : child.output()) {
            Attribute attr = flagUnsupported(childAttr);
            if (attr.dataType() != DataType.DOC_DATA_TYPE && attr.synthetic() == false && attr.isAlwaysNull() == false) {
                columns.add(attr.withLocation(new Source(source.source(), attr.name(), source.viewName())));
            }
        }
        return columns;
    }

    /**
     * A field with a type ES|QL doesn't support in some indices is unsupported from here on. A cast can read the values of its other
     * types, but not after {@code DEDUP}, which didn't compare them: the values would be those of whichever duplicate row is kept.
     */
    private static Attribute flagUnsupported(Attribute attr) {
        return attr instanceof FieldAttribute fa && fa.field() instanceof TypeConflictedField tcf && tcf.hasUnsupportedType()
            ? fa.flagTypeConflicts()
            : attr;
    }

    @Override
    public List<Attribute> output() {
        if (lazyOutput == null) {
            lazyOutput = child().output().stream().map(Dedup::flagUnsupported).toList();
        }
        return lazyOutput;
    }

    /**
     * The columns DEDUP compares. Rules late in analysis add columns to the child, so they are derived again whenever the
     * child changes.
     */
    public List<Attribute> keys() {
        return keys;
    }

    @Override
    public Dedup replaceChild(LogicalPlan newChild) {
        return new Dedup(source(), newChild);
    }

    @Override
    public boolean expressionsResolved() {
        return Resolvables.resolved(keys);
    }

    @Override
    protected NodeInfo<Dedup> info() {
        return NodeInfo.create(this, Dedup::new, child(), keys);
    }

    @Override
    public String telemetryLabel() {
        return "DEDUP";
    }

    @Override
    public LogicalPlan surrogate() {
        Literal one = new Literal(source(), 1, DataType.INTEGER);
        if (keys.isEmpty()) {
            return new Limit(source(), one, child());
        }
        return new LimitBy(source(), one, child(), List.<Expression>copyOf(keys));
    }

    @Override
    public void postAnalysisVerification(Failures failures) {
        switch (surrogate()) {
            case LimitBy limitBy -> limitBy.postAnalysisVerification(failures);
            case Limit unused -> {
                // No keys: nothing can be rejected.
            }
            default -> throw new IllegalStateException("unexpected DEDUP surrogate");
        }
    }

    @Override
    public int hashCode() {
        return Objects.hash(child(), keys);
    }

    @Override
    public boolean equals(Object obj) {
        if (super.equals(obj) == false) {
            return false;
        }
        return Objects.equals(keys, ((Dedup) obj).keys);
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
