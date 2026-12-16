/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical;

import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.xpack.esql.common.Failure;
import org.elasticsearch.xpack.esql.common.Failures;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.core.expression.DatasetFieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.datasources.DatasetExpansionChain;
import org.elasticsearch.xpack.esql.datasources.DatasetExpansionChain.Step;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;

import java.util.List;
import java.util.Objects;

import static org.elasticsearch.xpack.esql.common.Failure.fail;

/**
 * {@code NESTED_EXPAND} of a dataset's list of structs, whose objects are the elements of a list in the parent row. It reads
 * that list's column and replaces it. It stays a step of the plan until the last rule of the local physical optimizer moves
 * it into the dataset's scan; {@link #checkCanMoveIntoScan} refuses on the coordinator the plans where that rule could not.
 */
public final class DatasetNestedExpand extends AbstractNestedExpand {
    private final DatasetFieldAttribute column;

    public DatasetNestedExpand(
        Source source,
        LogicalPlan child,
        DatasetFieldAttribute column,
        List<Attribute> expanded,
        List<String> paths
    ) {
        super(source, child, expanded, paths);
        this.column = column;
    }

    /** The list whose elements become the rows. */
    public DatasetFieldAttribute column() {
        return column;
    }

    @Override
    public DatasetNestedExpand with(List<Attribute> newExpanded, List<String> newPaths) {
        return new DatasetNestedExpand(source(), child(), column, newExpanded, newPaths);
    }

    @Override
    public DatasetNestedExpand replaceChild(LogicalPlan newChild) {
        return new DatasetNestedExpand(source(), newChild, column, expanded, paths);
    }

    @Override
    protected NodeInfo<DatasetNestedExpand> info() {
        return NodeInfo.create(this, DatasetNestedExpand::new, child(), column, expanded, paths);
    }

    @Override
    public boolean expressionsResolved() {
        return column.resolved();
    }

    @Override
    protected AttributeSet computeReferences() {
        return column.references();
    }

    @Override
    protected boolean replaces(Attribute attribute) {
        return attribute.semanticEquals(column);
    }

    /** The dataset's scan reads the elements, wherever the dataset is read. */
    @Override
    public String mustRunWhere() {
        return "where the dataset is read";
    }

    /**
     * Refuses each expansion of a dataset's column in {@code plan} that could not be moved into the dataset's scan, with the
     * reason, and every other one because no reader expands a column yet. The rows the query needs come from a limit just
     * above the expansion, so this checks the whole plan, and only on the coordinator: a data node's plan is the
     * coordinator's, optimized again.
     */
    public static void checkCanMoveIntoScan(LogicalPlan plan, Failures failures) {
        if (plan instanceof DatasetNestedExpand expand) {
            check(expand, DatasetExpansionChain.ALL_ROWS, failures);
        }
        plan.forEachDown(parent -> {
            for (LogicalPlan child : parent.children()) {
                if (child instanceof DatasetNestedExpand expand) {
                    check(expand, parent instanceof Limit limit ? rows(limit) : DatasetExpansionChain.ALL_ROWS, failures);
                }
            }
        });
    }

    private static void check(DatasetNestedExpand expand, int needed, Failures failures) {
        Failure failure = whyNot(expand, needed);
        failures.add(
            failure != null ? failure : fail(expand, "NESTED_EXPAND is not supported on a dataset yet: [{}]", expand.sourceText())
        );
    }

    /** Walks down from the expansion to the dataset as the rule that moves it does; each expansion has its own chain. */
    private static Failure whyNot(DatasetNestedExpand expand, int needed) {
        // The dataset's names come first: they decide whatever the commands between are
        LogicalPlan leaf = expand.child();
        while (leaf.children().isEmpty() == false) {
            leaf = leaf.children().getFirst();
        }
        // Nothing to read, as after LIMIT 0, which the optimizer leaves below the expansion
        if (leaf instanceof ExternalRelation == false) {
            return null;
        }
        ExternalRelation relation = (ExternalRelation) leaf;
        Failure failure = DatasetExpansionChain.checkSource(
            expand,
            expand.column().field(),
            expand.column().name(),
            expand.expanded(),
            expand.paths(),
            relation.metadata().schema().stream().map(DatasetField::name).toList(),
            relation.output(),
            relation.declaredReadSpec().renames()
        );
        if (failure != null) {
            return failure;
        }
        Attribute column = expand.column();
        LogicalPlan plan = expand.child();
        while (true) {
            Step step = DatasetExpansionChain.step(plan);
            boolean usesColumn = plan instanceof UnaryPlan && plan.references().contains(column);
            failure = DatasetExpansionChain.checkCommand(expand, plan, plan.output(), step, usesColumn, column, expand.expanded());
            if (failure != null || step == Step.SOURCE) {
                return failure;
            }
            needed = DatasetExpansionChain.rowsNeededBelow(step, needed, plan instanceof Limit limit ? rows(limit) : 0);
            if (needed == DatasetExpansionChain.CANNOT_MOVE_BELOW) {
                String other = plan instanceof DatasetNestedExpand e ? e.column().name() : null;
                return DatasetExpansionChain.cannotMoveBelow(expand, plan, step, other, column.name());
            }
            if (plan instanceof Project project) {
                column = below(project, column);
            }
            plan = ((UnaryPlan) plan).child();
        }
    }

    /** The column a projection outputs as {@code column}, by the name its child has for it. */
    private static Attribute below(Project project, Attribute column) {
        for (NamedExpression projection : project.projections()) {
            if (projection.id().equals(column.id())) {
                return (Attribute) Alias.unwrap(projection);
            }
        }
        throw new IllegalStateException("[" + project + "] does not output [" + column + "]");
    }

    private static int rows(Limit limit) {
        return (int) limit.limit().fold(FoldContext.small());
    }

    /** It is refused on the coordinator, before a plan is sent. */
    @Override
    public void writeTo(StreamOutput out) {
        throw new UnsupportedOperationException("not serialized");
    }

    @Override
    public String getWriteableName() {
        throw new UnsupportedOperationException("not serialized");
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), column);
    }

    @Override
    public boolean equals(Object obj) {
        return super.equals(obj) && column.equals(((DatasetNestedExpand) obj).column);
    }
}
