/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical;

import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.common.Failure;
import org.elasticsearch.xpack.esql.common.Failures;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.core.expression.DatasetNestedAttribute;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.datasources.DatasetExpansionChain;

import java.util.List;
import java.util.Objects;

import static org.elasticsearch.xpack.esql.common.Failure.fail;

/**
 * {@code NESTED_EXPAND} of a dataset's list of structs, whose objects are the elements of a list in the parent row. It reads
 * that list's column and replaces it. Only a scan that expands the column reads the elements, so the expansion has to move
 * into the dataset's scan. For now the coordinator refuses every dataset expansion left in the optimized plan:
 * {@link #checkCanMoveIntoScan} adds a failure for each one, saying why it could not move into the scan when there is a
 * reason, and that it is not supported yet otherwise. An expansion the optimizer removes, as over {@code WHERE false} or
 * under {@code LIMIT 0}, is not refused, and the query returns no rows.
 */
public final class DatasetNestedExpand extends AbstractNestedExpand {
    private final DatasetNestedAttribute column;

    public DatasetNestedExpand(
        Source source,
        LogicalPlan child,
        DatasetNestedAttribute column,
        List<Attribute> expanded,
        List<String> paths
    ) {
        super(source, child, expanded, paths);
        this.column = column;
    }

    /** The column to expand, a list of structs whose elements become the rows. */
    public DatasetNestedAttribute column() {
        return column;
    }

    /** Only the dataset's scan reads the elements, so the expansion stays with the scan. */
    @Override
    public String mustRunWhere() {
        return "where the dataset is read";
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

    /**
     * Refuses every expansion of a dataset's column in {@code plan}, the optimized plan. When something in the plan keeps an
     * expansion from moving into the dataset's scan, the failure says why. Otherwise it says that dataset expansion is not
     * supported yet.
     * <p>
     * The rows the query needs come from a limit just above each expansion, so this checks the whole plan, not one node. It
     * runs only on the coordinator: a data node's plan is the coordinator's plan, optimized again.
     */
    public static void checkCanMoveIntoScan(LogicalPlan plan, Failures failures) {
        if (plan instanceof DatasetNestedExpand expand) {
            check(expand, DatasetExpansionChain.rowsNeededAbove(null), failures);
        }
        plan.forEachDown(parent -> {
            for (LogicalPlan child : parent.children()) {
                if (child instanceof DatasetNestedExpand expand) {
                    check(expand, DatasetExpansionChain.rowsNeededAbove(DatasetExpansionChain.step(parent)), failures);
                }
            }
        });
    }

    private static void check(DatasetNestedExpand expand, long needed, Failures failures) {
        Failure failure = whyNot(expand, needed);
        failures.add(
            failure != null ? failure : fail(expand, "NESTED_EXPAND is not supported on a dataset yet: [{}]", expand.sourceText())
        );
    }

    @Nullable
    private static Failure whyNot(DatasetNestedExpand expand, long needed) {
        // No dataset is left below, as after LIMIT 0, so there is no move to check
        if (expand.child().anyMatch(ExternalRelation.class::isInstance) == false) {
            return null;
        }
        return DatasetExpansionChain.check(
            expand,
            expand.column(),
            expand.expanded(),
            expand.paths(),
            expand.child(),
            needed,
            DatasetExpansionChain::step
        );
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
