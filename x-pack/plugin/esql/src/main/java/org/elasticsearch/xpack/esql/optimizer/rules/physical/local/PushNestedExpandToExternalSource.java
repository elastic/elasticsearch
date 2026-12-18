/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.physical.local;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.datasources.DatasetExpansionChain;
import org.elasticsearch.xpack.esql.datasources.ExpandedColumns;
import org.elasticsearch.xpack.esql.datasources.PhysicalNames;
import org.elasticsearch.xpack.esql.datasources.SyntheticColumns;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.ExpansionRequest;
import org.elasticsearch.xpack.esql.optimizer.LocalPhysicalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.PhysicalOptimizerRules;
import org.elasticsearch.xpack.esql.plan.physical.DatasetNestedExpandExec;
import org.elasticsearch.xpack.esql.plan.physical.EvalExec;
import org.elasticsearch.xpack.esql.plan.physical.ExternalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.ProjectExec;
import org.elasticsearch.xpack.esql.plan.physical.UnaryExec;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Moves a dataset's {@code NESTED_EXPAND} into the dataset's scan. The scan then reads one row per element:
 * <pre>
 * LimitExec[5]                              LimitExec[5]
 * \_DatasetNestedExpandExec[items, [sku]]   \_LimitExec[5]
 *   \_LimitExec[5]                     -&gt;     \_FilterExec[id == 1]
 *     \_FilterExec[id == 1]                       \_ExternalSourceExec[id, items.sku][expand=items]
 *       \_ExternalSourceExec[id, items]
 * </pre>
 * The scan reads only the element fields the reader can read, which are values. An element column that is a list or a map,
 * or a path two fields share, is not a scan column. An eval right above the scan makes it null on every element row.
 * <p>
 * This is a pushdown, like a filter or a limit. It runs after every other rule of the local physical optimizer, so each of
 * those rules sees an ordinary scan below the expansion. {@link DatasetExpansionChain} decides which commands may sit
 * between the two, and the coordinator uses it too, so both accept the same commands. A plan this rule leaves unchanged
 * fails when it is turned into operators.
 * <p>
 * This rule can still decline a plan for a reason it only sees where the scan is built. It declines when:
 * <ul>
 *     <li>a filter given to the reader reads the column to expand or a column below it. The coordinator refuses every query
 *     that leads to one, but the node that reads the dataset optimizes the plan again first;</li>
 *     <li>a filter was given to the reader without its expressions, so its columns cannot be checked;</li>
 *     <li>the scan already expands a column.</li>
 * </ul>
 * The two walks also see different schemas: the coordinator's has the partition columns and the scan's does not. So a name
 * that only a partition column takes is refused on the coordinator alone.
 * <p>
 * Until this rule runs, the expansion is a separate step. A rule that matches a fixed shape over the scan, such as a filter,
 * a limit or an aggregate directly above it, cannot see the scan through the expansion, so it needs no guard. Code that
 * walks down through any unary node to the scan does see it. Two such walks needed a stop at the expansion, in
 * {@code InsertExternalFieldExtraction} and {@code ExternalStatsRequirementExtractor}. A new walk of that kind may need one
 * too.
 */
public class PushNestedExpandToExternalSource extends PhysicalOptimizerRules.ParameterizedOptimizerRule<
    PhysicalPlan,
    LocalPhysicalOptimizerContext> {

    @Override
    protected PhysicalPlan rule(PhysicalPlan plan, LocalPhysicalOptimizerContext ctx) {
        if (plan instanceof UnaryExec parent && parent.child() instanceof DatasetNestedExpandExec expand) {
            PhysicalPlan moved = move(expand, DatasetExpansionChain.rowsNeededAbove(DatasetExpansionChain.step(parent)));
            return moved == expand ? parent : parent.replaceChild(moved);
        }
        return plan instanceof DatasetNestedExpandExec expand ? move(expand, DatasetExpansionChain.rowsNeededAbove(null)) : plan;
    }

    /** Returns the plan with the expansion in the scan, or {@code expand} itself when it cannot move. */
    private static PhysicalPlan move(DatasetNestedExpandExec expand, long needed) {
        if (DatasetExpansionChain.check(
            expand,
            expand.column(),
            expand.expanded(),
            expand.paths(),
            expand.child(),
            needed,
            DatasetExpansionChain::step
        ) != null) {
            return expand;
        }
        PhysicalPlan moved = expandBelow(expand, expand.child(), expand.column());
        if (moved == null) {
            return expand;
        }
        return moved.output().equals(expand.output()) ? moved : new ProjectExec(expand.source(), moved, expand.output());
    }

    /**
     * Rebuilds the chain that {@link DatasetExpansionChain#check} accepted, over the expanding scan. Returns {@code null} when
     * the scan cannot be built: {@link #expandScan} declines the two plans listed on this class. The
     * commands in between are decided by the shared walk; this second pass rebuilds them, which needs each physical node's
     * own constructor.
     *
     * @param column the attribute of {@code plan}'s output that is the column to expand
     */
    @Nullable
    private static PhysicalPlan expandBelow(DatasetNestedExpandExec expand, PhysicalPlan plan, Attribute column) {
        if (plan instanceof ExternalSourceExec scan) {
            return expandScan(expand, scan, column);
        }
        if (plan instanceof ProjectExec project) {
            // The projection passes the column on. Below it, the column has the name that the projection's child gives it
            Attribute below = DatasetExpansionChain.columnBelow(project.projections(), column);
            PhysicalPlan child = expandBelow(expand, project.child(), below);
            if (child == null) {
                return null;
            }
            List<NamedExpression> projections = new ArrayList<>();
            for (NamedExpression projection : project.projections()) {
                if (projection.id().equals(column.id()) == false) {
                    projections.add(projection);
                }
            }
            projections.addAll(expand.expanded());
            return new ProjectExec(project.source(), child, projections);
        }
        UnaryExec unary = (UnaryExec) plan;
        PhysicalPlan child = expandBelow(expand, unary.child(), column);
        return child == null ? null : unary.replaceChild(child);
    }

    /**
     * Returns the scan, reading the element fields the expansion asks for in place of the column to expand. The scan finds
     * columns by their names in the file. So an element column that the query names differently, as after a declared rename,
     * is read under its name in the file. A projection right above the scan gives it the query's name.
     * <p>
     * The reader reads only values from an element. An element column it cannot read, such as {@code items.tags} when
     * {@code tags} is a list, is not a scan column. An eval above the scan makes it null on every element row instead. See
     * {@link ExpansionRequest#readable}.
     */
    @Nullable
    private static PhysicalPlan expandScan(DatasetNestedExpandExec expand, ExternalSourceExec scan, Attribute column) {
        // withExpandedColumns would replace the columns this scan already expands, so leave it alone
        if (scan.expandedColumns().isEmpty() == false) {
            return null;
        }
        Map<String, String> renames = scan.declaredReadSpec().renames();
        DatasetField field = expand.column().field();
        DatasetField inFile = field.withName(PhysicalNames.translate(field.name(), renames));
        // A filter given without its expressions might read the column to expand, and there is no way to tell
        if (scan.pushedFilter() != null && scan.pushedExpressions().isEmpty()) {
            return null;
        }
        // The reader applies pushed filters to file rows, so they cannot read the column to expand or its element fields
        for (Expression pushed : scan.pushedExpressions()) {
            if (pushed.references().contains(column) || ExpandedColumns.referencesBelow(List.of(inFile), pushed, renames)) {
                return null;
            }
        }

        List<Attribute> columns = new ArrayList<>();
        Attribute rowPosition = null;
        for (Attribute attribute : scan.output()) {
            if (SyntheticColumns.isRowPosition(attribute)) {
                rowPosition = attribute;
            } else if (attribute.semanticEquals(column) == false) {
                columns.add(attribute);
            }
        }
        DatasetField readable = ExpansionRequest.readable(inFile);
        Set<String> readableNames = new HashSet<>();
        for (String path : readable.childFields().keySet()) {
            readableNames.add(inFile.name() + "." + path);
        }
        List<NamedExpression> projections = new ArrayList<>(columns);
        List<Alias> nulls = new ArrayList<>();
        boolean renamed = false;
        for (int i = 0; i < expand.expanded().size(); i++) {
            Attribute element = expand.expanded().get(i);
            String nameInFile = inFile.name() + "." + expand.paths().get(i);
            if (readableNames.contains(nameInFile) == false) {
                Literal nullValue = new Literal(expand.source(), null, element.dataType());
                Alias nullColumn = new Alias(expand.source(), element.name(), nullValue, element.id());
                nulls.add(nullColumn);
                projections.add(nullColumn.toAttribute());
            } else if (element.name().equals(nameInFile)) {
                columns.add(element);
                projections.add(element);
            } else {
                Attribute read = element.withName(nameInFile).withId(new NameId());
                columns.add(read);
                projections.add(new Alias(expand.source(), element.name(), read, element.id()));
                renamed = true;
            }
        }
        // The reader emits the row position after every other file column, so it stays last
        if (rowPosition != null) {
            columns.add(rowPosition);
            projections.add(rowPosition);
        }

        List<DatasetField> described = ExpandedColumns.narrowTo(List.of(readable), columns, renames);
        ExternalSourceExec expanding = scan.withAttributes(columns).withExpandedColumns(described);
        if (nulls.isEmpty() == false) {
            return new ProjectExec(expand.source(), new EvalExec(expand.source(), expanding, nulls), projections);
        }
        return renamed ? new ProjectExec(expand.source(), expanding, projections) : expanding;
    }
}
