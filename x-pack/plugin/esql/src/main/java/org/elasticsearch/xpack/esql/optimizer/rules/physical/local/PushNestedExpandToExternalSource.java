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
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.datasources.DatasetExpansionChain;
import org.elasticsearch.xpack.esql.datasources.DatasetExpansionChain.Step;
import org.elasticsearch.xpack.esql.datasources.ExpandedListFields;
import org.elasticsearch.xpack.esql.datasources.PhysicalNames;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.ExpansionRequest;
import org.elasticsearch.xpack.esql.optimizer.LocalPhysicalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.PhysicalOptimizerRules;
import org.elasticsearch.xpack.esql.plan.physical.DatasetNestedExpandExec;
import org.elasticsearch.xpack.esql.plan.physical.ExternalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.LimitExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.ProjectExec;
import org.elasticsearch.xpack.esql.plan.physical.UnaryExec;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Moves a dataset's {@code NESTED_EXPAND} into the dataset's scan, which then reads one row per element:
 * <pre>
 * LimitExec[5]                              LimitExec[5]
 * \_DatasetNestedExpandExec[items, [sku]]   \_LimitExec[5]
 *   \_LimitExec[5]                     -&gt;     \_FilterExec[id == 1]
 *     \_FilterExec[id == 1]                       \_ExternalSourceExec[id, items.sku][expand=items]
 *       \_ExternalSourceExec[id, items]
 * </pre>
 * It is a pushdown, like a filter or a limit, and runs after every other rule of the local physical optimizer, so that each
 * of them sees an ordinary scan below the expansion. The commands between then run on the element rows; which commands may
 * be there is {@link DatasetExpansionChain}'s, which the coordinator asks too, so a plan this leaves unchanged never gets
 * here. A plan it leaves unchanged fails where it is turned into operators.
 */
public class PushNestedExpandToExternalSource extends PhysicalOptimizerRules.ParameterizedOptimizerRule<
    PhysicalPlan,
    LocalPhysicalOptimizerContext> {

    @Override
    protected PhysicalPlan rule(PhysicalPlan plan, LocalPhysicalOptimizerContext ctx) {
        if (plan instanceof LimitExec limit && limit.child() instanceof DatasetNestedExpandExec expand) {
            PhysicalPlan moved = move(expand, rows(limit, ctx.foldCtx()), ctx.foldCtx());
            return moved == expand ? limit : limit.replaceChild(moved);
        }
        return plan instanceof DatasetNestedExpandExec expand ? move(expand, DatasetExpansionChain.ALL_ROWS, ctx.foldCtx()) : plan;
    }

    /** The plan with the expansion in the scan, or {@code expand} itself when it cannot be moved. */
    private static PhysicalPlan move(DatasetNestedExpandExec expand, int needed, FoldContext foldCtx) {
        PhysicalPlan moved = expandBelow(expand, expand.child(), expand.column(), needed, foldCtx);
        if (moved == null) {
            return expand;
        }
        return moved.output().equals(expand.output()) ? moved : new ProjectExec(expand.source(), moved, expand.output());
    }

    /**
     * Rebuilds {@code plan} over the expanding scan, or returns {@code null} when it cannot be.
     *
     * @param column the attribute of {@code plan}'s output that is the column to expand
     * @param needed how many of {@code plan}'s rows are enough for the query, whichever they are
     */
    @Nullable
    private static PhysicalPlan expandBelow(
        DatasetNestedExpandExec expand,
        PhysicalPlan plan,
        Attribute column,
        int needed,
        FoldContext foldCtx
    ) {
        Step step = DatasetExpansionChain.step(plan);
        boolean usesColumn = plan instanceof UnaryExec && plan.references().contains(column);
        if (DatasetExpansionChain.checkCommand(expand, plan, plan.output(), step, usesColumn, column, expand.expanded()) != null) {
            return null;
        }
        if (step == Step.SOURCE) {
            return expandScan(expand, (ExternalSourceExec) plan, column);
        }
        int neededBelow = DatasetExpansionChain.rowsNeededBelow(step, needed, plan instanceof LimitExec limit ? rows(limit, foldCtx) : 0);
        if (neededBelow == DatasetExpansionChain.CANNOT_MOVE_BELOW) {
            return null;
        }
        if (plan instanceof ProjectExec project) {
            return expandBelowProject(expand, project, column, neededBelow, foldCtx);
        }
        UnaryExec unary = (UnaryExec) plan;
        PhysicalPlan child = expandBelow(expand, unary.child(), column, neededBelow, foldCtx);
        return child == null ? null : unary.replaceChild(child);
    }

    /** A projection passes the column to expand on, once; below it the column has the name the projection's child gives it. */
    @Nullable
    private static PhysicalPlan expandBelowProject(
        DatasetNestedExpandExec expand,
        ProjectExec project,
        Attribute column,
        int needed,
        FoldContext foldCtx
    ) {
        Attribute below = null;
        List<NamedExpression> projections = new ArrayList<>();
        for (NamedExpression projection : project.projections()) {
            if (projection.id().equals(column.id())) {
                below = (Attribute) Alias.unwrap(projection);
            } else {
                projections.add(projection);
            }
        }
        PhysicalPlan child = below == null ? null : expandBelow(expand, project.child(), below, needed, foldCtx);
        if (child == null) {
            return null;
        }
        projections.addAll(expand.expanded());
        return new ProjectExec(project.source(), child, projections);
    }

    /**
     * The scan, reading the element fields the expansion asks for in place of the column to expand. The scan finds columns
     * by their names in the file, so an element column the query names otherwise is read under that name and given the
     * query's name by a projection right above the scan.
     */
    @Nullable
    private static PhysicalPlan expandScan(DatasetNestedExpandExec expand, ExternalSourceExec scan, Attribute column) {
        Map<String, String> renames = scan.declaredReadSpec().renames();
        DatasetField field = expand.field();
        Iterable<String> schema = scan.unifiedSchema() != null
            ? scan.unifiedSchema().names()
            : scan.output().stream().map(Attribute::name).toList();
        if (DatasetExpansionChain.checkSource(
            expand,
            field,
            column.name(),
            expand.expanded(),
            expand.paths(),
            schema,
            scan.output(),
            renames
        ) != null) {
            return null;
        }
        DatasetField inFile = field.withName(PhysicalNames.translate(field.name(), renames));
        // No plan the coordinator accepts gives the scan these here, and its constructor refuses each with a column to expand
        if (scan.expandedList() != null || scan.matchInitialPage() != null || scan.pushedTopN() != null) {
            return null;
        }
        // The reader filters file rows on the other columns only
        for (Expression pushed : scan.pushedExpressions()) {
            if (pushed.references().contains(column) || ExpandedListFields.referencesBelow(inFile, pushed, renames)) {
                return null;
            }
        }

        List<Attribute> columns = new ArrayList<>();
        for (Attribute attribute : scan.output()) {
            if (attribute.semanticEquals(column) == false) {
                columns.add(attribute);
            }
        }
        List<NamedExpression> projections = new ArrayList<>(columns);
        boolean renamed = false;
        for (int i = 0; i < expand.expanded().size(); i++) {
            Attribute element = expand.expanded().get(i);
            String nameInFile = inFile.name() + "." + expand.paths().get(i);
            if (element.name().equals(nameInFile)) {
                columns.add(element);
                projections.add(element);
            } else {
                Attribute read = element.withName(nameInFile).withId(new NameId());
                columns.add(read);
                projections.add(new Alias(expand.source(), element.name(), read, element.id()));
                renamed = true;
            }
        }

        DatasetField readable = DatasetExpansionChain.readableFields(inFile);
        DatasetField described = ExpandedListFields.narrowTo(readable, columns, renames);
        if (readable.element() == null || readsEveryRequestedField(expand, readable, described) == false) {
            return null;
        }
        try {
            ExpansionRequest.of(described);
        } catch (IllegalArgumentException e) {
            return null;
        }
        ExternalSourceExec expanding = scan.withAttributes(columns).withExpandedList(described);
        return renamed ? new ProjectExec(expand.source(), expanding, projections) : expanding;
    }

    /** Whether every element field with values that the expansion asks for is among those the scan will read. */
    private static boolean readsEveryRequestedField(DatasetNestedExpandExec expand, DatasetField readable, DatasetField described) {
        var canRead = readable.element().leaves();
        var willRead = described.element().leaves();
        for (String path : expand.paths()) {
            if (canRead.containsKey(path) && willRead.containsKey(path) == false) {
                return false;
            }
        }
        return true;
    }

    private static int rows(LimitExec limit, FoldContext foldCtx) {
        return (int) limit.limit().fold(foldCtx);
    }
}
