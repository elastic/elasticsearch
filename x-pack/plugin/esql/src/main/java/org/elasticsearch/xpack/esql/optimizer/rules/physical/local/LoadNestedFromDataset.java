/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.physical.local;

import org.elasticsearch.core.IOUtils;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.ElementRead;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.NestedElements;
import org.elasticsearch.xpack.esql.optimizer.LocalPhysicalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.PhysicalOptimizerRules;
import org.elasticsearch.xpack.esql.plan.physical.BinaryExec;
import org.elasticsearch.xpack.esql.plan.physical.ExternalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.NestedExpandExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.ProjectExec;
import org.elasticsearch.xpack.esql.plan.physical.TopNExec;
import org.elasticsearch.xpack.esql.plan.physical.UnaryExec;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

/**
 * A {@code NESTED_EXPAND} of a dataset column reads the column's elements, which the scan packs into the column's own
 * channel ({@link NestedElements}). This asks the scan below the expand for them: it follows the column down through renames
 * to the {@link ExternalSourceExec} and stamps the scan with an {@link ElementRead} of the expanded fields.
 * <p>
 * Between the scan and the expand the column holds the packed elements, not values, and after the expand it is all null,
 * which reads as "no elements". So any node in between that uses the column other than to pass it on or rename it, a sort
 * in between, which cannot carry the packed block, and a second expand of the same column are refused, as are a format that
 * cannot pack elements and a declared rename of the column, which the element read cannot follow yet.
 */
public final class LoadNestedFromDataset extends PhysicalOptimizerRules.ParameterizedOptimizerRule<
    NestedExpandExec,
    LocalPhysicalOptimizerContext> {

    @Override
    protected PhysicalPlan rule(NestedExpandExec expand, LocalPhysicalOptimizerContext ctx) {
        if (expand.collection() == null) {
            return expand;
        }
        String column = expand.collection().name();
        List<DatasetField> fields = new ArrayList<>(expand.paths().size());
        for (int i = 0; i < expand.paths().size(); i++) {
            Attribute child = expand.expanded().get(i);
            if (readable(child) == false) {
                throw new VerificationException(
                    "NESTED_EXPAND cannot read field [{}] of [{}] as [{}]",
                    expand.paths().get(i),
                    column,
                    child.dataType().typeName()
                );
            }
            fields.add(DatasetField.value(expand.paths().get(i), child.dataType(), true));
        }
        // One order whatever the order of the children, so equal requests are equal; the planner finds each child's slot by name.
        fields.sort(Comparator.comparing(DatasetField::name));
        return expand.replaceChild(stamp(expand.child(), expand.collection(), column, fields, ctx));
    }

    /** Whether the element block can carry a field of this type: one value per position of a type unpacking copies. */
    private static boolean readable(Attribute child) {
        try {
            return NestedElements.SUPPORTED_TYPES.contains(PlannerUtils.toElementType(child.dataType()));
        } catch (RuntimeException e) {
            // toElementType refuses types the compute engine has no block for.
            return false;
        }
    }

    private static PhysicalPlan stamp(
        PhysicalPlan node,
        Attribute tracked,
        String column,
        List<DatasetField> fields,
        LocalPhysicalOptimizerContext ctx
    ) {
        if (node instanceof ExternalSourceExec scan) {
            return stampScan(scan, tracked, column, fields, ctx);
        }
        if (node instanceof ProjectExec project) {
            Attribute below = renamed(project, tracked, column);
            return project.replaceChild(stamp(project.child(), below, column, fields, ctx));
        }
        if (node instanceof NestedExpandExec other && other.collection() != null && other.collection().id().equals(tracked.id())) {
            throw new VerificationException("NESTED_EXPAND cannot expand [{}] twice", column);
        }
        if (node instanceof TopNExec) {
            throw refusal(node, column);
        }
        if (node.references().contains(tracked)) {
            throw refusal(node, column);
        }
        if (node instanceof UnaryExec unary) {
            return unary.replaceChild(stamp(unary.child(), tracked, column, fields, ctx));
        }
        if (node instanceof BinaryExec binary && binary.left().outputSet().contains(tracked)) {
            return binary.replaceChildren(List.of(stamp(binary.left(), tracked, column, fields, ctx), binary.right()));
        }
        throw new IllegalStateException("NESTED_EXPAND of [" + column + "] found no dataset scan for it below [" + node.nodeName() + "]");
    }

    /**
     * The attribute below {@code project} that becomes {@code tracked}. The projection may pass the column on or rename it,
     * once: a second projection of it would carry the packed elements past the expand.
     */
    private static Attribute renamed(ProjectExec project, Attribute tracked, String column) {
        Attribute below = null;
        for (NamedExpression projection : project.projections()) {
            if (projection.toAttribute().id().equals(tracked.id())) {
                below = projection instanceof Alias alias ? alias.child() instanceof Attribute a ? a : null : (Attribute) projection;
                if (below == null) {
                    throw refusal(project, column);
                }
            }
        }
        if (below == null) {
            throw new IllegalStateException("NESTED_EXPAND of [" + column + "] found no column for it in [" + project.nodeName() + "]");
        }
        int uses = 0;
        for (NamedExpression projection : project.projections()) {
            if (projection.references().contains(below)) {
                uses++;
            }
        }
        if (uses > 1) {
            throw refusal(project, column);
        }
        return below;
    }

    private static ExternalSourceExec stampScan(
        ExternalSourceExec scan,
        Attribute tracked,
        String column,
        List<DatasetField> fields,
        LocalPhysicalOptimizerContext ctx
    ) {
        if (scan.outputSet().contains(tracked) == false) {
            throw new IllegalStateException("NESTED_EXPAND of [" + column + "] found no column for it in [" + scan.nodeName() + "]");
        }
        for (Expression pushed : scan.pushedExpressions()) {
            if (pushed.references().contains(tracked)) {
                throw new VerificationException(
                    "a filter pushed to [{}] cannot use [{}], which NESTED_EXPAND reads",
                    scan.nodeName(),
                    column
                );
            }
        }
        String scanColumn = tracked.name();
        if (scan.declaredReadSpec().renames().containsKey(scanColumn)) {
            throw new VerificationException("NESTED_EXPAND cannot yet read [{}], which the dataset maps to another column", column);
        }
        for (ElementRead read : scan.elementReads()) {
            if (read.column().equals(scanColumn)) {
                throw new VerificationException("NESTED_EXPAND cannot expand [{}] twice", column);
            }
        }
        ElementRead read = new ElementRead(scanColumn, fields);
        checkFormat(scan, read, column, ctx);
        List<ElementRead> reads = new ArrayList<>(scan.elementReads());
        reads.add(read);
        return scan.withElementReads(reads);
    }

    /**
     * Asks the scan's format reader for the read, as the operator factory will, so a format that cannot pack elements is
     * refused here rather than when the query runs. Without a reader registry the factory's own refusal is the only check.
     */
    private static void checkFormat(ExternalSourceExec scan, ElementRead read, String column, LocalPhysicalOptimizerContext ctx) {
        if (ctx == null || ctx.external() == null || ctx.external().formatReaderRegistry() == null) {
            return;
        }
        FormatReader reader = InsertExternalFieldExtraction.resolveReader(scan.sourceType(), ctx.external());
        boolean answers = false;
        if (reader != null) {
            try {
                FormatReader configured = reader.withElementReads(List.of(read));
                if (configured != reader) {
                    IOUtils.closeWhileHandlingException(configured);
                }
                answers = true;
            } catch (UnsupportedOperationException e) {
                // The default FormatReader#withElementReads refuses: this format cannot pack elements.
            }
        }
        if (answers == false) {
            throw new VerificationException("NESTED_EXPAND cannot read the elements of [{}] from format [{}]", column, scan.sourceType());
        }
    }

    private static VerificationException refusal(PhysicalPlan node, String column) {
        return new VerificationException("[{}] cannot use [{}], which NESTED_EXPAND reads", node.nodeName(), column);
    }

    /**
     * The element read stamped on the scan below {@code expand}. Throws when there is none: the scan would put nulls in the
     * column, which read as rows without elements.
     */
    public static ElementRead stampedRead(NestedExpandExec expand) {
        String column = expand.collection().name();
        Attribute tracked = expand.collection();
        PhysicalPlan node = expand.child();
        while (true) {
            if (node instanceof ExternalSourceExec scan) {
                ElementRead read = readOf(scan, tracked.name());
                if (read != null) {
                    return read;
                }
                break;
            }
            if (node instanceof ProjectExec project) {
                tracked = renamed(project, tracked, column);
                node = project.child();
            } else if (node instanceof UnaryExec unary) {
                node = unary.child();
            } else if (node instanceof BinaryExec binary) {
                node = binary.left();
            } else {
                break;
            }
        }
        throw new IllegalStateException("NESTED_EXPAND of [" + column + "] found no element read on the scan below it");
    }

    @Nullable
    private static ElementRead readOf(ExternalSourceExec scan, String scanColumn) {
        for (ElementRead read : scan.elementReads()) {
            if (read.column().equals(scanColumn)) {
                return read;
            }
        }
        return null;
    }
}
