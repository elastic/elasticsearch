/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.physical.local;

import org.elasticsearch.common.Strings;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.tree.Node;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.ElementRead;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.NestedElements;
import org.elasticsearch.xpack.esql.optimizer.LocalPhysicalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.PhysicalOptimizerRules;
import org.elasticsearch.xpack.esql.plan.physical.BinaryExec;
import org.elasticsearch.xpack.esql.plan.physical.CompoundOutputEvalExec;
import org.elasticsearch.xpack.esql.plan.physical.EnrichExec;
import org.elasticsearch.xpack.esql.plan.physical.EvalExec;
import org.elasticsearch.xpack.esql.plan.physical.ExternalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.FilterExec;
import org.elasticsearch.xpack.esql.plan.physical.LimitByExec;
import org.elasticsearch.xpack.esql.plan.physical.LimitExec;
import org.elasticsearch.xpack.esql.plan.physical.LookupJoinExec;
import org.elasticsearch.xpack.esql.plan.physical.MvExpandExec;
import org.elasticsearch.xpack.esql.plan.physical.NestedExpandExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.ProjectExec;
import org.elasticsearch.xpack.esql.plan.physical.RegexExtractExec;
import org.elasticsearch.xpack.esql.plan.physical.SampleExec;
import org.elasticsearch.xpack.esql.plan.physical.UnaryExec;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;

import java.util.ArrayList;
import java.util.List;

/**
 * A {@code NESTED_EXPAND} of a dataset column reads the column's elements, which the scan packs into the column's own
 * channel ({@link NestedElements}). This asks the scan below the expand for them: it follows the column down through renames
 * to the {@link ExternalSourceExec} and stamps the scan with an {@link ElementRead} of the expanded fields.
 * <p>
 * Between the scan and the expand the column holds the packed elements, not values, and after the expand it is all null,
 * which reads as "no elements". So any node in between that uses the column other than to pass it on or rename it, a node
 * in between whose operator is not known to carry the packed block ({@link #carriesPackedBlock}), a node in between that
 * defines the column, whose value no scan reads, and a second expand of the same column are refused, as are a format that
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
        List<String> requested = requestedFields(expand);
        List<DatasetField> fields = new ArrayList<>(requested.size());
        for (int i = 0; i < expand.paths().size(); i++) {
            String path = expand.paths().get(i);
            Attribute child = expand.expanded().get(i);
            if (readable(child) == false) {
                throw new VerificationException(
                    "NESTED_EXPAND cannot read field [{}] of [{}] as [{}]",
                    path,
                    column,
                    child.dataType().typeName()
                );
            }
            int slot = requested.indexOf(path);
            if (slot == fields.size()) {
                fields.add(DatasetField.value(path, child.dataType(), true));
            } else if (fields.get(slot).dataType() != child.dataType()) {
                throw new VerificationException(
                    "NESTED_EXPAND cannot read field [{}] of [{}] as both [{}] and [{}]",
                    path,
                    column,
                    fields.get(slot).dataType().typeName(),
                    child.dataType().typeName()
                );
            }
        }
        return expand.replaceChild(
            walk(expand.child(), expand.collection(), column, (scan, tracked) -> stampScan(scan, tracked, column, fields, ctx))
        );
    }

    /**
     * The fields the scan is asked for: the expand's paths, each once, in the order they first appear. A child's channel in
     * the element block is the position of its path here, so two children of one path read the same field.
     */
    public static List<String> requestedFields(NestedExpandExec expand) {
        return expand.paths().stream().distinct().toList();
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

    /** What the walk does with the scan it reaches, given the scan's attribute for the expanded column. */
    @FunctionalInterface
    private interface AtScan {
        ExternalSourceExec apply(ExternalSourceExec scan, Attribute tracked);
    }

    /**
     * Follows {@code tracked} from {@code node} down to the dataset scan that reads it and rebuilds the plan with the scan
     * {@code atScan} returns. Refuses any node on the way that uses the column, defines it, or does not carry the packed block.
     */
    private static PhysicalPlan walk(PhysicalPlan node, Attribute tracked, String column, AtScan atScan) {
        if (node instanceof ExternalSourceExec scan) {
            if (scan.outputSet().contains(tracked) == false) {
                throw new IllegalStateException("NESTED_EXPAND of [" + column + "] found no column for it in [" + scan.nodeName() + "]");
            }
            return atScan.apply(scan, tracked);
        }
        if (node instanceof ProjectExec project) {
            Attribute below = renamed(project, tracked, column);
            return project.replaceChild(walk(project.child(), below, column, atScan));
        }
        if (node instanceof NestedExpandExec other && other.collection() != null && other.collection().id().equals(tracked.id())) {
            throw new VerificationException("NESTED_EXPAND cannot expand [{}] twice", column);
        }
        if (node.references().contains(tracked)) {
            throw refusal(node, column);
        }
        if (node instanceof UnaryExec unary) {
            if (unary.child().outputSet().contains(tracked) == false) {
                throw definedBy(node, column);
            }
            if (carriesPackedBlock(node) == false) {
                throw between(node, column);
            }
            return unary.replaceChild(walk(unary.child(), tracked, column, atScan));
        }
        if (node instanceof BinaryExec binary) {
            if (binary.left().outputSet().contains(tracked) == false) {
                throw definedBy(node, column);
            }
            if (carriesPackedBlock(node) == false) {
                throw between(node, column);
            }
            return binary.replaceChildren(List.of(walk(binary.left(), tracked, column, atScan), binary.right()));
        }
        throw new IllegalStateException("NESTED_EXPAND of [" + column + "] found no dataset scan for it below [" + node.nodeName() + "]");
    }

    /**
     * Whether the operator planned for {@code node} passes on a column it does not use as the same block: filtered, sliced,
     * or with blocks appended. Any other operator may read or copy every column by its planned type, which the packed block
     * is not.
     */
    private static boolean carriesPackedBlock(PhysicalPlan node) {
        return node instanceof FilterExec
            || node instanceof LimitExec
            || node instanceof SampleExec
            || node instanceof EvalExec
            || node instanceof RegexExtractExec
            || node instanceof CompoundOutputEvalExec
            || node instanceof EnrichExec
            || node instanceof MvExpandExec
            || node instanceof LimitByExec
            || node instanceof LookupJoinExec
            || (node instanceof NestedExpandExec expand && expand.collection() != null);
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
        for (Expression pushed : scan.pushedExpressions()) {
            if (pushed.references().contains(tracked)) {
                throw refusal(pushed, column);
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

    /** Refuses a node that uses the column, named by its query text: a command, or a filter pushed into the scan. */
    private static VerificationException refusal(Node<?> node, String column) {
        if (Strings.isEmpty(node.sourceText())) {
            return new VerificationException("a command before NESTED_EXPAND cannot use [{}], which NESTED_EXPAND reads", column);
        }
        return new VerificationException("[{}] cannot use [{}], which NESTED_EXPAND reads", node.sourceText(), column);
    }

    /** Refuses a node that does not use the column but whose operator is not known to carry its packed elements. */
    private static VerificationException between(Node<?> node, String column) {
        if (Strings.isEmpty(node.sourceText())) {
            return new VerificationException("a command cannot run between reading [{}] and expanding it with NESTED_EXPAND", column);
        }
        return new VerificationException(
            "[{}] cannot run between reading [{}] and expanding it with NESTED_EXPAND",
            node.sourceText(),
            column
        );
    }

    /** Refuses a node that produces the column, whose elements then come from no dataset scan. */
    private static VerificationException definedBy(Node<?> node, String column) {
        if (Strings.isEmpty(node.sourceText())) {
            return new VerificationException(
                "a command before NESTED_EXPAND defines [{}], so NESTED_EXPAND cannot read its elements",
                column
            );
        }
        return new VerificationException("[{}] defines [{}], so NESTED_EXPAND cannot read its elements", node.sourceText(), column);
    }

    /**
     * The element read stamped on the scan below {@code expand}, found by the walk that stamped it. Throws when there is none,
     * or when its fields are not this expand's {@link #requestedFields}: the scan would put nulls in the column, which read
     * as rows without elements, or the children would read the wrong fields.
     */
    public static ElementRead stampedRead(NestedExpandExec expand) {
        String column = expand.collection().name();
        ElementRead[] found = new ElementRead[1];
        walk(expand.child(), expand.collection(), column, (scan, tracked) -> {
            found[0] = readOf(scan, tracked.name());
            return scan;
        });
        if (found[0] == null) {
            throw new IllegalStateException("NESTED_EXPAND of [" + column + "] found no element read on the scan below it");
        }
        List<String> fields = found[0].fields().stream().map(DatasetField::name).toList();
        if (fields.equals(requestedFields(expand)) == false) {
            throw new IllegalStateException(
                "NESTED_EXPAND of [" + column + "] reads " + requestedFields(expand) + " but the scan below it reads " + fields
            );
        }
        return found[0];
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
