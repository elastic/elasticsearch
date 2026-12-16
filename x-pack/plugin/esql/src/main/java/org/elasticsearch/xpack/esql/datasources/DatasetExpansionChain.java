/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.common.Failure;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.tree.Node;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.plan.logical.CompoundOutputEval;
import org.elasticsearch.xpack.esql.plan.logical.DatasetNestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.ExternalRelation;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.RegexExtract;
import org.elasticsearch.xpack.esql.plan.physical.CompoundOutputEvalExec;
import org.elasticsearch.xpack.esql.plan.physical.DatasetNestedExpandExec;
import org.elasticsearch.xpack.esql.plan.physical.EvalExec;
import org.elasticsearch.xpack.esql.plan.physical.ExternalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.FilterExec;
import org.elasticsearch.xpack.esql.plan.physical.LimitExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.ProjectExec;
import org.elasticsearch.xpack.esql.plan.physical.RegexExtractExec;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.common.Failure.fail;

/**
 * What may sit between a dataset's {@code NESTED_EXPAND} and the dataset for the expansion to be moved into the dataset's
 * scan, so that the scan reads one row per element. The commands between then run on the element rows, so only those that
 * give the same answer there are allowed. The coordinator refuses every other plan with the reason, and the local physical
 * rule that does the move leaves every other plan unchanged; both ask the methods here, so the two cannot disagree.
 */
public final class DatasetExpansionChain {
    /** The rows needed when nothing above the expansion limits them. */
    public static final int ALL_ROWS = Integer.MAX_VALUE;

    /** Returned by {@link #rowsNeededBelow} for a step the expansion cannot move below. */
    public static final int CANNOT_MOVE_BELOW = -1;

    /** What a command between the expansion and the dataset does to the rows the expansion reads. */
    public enum Step {
        /** Passes the column to expand on, possibly under another name. */
        PROJECT,
        /** Decides on each row alone, so it gives the same answer on the element rows. */
        ROW_BY_ROW,
        /** Drops rows, so below it any number of rows can be needed. */
        FILTER,
        /** Keeps the first rows. Each file row gives at least one element row, so it is allowed when it keeps enough. */
        LIMIT,
        /** The dataset: the end of the chain. */
        SOURCE,
        /** Another expansion of a dataset's column. */
        EXPANSION,
        /** Any other command. */
        OTHER
    }

    private DatasetExpansionChain() {}

    public static Step step(LogicalPlan plan) {
        if (plan instanceof Project) {
            return Step.PROJECT;
        }
        if (plan instanceof Eval || plan instanceof RegexExtract || plan instanceof CompoundOutputEval<?>) {
            return Step.ROW_BY_ROW;
        }
        if (plan instanceof Filter) {
            return Step.FILTER;
        }
        if (plan instanceof Limit) {
            return Step.LIMIT;
        }
        if (plan instanceof ExternalRelation) {
            return Step.SOURCE;
        }
        if (plan instanceof DatasetNestedExpand) {
            return Step.EXPANSION;
        }
        return Step.OTHER;
    }

    /** The same classification as {@link #step(LogicalPlan)}, of the physical form of each command. */
    public static Step step(PhysicalPlan plan) {
        if (plan instanceof ProjectExec) {
            return Step.PROJECT;
        }
        if (plan instanceof EvalExec || plan instanceof RegexExtractExec || plan instanceof CompoundOutputEvalExec) {
            return Step.ROW_BY_ROW;
        }
        if (plan instanceof FilterExec) {
            return Step.FILTER;
        }
        if (plan instanceof LimitExec) {
            return Step.LIMIT;
        }
        if (plan instanceof ExternalSourceExec) {
            return Step.SOURCE;
        }
        if (plan instanceof DatasetNestedExpandExec) {
            return Step.EXPANSION;
        }
        return Step.OTHER;
    }

    /**
     * How many rows below {@code step} are enough for the query, or {@link #CANNOT_MOVE_BELOW}.
     *
     * @param needed    how many rows above {@code step} are enough
     * @param limitRows the rows a {@link Step#LIMIT} keeps; not read for another step
     */
    public static int rowsNeededBelow(Step step, int needed, int limitRows) {
        return switch (step) {
            case PROJECT, ROW_BY_ROW -> needed;
            case FILTER -> ALL_ROWS;
            // A smaller limit chooses which rows are expanded.
            case LIMIT -> limitRows >= needed ? needed : CANNOT_MOVE_BELOW;
            case SOURCE, EXPANSION, OTHER -> CANNOT_MOVE_BELOW;
        };
    }

    /**
     * The refusal for a command between the expansion and the dataset, or {@code null}.
     *
     * @param expansion  the expansion, where the failure points
     * @param command    the command
     * @param output     the command's output
     * @param step       what the command is, by {@link #step}
     * @param usesColumn whether the command reads the column to expand
     * @param column     the column to expand, as {@code command} outputs it
     * @param expanded   the columns the expansion adds
     */
    @Nullable
    public static Failure checkCommand(
        Node<?> expansion,
        Node<?> command,
        List<Attribute> output,
        Step step,
        boolean usesColumn,
        Attribute column,
        List<Attribute> expanded
    ) {
        // Below the expansion a column of that name would be the element's field
        for (Attribute attribute : output) {
            if (expanded.stream().anyMatch(e -> e.name().equals(attribute.name()))) {
                return fail(
                    expansion,
                    "[{}] adds a column [{}], so the query cannot use another column of that name before it",
                    expansion.sourceText(),
                    attribute.name()
                );
            }
        }
        // A projection passes the column on, and the next step down follows it
        if (step != Step.PROJECT && usesColumn) {
            return fail(expansion, "[{}] cannot use [{}], which [{}] expands", text(command), column.name(), expansion.sourceText());
        }
        return null;
    }

    /** The refusal for a command the expansion cannot be moved below. */
    public static Failure cannotMoveBelow(Node<?> expansion, Node<?> command, Step step, String otherColumn, String column) {
        if (step == Step.EXPANSION) {
            return fail(expansion, "a query can expand one column of a dataset, not both [{}] and [{}]", otherColumn, column);
        }
        return fail(expansion, "[{}] cannot run before [{}] on a dataset", text(command), expansion.sourceText());
    }

    /**
     * The refusal for expanding {@code field} in this dataset, or {@code null}. The scan finds columns by their names in the
     * file and treats every column named {@code <column>.<path>} there as a field of the element, so no other column may
     * take one of those names, or the column's own.
     *
     * @param expansion  the expansion, where the failure points
     * @param field      the column to expand, under its name in the dataset
     * @param column     the name the query gives the column to expand
     * @param expanded   the columns the expansion adds
     * @param paths      their paths in the element
     * @param schema     every column of the dataset, whether the query reads it or not
     * @param read       the columns the query reads from the dataset, by their names in the dataset
     * @param renames    the dataset's names in the file
     */
    @Nullable
    public static Failure checkSource(
        Node<?> expansion,
        DatasetField field,
        String column,
        List<Attribute> expanded,
        List<String> paths,
        Iterable<String> schema,
        List<Attribute> read,
        Map<String, String> renames
    ) {
        String inFile = PhysicalNames.translate(field.name(), renames);
        for (int i = 0; i < expanded.size(); i++) {
            String nameInFile = inFile + "." + paths.get(i);
            String taken = columnNamed(nameInFile, schema, renames, null);
            if (taken != null) {
                return fail(
                    expansion,
                    "[{}] cannot add the column [{}]: its name in the dataset is [{}], which the column [{}] also uses",
                    expansion.sourceText(),
                    expanded.get(i).name(),
                    nameInFile,
                    taken
                );
            }
        }
        String taken = columnNamed(inFile, schema, renames, field.name());
        if (taken != null) {
            return fail(
                expansion,
                "[{}] cannot expand [{}]: its name in the dataset is [{}], which the column [{}] also uses",
                expansion.sourceText(),
                column,
                inFile,
                taken
            );
        }
        // The reader would take such a column for a field of the element, or refuse it
        DatasetField columnInFile = field.withName(inFile);
        for (Attribute attribute : read) {
            if (attribute.name().equals(field.name()) == false && ExpandedListFields.isBelow(columnInFile, attribute.name(), renames)) {
                return fail(
                    expansion,
                    "[{}] cannot expand [{}] while the query reads the column [{}]: its name in the dataset is [{}], "
                        + "which is below that of the expanded column",
                    expansion.sourceText(),
                    column,
                    attribute.name(),
                    PhysicalNames.translate(attribute.name(), renames)
                );
            }
        }
        return null;
    }

    /**
     * The column to expand under its name in the file, with only the fields a reader is asked for: the values below the
     * element, reached through structs, each the only field of its path. A list, a map or a path that two fields share inside
     * the element keeps its column, which reads null, as at the top level.
     */
    public static DatasetField readableFields(DatasetField columnInFile) {
        DatasetField element = columnInFile.element();
        if (element == null) {
            return columnInFile;
        }
        List<String> paths = new ArrayList<>();
        element.leaves().forEach((path, fields) -> {
            if (fields.size() == 1 && fields.getFirst().kind() == DatasetField.Kind.VALUE) {
                paths.add(DatasetField.ELEMENT_NAME + "." + path);
            }
        });
        return columnInFile.pruneToExisting(paths);
    }

    /** A column other than {@code except} whose name, as it is or in the file, is {@code name}; {@code null} if there is none. */
    @Nullable
    private static String columnNamed(String name, Iterable<String> schema, Map<String, String> renames, @Nullable String except) {
        for (String column : schema) {
            if (column.equals(except) == false && (name.equals(column) || name.equals(PhysicalNames.translate(column, renames)))) {
                return column;
            }
        }
        return null;
    }

    private static String text(Node<?> node) {
        String text = node.sourceText();
        return text == null || text.isEmpty() ? node.nodeName() : text;
    }
}
