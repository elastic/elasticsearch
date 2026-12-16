/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.common.Failure;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.DatasetFieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.tree.Node;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.plan.QueryPlan;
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

import java.util.List;
import java.util.Map;
import java.util.OptionalInt;
import java.util.function.Function;

import static org.elasticsearch.xpack.esql.common.Failure.fail;

/**
 * What may sit between a dataset's {@code NESTED_EXPAND} and the dataset for the expansion to be moved into the dataset's
 * scan, so that the scan reads one row per element. The commands between then run on the element rows, so only those that
 * give the same answer there are allowed.
 * <p>
 * The coordinator ({@link DatasetNestedExpand#checkCanMoveIntoScan}) and the local physical rule that does the move
 * ({@code PushNestedExpandToExternalSource}) walk their own tree with {@link #check}, so the commands accepted are one list.
 * The rule then declines a few plans for reasons only known where the scan is built, and the query fails loudly when that
 * node is turned into operators:
 * <ul>
 *     <li>a filter given to the reader reads the column to expand, or a column below it: the coordinator refuses every
 *     query that leads to one, but the node that reads the dataset optimizes the plan again first;</li>
 *     <li>{@code ExpansionRequest.of} refuses the description the scan would hold;</li>
 *     <li>the scan's schema leaves out partition columns, which the coordinator's check sees, so a name only a partition
 *     column takes is refused on the coordinator alone.</li>
 * </ul>
 */
public final class DatasetExpansionChain {
    /** The rows needed when nothing above the expansion limits them. */
    public static final int ALL_ROWS = Integer.MAX_VALUE;

    /** What a command between the expansion and the dataset does to the rows the expansion reads. */
    public sealed interface Step {
        /** Passes the column to expand on, possibly under another name. */
        record PassesColumn(List<? extends NamedExpression> projections) implements Step {}

        /** Decides on each row alone, so it gives the same answer on the element rows. */
        record EachRow() implements Step {}

        /** Drops rows, so below it any number of rows can be needed. */
        record DropsRows() implements Step {}

        /**
         * Keeps the first {@code rows} rows. It is allowed when it keeps no fewer than the rows needed above it: without a
         * sort it may keep any rows, so the expanded rows of those it keeps are as good an answer as any. Under
         * {@code skip_row} a file row can give no element row, so this is not "every file row gives at least one".
         */
        record KeepsFirst(int rows) implements Step {}

        /** The dataset, at the end of the chain. */
        record Dataset(Iterable<String> schema, List<Attribute> read, Map<String, String> renames) implements Step {}

        /** Another expansion of a dataset's column. */
        record AnotherExpansion(String column) implements Step {}

        /** Any other command. */
        record Other() implements Step {}
    }

    private DatasetExpansionChain() {}

    public static Step step(LogicalPlan plan) {
        if (plan instanceof Project project) {
            return new Step.PassesColumn(project.projections());
        }
        if (plan instanceof Eval || plan instanceof RegexExtract || plan instanceof CompoundOutputEval<?>) {
            return new Step.EachRow();
        }
        if (plan instanceof Filter) {
            return new Step.DropsRows();
        }
        if (plan instanceof Limit limit) {
            return new Step.KeepsFirst(rows(limit.limit()));
        }
        if (plan instanceof ExternalRelation relation) {
            List<String> schema = relation.metadata().schema().stream().map(DatasetField::name).toList();
            return new Step.Dataset(schema, relation.output(), relation.declaredReadSpec().renames());
        }
        if (plan instanceof DatasetNestedExpand expand) {
            return new Step.AnotherExpansion(expand.column().name());
        }
        return new Step.Other();
    }

    /** The same classification as {@link #step(LogicalPlan)}, of the physical form of each command. */
    public static Step step(PhysicalPlan plan) {
        if (plan instanceof ProjectExec project) {
            return new Step.PassesColumn(project.projections());
        }
        if (plan instanceof EvalExec || plan instanceof RegexExtractExec || plan instanceof CompoundOutputEvalExec) {
            return new Step.EachRow();
        }
        if (plan instanceof FilterExec) {
            return new Step.DropsRows();
        }
        if (plan instanceof LimitExec limit) {
            return new Step.KeepsFirst(rows(limit.limit()));
        }
        if (plan instanceof ExternalSourceExec scan) {
            Iterable<String> schema = scan.unifiedSchema() != null
                ? scan.unifiedSchema().names()
                : scan.output().stream().map(Attribute::name).toList();
            return new Step.Dataset(schema, scan.output(), scan.declaredReadSpec().renames());
        }
        if (plan instanceof DatasetNestedExpandExec expand) {
            return new Step.AnotherExpansion(expand.column().name());
        }
        return new Step.Other();
    }

    /**
     * Walks down from an expansion of {@code column} to the dataset and returns why it cannot be moved into the dataset's
     * scan, or {@code null}. A reason the dataset's names give comes first, when the walk reaches the dataset; then the
     * first reason a command gives.
     *
     * @param expansion the expansion, where the failure points
     * @param below     the expansion's child
     * @param expanded  the columns the expansion adds
     * @param paths     their paths in the element
     * @param needed    how many of the expansion's rows are enough for the query, whichever they are
     * @param stepOf    {@link #step(LogicalPlan)} or {@link #step(PhysicalPlan)}
     */
    @Nullable
    public static <P extends QueryPlan<P>> Failure check(
        Node<?> expansion,
        DatasetFieldAttribute column,
        List<Attribute> expanded,
        List<String> paths,
        P below,
        int needed,
        Function<P, Step> stepOf
    ) {
        Failure first = null;
        Attribute current = column;
        P plan = below;
        while (true) {
            Step step = stepOf.apply(plan);
            if (step instanceof Step.Dataset dataset) {
                Failure failure = checkSource(expansion, column, expanded, paths, dataset);
                if (failure != null) {
                    return failure;
                }
            }
            if (first == null) {
                first = checkCommand(expansion, plan, step, current, expanded);
            }
            if (step instanceof Step.Dataset) {
                return first;
            }
            OptionalInt neededBelow = rowsNeededBelow(step, needed);
            if (neededBelow.isEmpty()) {
                return first != null ? first : cannotMoveBelow(expansion, plan, step, current);
            }
            needed = neededBelow.getAsInt();
            if (step instanceof Step.PassesColumn passes) {
                current = columnBelow(passes.projections(), current);
            }
            plan = plan.children().getFirst();
        }
    }

    /** The column a projection outputs as {@code column}, by the name and id its child has for it. */
    public static Attribute columnBelow(List<? extends NamedExpression> projections, Attribute column) {
        for (NamedExpression projection : projections) {
            if (projection.id().equals(column.id())) {
                return (Attribute) Alias.unwrap(projection);
            }
        }
        throw new IllegalStateException("the projection " + projections + " does not output [" + column + "]");
    }

    /**
     * The column to expand under its name in the file, with only the fields the reader is asked for: the values below the
     * element, reached through structs, each the only field of its path. A list or a map inside the element, or a path two
     * fields share, keeps its column on the scan without being in the description. The reader takes such a column for one
     * the file lacks and returns it null in every element row, without failing or warning, as agreed with the reader.
     */
    public static DatasetField readableFields(DatasetField columnInFile) {
        DatasetField element = columnInFile.element();
        List<String> readable = element.leaves()
            .entrySet()
            .stream()
            .filter(e -> e.getValue().size() == 1 && e.getValue().getFirst().kind() == DatasetField.Kind.VALUE)
            .map(e -> DatasetField.ELEMENT_NAME + "." + e.getKey())
            .toList();
        return columnInFile.retainLeaves(readable::contains);
    }

    /** How many rows below {@code step} are enough for the query, or nothing when the expansion cannot move below it. */
    private static OptionalInt rowsNeededBelow(Step step, int needed) {
        return switch (step) {
            case Step.PassesColumn passes -> OptionalInt.of(needed);
            case Step.EachRow eachRow -> OptionalInt.of(needed);
            case Step.DropsRows drops -> OptionalInt.of(ALL_ROWS);
            // A smaller limit chooses which rows are expanded
            case Step.KeepsFirst limit -> limit.rows() >= needed ? OptionalInt.of(needed) : OptionalInt.empty();
            case Step.Dataset dataset -> OptionalInt.empty();
            case Step.AnotherExpansion another -> OptionalInt.empty();
            case Step.Other other -> OptionalInt.empty();
        };
    }

    @Nullable
    private static Failure checkCommand(Node<?> expansion, QueryPlan<?> command, Step step, Attribute column, List<Attribute> expanded) {
        // Below the expansion a column of that name would be the element's field
        for (Attribute attribute : command.output()) {
            if (expanded.stream().anyMatch(e -> e.name().equals(attribute.name()))) {
                return fail(
                    expansion,
                    "[{}] adds a column [{}], so the query cannot use another column of that name before it",
                    expansion.sourceText(),
                    attribute.name()
                );
            }
        }
        if (usesColumn(command, step, column)) {
            return fail(expansion, "[{}] cannot use [{}], which [{}] expands", text(command), column.name(), expansion.sourceText());
        }
        return null;
    }

    /**
     * A projection only passes the column on. It cannot also give the column a second name: that takes an {@code EVAL}, which
     * the analyzer refuses for the column's type.
     */
    private static boolean usesColumn(QueryPlan<?> command, Step step, Attribute column) {
        return step instanceof Step.PassesColumn == false && command.references().contains(column);
    }

    private static Failure cannotMoveBelow(Node<?> expansion, Node<?> command, Step step, Attribute column) {
        if (step instanceof Step.AnotherExpansion another) {
            return fail(expansion, "a query can expand one column of a dataset, not both [{}] and [{}]", another.column(), column.name());
        }
        return fail(expansion, "[{}] cannot run before [{}] on a dataset", text(command), expansion.sourceText());
    }

    /**
     * The refusal for expanding {@code column} in this dataset, or {@code null}. The scan finds columns by their names in the
     * file and treats every column named {@code <column>.<path>} there as a field of the element, so no other column may
     * take one of those names, or the column's own.
     */
    @Nullable
    private static Failure checkSource(
        Node<?> expansion,
        DatasetFieldAttribute column,
        List<Attribute> expanded,
        List<String> paths,
        Step.Dataset dataset
    ) {
        DatasetField field = column.field();
        Map<String, String> renames = dataset.renames();
        String inFile = PhysicalNames.translate(field.name(), renames);
        for (int i = 0; i < expanded.size(); i++) {
            String nameInFile = inFile + "." + paths.get(i);
            String taken = columnNamed(nameInFile, dataset.schema(), renames, null);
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
        String taken = columnNamed(inFile, dataset.schema(), renames, field.name());
        if (taken != null) {
            return fail(
                expansion,
                "[{}] cannot expand [{}]: its name in the dataset is [{}], which the column [{}] also uses",
                expansion.sourceText(),
                column.name(),
                inFile,
                taken
            );
        }
        // The reader would take such a column for a field of the element
        DatasetField columnInFile = field.withName(inFile);
        for (Attribute attribute : dataset.read()) {
            if (attribute.name().equals(field.name()) == false && ExpandedListFields.isBelow(columnInFile, attribute.name(), renames)) {
                return fail(
                    expansion,
                    "[{}] cannot expand [{}] while the query reads the column [{}]: its name in the dataset is [{}], "
                        + "which is below that of the expanded column",
                    expansion.sourceText(),
                    column.name(),
                    attribute.name(),
                    PhysicalNames.translate(attribute.name(), renames)
                );
            }
        }
        return null;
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

    private static int rows(Expression limit) {
        return (int) limit.fold(FoldContext.small());
    }

    private static String text(Node<?> node) {
        String text = node.sourceText();
        return text == null || text.isEmpty() ? node.nodeName() : text;
    }
}
