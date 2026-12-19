/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.common.Failure;
import org.elasticsearch.xpack.esql.common.Failures;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.DatasetNestedAttribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.tree.Node;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.plan.QueryPlan;
import org.elasticsearch.xpack.esql.plan.logical.BranchPlan;
import org.elasticsearch.xpack.esql.plan.logical.CompoundOutputEval;
import org.elasticsearch.xpack.esql.plan.logical.DatasetNestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.ExternalRelation;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.RegexExtract;
import org.elasticsearch.xpack.esql.plan.logical.inference.InferencePlan;
import org.elasticsearch.xpack.esql.plan.physical.CompoundOutputEvalExec;
import org.elasticsearch.xpack.esql.plan.physical.DatasetNestedExpandExec;
import org.elasticsearch.xpack.esql.plan.physical.EvalExec;
import org.elasticsearch.xpack.esql.plan.physical.ExternalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.FilterExec;
import org.elasticsearch.xpack.esql.plan.physical.LimitExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.ProjectExec;
import org.elasticsearch.xpack.esql.plan.physical.RegexExtractExec;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;
import java.util.function.Function;

import static org.elasticsearch.xpack.esql.common.Failure.fail;

/**
 * Decides which commands may sit between a dataset's {@code NESTED_EXPAND} and the dataset if the expansion is to move into
 * the dataset's scan. A scan that expands reads one row per element, so the commands in between would run on element rows.
 * So only commands that give the same answer on element rows are allowed.
 * <p>
 * The coordinator walks its plan with {@link #check}, in {@link DatasetNestedExpand#checkPlan}.
 * {@code PushNestedExpandToExternalSource} walks a data node's physical plan with it too, before it moves an expansion into
 * the scan. Both take the rows the query needs from {@link #rowsNeededUnder}.
 */
public final class DatasetExpansionChain {
    /** The rows needed when nothing above the expansion limits them. It is above every limit, so no limit keeps them all. */
    private static final long ALL_ROWS = Long.MAX_VALUE;

    /** What a command between the expansion and the dataset does to the rows the expansion reads. */
    public sealed interface Step {
        /**
         * Whether {@code command}, the command of this step, reads {@code column}. The expansion cannot move below a command
         * that reads the column to expand.
         */
        default boolean readsColumn(QueryPlan<?> command, Attribute column) {
            return command.references().contains(column);
        }

        /**
         * Whether the command does the same to each copy of a row when its input rows repeat, so that the set of rows it gives
         * does not depend on how often each input row occurs. This is a question about a command above an expansion, not
         * about moving the expansion below it, and each kind answers it on its own.
         */
        boolean sameOnRepeatedRows();

        /** A command the expansion can always move below. */
        sealed interface MovesBelow extends Step {
            /** How many rows below the command are enough when {@code needed} rows are needed above it. */
            long rowsNeededBelow(long needed);
        }

        /** A command the expansion cannot move below, or only when few enough rows are needed above it. */
        sealed interface MayStop extends Step {
            /** How many rows below the command are enough when {@code needed} rows are needed above it, or nothing. */
            OptionalLong rowsNeededBelow(long needed);

            /**
             * Why the expansion cannot move below {@code command}, when {@link #rowsNeededBelow} gives nothing. {@code column}
             * is the column to expand, under the name the expansion gives it.
             */
            Failure cannotMoveBelow(Node<?> expansion, Node<?> command, Attribute column);
        }

        /**
         * Passes the column to expand on, possibly under another name, and keeps every row. It cannot give the column a
         * second name: that takes an {@code EVAL}, and the analyzer refuses {@code EVAL} for the column's type. So it does
         * not read the column, though it names it.
         */
        record PassesColumn(List<? extends NamedExpression> projections) implements Step {
            @Override
            public boolean sameOnRepeatedRows() {
                return true;
            }

            @Override
            public boolean readsColumn(QueryPlan<?> command, Attribute column) {
                return false;
            }
        }

        /** Decides on each row alone, so it gives the same answer on the element rows. */
        record EachRow() implements MovesBelow {
            @Override
            public boolean sameOnRepeatedRows() {
                return true;
            }

            @Override
            public long rowsNeededBelow(long needed) {
                return needed;
            }
        }

        /** Drops rows, so below it any number of rows can be needed. */
        record DropsRows() implements MovesBelow {
            @Override
            public boolean sameOnRepeatedRows() {
                return true;
            }

            @Override
            public long rowsNeededBelow(long needed) {
                return ALL_ROWS;
            }
        }

        /**
         * Keeps the first {@code rows} rows. It is allowed when it keeps at least the rows needed above it. Without a sort it
         * may keep any rows, so expanding the rows it keeps is as good an answer as any. This does not rely on each file row
         * giving an element row, which is false under {@code skip_row}.
         * <p>
         * The refusal names the limit by the rows it keeps, not by its source text. The optimizer's
         * {@code PushDownAndCombineLimits} copies the limit after an expansion to below it, and lowers that copy to the rows of
         * a smaller limit further down. The copy keeps the source text of the limit after the expansion, so its text would
         * name a limit that is not in the way.
         */
        record KeepsFirst(int rows) implements MayStop {
            @Override
            public boolean sameOnRepeatedRows() {
                // How many copies a row has decides which rows are kept
                return false;
            }

            /** A smaller limit chooses which rows are expanded. */
            @Override
            public OptionalLong rowsNeededBelow(long needed) {
                return rows >= needed ? OptionalLong.of(needed) : OptionalLong.empty();
            }

            @Override
            public Failure cannotMoveBelow(Node<?> expansion, Node<?> command, Attribute column) {
                return fail(
                    expansion,
                    "[{}] cannot run before [{}] on a dataset unless a LIMIT of at most {} comes right after the expansion, "
                        + "with no WHERE between the two limits",
                    "LIMIT " + rows,
                    expansion.sourceText(),
                    rows
                );
            }
        }

        /** The dataset, at the end of the chain. */
        record Dataset(Iterable<String> schema, List<Attribute> read, Map<String, String> renames) implements Step {
            @Override
            public boolean sameOnRepeatedRows() {
                return false;
            }
        }

        /** Another expansion of a dataset's column. */
        record AnotherExpansion(String column) implements MayStop {
            @Override
            public boolean sameOnRepeatedRows() {
                return false;
            }

            @Override
            public OptionalLong rowsNeededBelow(long needed) {
                return OptionalLong.empty();
            }

            @Override
            public Failure cannotMoveBelow(Node<?> expansion, Node<?> command, Attribute other) {
                return fail(expansion, "a query can expand one column of a dataset, not both [{}] and [{}]", column, other.name());
            }
        }

        /**
         * A view kept as a merge of one branch, such as {@code FROM lists_view} sent with a request filter. The expansion does
         * not move through the merge, so a column read through such a view cannot be expanded yet. Like a projection, the
         * merge only passes its branch's columns on, so it does not read the column.
         */
        record ThroughView(String view) implements MayStop {
            @Override
            public boolean sameOnRepeatedRows() {
                return false;
            }

            @Override
            public boolean readsColumn(QueryPlan<?> command, Attribute column) {
                return false;
            }

            @Override
            public OptionalLong rowsNeededBelow(long needed) {
                return OptionalLong.empty();
            }

            @Override
            public Failure cannotMoveBelow(Node<?> expansion, Node<?> command, Attribute column) {
                return fail(expansion, "[{}] cannot expand a column read through the view [{}] yet", expansion.sourceText(), view);
            }
        }

        /** Any other command. */
        record Other() implements MayStop {
            @Override
            public boolean sameOnRepeatedRows() {
                return false;
            }

            @Override
            public OptionalLong rowsNeededBelow(long needed) {
                return OptionalLong.empty();
            }

            @Override
            public Failure cannotMoveBelow(Node<?> expansion, Node<?> command, Attribute column) {
                return fail(expansion, "[{}] cannot run before [{}] on a dataset", text(command), expansion.sourceText());
            }
        }
    }

    private DatasetExpansionChain() {}

    /** Classifies a logical command between the expansion and the dataset. */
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
            return new Step.KeepsFirst(limitRows(limit.limit()));
        }
        if (plan instanceof ExternalRelation relation) {
            List<String> schema = relation.metadata().schema().stream().map(DatasetField::name).toList();
            return new Step.Dataset(schema, relation.output(), relation.declaredReadSpec().renames());
        }
        if (plan instanceof DatasetNestedExpand expand) {
            return new Step.AnotherExpansion(expand.column().name());
        }
        if (plan instanceof BranchPlan branches && branches.children().size() == 1 && branches.isViewBranch(0)) {
            return new Step.ThroughView(branches.branchIdentity(0).name());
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
            return new Step.KeepsFirst(limitRows(limit.limit()));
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
     * How many of the expansion's rows the query needs, given the command right above the expansion. {@code above} is null
     * when nothing is above it. Only a limit there bounds them; any rows will do.
     */
    public static long rowsNeededAbove(@Nullable Step above) {
        return above instanceof Step.KeepsFirst limit ? limit.rows() : ALL_ROWS;
    }

    /**
     * How many rows the query needs from an expansion that is a child of {@code parent}, or that is the top of the plan when
     * {@code parent} is {@code null}. The coordinator's check and the data node's rule both count through this, so for the
     * same plan they need the same rows from the expansion.
     *
     * @param stepOf classifies {@code parent}, such as {@link #step(LogicalPlan)}
     */
    public static <P extends QueryPlan<?>> long rowsNeededUnder(@Nullable P parent, Function<? super P, Step> stepOf) {
        return rowsNeededAbove(parent == null ? null : stepOf.apply(parent));
    }

    /**
     * Walks down from an expansion of {@code column} to the dataset. Returns why the expansion cannot move into the dataset's
     * scan, or {@code null} when it can. When the walk reaches the dataset, a clash with the dataset's column names wins.
     * Otherwise the first command that blocks the move gives the reason.
     *
     * @param expansion the expansion, where the failure points
     * @param column    the column to expand
     * @param expanded  the columns the expansion adds
     * @param paths     their paths in the element
     * @param below     the expansion's child
     * @param needed    how many of the expansion's rows the query needs, from {@link #rowsNeededAbove}
     * @param stepOf    classifies each command below the expansion, such as {@link #step(LogicalPlan)}
     */
    @Nullable
    public static <P extends QueryPlan<P>> Failure check(
        Node<?> expansion,
        DatasetNestedAttribute column,
        List<Attribute> expanded,
        List<String> paths,
        P below,
        long needed,
        Function<P, Step> stepOf
    ) {
        Set<String> expandedNames = new HashSet<>();
        for (Attribute attribute : expanded) {
            expandedNames.add(attribute.name());
        }
        Failure first = null;
        Attribute current = column;
        P plan = below;
        while (true) {
            Step step = stepOf.apply(plan);
            if (first == null) {
                first = checkCommand(expansion, plan, step, current, expandedNames);
            }
            switch (step) {
                case Step.Dataset dataset -> {
                    Failure clash = checkSource(expansion, column, expanded, paths, dataset);
                    return clash != null ? clash : first;
                }
                case Step.PassesColumn passes -> current = columnBelow(passes.projections(), current);
                case Step.MovesBelow moves -> needed = moves.rowsNeededBelow(needed);
                case Step.MayStop stops -> {
                    OptionalLong neededBelow = stops.rowsNeededBelow(needed);
                    if (neededBelow.isEmpty()) {
                        return first != null ? first : stops.cannotMoveBelow(expansion, plan, column);
                    }
                    needed = neededBelow.getAsLong();
                }
            }
            plan = plan.children().getFirst();
        }
    }

    /**
     * The check behind {@link DatasetNestedExpand#checkPlan}. It refuses each expansion in {@code plan} that could not move
     * into the dataset's scan, with the reason {@link #check} gives, and each inference command after an expansion.
     */
    public static void checkPlan(LogicalPlan plan, Failures failures) {
        if (plan instanceof DatasetNestedExpand expand) {
            failures.add(whyNot(expand, DatasetExpansionChain.<LogicalPlan>rowsNeededUnder(null, DatasetExpansionChain::step)));
        }
        plan.forEachDown(parent -> {
            if (parent instanceof InferencePlan<?> inference) {
                List<DatasetNestedExpand> below = inference.child().collect(DatasetNestedExpand.class);
                if (below.isEmpty() == false) {
                    failures.add(
                        fail(
                            inference,
                            "[{}] after [{}] over a dataset is not supported yet",
                            inference.sourceText(),
                            below.getFirst().sourceText()
                        )
                    );
                }
            }
            for (LogicalPlan child : parent.children()) {
                if (child instanceof DatasetNestedExpand expand) {
                    failures.add(whyNot(expand, rowsNeededUnder(parent, DatasetExpansionChain::step)));
                }
            }
        });
    }

    @Nullable
    private static Failure whyNot(DatasetNestedExpand expand, long needed) {
        return check(expand, expand.column(), expand.expanded(), expand.paths(), expand.child(), needed, DatasetExpansionChain::step);
    }

    /** Returns the child's attribute that the projection outputs as {@code column}. Below the projection it can have another name. */
    public static Attribute columnBelow(List<? extends NamedExpression> projections, Attribute column) {
        for (NamedExpression projection : projections) {
            if (projection.id().equals(column.id())) {
                return (Attribute) Alias.unwrap(projection);
            }
        }
        throw new IllegalStateException("the projection " + projections + " does not output [" + column + "]");
    }

    @Nullable
    private static Failure checkCommand(Node<?> expansion, QueryPlan<?> command, Step step, Attribute column, Set<String> expandedNames) {
        // Below the expansion, a column with an element column's name, such as items.qty, would clash with it
        for (Attribute attribute : command.output()) {
            if (expandedNames.contains(attribute.name())) {
                return fail(
                    expansion,
                    "[{}] adds a column [{}], so the query cannot use another column of that name before it",
                    expansion.sourceText(),
                    attribute.name()
                );
            }
        }
        if (step.readsColumn(command, column)) {
            return fail(expansion, "[{}] cannot use [{}], which [{}] expands", text(command), column.name(), expansion.sourceText());
        }
        return null;
    }

    /**
     * Returns why this dataset prevents expanding {@code column}, or {@code null}. The scan finds columns by their names in
     * the file. It treats every column named like {@code items.qty} under {@code items} as an element field. So no other
     * column may take one of those names, or the name of the column to expand itself.
     */
    @Nullable
    private static Failure checkSource(
        Node<?> expansion,
        DatasetNestedAttribute column,
        List<Attribute> expanded,
        List<String> paths,
        Step.Dataset dataset
    ) {
        DatasetField field = column.field();
        Map<String, String> renames = dataset.renames();
        String inFile = PhysicalNames.translate(field.name(), renames);
        // Each name, as given or in the file, to the first column that uses it
        Map<String, String> columns = new HashMap<>();
        for (String name : dataset.schema()) {
            columns.putIfAbsent(name, name);
            columns.putIfAbsent(PhysicalNames.translate(name, renames), name);
        }
        for (int i = 0; i < expanded.size(); i++) {
            String nameInFile = inFile + "." + paths.get(i);
            String taken = columns.get(nameInFile);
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
        String taken = otherColumnNamedInFile(inFile, dataset.schema(), renames, field.name());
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
        // The reader would take such a column, such as items.qty, for an element field
        DatasetField columnInFile = field.withName(inFile);
        for (Attribute attribute : dataset.read()) {
            if (ExpandedColumns.isBelow(List.of(columnInFile), attribute.name(), renames)) {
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

    /**
     * Returns a column other than {@code except} whose name in the file is {@code nameInFile}, or {@code null}. Only names in
     * the file count: the scan finds the column to expand by its name in the file, and never looks it up by a name in the query.
     */
    @Nullable
    private static String otherColumnNamedInFile(String nameInFile, Iterable<String> schema, Map<String, String> renames, String except) {
        for (String column : schema) {
            if (column.equals(except) == false && nameInFile.equals(PhysicalNames.translate(column, renames))) {
                return column;
            }
        }
        return null;
    }

    /** The rows a limit keeps, from its folded value. */
    private static int limitRows(Expression limit) {
        return (int) limit.fold(FoldContext.small());
    }

    private static String text(Node<?> node) {
        String text = node.sourceText();
        return text == null || text.isEmpty() ? node.nodeName() : text;
    }
}
