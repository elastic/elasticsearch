/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis.rules;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.common.Failure;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.IndexNestedAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.expression.UnsupportedAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.UnsupportedEsField;
import org.elasticsearch.xpack.esql.expression.function.fulltext.SingleFieldFullTextFunction;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.DocPreserving;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.MergePlan;
import org.elasticsearch.xpack.esql.plan.logical.MergedNestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.OrderBy;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.TopN;
import org.elasticsearch.xpack.esql.plan.logical.UnaryPlan;
import org.elasticsearch.xpack.esql.plan.logical.join.Join;
import org.elasticsearch.xpack.esql.plan.logical.join.LookupJoin;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.BiFunction;
import java.util.function.Predicate;
import java.util.function.UnaryOperator;

/**
 * Reads of the nested documents of a collection column of a merge's rows, a {@code FORK} or a subquery. The merged rows have no
 * nested documents of their own: those of each row are in the branch it comes from. So analysis binds such a read to the
 * collection of every branch, see {@link MergedNestedExpand} and
 * {@link org.elasticsearch.xpack.esql.expression.function.scalar.nested.MergedNestedPredicate}, and the optimizer moves it into
 * each branch, where it reads what analysis bound there, see {@link BranchCollection}.
 */
public final class MergedNestedReads {
    private MergedNestedReads() {}

    /** A column of {@code merge}. */
    public record MergedColumn(MergePlan merge, Attribute column) {
        /** The column of {@code branch}, a branch of the merge, that merges into this one, or {@code null} for a branch without it. */
        @Nullable
        public Attribute in(LogicalPlan branch) {
            for (Attribute attribute : branch.output()) {
                if (attribute.name().equals(column.name())) {
                    return attribute;
                }
            }
            return null;
        }

        /** Whether {@code other} is this column of this very merge. */
        boolean isTheSameAs(@Nullable MergedColumn other) {
            return other != null && other.merge == merge && other.column.id().equals(column.id());
        }
    }

    /**
     * The column of a merge below {@code input} that {@code column}, a column of {@code input}, holds: that column, or what a
     * {@code RENAME} or an {@code EVAL} copies. {@code null} if the column comes from no merge, or a {@code STATS} or a
     * {@code NESTED_EXPAND} of that merge column is between: the rows are then groups, or the objects of the collection.
     */
    @Nullable
    public static MergedColumn of(LogicalPlan input, Attribute column) {
        NameId id = column.id();
        LogicalPlan plan = input;
        List<MergedNestedExpand> expansions = new ArrayList<>();
        while (plan instanceof MergePlan == false) {
            if (plan instanceof Aggregate || plan.children().isEmpty()) {
                return null;
            }
            if (plan instanceof MergedNestedExpand expansion) {
                expansions.add(expansion);
            }
            NamedExpression definition = definition(plan, id);
            if (definition instanceof Alias alias) {
                if (alias.child() instanceof Attribute copied) {
                    id = copied.id();
                } else {
                    return null;
                }
            }
            plan = plan instanceof Join join ? join.left() : plan.children().getFirst();
        }
        for (Attribute attribute : plan.output()) {
            if (attribute.id().equals(id)) {
                MergedColumn merged = new MergedColumn((MergePlan) plan, attribute);
                return expansions.stream().anyMatch(expansion -> merged.isTheSameAs(of(expansion.child(), expansion.column())))
                    ? null
                    : merged;
            }
        }
        return null;
    }

    @Nullable
    private static NamedExpression definition(LogicalPlan plan, NameId id) {
        List<? extends NamedExpression> defined = plan instanceof Project project ? project.projections()
            : plan instanceof Eval eval ? eval.fields()
            : List.of();
        for (NamedExpression expression : defined) {
            if (expression.id().equals(id)) {
                return expression;
            }
        }
        return null;
    }

    /**
     * Whether a read of each row's nested documents gives the same rows below {@code plan}: {@code plan} keeps each row it keeps
     * whole, and is the same for the rows of each branch as for the merged rows. A filter or an expansion moves past such a plan.
     */
    public static boolean movesPast(LogicalPlan plan) {
        return plan instanceof Project || plan instanceof Eval || plan instanceof Filter || plan instanceof OrderBy;
    }

    /**
     * Whether a value of each row's nested documents is the same below {@code plan} as above it: {@code plan} keeps each row tied to
     * the document of a row of its only child, see {@link DocPreserving}, though it may select or repeat rows. A predicate's value is
     * computed below such a plan.
     */
    public static boolean keepsDocuments(LogicalPlan plan) {
        return plan instanceof UnaryPlan unary && plan instanceof DocPreserving preserving && preserving.preservingInput() == unary.child();
    }

    /**
     * The command a read over {@code input} cannot move past to the merge, {@code passes} being the plans it moves past, as the query
     * writes it: the merge if there is none. A {@code SORT} and the {@code LIMIT} after it, which the optimizer joins, are both named.
     */
    public static String blocker(LogicalPlan input, Predicate<LogicalPlan> passes) {
        LogicalPlan plan = input;
        while (passes.test(plan)) {
            plan = ((UnaryPlan) plan).child();
        }
        return plan instanceof TopN topN ? topN.sourceText() + " | " + topN.limit().sourceText() : plan.sourceText();
    }

    /**
     * {@code body}, as a branch whose objects lack the fields {@code missing} accepts computes it: a full-text search of one of them is
     * {@code false}, as no object without the field matches it.
     */
    public static Expression withoutSearchesOf(Expression body, Predicate<Expression> missing) {
        return body.transformUp(
            SingleFieldFullTextFunction.class,
            search -> missing.test(search.field()) ? new Literal(search.source(), false, DataType.BOOLEAN) : search
        );
    }

    /**
     * What a read of a merged collection reads in one branch of the merge, as analysis binds it there. The children a collection
     * column carries are gone once the plan is analyzed, see {@link CollectionColumnBoundary}, so the optimizer moves the read into
     * the branch with this.
     *
     * @param path the path of the branch's collection where it is a collection of the branch's rows, else {@code null}
     * @param fields the fields of an object the read reads, by their path below it: the branch's own, or those of every branch
     *               of the merge in the branch, which {@code branches} describes
     * @param branches what the read reads in each branch of the merge in the branch, where the collection is a column of one
     */
    public record BranchCollection(@Nullable String path, Map<String, Attribute> fields, List<BranchCollection> branches) {
        /** A branch whose rows have no objects of the collection. */
        public static final BranchCollection NONE = new BranchCollection(null, Map.of(), List.of());

        public BranchCollection {
            fields = Collections.unmodifiableMap(new LinkedHashMap<>(fields));
            branches = List.copyOf(branches);
        }

        /** A collection of the branch's own rows, with the fields {@code inputs} at {@code paths}. */
        public static BranchCollection own(String path, List<Attribute> inputs, List<String> paths) {
            return new BranchCollection(path, byPath(inputs, paths), List.of());
        }

        /** A column of a merge in the branch, read as {@code read} of every branch of that merge. */
        public static BranchCollection merged(List<Attribute> inputs, List<String> paths, List<BranchCollection> branches) {
            return new BranchCollection(null, byPath(inputs, paths), branches);
        }

        public boolean isMerged() {
            return path == null && branches.isEmpty() == false;
        }

        private static Map<String, Attribute> byPath(List<Attribute> inputs, List<String> paths) {
            Map<String, Attribute> fields = new LinkedHashMap<>();
            for (int i = 0; i < paths.size(); i++) {
                fields.put(paths.get(i), inputs.get(i));
            }
            return fields;
        }
    }

    /**
     * {@code NESTED_EXPAND} of {@code column}, a column of {@code child} that the query calls {@code name} and that holds the
     * collection column {@code merged}. Its child columns are those of every branch, see {@link #merge}. Errors are reported at
     * {@code at}.
     */
    public static MergedNestedExpand expand(
        Source source,
        LogicalPlan child,
        Attribute column,
        String name,
        MergedColumn merged,
        Expression at
    ) {
        List<BranchCollection> branches = new ArrayList<>();
        for (LogicalPlan branch : merged.merge().children()) {
            branches.add(expandBranch(source, branch, merged.in(branch), name, at));
        }
        Map<String, Attribute> children = union(
            branches,
            (path, read) -> merge(source, name + "." + path, read, agreed -> referenceTo(source, name + "." + path, agreed))
        );
        return new MergedNestedExpand(source, child, column, List.copyOf(children.values()), List.copyOf(children.keySet()), branches);
    }

    /**
     * The fields of an object that the reads of {@code branches} read, by their path below it, each made by {@code merge} of the
     * fields of that path of the branches that have one.
     */
    public static Map<String, Attribute> union(List<BranchCollection> branches, BiFunction<String, List<Attribute>, Attribute> merge) {
        Map<String, List<Attribute>> byPath = new LinkedHashMap<>();
        for (BranchCollection branch : branches) {
            branch.fields().forEach((path, field) -> byPath.computeIfAbsent(path, p -> new ArrayList<>()).add(field));
        }
        Map<String, Attribute> union = new LinkedHashMap<>();
        byPath.forEach((path, fields) -> union.put(path, merge.apply(path, fields)));
        return union;
    }

    /**
     * What {@code NESTED_EXPAND} reads in {@code branch} for the collection column {@code branchColumn} of the branch, with child
     * columns named under {@code name}. {@link BranchCollection#NONE} where the branch's rows have no objects of it: it has no such
     * column, or the column is no collection of its rows.
     */
    private static BranchCollection expandBranch(
        Source source,
        LogicalPlan branch,
        @Nullable Attribute branchColumn,
        String name,
        Expression at
    ) {
        if (branchColumn == null) {
            return BranchCollection.NONE;
        }
        LookupJoin lookup = NestedRowChecks.lookupOfTheCollection(branch, branchColumn);
        if (lookup != null) {
            throw new VerificationException(List.of(Failure.fail(at, NestedRowChecks.lookupIndexRead("NESTED_EXPAND", name, lookup))));
        }
        IndexNestedAttribute collection = NestedRowChecks.collectionOfTheRows(branch, branchColumn);
        if (collection != null) {
            NestedExpand read = BindNestedExpand.bind(source, branch, name, collection);
            return BranchCollection.own(read.path(), read.expanded(), read.paths());
        }
        MergedColumn inner = branchColumn.dataType() == DataType.NESTED ? of(branch, branchColumn) : null;
        if (inner == null) {
            return BranchCollection.NONE;
        }
        MergedNestedExpand read = expand(source, branch, branchColumn, name, inner, at);
        return BranchCollection.merged(read.expanded(), read.paths(), read.branches());
    }

    /**
     * The column {@code name} of a merge that is one of {@code children}, the columns of that name of the branches that have one.
     * Where their types differ, it is an unsupported column, which reports the types where the query uses it. Else it is the one
     * {@code agreed} makes of the first.
     */
    public static Attribute merge(Source source, String name, List<Attribute> children, UnaryOperator<Attribute> agreed) {
        List<String> types = children.stream().map(child -> child.dataType().typeName()).distinct().toList();
        if (types.size() > 1) {
            return new UnsupportedAttribute(
                source,
                name,
                new UnsupportedEsField(name, types),
                "Column [" + name + "] has conflicting data types in subqueries: " + types
            );
        }
        Attribute first = children.getFirst();
        if (first instanceof UnsupportedAttribute unsupported) {
            return new UnsupportedAttribute(source, name, unsupported.field(), unsupported.unresolvedMessage());
        }
        return agreed.apply(first);
    }

    private static Attribute referenceTo(Source source, String name, Attribute child) {
        return new ReferenceAttribute(source, null, name, child.dataType(), Nullability.TRUE, null, false);
    }
}
