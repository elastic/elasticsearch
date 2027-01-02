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
import org.elasticsearch.xpack.esql.core.expression.AttributeMap;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.IndexNestedAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.expression.UnsupportedAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.CompactMultiTypeEsField;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.UnsupportedEsField;
import org.elasticsearch.xpack.esql.expression.function.fulltext.SingleFieldFullTextFunction;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.AbstractNestedPredicate;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.MergedNestedPredicate;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.plan.logical.AbstractNestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.DocPreserving;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.Fork;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.MergeBranchAlignment;
import org.elasticsearch.xpack.esql.plan.logical.MergePlan;
import org.elasticsearch.xpack.esql.plan.logical.MergedNestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.MvExpand;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.OrderBy;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.RegexExtract;
import org.elasticsearch.xpack.esql.plan.logical.TopN;
import org.elasticsearch.xpack.esql.plan.logical.UnaryPlan;
import org.elasticsearch.xpack.esql.plan.logical.join.Join;
import org.elasticsearch.xpack.esql.plan.logical.join.LookupJoin;
import org.elasticsearch.xpack.esql.session.Configuration;
import org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.BiFunction;
import java.util.function.Predicate;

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
    }

    /**
     * The column of a merge below {@code input} that {@code column}, a column of {@code input}, holds: that column, or what a
     * {@code RENAME} or an {@code EVAL} copies. {@code null} if the column comes from no merge, or a {@code STATS} or a
     * {@code NESTED_EXPAND} of that merge column is between: the rows are then groups, or the objects of the collection.
     */
    @Nullable
    public static MergedColumn of(LogicalPlan input, Attribute column) {
        // The columns of the plan the walk is at that hold the column, and the collection of each expansion above that plan
        List<Attribute> followed = new ArrayList<>(List.of(column));
        LogicalPlan plan = input;
        while (plan instanceof MergePlan == false) {
            if (plan instanceof Aggregate || plan.children().isEmpty()) {
                return null;
            }
            LogicalPlan at = plan;
            followed.replaceAll(attribute -> attribute == null ? null : copied(at, attribute));
            if (followed.getFirst() == null) {
                return null;
            }
            if (plan instanceof MergedNestedExpand expansion) {
                followed.add(expansion.column());
            }
            plan = plan instanceof Join join ? join.left() : plan.children().getFirst();
        }
        NameId id = followed.getFirst().id();
        if (followed.stream().skip(1).anyMatch(expanded -> expanded != null && expanded.id().equals(id))) {
            return null;
        }
        for (Attribute attribute : plan.output()) {
            if (attribute.id().equals(id)) {
                return new MergedColumn((MergePlan) plan, attribute);
            }
        }
        return null;
    }

    /** The column of the input of {@code plan} that {@code column}, a column of {@code plan}, holds, or {@code null} for another value. */
    @Nullable
    private static Attribute copied(LogicalPlan plan, Attribute column) {
        if (plan instanceof Eval eval) {
            return copied(eval.fields(), column);
        }
        if (plan instanceof Project project) {
            for (NamedExpression projection : project.projections()) {
                if (projection instanceof Alias alias && alias.id().equals(column.id())) {
                    return alias.child() instanceof Attribute source ? source : null;
                }
            }
        }
        return column;
    }

    /**
     * The column of the input of an {@code EVAL} that {@code column} holds, through the copies the assignments {@code fields} of that
     * {@code EVAL} make of each other, or {@code null} for another value.
     */
    @Nullable
    public static Attribute copied(List<Alias> fields, Attribute column) {
        AttributeMap.Builder<Expression> assigned = AttributeMap.builder();
        fields.forEach(field -> assigned.put(field.toAttribute(), field.child()));
        return assigned.build().resolve(column, column) instanceof Attribute source ? source : null;
    }

    /**
     * Whether a read of each row's nested documents gives the same rows below {@code plan}: {@code plan} keeps each row it keeps
     * whole, and is the same for the rows of each branch as for the merged rows, as a command of each row on its own is. A filter or
     * an expansion moves past such a plan. A filter's condition reads no column {@code plan} makes, as it reads the merge's columns
     * only, see {@link #of}.
     */
    public static boolean movesPast(LogicalPlan plan) {
        return plan instanceof Project
            || plan instanceof Eval
            || plan instanceof Filter
            || plan instanceof OrderBy
            || plan instanceof MvExpand
            || plan instanceof RegexExtract;
    }

    /**
     * Whether a value of each row's nested documents is the same below {@code plan} as above it: {@code plan} keeps each row tied to
     * the document of a row of its only child, see {@link DocPreserving}, though it may select or repeat rows. A predicate's value is
     * computed below such a plan.
     */
    public static boolean keepsDocuments(LogicalPlan plan) {
        return plan instanceof UnaryPlan unary && plan instanceof DocPreserving preserving && preserving.preservingInput() == unary.child();
    }

    /** Whether {@code plan} has a read that still waits above its merge, bound to each branch of it by position. */
    public static boolean awaitsAMerge(LogicalPlan plan) {
        return plan.anyMatch(p -> p instanceof MergedNestedExpand || AbstractNestedPredicate.usedBy(p, MergedNestedPredicate.class));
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
     * The collection a read of a merged collection reads in one branch of the merge, as analysis binds it there. The children a
     * collection column carries are gone once the plan is analyzed, see {@link CollectionColumnBoundary}, so the optimizer moves the
     * read into the branch with this, and each kind of collection builds the read of its own objects there.
     */
    public sealed interface BranchCollection {
        /** A branch whose rows have no objects of the collection. */
        BranchCollection NONE = new NoCollection();

        /** The fields of an object the read reads, by their path below it. */
        Map<String, Attribute> fields();

        /**
         * The predicate {@code body} over one object of this collection, whose fields {@code inputs} at {@code paths} it reads, in a
         * branch whose column of the merged collection {@code path} is {@code column}, {@code null} where it has none.
         */
        Expression predicate(
            Source source,
            String path,
            Expression body,
            List<Attribute> inputs,
            List<String> paths,
            @Nullable Attribute column,
            Configuration configuration
        );

        /**
         * The expansion of the rows of {@code branch} into the objects of this collection, with a column per field, or {@code null}
         * where they have none. {@code column} is the branch's column of the merged collection, {@code null} where it has none.
         */
        @Nullable
        AbstractNestedExpand expansion(Source source, LogicalPlan branch, @Nullable Attribute column);

        /**
         * This collection with each field read as the type that {@code merged}, the merge's fields by their path, gives it, so that every
         * branch gives the merge values of one type. A field the merge cannot read stays as it is.
         */
        BranchCollection readAs(Map<String, Attribute> merged, Configuration configuration);

        /**
         * An index's nested field at {@code path}, a collection of the branch's own rows, with the fields {@code inputs} at
         * {@code paths}.
         */
        static BranchCollection own(String path, List<Attribute> inputs, List<String> paths) {
            return new IndexCollection(path, byPath(inputs, paths));
        }

        /** A column of a merge in the branch, with the fields {@code inputs} at {@code paths}, read as {@code branches} say. */
        static BranchCollection merged(List<Attribute> inputs, List<String> paths, List<BranchCollection> branches) {
            return new MergeCollection(byPath(inputs, paths), branches);
        }

        private static Map<String, Attribute> byPath(List<Attribute> inputs, List<String> paths) {
            Map<String, Attribute> fields = new LinkedHashMap<>();
            for (int i = 0; i < paths.size(); i++) {
                fields.put(paths.get(i), inputs.get(i));
            }
            return fields;
        }
    }

    /** The nested field at {@code path} of the index the branch's rows come from: each row's objects are its child documents. */
    public record IndexCollection(String path, Map<String, Attribute> fields) implements BranchCollection {
        public IndexCollection {
            fields = Collections.unmodifiableMap(new LinkedHashMap<>(fields));
        }

        @Override
        public Expression predicate(
            Source source,
            String mergedPath,
            Expression body,
            List<Attribute> inputs,
            List<String> paths,
            @Nullable Attribute column,
            Configuration configuration
        ) {
            return new NestedPredicate(source, path, body, inputs, paths, null, configuration);
        }

        @Override
        public AbstractNestedExpand expansion(Source source, LogicalPlan branch, @Nullable Attribute column) {
            return new NestedExpand(source, branch, null, path, List.copyOf(fields.values()), List.copyOf(fields.keySet()));
        }

        @Override
        public BranchCollection readAs(Map<String, Attribute> merged, Configuration configuration) {
            return new IndexCollection(
                path,
                fieldsReadAs(fields, merged, (field, type) -> converted((FieldAttribute) field, type, configuration))
            );
        }
    }

    /**
     * A collection column of a merge in the branch, which {@code branches} read in each branch of that merge. The read stays a read
     * of a merged collection, which the optimizer moves into that merge in turn.
     */
    public record MergeCollection(Map<String, Attribute> fields, List<BranchCollection> branches) implements BranchCollection {
        public MergeCollection {
            fields = Collections.unmodifiableMap(new LinkedHashMap<>(fields));
            branches = List.copyOf(branches);
        }

        @Override
        public Expression predicate(
            Source source,
            String path,
            Expression body,
            List<Attribute> inputs,
            List<String> paths,
            @Nullable Attribute column,
            Configuration configuration
        ) {
            return column == null
                ? Literal.FALSE
                : new MergedNestedPredicate(source, path, body, inputs, paths, column, branches, configuration);
        }

        @Override
        public AbstractNestedExpand expansion(Source source, LogicalPlan branch, @Nullable Attribute column) {
            return column == null
                ? null
                : new MergedNestedExpand(source, branch, column, List.copyOf(fields.values()), List.copyOf(fields.keySet()), branches);
        }

        @Override
        public BranchCollection readAs(Map<String, Attribute> merged, Configuration configuration) {
            return new MergeCollection(
                fieldsReadAs(fields, merged, MergedNestedReads::ofType),
                branches.stream().map(branch -> branch.readAs(merged, configuration)).toList()
            );
        }
    }

    /** No collection: the branch's rows have no objects, so no object matches a predicate and an expansion has nothing to add. */
    public record NoCollection() implements BranchCollection {
        @Override
        public Map<String, Attribute> fields() {
            return Map.of();
        }

        @Override
        public Expression predicate(
            Source source,
            String path,
            Expression body,
            List<Attribute> inputs,
            List<String> paths,
            @Nullable Attribute column,
            Configuration configuration
        ) {
            return Literal.FALSE;
        }

        @Override
        public AbstractNestedExpand expansion(Source source, LogicalPlan branch, @Nullable Attribute column) {
            return null;
        }

        @Override
        public BranchCollection readAs(Map<String, Attribute> merged, Configuration configuration) {
            return this;
        }
    }

    private static Map<String, Attribute> fieldsReadAs(
        Map<String, Attribute> fields,
        Map<String, Attribute> merged,
        BiFunction<Attribute, DataType, Attribute> as
    ) {
        Map<String, Attribute> read = new LinkedHashMap<>();
        fields.forEach((path, field) -> {
            DataType type = merged.get(path).dataType();
            read.put(path, type == DataType.UNSUPPORTED || type == field.dataType() ? field : as.apply(field, type));
        });
        return read;
    }

    /** {@code field}, which an index maps as one type, converted to {@code type} where it is loaded, as a union type is. */
    private static Attribute converted(FieldAttribute field, DataType type, Configuration configuration) {
        Expression conversion = EsqlDataTypeConverter.converterFunctionFactory(type).apply(field.source(), field, configuration);
        return field.withField(
            new CompactMultiTypeEsField(
                field.field().getName(),
                type,
                false,
                Map.of(field.dataType(), conversion),
                EsField.TimeSeriesFieldType.NONE,
                null
            )
        );
    }

    /** {@code field}, a field of a merge's rows, as one of type {@code type}. Only the branches know how an index maps it. */
    public static Attribute ofType(Attribute field, DataType type) {
        return field instanceof FieldAttribute mapped
            ? mapped.withField(new EsField(mapped.field().getName(), type, Map.of(), false, EsField.TimeSeriesFieldType.NONE))
            : field.withDataType(type);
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
        Expression at,
        Configuration configuration
    ) {
        List<BranchCollection> branches = new ArrayList<>();
        for (LogicalPlan branch : merged.merge().children()) {
            branches.add(expandBranch(source, branch, merged.in(branch), name, at, configuration));
        }
        Map<String, Attribute> children = union(branches, (path, read) -> {
            String childName = name + "." + path;
            Attribute conflicted = typeConflicted(source, childName, read);
            return conflicted != null
                ? conflicted
                : merge(merged.merge(), at, source, childName, read, (agreed, type) -> referenceTo(source, childName, type));
        });
        return new MergedNestedExpand(
            source,
            child,
            column,
            List.copyOf(children.values()),
            List.copyOf(children.keySet()),
            branches.stream().map(branch -> branch.readAs(children, configuration)).toList()
        );
    }

    /**
     * The column {@code name} of a merge's expansion where a branch reads its field as different types in different indices, or
     * {@code null}. Each index's type is known only in the branch, so a conversion of the column cannot be read there yet.
     * <p>
     * TODO: convert the field in each branch, as the expansion of one index's rows does.
     */
    @Nullable
    private static Attribute typeConflicted(Source source, String name, List<Attribute> fields) {
        for (Attribute field : fields) {
            if (field instanceof FieldAttribute mapped && mapped.hasTypeConflicts()) {
                UnsupportedAttribute flagged = (UnsupportedAttribute) mapped.flagTypeConflicts();
                return new UnsupportedAttribute(source, name, flagged.field(), afterAMergeConflict(name));
            }
        }
        return null;
    }

    /** The error of reading {@code name}, a field the indices map as different types, after a merge. */
    public static String afterAMergeConflict(String name) {
        return "Cannot use field ["
            + name
            + "] after a FORK or a subquery: the indices map it as different types, and a type conversion of it is not supported there"
            + " yet";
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
        Expression at,
        Configuration configuration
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
            return noCollection(branch, branchColumn, at, "NESTED_EXPAND", name);
        }
        MergedNestedExpand read = expand(source, branch, branchColumn, name, inner, at, configuration);
        return BranchCollection.merged(read.expanded(), read.paths(), read.branches());
    }

    /**
     * {@link BranchCollection#NONE} for {@code column}, a column of {@code branch} that is no collection of its index rows, if the
     * merge fills it with {@code null} in that branch. Anything else, such as a dataset's list or a collection the branch already
     * expanded, is an error of {@code command} reading {@code name} at {@code at}.
     */
    public static BranchCollection noCollection(LogicalPlan branch, Attribute column, Expression at, String command, String name) {
        if (isNullFill(branch, column)) {
            return BranchCollection.NONE;
        }
        throw new VerificationException(
            List.of(
                Failure.fail(
                    at,
                    command
                        + " cannot read ["
                        + name
                        + "]: in a branch of the FORK or subquery it is not a nested field of that branch's index rows"
                )
            )
        );
    }

    private static boolean isNullFill(LogicalPlan branch, Attribute column) {
        boolean[] nullFill = { false };
        branch.forEachExpressionDown(Alias.class, alias -> {
            if (alias.id().equals(column.id()) && alias.child() instanceof Literal literal && literal.value() == null) {
                nullFill[0] = true;
            }
        });
        return nullFill[0];
    }

    /**
     * The column {@code name} of {@code merge} that is one of {@code children}, the columns of that name of the branches that have one:
     * the one {@code agreed} makes of the first and of their type, see {@link #mergedType}. Where they have none, it is an unsupported
     * column, which reports the types where the query uses it. Errors are reported at {@code at}.
     */
    public static Attribute merge(
        MergePlan merge,
        Expression at,
        Source source,
        String name,
        List<Attribute> children,
        BiFunction<Attribute, DataType, Attribute> agreed
    ) {
        DataType type = mergedType(merge, at, name, children);
        if (type == null) {
            List<String> types = children.stream().map(child -> child.dataType().typeName()).distinct().toList();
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
        return agreed.apply(first, type);
    }

    /**
     * The type of the column {@code name} of {@code merge} that is one of {@code children}, by the rules of any other column: the
     * branches of a {@code FORK} must agree on it, and those of subqueries have a common type, see
     * {@link MergeBranchAlignment#commonType}, or {@code null} where they have none.
     */
    @Nullable
    private static DataType mergedType(MergePlan merge, Expression at, String name, List<Attribute> children) {
        DataType first = children.getFirst().dataType();
        if (merge instanceof Fork) {
            for (Attribute child : children) {
                if (child.dataType() != first) {
                    throw new VerificationException(
                        List.of(
                            Failure.fail(
                                at,
                                "Column [{}] has conflicting data types in FORK branches: [{}] and [{}]",
                                name,
                                child.dataType(),
                                first
                            )
                        )
                    );
                }
            }
            return first;
        }
        // Also where the types are the same, as a counter merges as its base type
        DataType type = first;
        for (Attribute child : children) {
            type = MergeBranchAlignment.commonType(type, child.dataType());
        }
        return type;
    }

    private static Attribute referenceTo(Source source, String name, DataType type) {
        return new ReferenceAttribute(source, null, name, type, Nullability.TRUE, null, false);
    }
}
