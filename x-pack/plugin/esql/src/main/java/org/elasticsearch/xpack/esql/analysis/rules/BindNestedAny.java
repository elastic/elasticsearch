/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis.rules;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.analysis.AnalyzerContext;
import org.elasticsearch.xpack.esql.common.Failure;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.DatasetNestedAttribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.NestedAttribute;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedAttribute;
import org.elasticsearch.xpack.esql.core.expression.UnsupportedAttribute;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.NestedEsField;
import org.elasticsearch.xpack.esql.core.type.NestedScopeField;
import org.elasticsearch.xpack.esql.core.type.TypeConflictedField;
import org.elasticsearch.xpack.esql.core.type.UnionTypeEsField;
import org.elasticsearch.xpack.esql.core.type.UnsupportedEsField;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.expression.function.fulltext.FullTextFunction;
import org.elasticsearch.xpack.esql.expression.function.fulltext.SingleFieldFullTextFunction;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedAny;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.join.IndependentSubqueryJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.LookupJoin;
import org.elasticsearch.xpack.esql.rule.ParameterizedRule;
import org.elasticsearch.xpack.esql.session.Configuration;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SortedMap;

/**
 * Binds {@code NESTED_ANY} to the collection column it reads and lowers it to a {@link NestedPredicate}. The fields of the nested
 * objects are no columns, so {@link #scope} binds them while attributes are still unresolved, and this rule runs after implicit
 * casting.
 */
public final class BindNestedAny extends ParameterizedRule<LogicalPlan, LogicalPlan, AnalyzerContext> {
    /**
     * Binds the names inside {@code NESTED_ANY} that read a field of the nested objects, and leaves every other name to ordinary
     * resolution, the collection argument included. A name reads a field of the collection that a column of the input is, or that an
     * earlier assignment of the same {@code EVAL} copies: the collection argument for a name under it, otherwise the longest leading
     * part of the name that is such a column. Inside the call it is that field, whatever other columns are called.
     */
    public static LogicalPlan scope(LogicalPlan plan, List<Attribute> childrenOutput) {
        if (plan.expressions().stream().noneMatch(expression -> expression.anyMatch(NestedAny.class::isInstance))) {
            return plan;
        }
        LogicalPlan input = plan.children().size() == 1 ? plan.children().getFirst() : null;
        if (plan instanceof Eval eval) {
            return scopeEval(eval, input, childrenOutput);
        }
        return plan.transformExpressionsOnlyUp(NestedAny.class, nested -> scope(nested, input, childrenOutput, Map.of()));
    }

    /**
     * Each assignment sees the columns the earlier assignments of the same {@code EVAL} define: a copy of a collection column is
     * that collection, and any other assignment replaces a column of its name.
     */
    private static LogicalPlan scopeEval(Eval eval, LogicalPlan input, List<Attribute> childrenOutput) {
        Map<String, Attribute> assigned = new HashMap<>();
        List<Alias> fields = new ArrayList<>();
        for (Alias field : eval.fields()) {
            Map<String, Attribute> before = new HashMap<>(assigned);
            fields.add((Alias) field.transformUp(NestedAny.class, nested -> scope(nested, input, childrenOutput, before)));
            Attribute collection = field.child() instanceof UnresolvedAttribute source
                ? collectionColumn(source.name(), childrenOutput, before)
                : null;
            assigned.put(field.name(), collection);
        }
        return fields.equals(eval.fields()) ? eval : new Eval(eval.source(), eval.child(), fields);
    }

    /**
     * @param assigned the names earlier assignments of the same {@code EVAL} define, each with the collection column it copies, or
     *                 {@code null} for any other value
     */
    private static Expression scope(NestedAny nested, LogicalPlan input, List<Attribute> output, Map<String, Attribute> assigned) {
        Expression collection = nested.collection();
        String argument = collection instanceof NamedExpression named ? argumentName(named) : null;
        return nested.transformUp(UnresolvedAttribute.class, attribute -> {
            if (attribute == collection) {
                return input == null ? attribute : unsupportedCollection(attribute, input, output, assigned);
            }
            Attribute datasetChild = datasetChild(attribute, output, assigned.keySet());
            if (datasetChild != null) {
                return datasetChild;
            }
            Attribute field = input == null ? null : indexChild(attribute, argument, input, output, assigned);
            return field == null ? attribute : field;
        });
    }

    /** The name the collection argument has in the query. */
    private static String argumentName(NamedExpression collection) {
        return collection instanceof FieldAttribute field && field.field() instanceof NestedScopeField scope
            ? scope.path()
            : collection.name();
    }

    /**
     * The collection argument where the nodes do not know the nested type yet: the column is then an unsupported attribute, which
     * cannot be read, so the argument is bound to the private schema of the collection. Any other argument is left to ordinary
     * resolution.
     */
    private static Expression unsupportedCollection(
        UnresolvedAttribute argument,
        LogicalPlan input,
        List<Attribute> output,
        Map<String, Attribute> assigned
    ) {
        if (collectionColumn(argument.name(), output, assigned) instanceof UnsupportedAttribute column) {
            IndexCollection collection = IndexCollection.of(input, column);
            FieldAttribute scope = collection == null ? null : collection.schema().get(NestedScopeField.PREFIX + collection.path());
            if (scope != null) {
                return scope;
            }
        }
        return argument;
    }

    /**
     * The collection column called {@code name}: the copy of one that an earlier assignment of the same {@code EVAL} made, or else
     * the column of the input. {@code null} if there is no such column, or it is no collection.
     */
    @Nullable
    private static Attribute collectionColumn(String name, List<Attribute> output, Map<String, Attribute> assigned) {
        if (assigned.containsKey(name)) {
            return assigned.get(name);
        }
        Attribute column = null;
        for (Attribute candidate : output) {
            if (candidate.synthetic() == false && candidate.name().equals(name)) {
                column = candidate;
            }
        }
        return column != null && NestedColumnBoundary.isCollectionColumn(column) ? column : null;
    }

    /**
     * The field of the nested objects {@code attribute} reads, or {@code null} for a name that reads none. A name under the collection
     * argument reads that collection. Any other name reads the collection of its longest leading part that is a collection column.
     */
    @Nullable
    private static Attribute indexChild(
        UnresolvedAttribute attribute,
        @Nullable String argument,
        LogicalPlan input,
        List<Attribute> output,
        Map<String, Attribute> assigned
    ) {
        String name = attribute.name();
        if (argument != null && name.startsWith(argument + ".")) {
            Attribute column = collectionColumn(argument, output, assigned);
            if (column == null && replacesAMappedCollection(argument, input, output, assigned)) {
                throw error(attribute, "NESTED_ANY cannot use [" + argument + "]: a column of that name replaces it here");
            }
            return column == null ? null : indexChild(attribute, column, name.substring(argument.length() + 1), input);
        }
        for (int end = name.lastIndexOf('.'); end > 0; end = name.lastIndexOf('.', end - 1)) {
            Attribute column = collectionColumn(name.substring(0, end), output, assigned);
            if (column != null) {
                return indexChild(attribute, column, name.substring(end + 1), input);
            }
        }
        return null;
    }

    /** Whether a column of the input or of the same {@code EVAL} that is no collection has the name of a collection an index maps. */
    private static boolean replacesAMappedCollection(
        String name,
        LogicalPlan input,
        List<Attribute> output,
        Map<String, Attribute> assigned
    ) {
        boolean column = assigned.containsKey(name) || output.stream().anyMatch(a -> a.synthetic() == false && a.name().equals(name));
        return column && IndexCollection.mappedCollection(input, name) != null;
    }

    /**
     * The field {@code relative} below one nested object of the collection {@code column}, as a synthetic attribute with the name the
     * query gives it, bound to the private schema attribute of that field by its id. {@code null} if the collection has no such field.
     */
    @Nullable
    private static Attribute indexChild(UnresolvedAttribute attribute, Attribute column, String relative, LogicalPlan input) {
        IndexCollection collection = IndexCollection.of(input, column);
        FieldAttribute field = collection == null ? null : collection.schemaOf(relative);
        if (field == null) {
            return null;
        }
        NestedScopeField scope = (NestedScopeField) field.field();
        if (scope.leaf() instanceof UnsupportedEsField unsupported) {
            return new UnsupportedAttribute(attribute.source(), attribute.name(), unsupported);
        }
        EsField read = scope.leaf() instanceof TypeConflictedField ? scope.leaf() : scope;
        return new FieldAttribute(attribute.source(), field.name(), null, attribute.name(), read, field.nullable(), field.id(), true);
    }

    @Override
    public LogicalPlan apply(LogicalPlan plan, AnalyzerContext context) {
        return plan.transformUp(p -> {
            NestedAny nested = find(p);
            if (nested == null) {
                return p;
            }
            if (context.minimumVersion().supports(NestedPredicate.VERSION) == false) {
                throw error(nested, "NESTED_ANY requires all nodes to support nested predicates");
            }
            if (context.minimumVersion().supports(NestedPredicate.FULL_TEXT) == false) {
                p.forEachExpression(NestedAny.class, any -> {
                    if (any.body().anyMatch(FullTextFunction.class::isInstance)) {
                        throw error(any, "NESTED_ANY requires all nodes to support full-text functions in its predicate");
                    }
                });
            }
            if (p instanceof Filter == false && p instanceof Eval == false) {
                throw error(nested, "NESTED_ANY is supported in EVAL and WHERE");
            }
            if (p.childrenResolved() == false) {
                return p;
            }
            LogicalPlan input = p.children().getFirst();
            return p.transformExpressionsOnlyUp(NestedAny.class, any -> {
                // An aggregate drops the nested documents before the fields can be bound, so report that first.
                LogicalPlan aggregate = NestedRowChecks.aggregateBelow(input);
                if (aggregate != null) {
                    throw error(any, "NESTED_ANY reads each row's nested documents, so it cannot follow [" + aggregate.sourceText() + "]");
                }
                return any.resolved() ? bind(any, input, context) : any;
            });
        });
    }

    private static NestedAny find(LogicalPlan plan) {
        NestedAny[] found = new NestedAny[1];
        plan.forEachExpression(NestedAny.class, nested -> found[0] = nested);
        return found[0];
    }

    /**
     * Both sources find the collection from its column. A dataset's predicate reads the fields of its {@link NestedAttribute}. An
     * index's reads the private nested schema of the collection the column names, which still describes its fields.
     * <p>
     * TODO: One path. What is missing is marked "One path" below: this code asking the {@link NestedAttribute} for the fields, a
     * home for the rules only an index has, and the index's read starting from the children the column gives.
     */
    private static Expression bind(NestedAny nested, LogicalPlan input, AnalyzerContext context) {
        Expression body = nested.body();
        Configuration configuration = context.configuration();
        if (readsDataset(nested, input)) {
            return bindDataset(nested, input, configuration);
        }
        boolean readsValues = context.minimumVersion().supports(NestedEsField.ESQL_NESTED_CONTAINER);
        String collection = collection(nested, input, readsValues);
        Schema schema = Schema.of(input, readsValues);
        Reads reads = readChildren(nested, body, collection, schema);
        if (schema.paths().stream().anyMatch(path -> reads.path().startsWith(path + "."))) {
            throw error(nested, "NESTED_ANY supports one nesting level");
        }
        rejectRuntimeFields(nested, reads, schema, input);
        Inputs inputs = inputs(nested, input, reads, schema, readsValues);
        Attribute container = inputs.fromLookup() || (collection != null && fromLookupIndex(nested, input))
            ? lookupContainer(nested, input, reads.path())
            : null;
        if (container != null && NestedRowChecks.mergeBelow(input) != null) {
            throw error(nested, "NESTED_ANY cannot read [" + reads.path() + "] of a LOOKUP JOIN index after a FORK or a subquery");
        }
        if (container != null) {
            checkSearchesNoLookupChildren(nested, body);
        } else {
            checkSearchesChildren(nested, body);
        }
        Expression bound = body.transformUp(Attribute.class, attribute -> inputs.replacement().getOrDefault(attribute.id(), attribute));
        return new NestedPredicate(
            nested.source(),
            reads.path(),
            bound,
            inputs.channels(),
            inputs.relativePaths(),
            null,
            container,
            configuration
        );
    }

    /** Whether the collection argument of {@code nested} is one of a {@code LOOKUP JOIN} index. */
    private static boolean fromLookupIndex(NestedAny nested, LogicalPlan input) {
        Expression named = nested.collection();
        if (named instanceof FieldAttribute field && field.field() instanceof NestedScopeField) {
            return NestedRowChecks.fromLookupIndex(input, field.id());
        }
        IndexCollection collection = named instanceof Attribute column ? IndexCollection.of(input, column) : null;
        return collection != null && collection.fromLookupIndex(input);
    }

    /**
     * The column of {@code input} that holds the nested objects at {@code path} of the matched {@code LOOKUP JOIN} document: the
     * lookup index's parent, or a copy of it where the parent itself is no longer a column. The predicate reads them from its value.
     */
    private static Attribute lookupContainer(NestedAny nested, LogicalPlan input, String path) {
        Attribute copy = null;
        for (Attribute column : input.output()) {
            if (NestedColumnBoundary.isCollectionColumn(column) == false) {
                continue;
            }
            IndexCollection collection = IndexCollection.of(input, column);
            if (collection == null || collection.path().equals(path) == false || collection.fromLookupIndex(input) == false) {
                continue;
            }
            if (column instanceof FieldAttribute) {
                return column;
            }
            if (copy == null) {
                copy = column;
            }
        }
        if (copy == null) {
            throw lookupError(nested, path);
        }
        return copy;
    }

    /** The nested objects of a lookup document are read from a value, which has no documents a full-text function could search. */
    private static void checkSearchesNoLookupChildren(NestedAny nested, Expression body) {
        body.forEachDown(SingleFieldFullTextFunction.class, function -> {
            throw error(
                nested,
                "NESTED_ANY cannot search ["
                    + function.field().sourceText()
                    + "] of a LOOKUP JOIN index with ["
                    + function.functionName()
                    + "]: its nested objects are no documents of the index the query reads"
            );
        });
    }

    /**
     * Each full-text function of {@code body} must search a field of the nested objects, which Lucene then searches in each child
     * document. Anything else, such as an expression over a child, is an error.
     * <p>
     * TODO: One path. Only an index has this rule, and a dataset refuses full-text search in {@link #bindDataset}. With one
     * path, whether a child can be searched is a question for the source of the {@link NestedAttribute}.
     */
    private static void checkSearchesChildren(NestedAny nested, Expression body) {
        body.forEachDown(SingleFieldFullTextFunction.class, function -> {
            if (function.field() instanceof FieldAttribute child && child.field() instanceof NestedScopeField) {
                return;
            }
            throw error(
                nested,
                "NESTED_ANY can only search a field of the nested objects with ["
                    + function.functionName()
                    + "], not ["
                    + function.field().sourceText()
                    + "]"
            );
        });
    }

    /**
     * A name that one index maps as a child and another defines as a runtime field is not a nested field in every index. The
     * runtime field holds one value per parent document, not one per nested document, so the predicate cannot read it.
     * <p>
     * TODO: One path. Only an index has this rule, and it reads the private nested schema. With one path, the parent's
     * {@code NestedEsField} says which names are runtime fields of the parent documents.
     */
    private static void rejectRuntimeFields(NestedAny nested, Reads reads, Schema schema, LogicalPlan input) {
        for (Attribute attribute : reads.children().values()) {
            String name = publicName(schemaOf((FieldAttribute) attribute, schema.byName()));
            if (isRuntimeFieldOfTheRows(input, name)) {
                throw error(
                    nested,
                    "NESTED_ANY cannot read ["
                        + name
                        + "]: it is a runtime field in some indices; exclude those indices to read the nested field"
                );
            }
        }
    }

    /**
     * Whether an index whose documents are the rows read defines {@code name} as a runtime field. This looks at the indices
     * rather than at the columns that reach the predicate, so dropping or renaming the runtime field's column does not hide it.
     * A LOOKUP JOIN index is resolved without the nested fields, so it never has one. The right side of an independent subquery
     * join gives values to compare, not rows, so its indices are not looked at.
     */
    private static boolean isRuntimeFieldOfTheRows(LogicalPlan plan, String name) {
        if (plan instanceof EsRelation relation) {
            return namesAParentRuntimeField(relation.output(), name);
        }
        for (LogicalPlan child : IndependentSubqueryJoin.mainScopeChildren(plan)) {
            if (isRuntimeFieldOfTheRows(child, name)) {
                return true;
            }
        }
        return false;
    }

    /** Whether a nested collection in {@code output} has a runtime field of its parent documents named {@code name}. */
    private static boolean namesAParentRuntimeField(List<Attribute> output, String name) {
        for (Attribute attribute : output) {
            if (attribute instanceof FieldAttribute field
                && field.field() instanceof NestedScopeField scope
                && scope.parentRuntimeFields().contains(name)) {
                return true;
            }
        }
        return false;
    }

    /**
     * The private nested schema of the indices {@code input} reads, by name, and the paths of the nested objects it describes. The
     * fields the predicate reads are bound to it by {@link #scope}, so this only describes them.
     */
    private record Schema(Map<String, FieldAttribute> byName, Set<String> paths) {
        /**
         * @param readsValues whether every node reads the value of a nested parent, so the nested objects of a {@code LOOKUP JOIN}
         *                    index can be read, see {@link #collect}
         */
        static Schema of(LogicalPlan input, boolean readsValues) {
            Map<String, FieldAttribute> byName = new HashMap<>();
            Set<String> paths = new HashSet<>();
            collect(input, readsValues, byName, paths);
            return new Schema(byName, paths);
        }

        /**
         * The first relation to give a name wins. Where the nested objects of a {@code LOOKUP JOIN} index can be read, its fields come
         * before those of the rows it joins, as they replace those of the same name in the joined rows. Elsewhere the rows' own come
         * first, which can be read.
         */
        private static void collect(LogicalPlan plan, boolean readsValues, Map<String, FieldAttribute> byName, Set<String> paths) {
            if (plan instanceof EsRelation relation) {
                for (Attribute attribute : relation.output()) {
                    if (attribute instanceof FieldAttribute field && field.field() instanceof NestedScopeField scope) {
                        byName.putIfAbsent(field.name(), field);
                        paths.add(scope.path());
                    }
                }
                return;
            }
            if (readsValues && plan instanceof LookupJoin join) {
                collect(join.right(), true, byName, paths);
                collect(join.left(), true, byName, paths);
                return;
            }
            for (LogicalPlan child : plan.children()) {
                collect(child, readsValues, byName, paths);
            }
        }
    }

    /** The nested path the predicate reads and the attributes of its body that read a child of it. */
    private record Reads(String path, Map<NameId, Attribute> children) {}

    /**
     * Finds the attributes of {@code body} that read children of one nested object. Any other attribute, a parent column or an
     * unmapped name under a nested path, is outside the nested scope and an error.
     */
    private static Reads readChildren(NestedAny nested, Expression body, String collection, Schema schema) {
        Map<NameId, Attribute> attributes = new LinkedHashMap<>();
        body.forEachDown(Attribute.class, attribute -> attributes.putIfAbsent(attribute.id(), attribute));
        Map<NameId, Attribute> children = new LinkedHashMap<>();
        PredicatePath path = new PredicatePath(nested, collection);
        for (Attribute attribute : attributes.values()) {
            FieldAttribute field = attribute instanceof FieldAttribute f ? f : null;
            FieldAttribute read = field == null ? null : schemaOf(field, schema.byName());
            if (read != null && read.field() instanceof NestedScopeField scope) {
                if (field.hasTypeConflicts()) {
                    throw error(field, ((UnsupportedAttribute) field.flagTypeConflicts()).unresolvedMessage());
                }
                if (scope.conflict() != null) {
                    throw error(nested, "NESTED_ANY cannot read [" + publicName(read) + "]: " + scope.conflict());
                }
                path.read(scope.path(), publicName(read));
                children.put(attribute.id(), attribute);
            } else if (NestedColumnBoundary.isCollectionColumn(attribute)) {
                requireValue(nested, attribute.name(), false);
            } else {
                throw outsideScope(nested, attribute);
            }
        }
        return new Reads(path.require(), children);
    }

    /** What the predicate loads from each child, and what its body reads in place of the attribute that named it. */
    private record Inputs(List<Attribute> channels, List<String> relativePaths, Map<NameId, Attribute> replacement, boolean fromLookup) {}

    /**
     * TODO: One path. These are the hidden attributes of the private nested schema, which the read of the nested documents
     * starts from. With one path they are the children the parent column gives, see {@link NestedAttribute#children}, and the
     * read is planned from the column's field path and each child's path.
     */
    private static Inputs inputs(NestedAny nested, LogicalPlan input, Reads reads, Schema schema, boolean readsValues) {
        List<Attribute> channels = new ArrayList<>();
        List<String> relativePaths = new ArrayList<>();
        Map<NameId, Attribute> replacement = new HashMap<>();
        boolean fromLookup = false;
        for (Attribute attribute : reads.children().values()) {
            FieldAttribute field = (FieldAttribute) attribute;
            FieldAttribute read = schemaOf(field, schema.byName());
            NestedScopeField scope = (NestedScopeField) read.field();
            requireValue(nested, publicName(read), scope.kind() == NestedScopeField.Kind.VALUE);
            if (NestedRowChecks.fromLookupIndex(input, read.id())) {
                if (readsValues == false) {
                    throw lookupError(nested, publicName(read));
                }
                fromLookup = true;
            }
            relativePaths.add(read.name().substring(NestedScopeField.PREFIX.length() + reads.path().length() + 1));
            FieldAttribute child = field.field() instanceof UnionTypeEsField
                ? field
                : new FieldAttribute(
                    attribute.source(),
                    attribute.name().substring(0, attribute.name().lastIndexOf('.')),
                    null,
                    attribute.name(),
                    scope.leaf()
                );
            channels.add(child);
            replacement.put(attribute.id(), child);
        }
        return new Inputs(channels, relativePaths, replacement, fromLookup);
    }

    /**
     * The path of the collection the predicate names, or {@code null} when it names none and its fields name the path. The collection
     * is the column the argument resolved to. A column that is no collection, but has the name of a collection an index maps, replaces
     * that collection here.
     */
    private static String collection(NestedAny nested, LogicalPlan input, boolean readsValues) {
        Expression named = nested.collection();
        if (named == null) {
            return null;
        }
        if (named instanceof FieldAttribute field
            && field.field() instanceof NestedScopeField scope
            && scope.kind() == NestedScopeField.Kind.COLLECTION) {
            // Where the nodes do not know the nested type yet, see unsupportedCollection
            if (scope.conflict() != null) {
                throw error(nested, "NESTED_ANY cannot read [" + scope.path() + "]: " + scope.conflict());
            }
            if (readsValues == false && NestedRowChecks.fromLookupIndex(input, field.id())) {
                throw lookupError(nested, scope.path());
            }
            return scope.path();
        }
        IndexCollection collection = named instanceof Attribute column ? IndexCollection.of(input, column) : null;
        if (collection != null) {
            NestedScopeField scope = collection.scope();
            if (scope != null && scope.conflict() != null) {
                throw error(nested, "NESTED_ANY cannot read [" + collection.path() + "]: " + scope.conflict());
            }
            if (readsValues == false && collection.fromLookupIndex(input)) {
                throw lookupError(nested, collection.path());
            }
            return collection.path();
        }
        if (named instanceof Attribute column
            && NestedColumnBoundary.isCollectionColumn(column) == false
            && IndexCollection.mappedCollection(input, column.name()) != null) {
            throw error(nested, "NESTED_ANY cannot use [" + column.name() + "]: a column of that name replaces it here");
        }
        throw notACollection(nested);
    }

    /**
     * The element field a name reads below a dataset's list column, as a synthetic attribute named like the name, or {@code null}
     * when no list column of {@code output} holds it. A column the query defines with the child's name, or with the list's, does not
     * leave the field readable.
     */
    private static Attribute datasetChild(UnresolvedAttribute attribute, List<Attribute> output, Set<String> assigned) {
        DatasetNestedAttribute column = datasetOwner(attribute, output);
        return column == null ? null : datasetChild(attribute, column, output, assigned);
    }

    /**
     * The list column of {@code output} that holds the field {@code name} reads below its elements: the one with the longest name, as an
     * index's field belongs to its nearest nested ancestor. The choice does not depend on the order of the output.
     */
    private static DatasetNestedAttribute datasetOwner(Attribute name, List<Attribute> output) {
        DatasetNestedAttribute owner = null;
        for (Attribute candidate : output) {
            if (candidate instanceof DatasetNestedAttribute column && name.name().startsWith(column.name() + ".") && holds(column, name)) {
                owner = longer(column, owner);
            }
        }
        return owner;
    }

    private static DatasetNestedAttribute longer(DatasetNestedAttribute column, DatasetNestedAttribute current) {
        return current == null || column.name().length() > current.name().length() ? column : current;
    }

    /** Whether {@code name} is a field below the elements of {@code column}, or an object that holds one. */
    private static boolean holds(DatasetNestedAttribute column, Attribute name) {
        String relative = name.name().substring(column.name().length() + 1);
        SortedMap<String, List<DatasetField>> childFields = column.childFields();
        return childFields.containsKey(relative) || childFields.keySet().stream().anyMatch(path -> path.startsWith(relative + "."));
    }

    private static Attribute datasetChild(
        UnresolvedAttribute attribute,
        DatasetNestedAttribute column,
        List<Attribute> output,
        Set<String> assigned
    ) {
        String relative = attribute.name().substring(column.name().length() + 1);
        DatasetField field = datasetField(column, relative, attribute);
        if (assigned.contains(column.name())
            || assigned.contains(attribute.name())
            || output.stream().anyMatch(other -> other.synthetic() == false && other.name().equals(attribute.name()))) {
            throw error(attribute, "NESTED_ANY cannot use [" + attribute.name() + "]: a column of that name replaces it here");
        }
        if (field == null) {
            return new ReferenceAttribute(attribute.source(), null, attribute.name(), DataType.OBJECT, Nullability.TRUE, null, true);
        }
        if (field.dataType() == DataType.UNSUPPORTED) {
            return new UnsupportedAttribute(
                attribute.source(),
                attribute.name(),
                new UnsupportedEsField(attribute.name(), List.of(field.typeName()))
            );
        }
        return new ReferenceAttribute(attribute.source(), null, attribute.name(), field.dataType(), Nullability.TRUE, null, true);
    }

    /**
     * The field {@code relative}, a path below an element of {@code column}, names, or {@code null} for an object or an unknown path. A
     * path that two fields share is refused here, so only a query that reads it fails.
     */
    private static DatasetField datasetField(DatasetNestedAttribute column, String relative, Expression reader) {
        List<DatasetField> fields = column.childFields().get(relative);
        if (fields == null) {
            return null;
        }
        if (fields.size() > 1) {
            throw error(reader, "NESTED_ANY cannot read [" + column.name() + "]: more than one field has the path [" + relative + "]");
        }
        return fields.getFirst();
    }

    /** The list column of {@code input} that a child read below a dataset's list names, or {@code null} for another attribute. */
    private static DatasetNestedAttribute datasetColumn(Attribute attribute, LogicalPlan input) {
        if (attribute.getClass() != ReferenceAttribute.class || attribute.synthetic() == false) {
            return null;
        }
        return datasetOwner(attribute, input.output());
    }

    /** Whether the predicate names a dataset's list column, or reads a field of one. */
    private static boolean readsDataset(NestedAny nested, LogicalPlan input) {
        if (nested.collection() instanceof DatasetNestedAttribute) {
            return true;
        }
        boolean[] reads = { false };
        nested.body().forEachDown(Attribute.class, attribute -> reads[0] |= datasetColumn(attribute, input) != null);
        return reads[0];
    }

    /**
     * Binds a predicate over the elements of a dataset's list column. Each name it reads must be a field of the elements of one
     * column, and a value: a struct, a list or a map is not.
     * <p>
     * TODO: One path. Nothing here is about a dataset but the types. Take a {@link NestedAttribute} here, and ask its
     * {@code ChildTypes} for the type of each name the predicate reads, so that the same binding also serves a column whose
     * children cannot be listed, as those of {@code flattened} and of a map are. The child fields are for
     * {@code NESTED_EXPAND}, which needs all of them. {@code ChildTypes} cannot yet tell a struct from a path that does not
     * exist, nor say that a child is a list, a map, or a path two fields share, and this binding asks all three. The path of
     * the predicate is then the column's field path, which for a list below an element is not the field's own name.
     */
    private static Expression bindDataset(NestedAny nested, LogicalPlan input, Configuration configuration) {
        Expression body = nested.body();
        DatasetNestedAttribute named = nested.collection() instanceof DatasetNestedAttribute column && column.isExpandable()
            ? column
            : null;
        if (nested.collection() != null && named == null) {
            throw notACollection(nested);
        }
        Map<String, Attribute> attributes = new LinkedHashMap<>();
        body.forEachDown(Attribute.class, attribute -> attributes.putIfAbsent(attribute.name(), attribute));
        PredicatePath path = new PredicatePath(nested, named == null ? null : named.name());
        DatasetNestedAttribute column = named;
        List<Attribute> channels = new ArrayList<>();
        Map<String, Attribute> channelsByName = new HashMap<>();
        List<String> relativePaths = new ArrayList<>();
        for (Attribute attribute : attributes.values()) {
            DatasetNestedAttribute list = datasetColumn(attribute, input);
            if (list == null) {
                throw outsideScope(nested, attribute);
            }
            path.read(list.name(), attribute.name());
            column = list;
            String relative = attribute.name().substring(list.name().length() + 1);
            DatasetField read = datasetField(list, relative, nested);
            requireValue(nested, attribute.name(), read != null && read.kind() == DatasetField.Kind.VALUE);
            Attribute channel = list.field().name().equals(list.name())
                ? attribute
                : attribute.withName(list.field().name() + "." + relative);
            channels.add(channel);
            channelsByName.put(attribute.name(), channel);
            relativePaths.add(relative);
        }
        path.require();
        body.forEachDown(FullTextFunction.class, function -> {
            throw error(
                nested,
                "NESTED_ANY cannot use [" + function.functionName() + "] over a dataset list: full-text search is not supported there"
            );
        });
        Expression bound = body.transformUp(Attribute.class, attribute -> channelsByName.getOrDefault(attribute.name(), attribute));
        return new NestedPredicate(nested.source(), column.field().name(), bound, channels, relativePaths, null, configuration);
    }

    /**
     * The private schema attribute a body attribute reads: itself, or for a child whose type conflicts across indices, or a cast of
     * one, the schema attribute named by its parent. {@code null} for a name outside the nested scope.
     */
    private static FieldAttribute schemaOf(FieldAttribute field, Map<String, FieldAttribute> schema) {
        FieldAttribute named = field.parentName() == null ? null : schema.get(field.parentName());
        if (named != null) {
            return named;
        }
        return field.field() instanceof NestedScopeField ? field : null;
    }

    private static String publicName(FieldAttribute field) {
        return field.name().substring(NestedScopeField.PREFIX.length());
    }

    private static VerificationException lookupError(NestedAny nested, String name) {
        return error(
            nested,
            "NESTED_ANY cannot read [" + name + "] from a LOOKUP JOIN index; that index's documents are not the rows being read"
        );
    }

    /**
     * The rules every source of nested fields shares, an index or a dataset. A predicate reads fields of one nested path, the one it
     * names when it names one, and each field it reads is a value.
     */
    private static final class PredicatePath {
        private final NestedAny nested;
        private final String named;
        private String path;

        PredicatePath(NestedAny nested, String named) {
            this.nested = nested;
            this.named = named;
            this.path = named;
        }

        void read(String fieldPath, String field) {
            if (named != null && named.equals(fieldPath) == false) {
                throw error(nested, "NESTED_ANY cannot read [" + field + "]: it is a field of [" + fieldPath + "], not of [" + named + "]");
            }
            if (path != null && path.equals(fieldPath) == false) {
                throw error(nested, "NESTED_ANY requires one nested path");
            }
            path = fieldPath;
        }

        String require() {
            if (path == null) {
                throw error(nested, "NESTED_ANY requires a mapped nested field");
            }
            return path;
        }
    }

    private static void requireValue(NestedAny nested, String name, boolean value) {
        if (value == false) {
            throw error(nested, "NESTED_ANY requires a predicate over nested fields, not [" + name + "]");
        }
    }

    private static VerificationException outsideScope(NestedAny nested, Attribute attribute) {
        return error(nested, "Field [" + attribute.name() + "] is outside the nested scope");
    }

    private static VerificationException notACollection(NestedAny nested) {
        return error(nested, "NESTED_ANY requires a nested collection first, not [" + nested.collection().sourceText() + "]");
    }

    private static VerificationException error(Expression expression, String message) {
        return new VerificationException(List.of(Failure.fail(expression, message)));
    }
}
