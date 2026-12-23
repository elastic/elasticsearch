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
import org.elasticsearch.xpack.esql.core.expression.IndexNestedAttribute;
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
import org.elasticsearch.xpack.esql.core.type.UnionTypeEsField;
import org.elasticsearch.xpack.esql.core.type.UnsupportedEsField;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.expression.function.fulltext.FullTextFunction;
import org.elasticsearch.xpack.esql.expression.function.fulltext.SingleFieldFullTextFunction;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.DatasetNestedPredicate;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedAny;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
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
 * Binds {@code NESTED_ANY} to the collection column it reads and lowers it to a {@link NestedPredicate} over an index's nested
 * objects, or to a {@link DatasetNestedPredicate} over a dataset's list column. The fields of the nested objects are no
 * columns, so {@link #scope} binds them while attributes are still unresolved, and this rule runs after implicit casting.
 */
public final class BindNestedAny extends ParameterizedRule<LogicalPlan, LogicalPlan, AnalyzerContext> {
    /** The start of the parent name of an attribute that reads a child of an index's nested objects, see {@link #indexChild}. */
    private static final String CHILD_PREFIX = "$$nested_child.";

    /**
     * Whether {@code attribute} reads a child of a nested object. Inside {@code NESTED_ANY} such an attribute, and a cast of it,
     * carries the child's name in the index as its parent name, under a prefix that marks it.
     */
    public static boolean readsChild(FieldAttribute attribute) {
        return attribute.parentName() != null && attribute.parentName().startsWith(CHILD_PREFIX);
    }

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
     * <p>
     * TODO: The scope of a name in #171053 knows what the earlier assignments define, so this tracking goes away with it.
     */
    private static LogicalPlan scopeEval(Eval eval, LogicalPlan input, List<Attribute> childrenOutput) {
        Map<String, Attribute> assigned = new HashMap<>();
        List<Alias> fields = new ArrayList<>();
        for (Alias field : eval.fields()) {
            fields.add((Alias) field.transformUp(NestedAny.class, nested -> scope(nested, input, childrenOutput, assigned)));
            // An earlier pass may have resolved the copy already
            Attribute collection = field.child() instanceof UnresolvedAttribute source
                ? collectionColumn(source.name(), childrenOutput, assigned)
                : field.child() instanceof Attribute column && CollectionColumnBoundary.namesACollection(column) ? column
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
        String argument = collection instanceof NamedExpression named ? named.name() : null;
        // Each name reads one field, which the predicate loads once, however often the body names it
        Map<String, NameId> ids = new HashMap<>();
        return nested.transformUp(UnresolvedAttribute.class, attribute -> {
            if (attribute == collection) {
                return attribute;
            }
            Attribute datasetChild = datasetChild(attribute, output, assigned.keySet());
            if (datasetChild != null) {
                return datasetChild;
            }
            Attribute field = input == null ? null : indexChild(attribute, argument, input, output, assigned, ids);
            return field == null ? attribute : field;
        });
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
        Attribute column = CollectionColumnBoundary.column(output, name);
        return column != null && CollectionColumnBoundary.namesACollection(column) ? column : null;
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
        Map<String, Attribute> assigned,
        Map<String, NameId> ids
    ) {
        String name = attribute.name();
        // The collection itself is a column, also where its name holds a dot
        if (name.equals(argument)) {
            return null;
        }
        if (argument != null && name.startsWith(argument + ".")) {
            Attribute column = collectionColumn(argument, output, assigned);
            return column == null ? null : indexChild(attribute, column, name.substring(argument.length() + 1), input, ids);
        }
        for (int end = name.lastIndexOf('.'); end > 0; end = name.lastIndexOf('.', end - 1)) {
            Attribute column = collectionColumn(name.substring(0, end), output, assigned);
            if (column != null) {
                return indexChild(attribute, column, name.substring(end + 1), input, ids);
            }
        }
        return null;
    }

    /**
     * The field {@code relative} below one nested object of the collection {@code column}, as the column describes it, see
     * {@link NestedEsField#child}: a synthetic attribute with the name the query gives it. Its parent name is the field's name in the
     * index, under {@link #CHILD_PREFIX}, which marks it as a child and which a cast of it keeps. {@code null} if the collection has
     * no such field.
     */
    @Nullable
    private static Attribute indexChild(
        UnresolvedAttribute attribute,
        Attribute column,
        String relative,
        LogicalPlan input,
        Map<String, NameId> ids
    ) {
        IndexNestedAttribute collection = NestedRowChecks.collectionOfTheRows(input, column);
        EsField mapped = collection == null ? null : collection.field().child(relative);
        if (mapped == null) {
            return null;
        }
        if (NestedRowChecks.collectionOfALookupIndex(input, column)) {
            throw lookupError(attribute, attribute.name());
        }
        EsField read = mapped.withWidenedSmallNumeric();
        if (read instanceof UnsupportedEsField unsupported) {
            return new UnsupportedAttribute(attribute.source(), attribute.name(), unsupported);
        }
        String mappedName = CHILD_PREFIX + collection.fieldPath() + "." + relative;
        NameId id = ids.computeIfAbsent(attribute.name(), name -> new NameId());
        return new FieldAttribute(attribute.source(), mappedName, null, attribute.name(), read, Nullability.TRUE, id, true);
    }

    @Override
    public LogicalPlan apply(LogicalPlan plan, AnalyzerContext context) {
        return plan.transformUp(p -> {
            NestedAny nested = find(p);
            if (nested == null) {
                return p;
            }
            if (p instanceof Filter == false && p instanceof Eval == false) {
                throw error(nested, "NESTED_ANY is supported in EVAL and WHERE");
            }
            if (p.childrenResolved() == false) {
                return p;
            }
            LogicalPlan input = p.children().getFirst();
            return p.transformExpressionsOnlyUp(NestedAny.class, any -> {
                // An index's collection is found through its column, which a node without the nested type gives as unsupported.
                // That type is newer than the predicate, so this also covers the nodes that cannot run it.
                if (context.minimumVersion().supports(DataType.DataTypesTransportVersions.ESQL_NESTED_DATA_TYPE) == false
                    && readsDataset(any, input) == false
                    && CollectionColumnBoundary.mapsACollection(input)) {
                    throw error(any, "NESTED_ANY requires all nodes to support the nested type");
                }
                if (context.minimumVersion().supports(NestedPredicate.VERSION) == false) {
                    throw error(any, "NESTED_ANY requires all nodes to support nested predicates");
                }
                if (context.minimumVersion().supports(NestedPredicate.FULL_TEXT) == false
                    && any.body().anyMatch(FullTextFunction.class::isInstance)) {
                    throw error(any, "NESTED_ANY requires all nodes to support full-text functions in its predicate");
                }
                if (NestedRowChecks.mergeBelow(input) != null
                    && readsDataset(any, input) == false
                    && CollectionColumnBoundary.mapsACollection(input)) {
                    String merged = mergedCollection(any, input.output());
                    if (merged != null) {
                        throw error(any, NestedRowChecks.afterAMerge(merged));
                    }
                }
                // An aggregate drops the nested documents before the fields can be bound, so report that first.
                LogicalPlan aggregate = NestedRowChecks.aggregateBelow(input);
                if (aggregate != null) {
                    throw error(any, "NESTED_ANY reads each row's nested documents, so it cannot follow [" + aggregate.sourceText() + "]");
                }
                return any.resolved() ? bind(any, input, context.configuration()) : any;
            });
        });
    }

    private static NestedAny find(LogicalPlan plan) {
        NestedAny[] found = new NestedAny[1];
        plan.forEachExpression(NestedAny.class, nested -> found[0] = nested);
        return found[0];
    }

    /**
     * Both sources find the collection from its column, and read the fields of its nested objects as the column describes them: a
     * dataset's {@link NestedAttribute}, and an index's from the children of its field, see {@link NestedEsField#child}.
     * <p>
     * TODO: One path. The two still bind apart, see {@link #bindDataset} and {@link #checkSearchesChildren}, and
     * elastic/esql-planning#3239.
     */
    private static Expression bind(NestedAny nested, LogicalPlan input, Configuration configuration) {
        Expression body = nested.body();
        if (readsDataset(nested, input)) {
            return bindDataset(nested, input, configuration);
        }
        String collection = collection(nested, input);
        Schema schema = Schema.of(input.output());
        Reads reads = readChildren(nested, body, collection, schema);
        if (schema.paths().stream().anyMatch(path -> reads.path().startsWith(path + "."))) {
            throw error(nested, "NESTED_ANY supports one nesting level");
        }
        rejectFieldsOfTheParent(nested, reads, schema);
        Inputs inputs = inputs(nested, reads, schema);
        checkSearchesChildren(nested, body);
        Expression bound = body.transformUp(Attribute.class, attribute -> inputs.replacement().getOrDefault(attribute.id(), attribute));
        return new NestedPredicate(nested.source(), reads.path(), bound, inputs.channels(), inputs.relativePaths(), null, configuration);
    }

    /**
     * Each full-text function of {@code body} must search a field of the nested objects, which Lucene then searches in each child
     * document. Anything else, such as an expression over a child, is an error.
     * <p>
     * TODO: One path. Only an index has this rule, and a dataset refuses full-text search in {@link #bindDataset}. With one
     * path, whether a child can be searched is a question for the source of the {@link NestedAttribute}, see
     * elastic/esql-planning#3239.
     */
    private static void checkSearchesChildren(NestedAny nested, Expression body) {
        body.forEachDown(SingleFieldFullTextFunction.class, function -> {
            if (function.field() instanceof FieldAttribute child && readsChild(child)) {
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
     * A name that one index maps as a child and another as a field of the parent documents, such as a runtime field, is not a
     * nested field in every index. The field of the parent holds one value per parent document, not one per nested document, so the
     * predicate cannot read it. The collection column says which names those are, so dropping or renaming the column of the field of
     * the parent does not hide it.
     */
    private static void rejectFieldsOfTheParent(NestedAny nested, Reads reads, Schema schema) {
        for (Attribute attribute : reads.children().values()) {
            String name = readOf((FieldAttribute) attribute, schema).name();
            if (schema.parentFields().contains(name)) {
                throw error(
                    nested,
                    "NESTED_ANY cannot read ["
                        + name
                        + "]: it is a field of the parent documents in some indices; exclude those indices to read the nested field"
                );
            }
        }
    }

    /**
     * What the collection columns of the input say of the fields of their nested objects: each field by its name in the index, the
     * paths of the nested objects, and the fields of the parent documents named under a nested object. The fields the predicate
     * reads are bound by {@link #scope}, so this only describes them.
     */
    private record Schema(Map<String, Child> byName, Set<String> paths, Set<String> parentFields) {
        static Schema of(List<Attribute> columns) {
            Schema schema = new Schema(new HashMap<>(), new HashSet<>(), new HashSet<>());
            for (Attribute column : columns) {
                if (NestedAttribute.of(column) instanceof IndexNestedAttribute collection) {
                    schema.addCollection(collection.fieldPath(), collection.field());
                }
            }
            return schema;
        }

        private void addCollection(String path, NestedEsField collection) {
            paths.add(path);
            EsField.forEachMappedField(path, collection.getProperties(), field -> true, (parent, name, field) -> parentFields.add(name));
            addChildren(path, path, collection.children());
        }

        /**
         * Adds {@code fields}, named under {@code name}, as fields of the nested objects at {@code path}. A nested object inside is
         * another path, and the fields of its properties are those of {@code path}, as another index maps them.
         */
        private void addChildren(String name, String path, Map<String, EsField> fields) {
            for (Map.Entry<String, EsField> entry : fields.entrySet()) {
                String childName = name + "." + entry.getKey();
                EsField field = entry.getValue();
                // Widened as the bound attribute is, see indexChild
                add(childName, new Child(field.withWidenedSmallNumeric(), path, null));
                if (field instanceof NestedEsField inner) {
                    addCollection(childName, inner);
                }
                addChildren(childName, path, field.getProperties());
            }
        }

        /** Adds a child, which is in conflict when another index nests the same name under another nested object. */
        private void add(String name, Child child) {
            Child other = byName.putIfAbsent(name, child);
            if (other != null && other.path().equals(child.path()) == false) {
                String conflict = "its nested path is [" + child.path() + "] in some indices but [" + other.path() + "] in others";
                byName.put(name, new Child(other.field(), other.path(), conflict));
            }
        }
    }

    /**
     * A field of the nested objects: its field, the nested object that holds it, and how the indices disagree on that object, or
     * {@code null} if they agree.
     */
    private record Child(EsField field, String path, @Nullable String conflict) {
        boolean isValue() {
            return field.getDataType() != DataType.OBJECT && field instanceof NestedEsField == false;
        }
    }

    /** A field of the nested objects that the body reads: its name in the index, and what the collection says of it. */
    private record Read(String name, Child child) {}

    /**
     * The field of the nested objects that a body attribute reads: the one its parent name names, which a cast of a child keeps, see
     * {@link #indexChild}. {@code null} for a name outside the nested scope.
     */
    @Nullable
    private static Read readOf(FieldAttribute field, Schema schema) {
        if (readsChild(field) == false) {
            return null;
        }
        String name = field.parentName().substring(CHILD_PREFIX.length());
        Child child = schema.byName().get(name);
        return child == null ? null : new Read(name, child);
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
            Read read = field == null ? null : readOf(field, schema);
            if (read != null) {
                if (field.hasTypeConflicts()) {
                    throw error(field, ((UnsupportedAttribute) field.flagTypeConflicts()).unresolvedMessage());
                }
                if (read.child().conflict() != null) {
                    throw error(nested, "NESTED_ANY cannot read [" + read.name() + "]: " + read.child().conflict());
                }
                path.read(read.child().path(), read.name());
                children.put(attribute.id(), attribute);
            } else if (CollectionColumnBoundary.namesACollection(attribute)) {
                requireValue(nested, attribute.name(), false);
            } else {
                throw outsideScope(nested, attribute);
            }
        }
        return new Reads(path.require(), children);
    }

    /** What the predicate loads from each child, and what its body reads in place of the attribute that named it. */
    private record Inputs(List<Attribute> channels, List<String> relativePaths, Map<NameId, Attribute> replacement) {}

    /**
     * Each field is loaded from the nested documents by its path below the nested object. A channel is named by the field's name in
     * the index, whatever the query calls the collection: a search or a pushed comparison of it queries the field by that name.
     */
    private static Inputs inputs(NestedAny nested, Reads reads, Schema schema) {
        List<Attribute> channels = new ArrayList<>();
        List<String> relativePaths = new ArrayList<>();
        Map<NameId, Attribute> replacement = new HashMap<>();
        for (Attribute attribute : reads.children().values()) {
            FieldAttribute field = (FieldAttribute) attribute;
            Read read = readOf(field, schema);
            requireValue(nested, read.name(), read.child().isValue());
            relativePaths.add(read.name().substring(reads.path().length() + 1));
            FieldAttribute child = field.field() instanceof UnionTypeEsField
                ? field
                : new FieldAttribute(
                    attribute.source(),
                    read.name().substring(0, read.name().lastIndexOf('.')),
                    null,
                    read.name(),
                    read.child().field()
                );
            channels.add(child);
            replacement.put(attribute.id(), child);
        }
        return new Inputs(channels, relativePaths, replacement);
    }

    /**
     * The path of the collection the predicate names, or {@code null} when it names none and its fields name the path. The collection
     * is the column the argument resolved to.
     */
    private static String collection(NestedAny nested, LogicalPlan input) {
        Expression named = nested.collection();
        if (named == null) {
            return null;
        }
        if (named instanceof Attribute column && NestedRowChecks.collectionOfALookupIndex(input, column)) {
            throw lookupError(nested, column.name());
        }
        IndexNestedAttribute collection = named instanceof Attribute column ? NestedRowChecks.collectionOfTheRows(input, column) : null;
        if (collection != null) {
            return collection.fieldPath();
        }
        if (named instanceof FieldAttribute field && field.hasTypeConflicts()) {
            throw error(field, ((UnsupportedAttribute) field.flagTypeConflicts()).unresolvedMessage());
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
    /**
     * The name of the collection column of {@code output} that {@code nested} reads: its collection argument, or the longest leading
     * part of a name of its body that is one. {@code null} if it reads none.
     */
    @Nullable
    private static String mergedCollection(NestedAny nested, List<Attribute> output) {
        if (nested.collection() instanceof NamedExpression named && isCollection(CollectionColumnBoundary.column(output, named.name()))) {
            return named.name();
        }
        String[] found = { null };
        nested.body().forEachDown(UnresolvedAttribute.class, attribute -> {
            String name = attribute.name();
            for (int end = name.lastIndexOf('.'); found[0] == null && end > 0; end = name.lastIndexOf('.', end - 1)) {
                if (isCollection(CollectionColumnBoundary.column(output, name.substring(0, end)))) {
                    found[0] = name.substring(0, end);
                }
            }
        });
        return found[0];
    }

    private static boolean isCollection(@Nullable Attribute column) {
        return column != null && column.dataType() == DataType.NESTED;
    }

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
     * exist, nor say that a child is a list, a map, or a path two fields share, and this binding asks all three. See
     * elastic/esql-planning#3239.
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
            Attribute channel = list.fieldPath().equals(list.name()) ? attribute : attribute.withName(list.fieldPath() + "." + relative);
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
        return new DatasetNestedPredicate(
            nested.source(),
            column.fieldPath(),
            bound,
            channels,
            relativePaths,
            column.field().withChildFields(Set.copyOf(relativePaths)::contains),
            configuration
        );
    }

    private static VerificationException lookupError(Expression at, String name) {
        return error(
            at,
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
