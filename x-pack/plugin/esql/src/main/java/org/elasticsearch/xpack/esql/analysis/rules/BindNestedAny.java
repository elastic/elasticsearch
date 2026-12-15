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
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedAttribute;
import org.elasticsearch.xpack.esql.core.expression.UnsupportedAttribute;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.NestedScopeField;
import org.elasticsearch.xpack.esql.core.type.TypeConflictedField;
import org.elasticsearch.xpack.esql.core.type.UnionTypeEsField;
import org.elasticsearch.xpack.esql.core.type.UnsupportedEsField;
import org.elasticsearch.xpack.esql.expression.function.fulltext.FullTextFunction;
import org.elasticsearch.xpack.esql.expression.function.fulltext.SingleFieldFullTextFunction;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedAny;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.join.IndependentSubqueryJoin;
import org.elasticsearch.xpack.esql.rule.ParameterizedRule;
import org.elasticsearch.xpack.esql.session.Configuration;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Binds {@code NESTED_ANY} to the private nested schema and lowers it to a {@link NestedPredicate}. Name resolution ignores
 * that schema, so {@link #scope} runs while attributes are still unresolved and this rule runs after implicit casting.
 */
public final class BindNestedAny extends ParameterizedRule<LogicalPlan, LogicalPlan, AnalyzerContext> {
    /**
     * Rewrites nested names inside {@code NESTED_ANY} onto the private schema. Leaves every other name unresolved. A name under a
     * collection that the input has as a column is a member of that collection, whatever other columns are called. Where the input
     * has no such column, a column the query defines with the child's name replaces the child, as a later definition does everywhere
     * else, so that is an error; the parent column of a runtime field that shares the child's name does not, as some indices own the
     * name one way and some the other.
     */
    public static LogicalPlan scope(LogicalPlan plan, List<Attribute> childrenOutput) {
        if (plan.expressions().stream().noneMatch(expression -> expression.anyMatch(NestedAny.class::isInstance))) {
            return plan;
        }
        LogicalPlan input = plan.children().size() == 1 ? plan.children().getFirst() : null;
        Names names = new Names(childrenOutput, input == null ? Map.of() : NestedReference.references(input), input);
        if (plan instanceof Eval eval) {
            return scopeEval(eval, names);
        }
        return plan.transformExpressionsOnlyUp(NestedAny.class, nested -> scope(nested, names, Set.of(), Map.of()));
    }

    /**
     * The columns the names of a {@code NESTED_ANY} resolve against, the nested collection columns among them, and the plan that
     * produces them, or {@code null} when the command has several children.
     */
    private record Names(List<Attribute> output, Map<NameId, String> references, @Nullable LogicalPlan input) {
        /** The path of the collection that the column of the input called {@code name} is, or {@code null} if it is none. */
        @Nullable
        String collectionColumn(String name) {
            if (input == null) {
                return null;
            }
            for (Attribute column : input.output()) {
                if (column.name().equals(name)) {
                    return references.get(column.id());
                }
            }
            return null;
        }
    }

    /** Each assignment sees the columns the earlier assignments of the same {@code EVAL} define. */
    private static LogicalPlan scopeEval(Eval eval, Names names) {
        if (eval.fields().stream().noneMatch(field -> field.anyMatch(NestedAny.class::isInstance))) {
            return eval;
        }
        Set<String> assigned = new HashSet<>();
        Map<String, String> aliases = new HashMap<>();
        List<Alias> fields = new ArrayList<>();
        for (Alias field : eval.fields()) {
            Map<String, String> before = Map.copyOf(aliases);
            fields.add((Alias) field.transformUp(NestedAny.class, nested -> scope(nested, names, assigned, before)));
            String path = field.child() instanceof UnresolvedAttribute source
                ? collectionOf(source.name(), names, assigned, aliases)
                : null;
            assigned.add(field.name());
            aliases.remove(field.name());
            if (path != null) {
                aliases.put(field.name(), path);
            }
        }
        return fields.equals(eval.fields()) ? eval : new Eval(eval.source(), eval.child(), fields);
    }

    /** The path of the collection that a column called {@code name} is, where an earlier assignment of the same EVAL may define it. */
    @Nullable
    private static String collectionOf(String name, Names names, Set<String> assigned, Map<String, String> aliases) {
        if (aliases.containsKey(name)) {
            return aliases.get(name);
        }
        return assigned.contains(name) ? null : names.collectionColumn(name);
    }

    /**
     * Inside {@code NESTED_ANY(collection, ...)} the collection is the column of exactly that name, wherever that column came from,
     * and the names of its fields are read through it: other columns of the row, whatever they are called, never change what a
     * name of the condition reads. Without a collection argument a name is a field of the nested object it names, and the column of
     * the collection has to be there, with that name.
     */
    private static Expression scope(NestedAny nested, Names names, Set<String> assigned, Map<String, String> aliases) {
        Expression collection = nested.collection();
        String argument = collection instanceof UnresolvedAttribute unresolved ? unresolved.name() : null;
        return nested.transformUp(UnresolvedAttribute.class, attribute -> {
            if (attribute == collection && isNoColumn(attribute.name(), names, assigned)) {
                return attribute;
            }
            Dereferenced dereferenced;
            if (collection == null) {
                dereferenced = dereference(attribute, names, assigned, aliases);
            } else if (argument != null) {
                dereferenced = dereferenceUnder(attribute, argument, names, assigned, aliases);
            } else {
                // The collection and the names under it were bound together; a name left can only be a mapped field of it.
                dereferenced = new Dereferenced(attribute, false);
            }
            Attribute field = nestedField(dereferenced.attribute(), names, assigned, dereferenced.viaColumn());
            return field == null ? attribute : field;
        });
    }

    /** A name with its leading collection column replaced by the collection, and whether a collection column matched at all. */
    private record Dereferenced(UnresolvedAttribute attribute, boolean viaColumn) {}

    /**
     * Replaces the leading collection column of a name by the collection it stands for, trying the whole name first and then shorter
     * prefixes. At each length a column that an earlier assignment of the same {@code EVAL} made is looked at before the columns of
     * the input, which an assignment of the same name has replaced. A collection restored to its mapped name matches, though the
     * name stays the same.
     */
    private static Dereferenced dereference(UnresolvedAttribute attribute, Names names, Set<String> assigned, Map<String, String> aliases) {
        String name = attribute.name();
        for (int end = name.length(); end > 0; end = name.lastIndexOf('.', end - 1)) {
            Dereferenced dereferenced = dereference(attribute, end, names, assigned, aliases);
            if (dereferenced != null) {
                return dereferenced;
            }
        }
        return new Dereferenced(attribute, false);
    }

    /**
     * Replaces the collection argument {@code argument} at the start of a name by the collection it stands for. A name that is
     * not the argument or under it is left as it is: it can only be the mapped name of a field of the collection.
     */
    private static Dereferenced dereferenceUnder(
        UnresolvedAttribute attribute,
        String argument,
        Names names,
        Set<String> assigned,
        Map<String, String> aliases
    ) {
        String name = attribute.name();
        if (name.equals(argument) || name.startsWith(argument + ".")) {
            Dereferenced dereferenced = dereference(attribute, argument.length(), names, assigned, aliases);
            if (dereferenced != null) {
                return dereferenced;
            }
        }
        return new Dereferenced(attribute, false);
    }

    /** The name with its first {@code end} characters replaced by the collection that column stands for, or {@code null} if none. */
    @Nullable
    private static Dereferenced dereference(
        UnresolvedAttribute attribute,
        int end,
        Names names,
        Set<String> assigned,
        Map<String, String> aliases
    ) {
        String name = attribute.name();
        String prefix = name.substring(0, end);
        String path = aliases.get(prefix);
        if (path == null && assigned.contains(prefix) == false) {
            path = names.collectionColumn(prefix);
        }
        if (path == null) {
            return null;
        }
        return new Dereferenced(
            path.equals(prefix) ? attribute : new UnresolvedAttribute(attribute.source(), path + name.substring(end)),
            true
        );
    }

    /** Whether an earlier assignment of the same {@code EVAL} defines {@code name} or a column it is the parent of. */
    private static boolean assignedAgain(String name, Set<String> assigned) {
        return assigned.stream().anyMatch(a -> name.equals(a) || name.startsWith(a + "."));
    }

    /**
     * Whether no column of the input has the name an explicit collection argument gives. The private schema still describes a
     * collection whose column was renamed or dropped, but the name is no longer one that the collection can be read by. Left
     * unresolved, it is reported like any unknown column.
     */
    private static boolean isNoColumn(String name, Names names, Set<String> assigned) {
        return names.input() != null
            && assigned.contains(name) == false
            && names.output().stream().noneMatch(column -> column.synthetic() == false && column.name().equals(name));
    }

    /**
     * Whether the input has the column of the collection under its own name, and no earlier assignment of the same {@code EVAL}
     * replaced it. A name under it is then a member of the collection, whatever other columns are called.
     */
    private static boolean isCollectionColumn(String path, Names names, Set<String> assigned) {
        return names.input() != null && assignedAgain(path, assigned) == false && path.equals(names.collectionColumn(path));
    }

    /**
     * Whether the input has no column called {@code path} that is that collection, so a name under it is not a field of a nested
     * object that the rows have. A collection inside another collection has no column of its own, and is left to the check for one
     * nesting level.
     */
    private static boolean isWithoutCollectionColumn(String path, Names names, Set<String> assigned) {
        if (names.input() == null) {
            return false;
        }
        if (assignedAgain(path, assigned)) {
            return true;
        }
        if (path.equals(names.collectionColumn(path))) {
            return false;
        }
        return names.output()
            .stream()
            .noneMatch(
                a -> a instanceof FieldAttribute field
                    && field.field() instanceof NestedScopeField other
                    && path.startsWith(other.path() + ".")
            );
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
                return any.resolved() ? bind(any, input, context.configuration()) : any;
            });
        });
    }

    private static NestedAny find(LogicalPlan plan) {
        NestedAny[] found = new NestedAny[1];
        plan.forEachExpression(NestedAny.class, nested -> found[0] = nested);
        return found[0];
    }

    private static Expression bind(NestedAny nested, LogicalPlan input, Configuration configuration) {
        Expression body = nested.body();
        String collection = collection(nested, input);
        Schema schema = Schema.of(input.output());
        Reads reads = readChildren(nested, body, collection, schema);
        if (schema.paths().stream().anyMatch(path -> reads.path().startsWith(path + "."))) {
            throw error(nested, "NESTED_ANY supports one nesting level");
        }
        rejectRuntimeFields(nested, reads, schema, input);
        Inputs inputs = inputs(nested, input, reads, schema);
        checkSearchesChildren(nested, body);
        Expression bound = body.transformUp(Attribute.class, attribute -> inputs.replacement().getOrDefault(attribute.id(), attribute));
        return new NestedPredicate(nested.source(), reads.path(), bound, inputs.channels(), inputs.relativePaths(), null, configuration);
    }

    /**
     * Each full-text function of {@code body} must search a field of the nested objects, which Lucene then searches in each child
     * document. Anything else, such as an expression over a child, is an error.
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
     * Whether a column the query defined has this name. The column of a runtime field of the parent documents that shares the
     * child's name is not one: it is beside the child, not a replacement of it.
     */
    private static boolean queryColumnReplaces(List<Attribute> output, String name) {
        for (Attribute column : output) {
            if (column.synthetic() || column.name().equals(name) == false) {
                continue;
            }
            if (column instanceof FieldAttribute field
                && field.field() instanceof NestedScopeField == false
                && namesAParentRuntimeField(output, name)) {
                continue;
            }
            return true;
        }
        return false;
    }

    /** The private nested schema in the plan's output, by name, and the paths of the nested objects it describes. */
    private record Schema(Map<String, FieldAttribute> byName, Set<String> paths) {
        static Schema of(List<Attribute> output) {
            Map<String, FieldAttribute> byName = new HashMap<>();
            Set<String> paths = new HashSet<>();
            for (Attribute attribute : output) {
                if (attribute instanceof FieldAttribute field && field.field() instanceof NestedScopeField scope) {
                    byName.put(field.name(), field);
                    paths.add(scope.path());
                }
            }
            return new Schema(byName, paths);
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
        String path = collection;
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
                if (path != null && path.equals(scope.path()) == false) {
                    throw error(nested, "NESTED_ANY requires one nested path");
                }
                path = scope.path();
                children.put(attribute.id(), attribute);
            } else {
                throw error(nested, "Field [" + attribute.name() + "] is outside the nested scope");
            }
        }
        if (path == null) {
            throw error(nested, "NESTED_ANY requires a mapped nested field");
        }
        return new Reads(path, children);
    }

    /** What the predicate loads from each child, and what its body reads in place of the attribute that named it. */
    private record Inputs(List<Attribute> channels, List<String> relativePaths, Map<NameId, Attribute> replacement) {}

    private static Inputs inputs(NestedAny nested, LogicalPlan input, Reads reads, Schema schema) {
        List<Attribute> channels = new ArrayList<>();
        List<String> relativePaths = new ArrayList<>();
        Map<NameId, Attribute> replacement = new HashMap<>();
        for (Attribute attribute : reads.children().values()) {
            FieldAttribute field = (FieldAttribute) attribute;
            FieldAttribute read = schemaOf(field, schema.byName());
            NestedScopeField scope = (NestedScopeField) read.field();
            if (scope.kind() != NestedScopeField.Kind.VALUE) {
                throw error(nested, "NESTED_ANY requires a predicate over nested fields, not [" + publicName(read) + "]");
            }
            if (NestedRowChecks.fromLookupIndex(input, read.id())) {
                throw lookupError(nested, publicName(read));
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
        return new Inputs(channels, relativePaths, replacement);
    }

    /** The named collection, or {@code null} when the predicate's fields name the path. */
    private static String collection(NestedAny nested, LogicalPlan input) {
        Expression named = nested.collection();
        if (named == null) {
            return null;
        }
        if (named instanceof FieldAttribute field
            && field.field() instanceof NestedScopeField scope
            && scope.kind() == NestedScopeField.Kind.COLLECTION) {
            if (scope.conflict() != null) {
                throw error(nested, "NESTED_ANY cannot read [" + scope.path() + "]: " + scope.conflict());
            }
            if (NestedRowChecks.fromLookupIndex(input, field.id())) {
                throw lookupError(nested, scope.path());
            }
            return scope.path();
        }
        throw error(nested, "NESTED_ANY requires a nested collection first, not [" + named.sourceText() + "]");
    }

    private static Attribute nestedField(UnresolvedAttribute attribute, Names names, Set<String> assigned, boolean viaColumn) {
        List<Attribute> output = names.output();
        String scopedName = NestedScopeField.PREFIX + attribute.name();
        for (Attribute candidate : output) {
            if (candidate instanceof FieldAttribute field
                && field.name().equals(scopedName)
                && field.field() instanceof NestedScopeField scope) {
                boolean member = viaColumn || isCollectionColumn(scope.path(), names, assigned);
                if (member == false && (assigned.contains(attribute.name()) || queryColumnReplaces(output, attribute.name()))) {
                    throw error(attribute, "NESTED_ANY cannot use [" + attribute.name() + "]: a column of that name replaces it here");
                }
                if (member == false && isWithoutCollectionColumn(scope.path(), names, assigned)) {
                    return null;
                }
                if (scope.leaf() instanceof UnsupportedEsField unsupported) {
                    return new UnsupportedAttribute(attribute.source(), attribute.name(), unsupported);
                }
                EsField read = scope.leaf() instanceof TypeConflictedField ? scope.leaf() : field.field();
                return new FieldAttribute(
                    attribute.source(),
                    field.name(),
                    null,
                    attribute.name(),
                    read,
                    field.nullable(),
                    field.id(),
                    true
                );
            }
        }
        String conflict = null;
        boolean collection = false;
        for (Attribute candidate : output) {
            if (candidate instanceof FieldAttribute field
                && field.field() instanceof NestedScopeField scope
                && scope.path().equals(attribute.name())) {
                collection = true;
                if (scope.conflict() != null) {
                    conflict = scope.conflict();
                }
            }
        }
        if (collection == false) {
            return null;
        }
        NestedScopeField scope = new NestedScopeField(
            attribute.name(),
            DataType.SOURCE,
            Map.of(),
            attribute.name(),
            NestedScopeField.Kind.COLLECTION,
            conflict,
            null
        );
        return new FieldAttribute(attribute.source(), NestedScopeField.NAMESPACE, null, scopedName, scope, true);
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

    private static VerificationException error(Expression expression, String message) {
        return new VerificationException(List.of(Failure.fail(expression, message)));
    }
}
