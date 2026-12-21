/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.session;

import org.elasticsearch.common.regex.Regex;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.core.expression.EmptyAttribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedAttribute;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedPattern;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedStar;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedTimestamp;
import org.elasticsearch.xpack.esql.core.util.Holder;
import org.elasticsearch.xpack.esql.expression.UnresolvedNamePattern;
import org.elasticsearch.xpack.esql.expression.function.UnresolvedFunction;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Earliest;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Latest;
import org.elasticsearch.xpack.esql.expression.function.fulltext.Match;
import org.elasticsearch.xpack.esql.expression.function.fulltext.MatchPhrase;
import org.elasticsearch.xpack.esql.expression.function.grouping.TBucket;
import org.elasticsearch.xpack.esql.expression.function.grouping.TStep;
import org.elasticsearch.xpack.esql.expression.function.scalar.date.TRange;
import org.elasticsearch.xpack.esql.expression.predicate.logical.BinaryLogic;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.CompoundOutputEval;
import org.elasticsearch.xpack.esql.plan.logical.Dedup;
import org.elasticsearch.xpack.esql.plan.logical.Describe;
import org.elasticsearch.xpack.esql.plan.logical.Drop;
import org.elasticsearch.xpack.esql.plan.logical.Enrich;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.FillNull;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.Fork;
import org.elasticsearch.xpack.esql.plan.logical.Highlight;
import org.elasticsearch.xpack.esql.plan.logical.InlineStats;
import org.elasticsearch.xpack.esql.plan.logical.Keep;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.MergePlan;
import org.elasticsearch.xpack.esql.plan.logical.MetricsInfo;
import org.elasticsearch.xpack.esql.plan.logical.MvExpand;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.OrderBy;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.RegexExtract;
import org.elasticsearch.xpack.esql.plan.logical.Rename;
import org.elasticsearch.xpack.esql.plan.logical.Row;
import org.elasticsearch.xpack.esql.plan.logical.TopN;
import org.elasticsearch.xpack.esql.plan.logical.TsInfo;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedEqlRelation;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedIpLocation;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedMetadata;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedRelation;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedSourceRelation;
import org.elasticsearch.xpack.esql.plan.logical.inference.Completion;
import org.elasticsearch.xpack.esql.plan.logical.inference.DenseVector;
import org.elasticsearch.xpack.esql.plan.logical.join.IndependentSubqueryJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.Join;
import org.elasticsearch.xpack.esql.plan.logical.join.LookupJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.MarkJoin;
import org.elasticsearch.xpack.esql.session.EsqlSession.PreAnalysisResult;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.function.BiConsumer;

import static org.elasticsearch.xpack.esql.core.util.StringUtils.WILDCARD;

public class FieldNameUtils {

    private static final Set<String> FUNCTIONS_REQUIRING_TIMESTAMP = Set.of(
        TBucket.NAME.toLowerCase(Locale.ROOT),
        TStep.NAME.toLowerCase(Locale.ROOT),
        TRange.NAME.toLowerCase(Locale.ROOT),
        Earliest.NAME.toLowerCase(Locale.ROOT),
        Latest.NAME.toLowerCase(Locale.ROOT)
    );

    // Full-text function-call names whose first argument is the field a no-ON HIGHLIGHT would target. The `:` operator
    // parses to a Match directly, but the MATCH(...) / MATCH_PHRASE(...) call forms are still UnresolvedFunctions here.
    private static final String HIGHLIGHT_MATCH = "match";
    private static final String HIGHLIGHT_MATCH_PHRASE = "match_phrase";

    /**
     * The names the query uses as fields, which a {@code flattened} field may hold as keys, with the names it reads under a collection
     * through a copy of it.
     */
    public static IndexResolver.NamedFields namedFields(LogicalPlan parsed, Set<String> parentPaths) {
        Set<String> names = new HashSet<>();
        parsed.forEachExpressionDown(UnresolvedAttribute.class, ua -> names.add(ua.name()));
        Set<String> behindCopies = new HashSet<>();
        if (hasNestedCommand(parsed)) {
            addNamesReadBehindCopies(parsed, Set.of(), Set.of(), behindCopies);
            behindCopies.removeAll(names);
        }
        return new IndexResolver.NamedFields(names, parentPaths, behindCopies);
    }

    private static boolean hasNestedCommand(LogicalPlan parsed) {
        if (parsed.anyMatch(NestedExpand.class::isInstance)) {
            return true;
        }
        Holder<Boolean> nestedAny = new Holder<>(false);
        parsed.forEachExpressionDown(
            UnresolvedFunction.class,
            function -> nestedAny.set(nestedAny.get() || function.name().equalsIgnoreCase("nested_any"))
        );
        return nestedAny.get();
    }

    /**
     * A key of a {@code flattened} field below a collection that an EVAL or a RENAME made a column of is named by the column, not by
     * the collection: {@code RENAME items AS i | NESTED_EXPAND i | KEEP i.attrs.color}. Index resolution reads the names as the
     * mapping spells them, and makes each such name a key of the collection's private schema. An expansion of the collection has a
     * column for each of its keys, so a key the query does not read would be in the output of {@code KEEP items.*}.
     * <p>
     * So this follows a name only through the copy in force where the query reads it. It walks from the last command to the first:
     * {@code readAfter} holds the names the commands after {@code plan} read, and {@code fromCollectionsAfter} those they read as
     * fields of a collection, through {@code NESTED_ANY} or after {@code NESTED_EXPAND}. An assignment of {@code plan} replaces the
     * names under the column it defines by the same names under its source, so each assignment rewrites a name once. A field of a
     * collection stays one where an assignment defines a column under the collection, as the analyzer reads the field there.
     */
    private static void addNamesReadBehindCopies(
        LogicalPlan plan,
        Set<String> readAfter,
        Set<CollectionRead> fromCollectionsAfter,
        Set<String> names
    ) {
        Set<String> read = new HashSet<>(readAfter);
        Set<CollectionRead> fromCollections = new HashSet<>(fromCollectionsAfter);
        if (plan instanceof NestedExpand expand && expand.bound() == false && expand.target() != null) {
            String collection = expand.target().name();
            read.removeIf(name -> name.startsWith(collection + ".") && readFromCollection(collection, name, fromCollections, names));
        }
        List<Alias> assignments = plan instanceof Eval eval ? eval.fields() : plan instanceof Rename rename ? rename.renamings() : null;
        if (assignments == null) {
            plan.forEachExpression(expression -> addReads(expression, read, fromCollections, names));
        } else {
            // The assignments of one command apply in order, so the last one that defines a name is the one in force after it.
            for (Alias assignment : assignments.reversed()) {
                String column = assignment.name();
                String source = assignment.child() instanceof UnresolvedAttribute attribute ? attribute.name() : null;
                Set<String> under = new HashSet<>();
                read.removeIf(name -> {
                    if (name.startsWith(column + ".")) {
                        under.add(name.substring(column.length()));
                    }
                    return name.equals(column) || name.startsWith(column + ".");
                });
                if (source != null) {
                    for (String suffix : under) {
                        read.add(source + suffix);
                    }
                }
                Set<CollectionRead> copied = new HashSet<>();
                fromCollections.removeIf(field -> {
                    boolean defined = field.collection().equals(column) || field.collection().startsWith(column + ".");
                    if (defined && source != null) {
                        copied.add(new CollectionRead(source + field.collection().substring(column.length()), field.suffix()));
                    }
                    return defined;
                });
                for (CollectionRead field : copied) {
                    fromCollections.add(field);
                    names.add(field.name());
                }
                addReads(assignment.child(), read, fromCollections, names);
            }
        }
        for (LogicalPlan child : plan.children()) {
            addNamesReadBehindCopies(child, read, fromCollections, names);
        }
    }

    /**
     * Adds the names {@code expression} reads. Inside {@code NESTED_ANY} a name is also a field of the collection argument if it is
     * under it, and otherwise of the collection its longest leading part that is a collection column is, which is not known yet, so
     * of each of its leading parts.
     */
    private static void addReads(Expression expression, Set<String> read, Set<CollectionRead> fromCollections, Set<String> names) {
        expression.forEachDown(UnresolvedAttribute.class, attribute -> read.add(attribute.name()));
        expression.forEachDown(UnresolvedFunction.class, function -> {
            if (function.name().equalsIgnoreCase("nested_any") == false) {
                return;
            }
            String argument = function.children().size() > 1 && function.children().getFirst() instanceof UnresolvedAttribute a
                ? a.name()
                : null;
            function.children().getLast().forEachDown(UnresolvedAttribute.class, attribute -> {
                String name = attribute.name();
                if (argument != null && name.startsWith(argument + ".")) {
                    readFromCollection(argument, name, fromCollections, names);
                    return;
                }
                for (int dot = name.indexOf('.'); dot > 0; dot = name.indexOf('.', dot + 1)) {
                    readFromCollection(name.substring(0, dot), name, fromCollections, names);
                }
            });
        });
    }

    private static boolean readFromCollection(String collection, String name, Set<CollectionRead> fromCollections, Set<String> names) {
        fromCollections.add(new CollectionRead(collection, name.substring(collection.length())));
        names.add(name);
        return true;
    }

    /** The field {@code suffix} of the collection a column called {@code collection} is, where the query reads it. */
    private record CollectionRead(String collection, String suffix) {
        String name() {
            return collection + suffix;
        }
    }

    /**
     * Each name under a column that an EVAL or a RENAME made a copy of a collection, under the name it copies: field caps is asked
     * for those, as an expansion or a {@code NESTED_ANY} of the copy reads them.
     * <p>
     * This does not resolve names: it does not ask where a copy is in force, or whether another column hides it. It may return a
     * name the query does not read, but it never misses one. Asking field caps for a name the query does not read changes no column:
     * field caps returns no keys, and the analyzer makes a column only of a field the query reads or of one a wildcard matches, which
     * field caps is asked for anyway.
     */
    private static Set<String> namesBehindEveryCopy(LogicalPlan parsed, Set<String> names) {
        Set<Copy> copies = new HashSet<>();
        parsed.forEachDown(plan -> {
            List<Alias> assignments = plan instanceof Eval eval ? eval.fields()
                : plan instanceof Rename rename ? rename.renamings()
                : List.of();
            for (Alias assignment : assignments) {
                if (assignment.child() instanceof UnresolvedAttribute source) {
                    copies.add(new Copy(assignment.name(), source.name()));
                }
            }
        });
        Set<String> behind = new HashSet<>();
        if (copies.isEmpty()) {
            return behind;
        }
        // Each copy is followed once from each name, so that EVAL a = a.b ends and a name adds at most one name per copy
        for (String name : names) {
            Set<Copy> followed = new HashSet<>();
            Deque<String> pending = new ArrayDeque<>(List.of(name));
            while (pending.isEmpty() == false) {
                String next = pending.pop();
                for (Copy copy : copies) {
                    if (next.startsWith(copy.column() + ".") && followed.add(copy)) {
                        String copied = copy.source() + next.substring(copy.column().length());
                        behind.add(copied);
                        pending.push(copied);
                    }
                }
            }
        }
        behind.removeAll(names);
        return behind;
    }

    /** An EVAL or a RENAME that makes {@code column} a copy of the column {@code source}. */
    private record Copy(String column, String source) {}

    public static PreAnalysisResult resolveFieldNames(LogicalPlan parsed, boolean hasEnriches, boolean includePrefixFields) {
        return addNestedExpand(parsed, collectFieldNames(parsed, hasEnriches, includePrefixFields));
    }

    /**
     * A {@code NESTED_EXPAND} needs the nested field's mapping, which field caps otherwise drops. The result's
     * {@link PreAnalysisResult#nestedScope()} tells the resolution of the main source to keep those fields in a private schema
     * instead of turning them into ordinary columns.
     * <p>
     * An expansion reads every field of its collection, so the name it expands and all the names under it are asked for. Where
     * that name is a copy that an EVAL or a RENAME made, the collection it copies is a name the query reads, which is asked for with
     * the names under it like any other. A {@code NESTED_ANY} reads only the fields it names, which are asked for with the objects
     * that hold them, also under the name a copied collection has in the mapping.
     */
    private static PreAnalysisResult addNestedExpand(LogicalPlan parsed, PreAnalysisResult result) {
        Set<String> collections = new HashSet<>();
        parsed.forEachDown(NestedExpand.class, expand -> {
            if (expand.bound() == false && expand.target() != null) {
                collections.add(expand.target().name());
            }
        });
        // The names NESTED_ANY reads are fields of the nested objects even where an EVAL assigns a column of the same name
        Set<String> children = new HashSet<>();
        parsed.forEachExpressionDown(UnresolvedFunction.class, function -> {
            if (function.name().equalsIgnoreCase("nested_any")) {
                function.forEachDown(UnresolvedAttribute.class, attribute -> children.add(attribute.name()));
            }
        });
        if (collections.isEmpty() && children.isEmpty()) {
            return result;
        }
        if (result.fieldNames().contains(WILDCARD)) {
            return new PreAnalysisResult(result.fieldNames(), result.parentPaths(), true, result.wildcardJoinIndices());
        }
        Set<String> fieldNames = new HashSet<>(result.fieldNames());
        children.addAll(namesBehindEveryCopy(parsed, children));
        for (String name : children) {
            fieldNames.add(name);
            fieldNames.add(name + ".*");
        }
        for (String name : List.copyOf(fieldNames)) {
            fieldNames.addAll(parentPrefixes(name));
        }
        for (String collection : collections) {
            fieldNames.add(collection);
            fieldNames.add(collection + ".*");
            fieldNames.addAll(parentPrefixes(collection));
        }
        return new PreAnalysisResult(fieldNames, result.parentPaths(), true, result.wildcardJoinIndices());
    }

    private static PreAnalysisResult collectFieldNames(LogicalPlan parsed, boolean hasEnriches, boolean includePrefixFields) {

        // The EQL command's output is the whole mapping: its query references fields the ES|QL field-name walk
        // cannot see, and a narrow set risks a zero-column schema for `EQL x "q" | STATS COUNT(*)`, so resolve all
        // fields. A future field-name-narrowing pass could tighten this once the walk understands EQL queries.
        if (parsed.anyMatch(UnresolvedEqlRelation.class::isInstance)) {
            return new PreAnalysisResult(IndexResolver.ALL_FIELDS, Set.of());
        }

        // get the field names from the parsed plan combined with the ENRICH match fields from the ENRICH policy
        List<LogicalPlan> inlinestats = parsed.collect(InlineStats.class::isInstance);
        Set<Aggregate> inlinestatsAggs = new HashSet<>();
        for (LogicalPlan i : inlinestats) {
            inlinestatsAggs.add(((InlineStats) i).aggregate());
        }

        if (false == mainQueryRequiresFieldCollection(parsed, inlinestatsAggs)) {
            // no explicit columns selection, for example "from employees"
            // also, inlinestats only adds columns to the existent output, its Aggregate shouldn't interfere with potentially using "*"
            return new PreAnalysisResult(IndexResolver.ALL_FIELDS, Set.of());
        }

        // If main query does not require all_fields, check if subqueries require all_fields
        if (false == subqueryRequiresFieldCollection(parsed, inlinestatsAggs)) {
            return new PreAnalysisResult(IndexResolver.ALL_FIELDS, Set.of());
        }

        Holder<Boolean> projectAll = new Holder<>(false);
        parsed.forEachExpressionDown(UnresolvedStar.class, us -> {// explicit "*" fields selection
            if (projectAll.get()) {
                return;
            }
            projectAll.set(true);
        });

        // DEDUP dedupes on the full row, so it implicitly needs every field of its child --
        // unless its subtree already narrows the schema, in which case the explicit-collection path below
        // picks the right fields. Without this hint a downstream STATS would short-circuit field collection
        // and leave the relation with no attributes.
        if (projectAll.get() == false) {
            parsed.forEachDown(Dedup.class, d -> {
                if (d.anyMatch(p -> shouldCollectReferencedFields(p, inlinestatsAggs)) == false) {
                    projectAll.set(true);
                }
            });
            // DESCRIBE reports every column of its child, so the same rule applies.
            parsed.forEachDown(Describe.class, d -> {
                if (d.child().anyMatch(p -> shouldCollectReferencedFields(p, inlinestatsAggs)) == false) {
                    projectAll.set(true);
                }
            });
        }

        if (projectAll.get()) {
            return new PreAnalysisResult(IndexResolver.ALL_FIELDS, Set.of());
        }

        var referencesBuilder = new Holder<>(AttributeSet.builder());
        // "keep" and "drop" attributes are special whenever a wildcard is used in their name, as the wildcard can cover some
        // attributes ("lookup join" generated columns among others); steps like removal of Aliases should ignore fields matching the
        // wildcards.
        //
        // E.g. "from test | eval lang = languages + 1 | keep *l" should consider both "languages" and "*l" as valid fields to ask for
        // "from test | eval first_name = 1 | drop first_name | drop *name" should also consider "*name" as valid field to ask for
        //
        // NOTE: the grammar allows wildcards to be used in other commands as well, but these are forbidden in the LogicalPlanBuilder
        // Except in KEEP and DROP.
        var keepRefs = AttributeSet.builder();
        var currentBranchKeepRefs = new Holder<>(AttributeSet.builder());
        var dropWildcardRefs = AttributeSet.builder();
        // fields required to request for lookup joins to work
        var joinRefs = AttributeSet.builder();
        // references collected inside subquery (right) branches of subquery joins; they resolve against the subquery's own sources, so
        // aliases defined by the outer pipeline must not remove them
        var allSubqueryRefs = AttributeSet.builder();
        // lookup indices where we request "*" because we may require all their fields
        Set<String> wildcardJoinIndices = new java.util.HashSet<>();

        var canRemoveAliases = new Holder<>(true);

        var forEachDownProcessor = new Holder<BiConsumer<LogicalPlan, Holder<Boolean>>>();
        Holder<LogicalPlan> lastSeenMerge = new Holder<>(null);
        // Track if there are plans after a merge that reduce columns to a known set (e.g., Project, Aggregate)
        Holder<Boolean> reduceColumnsAfterMerge = new Holder<>(false);
        forEachDownProcessor.set((LogicalPlan p, Holder<Boolean> breakEarly) -> {// go over each plan top-down
            // Check if we see a column-reducing plan before encountering a MergePlan
            if (lastSeenMerge.get() == null && shouldCollectReferencedFields(p, inlinestatsAggs)) {
                reduceColumnsAfterMerge.set(true);
            }

            if (p instanceof MergePlan mergePlan) {
                lastSeenMerge.set(mergePlan);

                // Early return from forEachDown. We will iterate over the children manually and end the recursion via forEachDown early.
                var mergeRefsResult = AttributeSet.builder();
                mergeRefsResult.addAll(referencesBuilder.get());
                var parentKeepRefs = AttributeSet.builder();
                parentKeepRefs.addAll(keepRefs);
                // The KEEP refs of every branch, applied to keepRefs once the loop is done so that plans downstream of the whole
                // fork still observe all of them.
                var mergeKeepRefsResult = AttributeSet.builder();
                mergeKeepRefsResult.addAll(parentKeepRefs);
                // When this fork sits inside a branch of an enclosing fork (nested subqueries), the enclosing fork is mid-loop and
                // its own branch state must survive this one. Restored at every exit below, the same way the IndependentSubqueryJoin
                // handler restores state around an independent subquery. Note that holding the enclosing builder and putting it
                // back is safe only because currentBranchKeepRefs is replaced, never cleared; keepRefs is cleared, so it is saved
                // by copy into parentKeepRefs above.
                var enclosingBranchKeepRefs = currentBranchKeepRefs.get();

                for (var branch : mergePlan.children()) {
                    // Reset branch-specific state for each merge branch. keepRefs accumulates across the whole plan, so without
                    // resetting it a KEEP in one branch would reach the next branch and make it look column-constrained: a nested
                    // merge there would inherit those refs as its parentKeepRefs and never request all fields, and a LookupJoin
                    // there would skip wildcard lookup-index resolution. Either way the query under-collects fields.
                    keepRefs.clear();
                    keepRefs.addAll(parentKeepRefs);
                    currentBranchKeepRefs.set(AttributeSet.builder());
                    currentBranchKeepRefs.get().addAll(parentKeepRefs);
                    referencesBuilder.set(AttributeSet.builder());

                    // Validation of whether two user FORKs have an intervening union boundary belongs to Fork's analyzer verifier.
                    // Field collection must traverse every shape that the parser, view compaction, or dataset rewriting can produce.
                    branch.forEachDownMayReturnEarly(forEachDownProcessor.get());

                    // Determine if this merge branch requires all fields from the index (projectAll = true).
                    // This happens when a branch has no explicit field selection and no KEEP constraints.
                    //
                    // We trigger projectAll when ALL the following conditions are met:
                    // 1. No KEEP commands in this branch (currentBranchKeepRefs is empty)
                    // 2. AND either:
                    // a) No field references were collected (referencesBuilder is empty), OR
                    // b) The branch contains no commands that require explicit field collection
                    // (e.g., no PROJECT or STATS commands that would limit field selection)
                    //
                    // Examples:
                    // - "fork (where true) (where a is not null)" → needs all fields (no KEEP, only filters)
                    // - "fork (eval x = 1 | keep x) (where true)" → needs all fields (second branch has no KEEP)
                    // UNLESS there's a column-reducing command after FORK (e.g., stats)
                    // - "fork (eval x = 1 | keep x) (eval y = 2 | keep y)" → specific fields only (both branches have KEEP)
                    // - "fork (eval x = 1 | keep x) (where true) | stats c = count(*)" → specific fields (stats reduces columns)
                    if (currentBranchKeepRefs.get().isEmpty()
                        && (referencesBuilder.get().isEmpty()
                            || false == branch.anyMatch(branchPlan -> shouldCollectReferencedFields(branchPlan, inlinestatsAggs)))
                        && false == reduceColumnsAfterMerge.get()) {
                        projectAll.set(true);
                        // Return early, we'll be returning all references no matter what the remainder of the query is.
                        currentBranchKeepRefs.set(enclosingBranchKeepRefs);
                        breakEarly.set(true);
                        return;
                    }
                    mergeRefsResult.addAll(referencesBuilder.get());
                    mergeKeepRefsResult.addAll(keepRefs);
                }
                mergeRefsResult.removeIf(attr -> attr.name().equals(Fork.FORK_FIELD));
                referencesBuilder.set(mergeRefsResult);
                keepRefs.clear();
                keepRefs.addAll(mergeKeepRefsResult);
                currentBranchKeepRefs.set(enclosingBranchKeepRefs);
                // Return early, we've already explored all merge branches.
                breakEarly.set(true);
                return;
            } else if (p instanceof RegexExtract re) { // for Grok and Dissect
                // keep the inputs needed by Grok/Dissect
                referencesBuilder.get().addAll(re.input().references());
            } else if (p instanceof CompoundOutputEval<?> coe) {
                // keep the input field needed by the CompoundOutputEval
                referencesBuilder.get().addAll(coe.getInput().references());
            } else if (p instanceof UnresolvedIpLocation ipLocation) {
                // IP_LOCATION resolves into a CompoundOutputEval during analysis; keep its input field just like the resolved form
                referencesBuilder.get().addAll(ipLocation.input().references());
            } else if (p instanceof Enrich enrich) {
                AttributeSet enrichFieldRefs = Expressions.references(enrich.enrichFields());
                AttributeSet.Builder enrichRefs = enrichFieldRefs.combine(enrich.matchField().references()).asBuilder();
                // Enrich adds an EmptyAttribute if no match field is specified
                // The exact name of the field will be added later as part of enrichPolicyMatchFields Set
                enrichRefs.removeIf(attr -> attr instanceof EmptyAttribute);
                referencesBuilder.get().addAll(enrichRefs);
            } else if (p instanceof LookupJoin join) {
                joinRefs.addAll(join.config().leftFields());
                if (join.config().joinOnConditions() != null) {
                    joinRefs.addAll(join.config().joinOnConditions().references());
                }
                if (keepRefs.isEmpty()) {
                    // No KEEP commands after the JOIN, so we need to mark this index for "*" field resolution
                    wildcardJoinIndices.add(((UnresolvedRelation) join.right()).indexPattern().indexPattern());
                } else {
                    // Keep commands can reference the join columns with names that shadow aliases, so we block their removal
                    joinRefs.addAll(keepRefs);
                }
            } else if (p instanceof Join sj && p instanceof IndependentSubqueryJoin) {
                // The top-down traversal has already collected references from plans above this join. For a MarkJoin, those references
                // include the synthetic mark produced by the join itself, which must not be requested from field_caps as an index field.
                if (sj instanceof MarkJoin markJoin) {
                    referencesBuilder.get().remove(markJoin.markAttribute());
                }
                // The left join keys (the IN operand, or the ON fields of a JOIN) are ordinary outer-pipeline references (like any WHERE
                // reference), so they go through the regular builder where outer aliases can shadow them.
                referencesBuilder.get().addAll(sj.leftReferences());
                // The subquery (right side) is an independent query: save all mutable traversal state, traverse it
                // with a clean slate, then restore before traversing the left (main pipeline) side. Only joinRefs,
                // wildcardJoinIndices, protectedSubqueryRefs, and projectAll accumulate across the boundary.
                //
                // keepRefs and dropWildcardRefs are saved by copy, not by build(): AttributeSet.Builder.build() hands back a view
                // over the builder's own map, so the clear() below would empty the "saved" set too and the restore would put
                // nothing back. The two Holder-based builders do not need this - they are replaced with a fresh builder rather
                // than cleared, which leaves the built view attached to the old one.
                AttributeSet savedRefs = referencesBuilder.get().build();
                AttributeSet savedKeepRefs = AttributeSet.builder().addAll(keepRefs).build();
                AttributeSet savedBranchKeepRefs = currentBranchKeepRefs.get().build();
                AttributeSet savedDropWildcardRefs = AttributeSet.builder().addAll(dropWildcardRefs).build();
                boolean savedCanRemoveAliases = canRemoveAliases.get();
                LogicalPlan savedLastSeenMerge = lastSeenMerge.get();
                boolean savedReduceColumnsAfterMerge = reduceColumnsAfterMerge.get();

                referencesBuilder.set(AttributeSet.builder());
                keepRefs.clear();
                currentBranchKeepRefs.set(AttributeSet.builder());
                dropWildcardRefs.clear();
                canRemoveAliases.set(true);
                lastSeenMerge.set(null);
                reduceColumnsAfterMerge.set(false);

                sj.right().forEachDownMayReturnEarly(forEachDownProcessor.get());

                // Merge the subquery's collected references into the main-query builder and restore all state.
                AttributeSet subqueryRefs = referencesBuilder.get().build();
                allSubqueryRefs.addAll(subqueryRefs);
                referencesBuilder.set(AttributeSet.builder());
                referencesBuilder.get().addAll(savedRefs);
                referencesBuilder.get().addAll(subqueryRefs);
                keepRefs.clear();
                keepRefs.addAll(savedKeepRefs);
                currentBranchKeepRefs.set(AttributeSet.builder());
                currentBranchKeepRefs.get().addAll(savedBranchKeepRefs);
                dropWildcardRefs.clear();
                dropWildcardRefs.addAll(savedDropWildcardRefs);
                canRemoveAliases.set(savedCanRemoveAliases);
                lastSeenMerge.set(savedLastSeenMerge);
                reduceColumnsAfterMerge.set(savedReduceColumnsAfterMerge);

                // Traverse the left child explicitly and break early, so the outer traversal does not descend into the children again and
                // re-visit sj.right() with main-query state.
                sj.left().forEachDownMayReturnEarly(forEachDownProcessor.get());
                breakEarly.set(true);
                return;
            } else if (p instanceof Highlight highlight && highlight.fields().isEmpty()) {
                // No-ON HIGHLIGHT has empty references(); collect query field names, or all fields if the query cannot be narrowed.
                boolean narrowed = highlight.query() != null && collectHighlightQueryReferences(highlight.query(), referencesBuilder.get());
                if (narrowed == false && highlight.anyMatch(sub -> shouldCollectReferencedFields(sub, inlinestatsAggs)) == false) {
                    projectAll.set(true);
                    breakEarly.set(true);
                    return;
                }
            } else {
                referencesBuilder.get().addAll(p.references());
                if (p instanceof UnresolvedMetadata metadata) {
                    // The parser hands every METADATA name over unresolved, which references nothing. A known name counts as
                    // a reference, so that a FORK branch whose only reference it is still asks for no more fields than that;
                    // the removal of metadata names below drops it again before the request is made.
                    for (NamedExpression field : metadata.metadataFields()) {
                        String name = MetadataAttribute.metadataName(field);
                        if (field.resolved() == false && MetadataAttribute.isSupported(name)) {
                            referencesBuilder.get().add(new UnresolvedAttribute(field.source(), name));
                        }
                    }
                }
                if (p instanceof UnresolvedRelation ur && ur.isTimeSeriesMode()) {
                    // METRICS aggs generally rely on @timestamp without the user having to mention it.
                    referencesBuilder.get().add(UnresolvedTimestamp.withSource(ur.source()));
                }

                p.forEachExpression(UnresolvedFunction.class, uf -> {
                    if (FUNCTIONS_REQUIRING_TIMESTAMP.contains(uf.name().toLowerCase(Locale.ROOT))) {
                        referencesBuilder.get().add(UnresolvedTimestamp.withSource(uf.source()));
                    }
                });

                // special handling for UnresolvedPattern (which is not an UnresolvedAttribute)
                p.forEachExpression(UnresolvedNamePattern.class, up -> {
                    var ua = new UnresolvedPattern(up.source(), up.name());
                    referencesBuilder.get().add(ua);
                    if (p instanceof Keep) {
                        keepRefs.add(ua);
                        currentBranchKeepRefs.get().add(ua);
                    } else if (p instanceof Drop) {
                        dropWildcardRefs.add(ua);
                    } else if (p instanceof FillNull) {
                        // FILLNULL wildcard target: request the matched fields (added above) but, unlike KEEP/DROP, it does
                        // not narrow the schema, so treat it as a plain reference (not tracked in keepRefs/dropWildcardRefs).
                    } else {
                        throw new IllegalStateException("Only KEEP and DROP should allow wildcards");
                    }
                });
                if (p instanceof Keep) {
                    keepRefs.addAll(p.references());
                    currentBranchKeepRefs.get().addAll(p.references());
                }
            }

            // If the current node in the tree is of type JOIN (lookup join, inlinestats) or ENRICH or other type of
            // command that we may add in the future which can override already defined Aliases with EVAL
            // (for example
            //
            // from test
            // | eval ip = 123
            // | enrich ips_policy ON hostname
            // | rename ip AS my_ip
            //
            // and ips_policy enriches the results with the same name ip field),
            // these aliases should be kept in the list of fields.
            if (canRemoveAliases.get() && p.anyMatch(FieldNameUtils::couldOverrideAliases)) {
                canRemoveAliases.set(false);
            }
            if (canRemoveAliases.get()) {
                // remove any already discovered UnresolvedAttributes that are in fact aliases defined later down in the tree
                // for example "from test | eval x = salary | stats max = max(x) by gender"
                // remove the UnresolvedAttribute "x", since that is an Alias defined in "eval"
                // also remove other down-the-tree references to the extracted fields from "grok" and "dissect"
                AttributeSet planRefs = p.references();
                Set<String> fieldNames = planRefs.names();
                p.forEachExpressionDown(NamedExpression.class, ne -> {
                    if ((ne instanceof Alias || ne instanceof ReferenceAttribute) == false) {
                        return;
                    }
                    // do not remove the UnresolvedAttribute that has the same name as its alias, ie "rename id AS id"
                    // or the UnresolvedAttributes that are used in Functions that have aliases "STATS id = MAX(id)"
                    if (fieldNames.contains(ne.name())) {
                        return;
                    }
                    referencesBuilder.get()
                        .removeIf(
                            attr -> allSubqueryRefs.contains(attr) == false
                                && matchByName(attr, ne.name(), keepRefs.contains(attr) || dropWildcardRefs.contains(attr))
                        );
                });
            }
        });
        parsed.forEachDownMayReturnEarly(forEachDownProcessor.get());

        if (projectAll.get()) {
            return new PreAnalysisResult(IndexResolver.ALL_FIELDS, Set.of());
        }

        // Add JOIN ON column references afterward to avoid Alias removal
        referencesBuilder.get().addAll(joinRefs);
        // If any JOIN commands need wildcard field-caps calls, persist the index names

        // remove valid metadata attributes because they will be filtered out by the IndexResolver anyway
        // otherwise, in some edge cases, we will fail to ask for "*" (all fields) instead
        referencesBuilder.get().removeIf(a -> a instanceof MetadataAttribute || MetadataAttribute.isSupported(a.name()));
        Set<String> fieldNames = referencesBuilder.get().build().names();

        if (hasEnriches) {
            // we do not know names of the enrich policy match fields beforehand. We need to resolve all fields in this case
            return new PreAnalysisResult(IndexResolver.ALL_FIELDS, wildcardJoinIndices);
        } else if (fieldNames.isEmpty()) {
            // there cannot be an empty list of fields, we'll ask the simplest and lightest one instead: _index
            return new PreAnalysisResult(IndexResolver.INDEX_METADATA_FIELD, wildcardJoinIndices);
        } else {
            Set<String> allFields = new HashSet<>();
            Set<String> parentPaths = new HashSet<>();
            for (String name : fieldNames) {
                addRelatedFields(includePrefixFields, allFields, parentPaths, name);
            }
            allFields.add(MetadataAttribute.INDEX);
            Set<String> onlyParentPaths = onlyParentPaths(parentPaths, allFields);
            allFields.addAll(parentPaths);
            return new PreAnalysisResult(allFields, onlyParentPaths, false, wildcardJoinIndices);
        }
    }

    /**
     * Expands a field name into a set of names to request from field caps. For example, "a.b.c" will be expanded to:
     * <ul>
     * <li>The field itself: "a.b.c"</li>
     * <li>Its multi-fields: "a.b.c.*". A sample case where this is required is TEXT fields that may have a ".keyword" subfield that's
     * implicitly used in some queries.</li>
     * <li>(Only when {@code includeFieldParentPrefixes}) All dot-delimited parent prefixes, into {@code parentPaths}: ["a", "a.b"].
     * This is needed to get back flattened parents, which hold a name as a key or, under {@code unmapped_fields="load"}, let the
     * verifier detect their subfields.</li>
     * </ul>
     */
    private static void addRelatedFields(boolean includeFieldParentPrefixes, Set<String> allFields, Set<String> parentPaths, String name) {
        allFields.add(name);

        if (name.endsWith(WILDCARD) == false) {
            allFields.add(name + ".*");
        }

        if (includeFieldParentPrefixes) {
            parentPaths.addAll(parentPrefixes(name));
        }
    }

    /**
     * The {@code parentPaths} that field caps is asked for only to find the {@code flattened} fields above the names the query uses:
     * those that none of {@code fieldNames}, by name or pattern, asks for as a field.
     */
    public static Set<String> onlyParentPaths(Set<String> parentPaths, Set<String> fieldNames) {
        if (parentPaths.isEmpty()) {
            return Set.of();
        }
        List<String> patterns = fieldNames.stream().filter(Regex::isSimpleMatchPattern).toList();
        Set<String> only = new HashSet<>();
        for (String path : parentPaths) {
            if (fieldNames.contains(path) == false && patterns.stream().noneMatch(pattern -> Regex.simpleMatch(pattern, path))) {
                only.add(path);
            }
        }
        return only;
    }

    /**
     * Returns the dot-delimited parent prefixes of a field name. For example, "a.b.c" will return ["a", "a.b"].
     */
    public static List<String> parentPrefixes(String name) {
        List<String> prefixes = new ArrayList<>();
        int pos = name.indexOf('.');

        while (pos != -1) {
            prefixes.add(name.substring(0, pos));
            pos = name.indexOf('.', pos + 1);
        }

        return prefixes;
    }

    /**
     * Checks whether the main query (excluding the right side of every {@link IndependentSubqueryJoin})
     * contains a plan node that requires explicit field collection (e.g. KEEP, STATS).
     * Subquery plans are skipped because a KEEP inside a subquery should not force field collection
     * for the main query — the main query may still need all fields.
     */
    private static boolean mainQueryRequiresFieldCollection(LogicalPlan plan, Set<Aggregate> inlinestatsAggs) {
        if (shouldCollectReferencedFields(plan, inlinestatsAggs)) {
            return true;
        }
        // Skip the right (subquery) child of an independent subquery join: its KEEP/STATS should not
        // force the main pipeline into explicit field collection.
        if (plan instanceof IndependentSubqueryJoin subqueryJoin) {
            return mainQueryRequiresFieldCollection(subqueryJoin.left(), inlinestatsAggs);
        }
        for (LogicalPlan child : plan.children()) {
            if (mainQueryRequiresFieldCollection(child, inlinestatsAggs)) {
                return true;
            }
        }
        return false;
    }

    private static boolean subqueryRequiresFieldCollection(LogicalPlan plan, Set<Aggregate> inlinestatsAggs) {
        Holder<Boolean> requireFieldCollection = new Holder<>(true);
        plan.forEachUp(p -> {
            // A KEEP or STATS inside a subquery nested in this one narrows only the nested subquery, not this one.
            if (p instanceof IndependentSubqueryJoin sj
                && IndependentSubqueryJoin.anyMatchInMainScope(
                    sj.right(),
                    sub -> shouldCollectReferencedFields(sub, inlinestatsAggs)
                ) == false) {
                requireFieldCollection.set(false);
            }
        });
        return requireFieldCollection.get();
    }

    /**
     * Parse-time mirror of {@link org.elasticsearch.xpack.esql.plan.logical.highlight.HighlightSupport#deriveFields}.
     * {@code MATCH(...)} / {@code MATCH_PHRASE(...)} are still {@link UnresolvedFunction}s here; {@code :} is already {@link Match}.
     */
    private static boolean collectHighlightQueryReferences(Expression query, AttributeSet.Builder refs) {
        switch (query) {
            case Match match -> {
                refs.addAll(match.field().references());
                return true;
            }
            case MatchPhrase matchPhrase -> {
                refs.addAll(matchPhrase.field().references());
                return true;
            }
            case BinaryLogic binary -> {
                return collectHighlightQueryReferences(binary.left(), refs) && collectHighlightQueryReferences(binary.right(), refs);
            }
            case UnresolvedFunction uf -> {
                String name = uf.name().toLowerCase(Locale.ROOT);
                if ((name.equals(HIGHLIGHT_MATCH) || name.equals(HIGHLIGHT_MATCH_PHRASE)) && uf.children().isEmpty() == false) {
                    refs.addAll(uf.children().getFirst().references());
                    return true;
                }
                return false;
            }
            // Literal, KQL, QSTR, or negative: may match any column.
            default -> {
                return false;
            }
        }
    }

    /**
     * Indicates whether the given plan gives an exact list of fields that we need to collect from field_caps.
     */
    private static boolean shouldCollectReferencedFields(LogicalPlan plan, Set<Aggregate> inlinestatsAggs) {
        return plan instanceof Project || (plan instanceof Aggregate agg && inlinestatsAggs.contains(agg) == false)
        // no need to collect fields for metrics_info or ts_info
            || plan instanceof MetricsInfo
            || plan instanceof TsInfo;
    }

    /**
     * Could a plan "accidentally" override aliases?
     * Examples are JOIN and ENRICH, that _could_ produce fields with the same
     * name of an existing alias, based on their index mapping.
     * Here we just have to consider commands where this information is not available before index resolution,
     * eg. EVAL, GROK, DISSECT can override an alias, but we know it in advance, ie. we don't need to resolve indices to know.
     */
    private static boolean couldOverrideAliases(LogicalPlan p) {
        return (p instanceof Aggregate
            || p instanceof Completion
            || p instanceof DenseVector
            || p instanceof Drop
            || p instanceof Eval
            || p instanceof Filter
            || p instanceof MergePlan
            || p instanceof InlineStats
            || p instanceof Keep
            || p instanceof Limit
            || p instanceof MvExpand
            || p instanceof NestedExpand
            || p instanceof OrderBy
            || p instanceof Project
            || p instanceof RegexExtract
            || p instanceof CompoundOutputEval<?>
            || p instanceof UnresolvedIpLocation
            || p instanceof Rename
            || p instanceof Row
            || p instanceof TopN
            || p instanceof UnresolvedMetadata
            || p instanceof UnresolvedSourceRelation) == false;
    }

    private static boolean matchByName(Attribute attr, String other, boolean skipIfPattern) {
        boolean isPattern = Regex.isSimpleMatchPattern(attr.name());
        if (skipIfPattern && isPattern) {
            return false;
        }
        var name = attr.name();
        return isPattern ? Regex.simpleMatch(name, other) : name.equals(other);
    }
}
