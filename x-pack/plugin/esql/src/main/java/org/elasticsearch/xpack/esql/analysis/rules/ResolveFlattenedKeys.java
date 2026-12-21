/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis.rules;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.xpack.esql.analysis.Analyzer;
import org.elasticsearch.xpack.esql.analysis.AnalyzerContext;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedAttribute;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.NestedScopeField;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedAny;
import org.elasticsearch.xpack.esql.index.FlattenedParents;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.BranchPlan;
import org.elasticsearch.xpack.esql.plan.logical.Enrich;
import org.elasticsearch.xpack.esql.plan.logical.EqlRelation;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.InlineStats;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.MergePlan;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.UnaryPlan;
import org.elasticsearch.xpack.esql.plan.logical.join.AbstractInSubqueryJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.Join;
import org.elasticsearch.xpack.esql.plan.logical.join.LookupJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.SubqueryJoin;
import org.elasticsearch.xpack.esql.plan.logical.local.ResolvingProject;
import org.elasticsearch.xpack.esql.plan.logical.promql.PromqlCommand;
import org.elasticsearch.xpack.esql.rule.ParameterizedRule;
import org.elasticsearch.xpack.esql.view.ViewQuerySettings;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Materializes keys of mapped {@code flattened} fields on demand for unresolved references in each plan node's own
 * input scope. Runs inside the analyzer's {@code Resolution} fixpoint batch immediately before {@link ResolveUnmapped}
 * so flattened keys win over {@code unmapped_fields} loading or nullification and never leak across {@link SubqueryJoin}
 * or projection boundaries.
 */
public final class ResolveFlattenedKeys extends ParameterizedRule<LogicalPlan, LogicalPlan, AnalyzerContext> {

    private enum KeyKind {
        ORDINARY,
        NESTED
    }

    @Override
    public LogicalPlan apply(LogicalPlan plan, AnalyzerContext context) {
        if (context.configuration().flattenedKeys(context.minimumVersion()) == false || context.hasFlattenedParents() == false) {
            return plan;
        }
        return walk(plan, context);
    }

    /**
     * Injects an ordinary flattened key named {@code name} into every source relation of {@code plan} that can surface
     * it to {@code plan}'s output, respecting projections, aggregations, joins, and views. Used by
     * {@link Analyzer.ResolveRefs} when aligning sibling branches of a {@link MergePlan}.
     */
    public static LogicalPlan injectOrdinaryKey(LogicalPlan plan, String name, AnalyzerContext context) {
        return injectIntoSubtree(plan, name, KeyKind.ORDINARY, null, context);
    }

    private static LogicalPlan walk(LogicalPlan plan, AnalyzerContext context) {
        List<LogicalPlan> children = plan.children();
        List<LogicalPlan> newChildren = new ArrayList<>(children.size());
        boolean changed = false;
        for (int i = 0; i < children.size(); i++) {
            LogicalPlan child = children.get(i);
            LogicalPlan newChild = walk(child, branchContext(plan, i, context));
            changed |= newChild != child;
            newChildren.add(newChild);
        }
        LogicalPlan current = changed ? plan.replaceChildren(newChildren) : plan;
        if (current.analyzed() || current.resolved() || childrenReady(current) == false) {
            return current;
        }
        return resolveNode(current, context);
    }

    private static boolean childrenReady(LogicalPlan plan) {
        for (LogicalPlan child : plan.children()) {
            if (child.resolved() == false && isReadyUnresolvedProject(child) == false) {
                return false;
            }
        }
        return true;
    }

    /**
     * A {@link ResolvingProject} whose own children are ready may stay unresolved only because of an unmatched wildcard
     * pattern such as {@code KEEP attributes.*}; allowing its parent to inject matching flattened keys through it lets
     * the wildcard resolve on the same pass.
     */
    private static boolean isReadyUnresolvedProject(LogicalPlan plan) {
        return plan instanceof ResolvingProject rp && childrenReady(rp);
    }

    private static AnalyzerContext branchContext(LogicalPlan parent, int childIndex, AnalyzerContext context) {
        if (parent instanceof BranchPlan branchPlan && branchPlan.isViewBranch(childIndex)) {
            return context.forView(
                ViewQuerySettings.forView(branchPlan.branchIdentity(childIndex).settingsViewName(), context.viewSettings()).unmappedFields()
            );
        }
        return context;
    }

    private static LogicalPlan resolveNode(LogicalPlan node, AnalyzerContext context) {
        if (node instanceof SubqueryJoin sj) {
            return resolveSubqueryJoin(sj, context);
        }
        if (node instanceof LookupJoin lj) {
            return resolveLookupJoin(lj, context);
        }
        if (node instanceof AbstractInSubqueryJoin sj) {
            return resolveInSubqueryJoin(sj, context);
        }
        if (node instanceof PromqlCommand promqlCommand) {
            return resolvePromqlCommand(promqlCommand, context);
        }
        if (node instanceof UnaryPlan unary) {
            return resolveUnary(unary, context);
        }
        return node;
    }

    private static LogicalPlan resolveSubqueryJoin(SubqueryJoin sj, AnalyzerContext context) {
        Set<String> leftOutputNames = new HashSet<>(Expressions.names(sj.left().output()));
        Set<String> rightOutputNames = new HashSet<>(Expressions.names(sj.right().output()));

        LinkedHashMap<String, List<UnresolvedAttribute>> leftByName = new LinkedHashMap<>();
        ResolveUnmapped.collectUnresolvedLeftKeys(sj, leftOutputNames, ua -> addCandidate(leftByName, ua));

        LinkedHashMap<String, List<UnresolvedAttribute>> rightByName = new LinkedHashMap<>();
        for (Attribute rf : sj.config().rightFields()) {
            if (rf instanceof UnresolvedAttribute ua && rightOutputNames.contains(ua.name()) == false) {
                addCandidate(rightByName, ua);
            }
        }

        LogicalPlan newLeft = sj.left();
        for (String name : leftByName.keySet()) {
            newLeft = injectIntoSubtree(newLeft, name, KeyKind.ORDINARY, null, context);
        }
        LogicalPlan newRight = sj.right();
        for (String name : rightByName.keySet()) {
            newRight = injectIntoSubtree(newRight, name, KeyKind.ORDINARY, null, context);
        }
        if (newLeft == sj.left() && newRight == sj.right()) {
            return sj;
        }
        // Refresh all unresolved join keys on both sides so ResolveRefs re-runs resolveSubqueryJoin without bailing out
        // on a sibling key's existing customMessage.
        Set<UnresolvedAttribute> toRefresh = new HashSet<>();
        leftByName.values().forEach(toRefresh::addAll);
        rightByName.values().forEach(toRefresh::addAll);
        return ResolveUnmapped.refreshPlan(sj.replaceChildren(List.of(newLeft, newRight)), toRefresh);
    }

    private static LogicalPlan resolveLookupJoin(LookupJoin lj, AnalyzerContext context) {
        Set<String> leftOutputNames = new HashSet<>(Expressions.names(lj.left().output()));
        Set<String> rightOutputNames = new HashSet<>(Expressions.names(lj.right().output()));
        Set<String> operandsOfTheRight = lj.config().joinOnConditions() != null ? rightOutputNames : Set.of();

        LinkedHashMap<String, List<UnresolvedAttribute>> leftByName = new LinkedHashMap<>();
        ResolveUnmapped.collectUnresolvedLeftKeys(lj, leftOutputNames, operandsOfTheRight, ua -> addCandidate(leftByName, ua));
        Expression conds = lj.config().joinOnConditions();
        if (conds != null) {
            conds.forEachUp(UnresolvedAttribute.class, ua -> {
                if (leftOutputNames.contains(ua.name()) == false && rightOutputNames.contains(ua.name()) == false) {
                    addCandidate(leftByName, ua);
                }
            });
        }
        return injectLeftJoinKeys(lj, leftByName, context);
    }

    private static LogicalPlan resolveInSubqueryJoin(AbstractInSubqueryJoin sj, AnalyzerContext context) {
        Set<String> leftOutputNames = new HashSet<>(Expressions.names(sj.left().output()));
        LinkedHashMap<String, List<UnresolvedAttribute>> leftByName = new LinkedHashMap<>();
        ResolveUnmapped.collectUnresolvedLeftKeys(sj, leftOutputNames, ua -> addCandidate(leftByName, ua));
        return injectLeftJoinKeys(sj, leftByName, context);
    }

    private static LogicalPlan injectLeftJoinKeys(
        Join join,
        LinkedHashMap<String, List<UnresolvedAttribute>> leftByName,
        AnalyzerContext context
    ) {
        if (leftByName.isEmpty()) {
            return join;
        }
        LogicalPlan newLeft = join.left();
        Set<UnresolvedAttribute> toRefresh = new HashSet<>();
        for (Map.Entry<String, List<UnresolvedAttribute>> entry : leftByName.entrySet()) {
            LogicalPlan next = injectIntoSubtree(newLeft, entry.getKey(), KeyKind.ORDINARY, null, context);
            if (next != newLeft) {
                newLeft = next;
                toRefresh.addAll(entry.getValue());
            }
        }
        if (newLeft == join.left()) {
            return join;
        }
        // Also refresh any other unresolved left/condition UAs so ResolveRefs does not bail out on customMessage.
        leftByName.values().forEach(toRefresh::addAll);
        return ResolveUnmapped.refreshPlan(join.replaceChildren(List.of(newLeft, join.right())), toRefresh);
    }

    private static LogicalPlan resolvePromqlCommand(PromqlCommand promqlCommand, AnalyzerContext context) {
        Set<String> childOutputNames = new HashSet<>(Expressions.names(promqlCommand.child().output()));
        LinkedHashMap<String, List<UnresolvedAttribute>> ordinaryByName = new LinkedHashMap<>();
        promqlCommand.promqlPlan().forEachExpressionDown(UnresolvedAttribute.class, ua -> {
            if (childOutputNames.contains(ua.name()) == false) {
                addCandidate(ordinaryByName, ua);
            }
        });
        if (ordinaryByName.isEmpty()) {
            return promqlCommand;
        }
        LogicalPlan newChild = promqlCommand.child();
        Set<UnresolvedAttribute> toRefresh = new HashSet<>();
        for (Map.Entry<String, List<UnresolvedAttribute>> entry : ordinaryByName.entrySet()) {
            LogicalPlan next = injectIntoSubtree(newChild, entry.getKey(), KeyKind.ORDINARY, null, context);
            if (next != newChild) {
                newChild = next;
                toRefresh.addAll(entry.getValue());
            }
        }
        if (newChild == promqlCommand.child()) {
            return promqlCommand;
        }
        return ResolveUnmapped.refreshPlan(promqlCommand.replaceChild(newChild), toRefresh);
    }

    private static LogicalPlan resolveUnary(UnaryPlan unary, AnalyzerContext context) {
        Set<String> childOutputNames = new HashSet<>(Expressions.names(unary.child().output()));
        LinkedHashMap<String, List<UnresolvedAttribute>> ordinaryByName = new LinkedHashMap<>();
        LinkedHashMap<String, List<UnresolvedAttribute>> nestedAnyByName = new LinkedHashMap<>();

        if (unary instanceof ResolvingProject rp && rp.kind() == ResolvingProject.Kind.RENAME) {
            collectRenameCandidates(rp, childOutputNames, ordinaryByName);
        } else if (unary instanceof Eval eval) {
            collectEvalCandidates(eval, childOutputNames, ordinaryByName, nestedAnyByName);
        } else {
            collectGenericUnaryCandidates(unary, childOutputNames, ordinaryByName, nestedAnyByName);
        }

        if (ordinaryByName.isEmpty() && nestedAnyByName.isEmpty()) {
            return unary;
        }

        LogicalPlan newChild = unary.child();
        Set<UnresolvedAttribute> toRefresh = new HashSet<>();

        for (Map.Entry<String, List<UnresolvedAttribute>> entry : nestedAnyByName.entrySet()) {
            String name = entry.getKey();
            LogicalPlan next = injectIntoSubtree(newChild, name, KeyKind.NESTED, null, context);
            if (next == newChild) {
                next = injectIntoSubtree(newChild, name, KeyKind.ORDINARY, null, context);
            }
            if (next != newChild) {
                newChild = next;
                toRefresh.addAll(entry.getValue());
            }
        }

        for (Map.Entry<String, List<UnresolvedAttribute>> entry : ordinaryByName.entrySet()) {
            LogicalPlan next = injectIntoSubtree(newChild, entry.getKey(), KeyKind.ORDINARY, null, context);
            if (next != newChild) {
                newChild = next;
                toRefresh.addAll(entry.getValue());
            }
        }

        if (newChild == unary.child()) {
            return unary;
        }
        LogicalPlan updated = unary.replaceChild(newChild);
        return updated instanceof ResolvingProject ? updated : ResolveUnmapped.refreshPlan(updated, toRefresh);
    }

    private static void collectRenameCandidates(
        ResolvingProject rp,
        Set<String> childOutputNames,
        LinkedHashMap<String, List<UnresolvedAttribute>> ordinaryByName
    ) {
        Set<String> renamedTargets = new HashSet<>();
        for (NamedExpression renaming : rp.commandProjections()) {
            if (renaming instanceof Alias alias) {
                String from = Expressions.name(alias.child());
                alias.child().forEachUp(UnresolvedAttribute.class, ua -> {
                    if (childOutputNames.contains(ua.name()) == false && renamedTargets.contains(ua.name()) == false) {
                        addCandidate(ordinaryByName, ua);
                    }
                });
                if (from.equals(alias.name()) == false) {
                    renamedTargets.add(alias.name());
                }
            }
        }
    }

    private static void collectEvalCandidates(
        Eval eval,
        Set<String> childOutputNames,
        LinkedHashMap<String, List<UnresolvedAttribute>> ordinaryByName,
        LinkedHashMap<String, List<UnresolvedAttribute>> nestedAnyByName
    ) {
        Set<String> definedEarlier = new HashSet<>();
        for (Alias field : eval.fields()) {
            Set<UnresolvedAttribute> inNestedAny = collectNestedAnyCandidates(
                field.child(),
                childOutputNames,
                definedEarlier,
                nestedAnyByName
            );
            field.child().forEachUp(UnresolvedAttribute.class, ua -> {
                if (inNestedAny.contains(ua) == false
                    && definedEarlier.contains(ua.name()) == false
                    && childOutputNames.contains(ua.name()) == false) {
                    addCandidate(ordinaryByName, ua);
                }
            });
            definedEarlier.add(field.name());
        }
    }

    private static void collectGenericUnaryCandidates(
        UnaryPlan unary,
        Set<String> childOutputNames,
        LinkedHashMap<String, List<UnresolvedAttribute>> ordinaryByName,
        LinkedHashMap<String, List<UnresolvedAttribute>> nestedAnyByName
    ) {
        Set<UnresolvedAttribute> exported = unary instanceof Aggregate agg ? exportedGroupingAliases(agg) : Set.of();
        for (Expression expr : unary.expressions()) {
            if (unary instanceof Enrich enrich && expr == enrich.policyName()) {
                continue;
            }
            if (unary instanceof NestedExpand expand && expr == expand.target()) {
                continue;
            }
            Set<UnresolvedAttribute> inNestedAny = collectNestedAnyCandidates(expr, childOutputNames, Set.of(), nestedAnyByName);
            expr.forEachUp(UnresolvedAttribute.class, ua -> {
                if (inNestedAny.contains(ua) == false && exported.contains(ua) == false && childOutputNames.contains(ua.name()) == false) {
                    addCandidate(ordinaryByName, ua);
                }
            });
        }
    }

    private static Set<UnresolvedAttribute> collectNestedAnyCandidates(
        Expression expr,
        Set<String> childOutputNames,
        Set<String> definedEarlier,
        LinkedHashMap<String, List<UnresolvedAttribute>> nestedAnyByName
    ) {
        Set<UnresolvedAttribute> inNestedAny = Collections.newSetFromMap(new IdentityHashMap<>());
        expr.forEachDown(NestedAny.class, nestedAny -> {
            nestedAny.forEachDown(UnresolvedAttribute.class, inNestedAny::add);
            nestedAny.body().forEachUp(UnresolvedAttribute.class, ua -> {
                if (definedEarlier.contains(ua.name()) == false
                    && childOutputNames.contains(ua.name()) == false
                    && childOutputNames.contains(NestedScopeField.PREFIX + ua.name()) == false) {
                    addCandidate(nestedAnyByName, ua);
                }
            });
        });
        return inNestedAny;
    }

    private static void addCandidate(LinkedHashMap<String, List<UnresolvedAttribute>> byName, UnresolvedAttribute ua) {
        if (ResolveUnmapped.leaveUnresolved(ua) == false) {
            byName.computeIfAbsent(ua.name(), k -> new ArrayList<>()).add(ua);
        }
    }

    private static Set<UnresolvedAttribute> exportedGroupingAliases(Aggregate agg) {
        Set<String> aliasNames = new HashSet<>();
        Set<Expression> groupings = Collections.newSetFromMap(new IdentityHashMap<>());
        for (Expression grouping : agg.groupings()) {
            groupings.add(grouping);
            if (grouping instanceof Alias alias) {
                aliasNames.add(alias.name());
            }
        }
        if (aliasNames.isEmpty()) {
            return Set.of();
        }
        Set<UnresolvedAttribute> exported = Collections.newSetFromMap(new IdentityHashMap<>());
        for (NamedExpression aggregate : agg.aggregates()) {
            if (groupings.contains(aggregate) == false) {
                aggregate.forEachDown(UnresolvedAttribute.class, ua -> {
                    if (aliasNames.contains(ua.name())) {
                        exported.add(ua);
                    }
                });
            }
        }
        return exported;
    }

    private static LogicalPlan injectIntoSubtree(
        LogicalPlan plan,
        String name,
        KeyKind kind,
        @Nullable String requiredCollectionPath,
        AnalyzerContext context
    ) {
        if (kind == KeyKind.ORDINARY && plan instanceof MergePlan == false && hasAttribute(plan.output(), name)) {
            return plan;
        }
        return switch (plan) {
            case EsRelation esr -> injectIntoEsRelation(esr, name, kind, requiredCollectionPath, context);
            case EqlRelation eql -> injectIntoEqlRelation(eql, name, kind, context);
            case ResolvingProject rp -> {
                String admittedName = kind == KeyKind.NESTED ? NestedScopeField.PREFIX + name : name;
                if (rp.admitsLateUnmappedField(admittedName) == false) {
                    yield rp;
                }
                LogicalPlan newChild = injectIntoSubtree(rp.child(), name, kind, requiredCollectionPath, context);
                yield newChild == rp.child() ? rp : rp.replaceChild(newChild);
            }
            case Project unused -> plan;
            case InlineStats inlineStats -> {
                if (kind == KeyKind.ORDINARY && hasAttribute(inlineStats.aggregate().output(), name)) {
                    yield inlineStats;
                }
                LogicalPlan newInput = injectIntoSubtree(inlineStats.aggregate().child(), name, kind, requiredCollectionPath, context);
                if (newInput == inlineStats.aggregate().child()) {
                    yield inlineStats;
                }
                Aggregate newAggregate = inlineStats.aggregate().replaceChild(newInput);
                yield inlineStats.replaceChild(newAggregate);
            }
            case Aggregate unused -> plan;
            case NestedExpand expand -> {
                if (expand.bound() == false) {
                    yield expand;
                }
                boolean underExpanded = name.startsWith(expand.path() + ".");
                if (kind == KeyKind.NESTED) {
                    if (underExpanded) {
                        yield expand;
                    }
                    LogicalPlan newChild = injectIntoSubtree(expand.child(), name, KeyKind.NESTED, requiredCollectionPath, context);
                    yield newChild == expand.child() ? expand : expand.replaceChild(newChild);
                }
                LogicalPlan newChild = expand.child();
                if (underExpanded) {
                    newChild = injectIntoSubtree(newChild, name, KeyKind.NESTED, expand.path(), context);
                }
                if (newChild == expand.child()) {
                    newChild = injectIntoSubtree(newChild, name, KeyKind.ORDINARY, null, context);
                }
                yield newChild == expand.child() ? expand : expand.replaceChild(newChild);
            }
            case Join join -> {
                // Outer references only read from the left side of a join; the right side is either a lookup index
                // (never flattened keys) or an independent subquery whose output is already fixed.
                LogicalPlan newLeft = injectIntoSubtree(join.left(), name, kind, requiredCollectionPath, context);
                yield newLeft == join.left() ? join : join.replaceChildren(List.of(newLeft, join.right()));
            }
            case MergePlan mergePlan -> {
                List<LogicalPlan> children = mergePlan.children();
                List<LogicalPlan> newChildren = new ArrayList<>(children.size());
                boolean changed = false;
                for (int i = 0; i < children.size(); i++) {
                    LogicalPlan child = children.get(i);
                    LogicalPlan newChild = injectIntoSubtree(
                        child,
                        name,
                        kind,
                        requiredCollectionPath,
                        branchContext(mergePlan, i, context)
                    );
                    changed |= newChild != child;
                    newChildren.add(newChild);
                }
                yield changed ? mergePlan.replaceChildren(newChildren) : mergePlan;
            }
            case UnaryPlan unary -> {
                LogicalPlan newChild = injectIntoSubtree(unary.child(), name, kind, requiredCollectionPath, context);
                yield newChild == unary.child() ? unary : unary.replaceChild(newChild);
            }
            default -> plan;
        };
    }

    private static EsRelation injectIntoEsRelation(
        EsRelation esr,
        String name,
        KeyKind kind,
        @Nullable String requiredCollectionPath,
        AnalyzerContext context
    ) {
        if (esr.indexMode() == IndexMode.LOOKUP) {
            return esr;
        }
        FlattenedParents parents = context.flattenedParents(esr);
        if (parents.isEmpty()) {
            return esr;
        }
        if (kind == KeyKind.ORDINARY) {
            if (hasAttribute(esr.output(), name)) {
                return esr;
            }
            EsField field = parents.resolveOrdinaryKey(name);
            if (field == null) {
                return esr;
            }
            String parentName = name.substring(0, name.lastIndexOf('.'));
            FieldAttribute attr = FieldAttribute.ofMappedField(esr.source(), parentName, name, field, false);
            return Analyzer.ResolveRefs.withAdditionalAttributesUnlessLookup(esr, List.of(attr), true);
        }
        String syntheticName = NestedScopeField.PREFIX + name;
        if (hasAttribute(esr.output(), name) || hasAttribute(esr.output(), syntheticName)) {
            return esr;
        }
        NestedScopeField field = parents.resolveNestedKey(name, requiredCollectionPath);
        if (field == null) {
            return esr;
        }
        String parentName = syntheticName.substring(0, syntheticName.lastIndexOf('.'));
        FieldAttribute attr = FieldAttribute.ofMappedField(esr.source(), parentName, syntheticName, field, true);
        return Analyzer.ResolveRefs.withAdditionalAttributesUnlessLookup(esr, List.of(attr), true);
    }

    private static EqlRelation injectIntoEqlRelation(EqlRelation eql, String name, KeyKind kind, AnalyzerContext context) {
        if (kind != KeyKind.ORDINARY || hasAttribute(eql.output(), name)) {
            return eql;
        }
        FlattenedParents parents = context.flattenedParents(eql);
        if (parents.isEmpty()) {
            return eql;
        }
        EsField field = parents.resolveOrdinaryKey(name);
        if (field == null) {
            return eql;
        }
        String parentName = name.substring(0, name.lastIndexOf('.'));
        FieldAttribute attr = FieldAttribute.ofMappedField(eql.source(), parentName, name, field, false);
        return ResolveUnmapped.withAdditionalAttributes(eql, List.of(attr));
    }

    private static boolean hasAttribute(List<Attribute> attributes, String name) {
        for (Attribute attr : attributes) {
            if (attr.name().equals(name)) {
                return true;
            }
        }
        return false;
    }
}
