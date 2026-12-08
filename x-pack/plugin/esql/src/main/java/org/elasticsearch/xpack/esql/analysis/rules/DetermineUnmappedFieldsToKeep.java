/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis.rules;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Strings;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.xpack.esql.analysis.Analyzer;
import org.elasticsearch.xpack.esql.analysis.AnalyzerContext;
import org.elasticsearch.xpack.esql.analysis.UnmappedResolution;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedStar;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.util.CollectionUtils;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Fork;
import org.elasticsearch.xpack.esql.plan.logical.InlineStats;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.MergePlan;
import org.elasticsearch.xpack.esql.plan.logical.MetricsInfo;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.TsInfo;
import org.elasticsearch.xpack.esql.plan.logical.UnaryPlan;
import org.elasticsearch.xpack.esql.plan.logical.UnionAll;
import org.elasticsearch.xpack.esql.plan.logical.UnmappedFieldsAttribute;
import org.elasticsearch.xpack.esql.plan.logical.UnmappedFieldsPattern;
import org.elasticsearch.xpack.esql.plan.logical.join.IndependentSubqueryJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.Join;
import org.elasticsearch.xpack.esql.plan.logical.local.ResolvingProject;
import org.elasticsearch.xpack.esql.rule.ParameterizedRule;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import static org.elasticsearch.xpack.esql.core.expression.Expressions.keepExistingUnsupportedAttributes;

/**
 * When {@code SET unmapped_fields="LOAD_ALL"} is in effect, annotates
 * each non-LOOKUP {@link EsRelation} with an {@link UnmappedFieldsAttribute} carrying the
 * {@link UnmappedFieldsPattern} that describes which additional (currently unmapped) source fields
 * would survive to the query output. The shard reads only the fields that pattern includes.
 *
 * <p>When the computed pattern is {@link UnmappedFieldsPattern#NONE}—e.g., a pattern-less {@code KEEP}
 * that can never let an unmapped source field through—the rule leaves the plan untouched, so data nodes
 * never load {@code _source} for it.
 *
 * <p>The rule also leaves the plan untouched when the query has a column named {@code _unmapped_fields} of its own, at any
 * node: a mapped or demand-loaded field, an {@code EVAL} or {@code RENAME} target, an {@code ENRICH} or {@code LOOKUP JOIN}
 * field. The query's column wins, and a warning says so, unless the query has no relation that reads {@code _source}, as a lone
 * {@code ROW}, where renaming the column would not get any unmapped field. Adding the
 * {@link UnmappedFieldsAttribute} next to it would not work, since {@code EVAL} shadows by name and union and fork branches line
 * their columns up by name.
 *
 * <p>A view is a boundary this setting does not reach into: nothing inside a view branch is stamped or otherwise looked at, as a view
 * is a virtual index with no {@code _source} of its own. A view has no {@code _unmapped_fields} column, so where a union has one
 * from another branch, the view contributes nulls to it, like any branch that cannot surface it.
 *
 * <p>{@link MergePlan} is n-ary: each branch is stamped with its own pattern. Named unmapped mentions are aligned
 * like {@code LOAD}: a mention in one branch is materialized in every sibling that can surface it, and the key stays in
 * {@code _unmapped_fields}, as for any other name the query uses. Extra fields that a branch does not keep (literal
 * {@code KEEP}, {@code STATS}) are not loaded there; such a branch contributes nulls to the merge's
 * {@code _unmapped_fields} so the coordinator can still return extras from siblings.
 *
 * <p>Projects in the plan were resolved before this rule adds the attribute, so it is re-appended there, and the merge's output
 * is refreshed to pick it up from its branches.
 *
 * <p>The rule runs in the Finish Analysis batch <em>before</em> {@link ResolvedProjects}, so
 * {@link ResolvingProject} nodes — which carry the original wildcard patterns — are still present.
 * For any other {@link UnmappedResolution} the rule is a no-op.
 */
public class DetermineUnmappedFieldsToKeep extends ParameterizedRule<LogicalPlan, LogicalPlan, AnalyzerContext> {
    /** Header warning for a query with a column named like the one of unmapped fields, which therefore is not returned. */
    public static final String UNMAPPED_FIELDS_NAME_TAKEN_WARNING = "The query has a column named ["
        + UnmappedFieldsAttribute.ATTRIBUTE_NAME
        + "], so the unmapped fields are not returned in a column of that name; rename that column to get them";

    @Override
    public LogicalPlan apply(LogicalPlan plan, AnalyzerContext context) {
        if (context.unmappedResolution().loadsAllUnmappedFields() == false) {
            return plan;
        }
        // Finish Analysis still runs if Resolution left names unresolved (DROP hid a field the outer query
        // still mentions). output() on those projections throws UnresolvedException; skip so the Verifier
        // can report Unknown column.
        if (plan.resolved() == false) {
            return plan;
        }
        if (hasColumnNamedLikeUnmappedFields(plan)) {
            // Warn even if no unmapped field could have been returned anyway, e.g. after an exact KEEP: the column of that name is
            // then the query's own, which is not what a user reading its name expects. But not for a query with no relation that reads
            // _source, as a lone ROW: the warning says to rename the column to get the unmapped fields, and there are none to get.
            if (hasRelationThatReadsSource(plan)) {
                context.deferredHeaderWarnings().add(UNMAPPED_FIELDS_NAME_TAKEN_WARNING);
            }
            return plan;
        }
        UnmappedFieldsPattern pattern = computeUnmappedFieldsToKeep(plan);
        LogicalPlan result;
        if (plan.noneMatch(p -> p instanceof MergePlan || p instanceof IndependentSubqueryJoin)) {
            result = stampAll(plan).transformUp(Project.class, DetermineUnmappedFieldsToKeep::passThroughUnmappedFields);
        } else if (pattern.isNone()) {
            // Exact KEEP/STATS above a merge must not stamp or pass _unmapped_fields through: replaceChild on a
            // ResolvingProject would re-append it.
            return plan;
        } else {
            // Project pass before merge finish keeps _unmapped_fields on branch Projects. The pass after
            // picks it up on Projects above the merge, whose child output only includes the column after refresh.
            LogicalPlan annotated = annotate(plan, pattern);
            result = ViewUtils.transformUpOutsideViews(annotated, Project.class, DetermineUnmappedFieldsToKeep::passThroughUnmappedFields);
            result = ViewUtils.transformUpOutsideViews(result, MergePlan.class, DetermineUnmappedFieldsToKeep::finishMergeUnmappedFields);
            result = ViewUtils.transformUpOutsideViews(result, Project.class, DetermineUnmappedFieldsToKeep::passThroughUnmappedFields);
        }
        return unmappedFieldsLast(result);
    }

    /**
     * The {@code _unmapped_fields} column is the last one of the output, wherever the commands of the query add their own. It is
     * stamped on the relation, so it would otherwise sit right after the columns of the relation and before the ones that {@code EVAL},
     * {@code INLINE STATS} and the like add, while the output of a {@code FORK} or a union has it last, as it unions it at the end. The
     * same query should not return the columns in another order because a {@code FORK} follows.
     */
    private static LogicalPlan unmappedFieldsLast(LogicalPlan plan) {
        List<Attribute> output = plan.output();
        int column = -1;
        for (int i = 0; i < output.size(); i++) {
            if (output.get(i) instanceof UnmappedFieldsAttribute) {
                column = i;
                break;
            }
        }
        if (column < 0 || column == output.size() - 1) {
            return plan;
        }
        // A ResolvingProject computes its projections from the output of its child, and appends the unmapped fields after the others,
        // which is what moves it. Like a KEEP *, it is also kept up to date when later rules change that output, which a plain Project
        // would not be, e.g. for the columns that FILLNULL loads late.
        return new ResolvingProject(
            Source.EMPTY,
            plan,
            new ResolvingProject.Command(ResolvingProject.Kind.KEEP, List.of(new UnresolvedStar(Source.EMPTY, null)), attrs -> attrs)
        );
    }

    /**
     * Whether the query has an index that could supply unmapped fields: not a lookup index, nor a view, which has no {@code _source}.
     * A view body is not looked into, and neither is its root, which {@link ViewUtils#anyMatchOutsideViews} would test: a view defined
     * as {@code FROM test} is not a source of the query because its body is one.
     */
    private static boolean hasRelationThatReadsSource(LogicalPlan plan) {
        boolean[] found = { false };
        ViewUtils.forEachOutsideViews(plan, p -> found[0] |= p instanceof EsRelation esr && esr.indexMode() != IndexMode.LOOKUP);
        return found[0];
    }

    /**
     * Whether the query has a column named like {@code _unmapped_fields} of its own, at any node. A view contributes the column it
     * outputs, not whatever its body had along the way.
     */
    private static boolean hasColumnNamedLikeUnmappedFields(LogicalPlan plan) {
        return ViewUtils.anyMatchOutsideViews(
            plan,
            p -> p.output().stream().anyMatch(a -> a.name().equals(UnmappedFieldsAttribute.ATTRIBUTE_NAME))
        );
    }

    /**
     * Computes the {@link UnmappedFieldsPattern} describing which additional (currently unmapped)
     * source fields would survive to the output of {@code plan}.
     * <p>
     * Only KEEP and DROP (as {@link ResolvingProject}) restrict the pattern: they contribute the include/exclude patterns they were
     * written with, each one adding a single OR group, while {@link UnmappedFieldsPattern#intersect} applies AND across chained
     * commands. DROP removes what it matches everywhere, columns and keys.
     * <p>
     * Nothing else does. A column is a name, and it leaves the keys of the unmapped fields as they are, whatever the column is: a field
     * that some index maps (which is not a key of the documents of an index that does not), a field that the query names and that is
     * loaded for it, or one that a command adds or shadows (an EVAL alias, a RENAME target, an ENRICH or LOOKUP JOIN field). The unmapped
     * fields hold what the documents had, as the keys of a {@code flattened} field do when a query names them, and RENAME renames
     * columns, not keys.
     * <p>
     * For {@link Join}, only the left side is recursed into. {@link MergePlan} is treated as transparent; branch-local
     * {@code KEEP}/{@code DROP} patterns are applied in {@link #annotate} by recomputing this for each child. Other non-unary plans fall
     * back to {@link UnmappedFieldsPattern#ALL}; those queries are rejected by the {@code Verifier}'s {@code LOAD_ALL} command
     * allow-list.
     */
    private static UnmappedFieldsPattern computeUnmappedFieldsToKeep(LogicalPlan plan) {
        // These replace the columns of their input with their own, so no unmapped field can reach their output.
        if (plan instanceof Aggregate || plan instanceof MetricsInfo || plan instanceof TsInfo) {
            return UnmappedFieldsPattern.NONE;
        }
        UnmappedFieldsPattern fromChild = switch (plan) {
            // INLINE STATS preserves input rows via a left join with its Aggregate, which is also its child - so walk the
            // input, i.e. the grandchild. Recursing into the Aggregate would return NONE, which is right for STATS
            // (the unmapped fields can be dropped) but not here.
            case InlineStats inlineStats -> computeUnmappedFieldsToKeep(inlineStats.aggregate().child());
            case UnaryPlan unary -> computeUnmappedFieldsToKeep(unary.child());
            // Only the left side can carry the _unmapped_fields column: apply() skips IndexMode.LOOKUP
            // relations, so the right-hand lookup index never contributes unmapped source fields.
            case Join join -> computeUnmappedFieldsToKeep(join.left());
            default -> UnmappedFieldsPattern.ALL;
        };
        // Nothing but KEEP and DROP restricts the keys: a column, whether a mapped field, one the query names or one that a command adds,
        // is a name of its own and leaves the keys of the unmapped fields as they are, as it does for the keys of a flattened field.
        return plan instanceof ResolvingProject project ? project.unmappedFieldsPattern().intersect(fromChild) : fromChild;
    }

    /**
     * No {@link MergePlan} or {@link IndependentSubqueryJoin} in the plan: one pattern for the whole query,
     * stamped onto every non-LOOKUP {@link EsRelation} in a single {@code transformUp}.
     */
    private static LogicalPlan stampAll(LogicalPlan plan) {
        UnmappedFieldsPattern pattern = computeUnmappedFieldsToKeep(plan);
        return pattern.isNone() ? plan : plan.transformUp(EsRelation.class, esr -> stamp(esr, pattern));
    }

    /**
     * Stamps {@link UnmappedFieldsAttribute} onto non-LOOKUP {@link EsRelation}s. {@link MergePlan} is
     * n-ary: each branch is annotated with its own pattern. An {@link IndependentSubqueryJoin} is binary, and its
     * right side is a subquery executed on its own, so it is annotated with {@link UnmappedFieldsPattern#NONE}
     * rather than its own KEEP pattern. Otherwise, for an IN subquery, {@code _unmapped_fields} becomes an extra
     * output column after IN arity was already accepted, and for a JOIN on a subquery, the subquery's column
     * replaces the left side's, as the right side of a join wins a name clash.
     * Every other node is only walked to reach those; recursion stops at a union so a parent
     * pattern cannot stamp through it.
     */
    private static LogicalPlan annotate(LogicalPlan plan, UnmappedFieldsPattern pattern) {
        if (plan instanceof MergePlan merge) {
            List<LogicalPlan> children = merge.children();
            List<LogicalPlan> newChildren = new ArrayList<>(children.size());
            for (int i = 0; i < children.size(); i++) {
                LogicalPlan child = children.get(i);
                if (ViewUtils.isViewBody(merge, i)) {
                    // A view is a virtual index with no _source of its own, and the setting ends at its boundary: it has no
                    // _unmapped_fields column, and where a sibling has one, finishMergeUnmappedFields null-fills the view's.
                    newChildren.add(child);
                } else {
                    newChildren.add(annotate(child, computeUnmappedFieldsToKeep(child).intersect(pattern)));
                }
            }
            return merge.replaceChildren(newChildren);
        }
        if (plan instanceof IndependentSubqueryJoin && plan instanceof Join join) {
            return join.replaceChildren(annotate(join.left(), pattern), annotate(join.right(), UnmappedFieldsPattern.NONE));
        }
        if (pattern.isNone()) {
            return plan;
        }
        if (plan instanceof EsRelation esr) {
            return stamp(esr, pattern);
        }
        if (plan.noneMatch(p -> p instanceof MergePlan || p instanceof IndependentSubqueryJoin)) {
            return plan.transformUp(EsRelation.class, esr -> stamp(esr, pattern));
        }
        return plan.replaceChildren(plan.children().stream().map(c -> annotate(c, pattern)).toList());
    }

    private static EsRelation stamp(EsRelation esr, UnmappedFieldsPattern pattern) {
        return pattern.isNone() || esr.indexMode() == IndexMode.LOOKUP
            ? esr
            : esr.withAdditionalAttribute(new UnmappedFieldsAttribute(Source.EMPTY, pattern));
    }

    /**
     * Projects were resolved before this rule adds {@code _unmapped_fields}. {@link ResolvingProject} already re-appends it;
     * other Projects would otherwise drop the column before it is returned.
     */
    private static Project passThroughUnmappedFields(Project project) {
        if (project instanceof ResolvingProject rp && rp.unmappedFieldsPattern().isNone()) {
            return project;
        }
        var noStaleFields = dropStaleNoFields(project);
        List<UnmappedFieldsAttribute> unmapped = CollectionUtils.collect(noStaleFields.child().output(), UnmappedFieldsAttribute.class);
        if (unmapped.isEmpty()) {
            return noStaleFields;
        }
        Set<String> names = new HashSet<>(Expressions.names(noStaleFields.projections()));
        List<UnmappedFieldsAttribute> missing = unmapped.stream()
            .filter(attr -> names.contains(attr.name()) == false)
            .collect(Collectors.toList());
        return noStaleFields.withAdditionalProjections(missing);
    }

    /** Drop {@code <no-fields>} from a KEEP * once the relation has real columns. */
    private static Project dropStaleNoFields(Project project) {
        var kept = project.projections().stream().filter(projection -> Analyzer.NO_FIELDS_NAME.equals(projection.name()) == false).toList();
        return kept.size() < project.projections().size() ? project.withProjections(kept) : project;
    }

    /**
     * Branches whose pattern is {@link UnmappedFieldsPattern#NONE} never get {@code _unmapped_fields} on the relation. If a sibling did,
     * the merge's output gains the column, so the coordinator sees the {@link UnmappedFieldsAttribute} subtype; the branches without it
     * contribute nulls.
     */
    private static LogicalPlan finishMergeUnmappedFields(MergePlan merge) {
        return switch (merge) {
            case UnionAll unionAll -> alignUnmappedFields(unionAll);
            case Fork fork -> finishForkUnmappedFields(fork);
            default -> throw new IllegalStateException(Strings.format("unexpected MergePlan [%s]", merge.getClass().getSimpleName()));
        };
    }

    private static LogicalPlan finishForkUnmappedFields(Fork fork) {
        boolean hasChildWithUnmappedFields = fork.children()
            .stream()
            .anyMatch(child -> Expressions.names(child.output()).contains(UnmappedFieldsAttribute.ATTRIBUTE_NAME));
        return hasChildWithUnmappedFields ? fork.refreshOutput() : fork;
    }

    /**
     * Rebuilds the {@link UnionAll} output from its branches, appending the {@link UnmappedFieldsAttribute} that unions the
     * branches' patterns; the branches that cannot surface {@code _unmapped_fields} contribute nulls to it.
     */
    private static UnionAll alignUnmappedFields(UnionAll unionAll) {
        UnmappedFieldsAttribute unmapped = unionFrom(unionAll);
        if (unmapped == null) {
            return unionAll;
        }
        List<Attribute> withoutUnmapped = MergePlan.mergeColumns(unionAll.children(), unionAll.output())
            .stream()
            .filter(attr -> attr.name().equals(UnmappedFieldsAttribute.ATTRIBUTE_NAME) == false)
            .toList();
        List<Attribute> newOutput = CollectionUtils.combine(
            keepExistingUnsupportedAttributes(
                MergePlan.toReferenceAttributesPreservingIds(unionAll.children(), withoutUnmapped, unionAll.output()),
                unionAll.output()
            ),
            unmapped
        );
        return newOutput.equals(unionAll.output()) ? unionAll : unionAll.replaceSubPlansAndOutput(unionAll.children(), newOutput);
    }

    /** {@code null} when no branch exposes {@code _unmapped_fields}. */
    private static @Nullable UnmappedFieldsAttribute unionFrom(UnionAll unionAll) {
        UnmappedFieldsAttribute first = null;
        UnmappedFieldsPattern union = UnmappedFieldsPattern.NONE;
        for (LogicalPlan child : unionAll.children()) {
            for (Attribute attr : child.output()) {
                if (attr instanceof UnmappedFieldsAttribute childUfa) {
                    if (first == null) {
                        first = childUfa;
                    }
                    union = union.union(childUfa.pattern());
                }
            }
        }
        if (first == null) {
            return null;
        }
        return union.equals(first.pattern())
            ? first
            : new UnmappedFieldsAttribute(first.source(), first.dataType(), first.nullable(), first.id(), first.synthetic(), union);
    }
}
