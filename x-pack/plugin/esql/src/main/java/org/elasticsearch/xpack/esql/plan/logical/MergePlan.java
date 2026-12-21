/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical;

import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.analysis.AnalysisRegistry;
import org.elasticsearch.xpack.esql.analysis.InSubqueryResolver;
import org.elasticsearch.xpack.esql.capabilities.PostAnalysisPlanVerificationAware;
import org.elasticsearch.xpack.esql.common.Failure;
import org.elasticsearch.xpack.esql.common.Failures;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.AnyNullIsNull;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.IndexNestedAttribute;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.NestedAttribute;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.expression.UnsupportedAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.function.Predicate;
import java.util.stream.IntStream;

import static org.elasticsearch.xpack.esql.analysis.Analyzer.NO_FIELDS;
import static org.elasticsearch.xpack.esql.core.expression.Expressions.keepExistingUnsupportedAttributes;

/**
 * N-ary logical plan whose children are independently planned branches and whose output is the
 * name-union of those branches. {@link Fork} (the {@code FORK} command), {@link UnionAll} (subquery
 * unions), and {@link BranchPlan} (view-produced unions) are the concrete forms. All of them map
 * to {@code MergeExec} at the physical layer.
 */
public abstract class MergePlan extends LogicalPlan implements PostAnalysisPlanVerificationAware, ExecutesOn.Coordinator {

    private final List<Attribute> output;

    protected MergePlan(Source source, List<LogicalPlan> children, List<Attribute> output) {
        super(source, children);
        this.output = output;
    }

    @Override
    public abstract LogicalPlan replaceChildren(List<LogicalPlan> newChildren);

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        throw new UnsupportedOperationException("not serialized");
    }

    @Override
    public String getWriteableName() {
        throw new UnsupportedOperationException("not serialized");
    }

    /**
     * A merge is resolved once its branches are and its output has a column for every column a branch produces. The branches do not
     * have to line up with the output: a branch lacking a column contributes nulls to it, and the optimizer materializes that
     * alignment (see {@link MergeBranchAlignment}). Until then, the output is what the rest of the plan reads.
     * <p>
     * A branch column that is never a merge column does not count: the no-fields marker and IN-subquery marks. Neither does a
     * synthetic attribute that appears in a branch once the merge has columns; it only becomes a merge column if a rule that owns it
     * puts it in the output explicitly (e.g. a union-type conversion pushed into the branches).
     */
    @Override
    public boolean expressionsResolved() {
        if (children().stream().allMatch(LogicalPlan::resolved) == false) {
            return false;
        }
        Set<String> outputNames = new HashSet<>(output.size());
        for (Attribute attr : output) {
            outputNames.add(attr.name());
        }
        for (LogicalPlan child : children()) {
            for (Attribute attr : child.output()) {
                if (outputNames.contains(attr.name()) == false && isMergeColumnCandidate(attr, output)) {
                    return false;
                }
            }
        }
        return true;
    }

    /**
     * Whether a branch column {@code attr} that is not in the merge's {@code output} has to become one of its columns; see
     * {@link #expressionsResolved()}.
     */
    public static boolean isMergeColumnCandidate(Attribute attr, List<Attribute> output) {
        if (attr == NO_FIELDS.getFirst() || InSubqueryResolver.isInSubquerySynthetic(attr)) {
            return false;
        }
        return output.isEmpty() || attr.synthetic() == false;
    }

    /**
     * The columns a merge with branches {@code subplans} and output {@code previous} has once its output is brought up to date with
     * the branches: {@link #outputUnion} of the branches, without the branch columns that {@link #isMergeColumnCandidate} rules
     * out, in the order of {@link #inOrderOf}.
     */
    public static List<Attribute> mergeColumns(List<LogicalPlan> subplans, List<Attribute> previous) {
        Set<String> previousNames = new HashSet<>(previous.size());
        for (Attribute attr : previous) {
            previousNames.add(attr.name());
        }
        List<Attribute> union = new ArrayList<>(outputUnion(subplans));
        union.removeIf(attr -> previousNames.contains(attr.name()) == false && isMergeColumnCandidate(attr, previous) == false);
        return inOrderOf(union, previous);
    }

    /**
     * {@code union}, a merge's new columns (as from {@link #outputUnion}), ordered like the merge's {@code previous} output: the
     * columns it already had keep their position, and new ones come after them, in {@code union}'s order. Once a merge's columns
     * are first determined, later changes to its branches (which can reorder a branch's own output, e.g. an {@code Eval} shadowing
     * one of its columns) must not reorder the columns the query returns.
     */
    public static List<Attribute> inOrderOf(List<Attribute> union, List<Attribute> previous) {
        if (previous.isEmpty()) {
            return union;
        }
        Map<String, Attribute> byName = new LinkedHashMap<>();
        for (Attribute attr : union) {
            byName.putIfAbsent(attr.name(), attr);
        }
        List<Attribute> ordered = new ArrayList<>(union.size());
        for (Attribute attr : previous) {
            Attribute column = byName.remove(attr.name());
            if (column != null) {
                ordered.add(column);
            }
        }
        ordered.addAll(byName.values());
        return ordered;
    }

    public abstract MergePlan replaceSubPlans(List<LogicalPlan> subPlans);

    public abstract MergePlan replaceSubPlansAndOutput(List<LogicalPlan> subPlans, List<Attribute> output);

    /**
     * Re-derives this merge's output from its children's, keeping everything else about the node intact.
     * <p>
     * Deliberately {@code final} and expressed in terms of {@link #replaceSubPlansAndOutput}: a per-subclass
     * implementation only has to construct the node itself, and any such implementation that names a concrete
     * constructor silently downgrades a further subclass. {@link BranchPlan} is the case in point — it carries a
     * named-subqueries map and view-branch keys that a {@code new UnionAll(...)} here would drop, turning its view
     * boundaries back into anonymous union branches. Subclasses only need {@link #replaceSubPlansAndOutput} to be
     * faithful, which they already need for every other rewrite.
     */
    public final MergePlan refreshOutput() {
        return replaceSubPlansAndOutput(children(), refreshedOutput());
    }

    /**
     * Drop branches whose root the {@code isEmpty} predicate considers empty. Each
     * {@link MergePlan} subclass with structural invariants beyond the positional children list
     * (notably {@link BranchPlan}, which carries a named-subqueries map) overrides this method
     * to preserve those invariants.
     * <p>
     * Behaviour:
     * <ul>
     *   <li>nothing pruned → returns {@code this} (cheap no-op);</li>
     *   <li>at least one branch pruned → returns {@code replaceChildren(survivors)} with the
     *       remaining children — this includes the all-empty case, which produces a merge
     *       with zero children. The caller is expected either to short-circuit the
     *       all-empty case before calling (e.g. {@code PruneEmptyMergeBranches} replaces with
     *       a {@code LocalRelation} when every branch reduces to empty) or to let the
     *       analyzer's verifier surface the empty-merge state via {@link #checkBranchCount}.</li>
     * </ul>
     * Single-survivor collapse semantics — a {@link UnionAll}/{@link BranchPlan} with one
     * branch left is equivalent to that branch — are not part of this primitive; callers that
     * want that collapse do it explicitly (see {@code ViewCompaction.stripViewShadowRelations}).
     * A {@link Fork} with a single branch is still a {@link Fork} per FORK syntax.
     */
    public LogicalPlan pruneEmptyBranches(Predicate<LogicalPlan> isEmpty) {
        List<LogicalPlan> kept = new ArrayList<>(children().size());
        for (LogicalPlan child : children()) {
            if (isEmpty.test(child) == false) {
                kept.add(child);
            }
        }
        if (kept.size() == children().size()) {
            return this;
        }
        return replaceChildren(kept);
    }

    /**
     * The output re-derived from the branches, see {@link #mergeColumns}. Once the optimizer has aligned the branches, that is also
     * their columns, in their order.
     */
    protected List<Attribute> refreshedOutput() {
        List<Attribute> merged = mergeColumns(children(), output());
        List<Attribute> converted = toReferenceAttributesPreservingIds(children(), merged, output());
        // LOAD_ALL stamps _unmapped_fields; preserve type-conflict UnsupportedAttributes that union-type resolution Eval-null'd in
        // children.
        if (unmappedFieldsAttributeFromChildren() != null) {
            converted = keepExistingUnsupportedAttributes(converted, this.output());
        }
        return withUnmappedFieldsAttributeFromChildren(converted);
    }

    /**
     * Similar to {@link Expressions#toReferenceAttributesPreservingIds}, except {@code _score} column is converted to
     * a {@code MetadataAttribute} based on the {@code branches} that produced it.

     * @param branches the branches as they will be after this output is installed, which may differ from {@link #children()}
     *                 while the analyzer is still aligning them
     * @param mergedColumns the merged columns to convert into output attributes
     * @param existingOutput the MergePlan's output before the branches changed, whose ids to preserve
     */
    public static List<Attribute> toReferenceAttributesPreservingIds(
        List<LogicalPlan> branches,
        List<? extends NamedExpression> mergedColumns,
        List<Attribute> existingOutput
    ) {
        if (branches.size() == 1) {
            return withScoreAttributeFromChildren(
                branches,
                Expressions.toReferenceAttributesPreservingIds(mergedColumns, existingOutput, true)
            );
        }
        List<Attribute> converted = new ArrayList<>(mergedColumns.size());
        for (NamedExpression column : mergedColumns) {
            converted.addAll(Expressions.toReferenceAttributesPreservingIds(List.of(column), existingOutput, isIndexCollection(column)));
        }
        return withScoreAttributeFromChildren(branches, converted);
    }

    /**
     * Whether a merged column is the collection of an index's nested objects, which keeps the field of the first branch that has it
     * after a merge of several branches: {@code NESTED_EXPAND} and {@code NESTED_ANY} bind to it above the merge and then read each
     * branch's own collection there, see {@code ReadNestedInBranches}. The list or map columns of datasets keep no field, as several
     * branches may hold different fields under one name.
     */
    private static boolean isIndexCollection(NamedExpression column) {
        return column instanceof Attribute attribute && NestedAttribute.of(attribute) instanceof IndexNestedAttribute;
    }

    /**
     * Re-classes the merged {@code _score} column of {@code converted} according to what the {@code branches} put in it.
     * <p>
     * The class is decided from all branches, not just the first one {@link #outputUnion} keeps for the name,
     * because the column's provenance differs per branch:
     * <ul>
     *   <li>a branch that asked for {@code METADATA _score} contributes the live score;</li>
     *   <li>a branch whose {@code _score} holds nothing but nulls has no say: branch alignment filled the column in because
     *   a sibling has it, or the user wrote {@code EVAL _score = null}, and either way its rows stay {@code null} through
     *   later scoring (see {@code ScoreOperator});</li>
     *   <li>any other branch computed its own {@code _score}, which later scoring must not add to.</li>
     * </ul>
     * The merged column is a {@link MetadataAttribute} when at least one branch contributes the live score and none computed
     * its own, and a reference otherwise. The id is preserved either way, so the alignment projections in the branches and
     * the plans above the merge keep resolving against it.
     *
     * @param branches the branches of the MergePlan
     * @param converted the merged columns, with the {@code _score} column as a reference attribute
     */
    public static List<Attribute> withScoreAttributeFromChildren(List<LogicalPlan> branches, List<Attribute> converted) {
        int index = IntStream.range(0, converted.size())
            .filter(i -> converted.get(i).name().equals(MetadataAttribute.SCORE))
            .findFirst()
            .orElse(-1);
        if (index < 0) {
            return converted;
        }

        boolean live = false;
        boolean userDefined = false;
        for (LogicalPlan branch : branches) {
            switch (branchScore(branch)) {
                case USER_DEFINED -> userDefined = true;
                case LIVE -> live = true;
                case EMPTY -> {
                }
            }
        }
        Attribute merged = converted.get(index);
        boolean asMetadata = live && userDefined == false;
        if (asMetadata == MetadataAttribute.isScoreAttribute(merged)) {
            return converted;
        }
        Attribute replacement = asMetadata
            ? new MetadataAttribute(
                merged.source(),
                MetadataAttribute.SCORE,
                merged.dataType(),
                merged.nullable(),
                merged.id(),
                merged.synthetic(),
                false
            )
            : new ReferenceAttribute(
                merged.source(),
                null,
                MetadataAttribute.SCORE,
                merged.dataType(),
                merged.nullable(),
                merged.id(),
                merged.synthetic()
            );
        List<Attribute> result = new ArrayList<>(converted);
        result.set(index, replacement);
        return result;
    }

    /** What a branch puts in its {@code _score} column, see {@link #withScoreAttributeFromChildren}. */
    private enum BranchScore {
        LIVE,
        EMPTY,
        USER_DEFINED
    }

    private static BranchScore branchScore(LogicalPlan branch) {
        for (Attribute attr : branch.output()) {
            if (attr.name().equals(MetadataAttribute.SCORE)) {
                if (MetadataAttribute.isScoreAttribute(attr)) {
                    return BranchScore.LIVE;
                }
                return producesOnlyNull(branch).test(attr) ? BranchScore.EMPTY : BranchScore.USER_DEFINED;
            }
        }
        // this branch does not define a _score column.
        return BranchScore.EMPTY;
    }

    /**
     * Whether a column of {@code branch}'s output holds nothing but nulls. A column written as an explicit
     * {@code EVAL x = null} is indistinguishable from one inserted by Analyzer rules (such as {@code InjectOuterMetadataForSubqueries}),
     * so both are treated alike.
     * <p>
     * Matched on the attribute's id rather than its name: a branch may assign the name more than once, and only the
     * assignment this attribute came from decides what the branch outputs. Matching by name would let an assignment
     * a later one shadows answer for the column. The assignment is looked for in {@link Eval}s and, since the optimizer
     * folds an alignment {@link Eval} into the {@link Project} above it, in {@link Project}s as well.
     * <p>
     * Null-only values are followed through the branch, bottom-up: an alias of a null-only attribute is null-only too,
     * which covers {@code RENAME} and {@code EVAL x = y}, and a nested {@link MergePlan}'s output column is null-only
     * when that column is null-only in every one of its branches. A nested union whose branches all null-fill a column
     * outputs it as a fresh attribute that no alias defines, so without the latter it would look like a computed value.
     * A {@link FillNull} clears the mark from a column it fills, which carries a non-null value from there on even though the
     * command keeps the column's id until the optimizer expands it.
     * <p>
     * Walks {@code branch} once, so build one predicate per branch and test every column of a wide branch against it.
     */
    public static Predicate<Attribute> producesOnlyNull(LogicalPlan branch) {
        Set<NameId> onlyNull = new HashSet<>();
        branch.forEachUp(plan -> {
            switch (plan) {
                case Eval eval -> eval.fields().forEach(alias -> markIfOnlyNull(alias, onlyNull));
                case Project project -> project.projections().forEach(ne -> {
                    if (ne instanceof Alias alias) {
                        markIfOnlyNull(alias, onlyNull);
                    }
                });
                case MergePlan merge -> {
                    if (merge.children().isEmpty() == false) {
                        // A name is null-only if no branch outputs it as a non-null column. A branch that lacks the name
                        // entirely contributes nulls, so it neither adds to nor removes from the result.
                        Set<String> nullsFromMerge = new HashSet<>();
                        Set<String> nonNullNames = new HashSet<>();
                        for (LogicalPlan child : merge.children()) {
                            for (Attribute childAttr : child.output()) {
                                if (onlyNull.contains(childAttr.id())) {
                                    nullsFromMerge.add(childAttr.name());
                                } else {
                                    nonNullNames.add(childAttr.name());
                                }
                            }
                        }
                        nullsFromMerge.removeAll(nonNullNames);
                        for (Attribute out : merge.output()) {
                            if (nullsFromMerge.contains(out.name())) {
                                onlyNull.add(out.id());
                            }
                        }
                    }
                }
                case FillNull fillNull -> fillNull.child().output().forEach(attr -> {
                    // FILLNULL replaces the nulls of a column with a non-null value, so a column it fills is no longer null-only.
                    // The command keeps the column's id until the optimizer expands it, so the id marked below is the one to clear.
                    if (fillNull.fills(attr)) {
                        onlyNull.remove(attr.id());
                    }
                });
                default -> {
                }
            }
        });
        return attr -> onlyNull.contains(attr.id());
    }

    private static void markIfOnlyNull(Alias alias, Set<NameId> onlyNull) {
        if (isGuaranteedNull(alias.child(), onlyNull)) {
            onlyNull.add(alias.id());
        }
    }

    /**
     * {@link Expressions#isGuaranteedNull}, also accepting an attribute already known to be null-only and looking through
     * functions that are null whenever an argument is null.
     */
    private static boolean isGuaranteedNull(Expression e, Set<NameId> onlyNull) {
        if (Expressions.isGuaranteedNull(e) || (e instanceof Attribute attr && onlyNull.contains(attr.id()))) {
            return true;
        }
        return e instanceof AnyNullIsNull && e.children().stream().anyMatch(child -> isGuaranteedNull(child, onlyNull));
    }

    private List<Attribute> withUnmappedFieldsAttributeFromChildren(List<Attribute> converted) {
        UnmappedFieldsAttribute ufa = unmappedFieldsAttributeFromChildren();
        if (ufa == null) {
            return converted;
        }
        for (int i = 0; i < converted.size(); i++) {
            if (converted.get(i).name().equals(UnmappedFieldsAttribute.ATTRIBUTE_NAME)) {
                // Keep the subtype so that _unmapped_fields is found after the merge and returned.
                converted.set(i, ufa.withId(converted.get(i).id()));
                break;
            }
        }
        return converted;
    }

    @Nullable
    private UnmappedFieldsAttribute unmappedFieldsAttributeFromChildren() {
        UnmappedFieldsAttribute first = null;
        UnmappedFieldsPattern union = UnmappedFieldsPattern.NONE;
        for (LogicalPlan child : children()) {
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
        if (union.equals(first.pattern())) {
            return first;
        }
        return new UnmappedFieldsAttribute(first.source(), first.dataType(), first.nullable(), first.id(), first.synthetic(), union);
    }

    @Override
    public List<Attribute> output() {
        return output;
    }

    public static List<Attribute> outputUnion(List<LogicalPlan> subplans) {
        List<Attribute> output = new ArrayList<>();
        Set<String> names = new HashSet<>();
        Set<String> nestedAsUnsupported = nestedMergedAsUnsupported(subplans);
        Map<String, Attribute> typeConflicts = firstTypeConflicts(subplans, nestedAsUnsupported);
        // these are attribute names we know should have an UNSUPPORTED data type in the merge output
        Set<String> unsupportedAttributesNames = outputUnsupportedAttributeNames(subplans, nestedAsUnsupported);
        Set<String> notAlwaysNullNames = namesNotAlwaysNullInSomeBranch(subplans);

        for (var subPlan : subplans) {
            for (var attr : subPlan.output()) {
                DataType type = mergeType(attr, nestedAsUnsupported);
                // When we have multiple attributes with the same name, the ones that have a supported data type take priority.
                // We only add an attribute with an unsupported data type if we know that in the output of the rest of the branches
                // there exists no attribute with the same name and with a supported data type.
                if (type == DataType.UNSUPPORTED && unsupportedAttributesNames.contains(attr.name()) == false) {
                    continue;
                }
                // A merged nested column is one a query can read, whichever branch's column stands for it, unless a branch's
                // column has types that conflict across indices: that one stands for it, so that reading it still asks for a cast
                if (type == DataType.UNSUPPORTED && nestedAsUnsupported.contains(attr.name())) {
                    Attribute conflict = typeConflicts.get(attr.name());
                    attr = conflict != null ? conflict : readableUnsupported(attr);
                }

                // Keep union-type cast synthetics ($$field$converted_to$type): a conversion above the merge still references them. Drop
                // only IN-subquery marks/consts, which are local to the rewrite and leak if they become merge columns.
                if (names.contains(attr.name()) == false
                    && attr != NO_FIELDS.getFirst()
                    && InSubqueryResolver.isInSubquerySynthetic(attr) == false) {
                    names.add(attr.name());
                    // The first branch's column stands for all of them, so it is always null only if every branch's column is.
                    if (attr instanceof UnsupportedAttribute ua && ua.isAlwaysNull() && notAlwaysNullNames.contains(ua.name())) {
                        attr = ua.withAlwaysNull(false);
                    }
                    output.add(attr);
                }
            }
        }
        return output;
    }

    /**
     * The names of the columns that some branch outputs as anything but an {@link UnsupportedAttribute#isAlwaysNull() always null}
     * unsupported column. A branch without the column supplies {@code null}, so it does not add the name.
     */
    private static Set<String> namesNotAlwaysNullInSomeBranch(List<LogicalPlan> subplans) {
        Set<String> names = new HashSet<>();
        for (LogicalPlan subplan : subplans) {
            for (Attribute attr : subplan.output()) {
                if ((attr instanceof UnsupportedAttribute ua && ua.isAlwaysNull()) == false) {
                    names.add(attr.name());
                }
            }
        }
        return names;
    }

    /**
     * Returns a list of attribute names that will need to have the {@code UNSUPPORTED} data type in the merge output.
     * These are attributes that are either {@code UNSUPPORTED} or missing in each branch.
     * If two branches have the same attribute name, but only in one of them the data type is {@code UNSUPPORTED}, this constitutes
     * data type conflict, and so this attribute name will not be returned by this function.
     * Data type conflicts are later on checked in {@code postAnalysisPlanVerification}.
     */
    private static Set<String> outputUnsupportedAttributeNames(List<LogicalPlan> subplans, Set<String> nestedAsUnsupported) {
        Set<String> unsupportedAttributes = new HashSet<>();
        Set<String> conflicting = new HashSet<>();

        for (var subPlan : subplans) {
            for (var attr : subPlan.output()) {
                if (mergeType(attr, nestedAsUnsupported) == DataType.UNSUPPORTED) {
                    unsupportedAttributes.add(attr.name());
                } else {
                    conflicting.add(attr.name());
                }
            }
        }

        unsupportedAttributes.removeAll(conflicting);
        return unsupportedAttributes;
    }

    /**
     * The names of the columns whose nested columns merge as unsupported, see {@link MergeBranchAlignment#nestedMergesAsUnsupported}.
     */
    private static Set<String> nestedMergedAsUnsupported(List<LogicalPlan> subplans) {
        Map<String, List<Attribute>> columns = new HashMap<>();
        for (LogicalPlan subplan : subplans) {
            for (Attribute attr : subplan.output()) {
                columns.computeIfAbsent(attr.name(), name -> new ArrayList<>()).add(attr);
            }
        }
        Set<String> names = new HashSet<>();
        columns.forEach((name, attrs) -> {
            if (MergeBranchAlignment.nestedMergesAsUnsupported(attrs)) {
                names.add(name);
            }
        });
        return names;
    }

    /** The first branch column of each of {@code names} whose types conflict across indices. */
    private static Map<String, Attribute> firstTypeConflicts(List<LogicalPlan> subplans, Set<String> names) {
        Map<String, Attribute> conflicts = new HashMap<>();
        for (LogicalPlan subplan : subplans) {
            for (Attribute attr : subplan.output()) {
                if (names.contains(attr.name()) && attr instanceof FieldAttribute fa && fa.hasTypeConflicts()) {
                    conflicts.putIfAbsent(attr.name(), attr);
                }
            }
        }
        return conflicts;
    }

    private static Attribute readableUnsupported(Attribute attr) {
        if (attr.getClass() == ReferenceAttribute.class && attr.dataType() == DataType.UNSUPPORTED) {
            return attr;
        }
        return new ReferenceAttribute(
            attr.source(),
            attr.qualifier(),
            attr.name(),
            DataType.UNSUPPORTED,
            attr.nullable(),
            attr.id(),
            attr.synthetic()
        );
    }

    private static DataType mergeType(Attribute attr, Set<String> nestedAsUnsupported) {
        return nestedAsUnsupported.contains(attr.name()) && attr.dataType() == DataType.NESTED ? DataType.UNSUPPORTED : attr.dataType();
    }

    @Override
    public BiConsumer<LogicalPlan, Failures> postAnalysisPlanVerification(
        AnalysisRegistry analysisRegistry,
        QueryPragmas pragmas,
        EsqlFlags flags
    ) {
        return (plan, failures) -> {
            if (plan != this) {
                return;
            }
            checkBranchCount(plan, failures, pragmas, flags);
            postAnalysisPlanVerification().accept(plan, failures);
        };
    }

    void checkBranchCount(LogicalPlan plan, Failures failures, QueryPragmas pragmas, EsqlFlags flags) {
        if (plan.children().isEmpty()) {
            failures.add(Failure.fail(plan, "{} requires at least one branch", plan.getClass().getSimpleName()));
        }
    }
}
