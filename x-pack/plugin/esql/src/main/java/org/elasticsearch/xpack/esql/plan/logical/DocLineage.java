/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.mapper.IdFieldMapper;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeMap;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.aggregate.First;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNotNull;
import org.elasticsearch.xpack.esql.plan.logical.fuse.FuseScoreEval;
import org.elasticsearch.xpack.esql.plan.logical.inference.Rerank;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Consumer;

/**
 * Follows rows back to the document they came from, for commands that read data stored with the document
 * ({@code HIGHLIGHT}, semantic chunks).
 * <p>
 * {@link #walk} and {@link #replacedColumns} are the walk {@code HighlightSupport} uses to borrow an upstream
 * {@code WHERE}. {@link #trace} walks the other way, from a column to the index field it holds, and follows attribute
 * ids rather than names so that a reused name cannot send it to the wrong column.
 * <p>
 * A column of a {@code FORK} holds one branch's column on each row, so {@link #trace} follows it into every branch, and the
 * caller decides what the branches' fields mean together, see {@link Kind#MERGED}. {@code FUSE} merges the rows of one document
 * from several branches and keeps any value of every other column, so a column it keeps still holds one document's field, as
 * long as {@code FUSE} groups by the document.
 */
public final class DocLineage {

    private DocLineage() {}

    /**
     * Visits each {@link DocPreserving} node from {@code start} down through {@link DocPreserving#preservingInput()}.
     *
     * @return the first node that is not {@link DocPreserving}: the {@link EsRelation} when lineage is intact, otherwise
     *         the command that merges or multiplies rows
     */
    public static LogicalPlan walk(LogicalPlan start, Consumer<LogicalPlan> visitor) {
        LogicalPlan current = start;
        while (current instanceof DocPreserving docPreserving) {
            visitor.accept(current);
            current = docPreserving.preservingInput();
        }
        return current;
    }

    /** Maps a {@code RENAME} or {@code MV_EXPAND} column to the attribute that now holds its data. */
    public static void replacedColumns(LogicalPlan node, AttributeMap.Builder<Attribute> into) {
        if (node instanceof Project project) {
            AttributeSet output = AttributeSet.of(project.output());
            for (NamedExpression projection : project.projections()) {
                if (projection instanceof Alias alias && alias.child() instanceof Attribute source && output.contains(source) == false) {
                    into.put(source, alias.toAttribute());
                }
            }
        } else if (node instanceof MvExpand mvExpand) {
            into.put(mvExpand.target().toAttribute(), mvExpand.expanded());
        }
    }

    /** Why a trace stopped. */
    public enum Kind {
        /** The column comes directly from a field of an {@link EsRelation}; its field type carries any unmapped marker. */
        FIELD,
        /** The column is the output of an expression or command, so it has no stored values of its own. */
        COMPUTED,
        /** The column is the output of an {@code MV_EXPAND}, which splits one document's values over several rows. */
        MV_EXPANDED,
        /** The rows no longer map to one document each, or the column is not in the relation. */
        BROKEN,
        /**
         * The column is a column of a {@code FORK}, read right after it or through the copy that {@code FUSE} keeps of it when
         * {@code FUSE} groups by the document. Each branch that has the column traces it on its own, see {@link Result#merged()}:
         * each row comes from one branch, so the column holds that branch's field on that row.
         */
        MERGED
    }

    /**
     * One branch of a {@code FORK} and where the column comes from in it.
     *
     * @param index the position of the branch, 0 for the branch {@code FORK} names {@code fork1}
     * @param trace the trace of the branch's column of the same name, from the branch's root
     */
    public record Branch(int index, Result trace) {}

    /**
     * A column of a {@code FORK}, traced into its branches.
     *
     * @param fuse     the aggregation of {@code FUSE} that keeps a copy of the column per document, or {@code null} when the
     *                 column is read right after the {@code FORK}
     * @param fork     the {@code FORK}
     * @param branches the branches that give the column values, in order. A branch without the column, or that only fills it
     *                 with nulls, contributes nulls and is left out, so the list may be shorter than the branches.
     */
    public record Merged(@Nullable Aggregate fuse, Fork fork, List<Branch> branches) {}

    /**
     * Where a column comes from.
     *
     * @param kind      why the trace stopped
     * @param field     the index field, for {@link Kind#FIELD} only
     * @param relation  the relation that outputs {@code field}, for {@link Kind#FIELD} only
     * @param stoppedAt the node that ended the trace, for every kind but {@link Kind#FIELD}. It is {@code null} when the
     *                  column is a computed alias of the call's own {@code Eval}, which is not part of the traced plan.
     * @param traced    the column as the trace last saw it, past every rename: what {@code stoppedAt} outputs, or {@code field}
     * @param merged    the trace into each branch, for {@link Kind#MERGED} only, whose {@code stoppedAt} is the {@code FORK}
     */
    public record Result(
        Kind kind,
        @Nullable FieldAttribute field,
        @Nullable EsRelation relation,
        @Nullable LogicalPlan stoppedAt,
        @Nullable Attribute traced,
        @Nullable Merged merged
    ) {
        public Result(
            Kind kind,
            @Nullable FieldAttribute field,
            @Nullable EsRelation relation,
            @Nullable LogicalPlan stoppedAt,
            @Nullable Attribute traced
        ) {
            this(kind, field, relation, stoppedAt, traced, null);
        }
    }

    /**
     * Follows {@code column} down from {@code input} to the field it holds, by attribute id.
     *
     * @param column          the column the call reads
     * @param input           the plan the call reads from
     * @param sameEvalAliases aliases defined before the call in the call's own {@code Eval} (empty otherwise), which are
     *                        not in {@code input}: {@code EVAL b = body, c = FUNC(b)}
     */
    public static Result trace(Attribute column, LogicalPlan input, List<Alias> sameEvalAliases) {
        Followed followed = followAliases(sameEvalAliases, column);
        Attribute traced = followed.traced();
        if (followed.computed()) {
            return new Result(Kind.COMPUTED, null, null, null, traced);
        }

        LogicalPlan node = input;
        while (true) {
            if (node instanceof EsRelation relation) {
                return atRelation(traced, relation);
            }
            if (node instanceof Project || node instanceof Eval) {
                List<? extends NamedExpression> defined = node instanceof Project project ? project.projections() : ((Eval) node).fields();
                followed = followAliases(defined, traced);
                traced = followed.traced();
                if (followed.computed()) {
                    return new Result(Kind.COMPUTED, null, null, node, traced);
                }
                node = ((UnaryPlan) node).child();
            } else if (node instanceof MvExpand mvExpand && mvExpand.expanded().id().equals(traced.id())) {
                return new Result(Kind.MV_EXPANDED, null, null, node, traced);
            } else if (node instanceof Rerank rerank && rerank.scoreAttribute().id().equals(traced.id())) {
                // RERANK can reuse the id of a mapped DOUBLE, but its values now come from inference.
                return new Result(Kind.COMPUTED, null, null, node, traced);
            } else if (node instanceof FillNull fillNull) {
                // FILLNULL keeps every row, so it is not a break. But a column it fills keeps the field's id until the optimizer
                // expands it, so the id alone would send the trace to the field below. Only a filled column stops here.
                if (fillNull.fills(traced)) {
                    return new Result(Kind.COMPUTED, null, null, node, traced);
                }
                node = fillNull.child();
            } else if (node instanceof DocPreserving docPreserving) {
                LogicalPlan next = docPreserving.preservingInput();
                if (node instanceof InlineStats inlineStats) {
                    // BY alias = field creates an output id, but its values still come from the input field.
                    followed = followAliases(inlineStats.aggregate().groupings(), traced);
                    traced = followed.traced();
                    if (followed.computed()) {
                        return new Result(Kind.COMPUTED, null, null, node, traced);
                    }
                }
                // A command that adds the column, such as an INLINE STATS aggregate or an ENRICH output, computes it.
                if (next.outputSet().contains(traced) == false) {
                    return new Result(Kind.COMPUTED, null, null, node, traced);
                }
                node = next;
            } else if (node instanceof Fork fork) {
                return intoBranches(fork, traced);
            } else if (node instanceof Aggregate aggregate && throughFuse(aggregate, traced) instanceof Result merged) {
                return merged;
            } else {
                return new Result(Kind.BROKEN, null, null, node, traced);
            }
        }
    }

    /**
     * Traces the column of each branch of {@code fork} that has {@code traced}'s name. A branch without it, or that only fills
     * it with nulls, contributes nulls and is left out. When no branch is left, nothing stored fills the column.
     */
    private static Result intoBranches(Fork fork, Attribute traced) {
        if (fork.outputSet().contains(traced) == false) {
            return new Result(Kind.BROKEN, null, null, fork, traced);
        }
        List<Branch> branches = new ArrayList<>(fork.children().size());
        for (int i = 0; i < fork.children().size(); i++) {
            LogicalPlan branch = fork.children().get(i);
            Attribute same = branch.output().stream().filter(a -> a.name().equals(traced.name())).findFirst().orElse(null);
            if (same != null && MergePlan.producesOnlyNull(branch).test(same) == false) {
                branches.add(new Branch(i, trace(same, branch, List.of())));
            }
        }
        if (branches.isEmpty()) {
            return new Result(Kind.COMPUTED, null, null, fork, traced);
        }
        return new Result(Kind.MERGED, null, null, fork, traced, new Merged(null, fork, List.copyOf(branches)));
    }

    /**
     * Follows {@code traced} through the aggregation of {@code FUSE} into the {@code FORK} below it, or returns {@code null}
     * when {@code aggregate} breaks lineage, which it does unless all of these hold: it is the plain aggregation right over the
     * score evaluation of {@code FUSE}, {@code traced} is the copy {@link #anyValueOf} keeps of a column, the aggregation groups
     * by the document ({@link #groupsByDocument}), and the column comes from a {@code FORK} that no other {@code FUSE} merged.
     */
    @Nullable
    private static Result throughFuse(Aggregate aggregate, Attribute traced) {
        if (aggregate.getClass() != Aggregate.class || aggregate.child() instanceof FuseScoreEval == false) {
            return null;
        }
        Attribute input = anyValueInput(aggregate, traced);
        if (input == null || groupsByDocument(aggregate) == false) {
            return null;
        }
        Result below = trace(input, aggregate.child(), List.of());
        if (below.kind() != Kind.MERGED || below.merged().fuse() != null) {
            return null;
        }
        Merged merged = below.merged();
        return new Result(Kind.MERGED, null, null, merged.fork(), below.traced(), new Merged(aggregate, merged.fork(), merged.branches()));
    }

    /**
     * Whether {@code aggregate} groups by exactly the {@code _id} and the {@code _index} of the documents of the {@code FORK} under
     * it, in either order, so that each group holds the rows of one document. Each key is traced into every branch by name,
     * because the branches only line up with the {@code FORK} by position once the optimizer aligns them. Another key, or another
     * one besides, can put several documents in one group.
     */
    private static boolean groupsByDocument(Aggregate aggregate) {
        if (aggregate.groupings().size() != 2) {
            return false;
        }
        Set<String> keys = new HashSet<>();
        for (Expression grouping : aggregate.groupings()) {
            keys.add(grouping instanceof Attribute attribute ? documentKey(attribute, aggregate.child()) : null);
        }
        return keys.equals(Set.of(IdFieldMapper.NAME, MetadataAttribute.INDEX));
    }

    /** {@code _id} or {@code _index} when {@code key} holds that metadata of the document in every branch, otherwise {@code null}. */
    @Nullable
    private static String documentKey(Attribute key, LogicalPlan input) {
        Result result = trace(key, input, List.of());
        if (result.kind() != Kind.MERGED || result.merged().branches().size() != result.merged().fork().children().size()) {
            return null;
        }
        List<String> names = result.merged().branches().stream().map(branch -> documentMetadata(branch.trace())).distinct().toList();
        return names.size() == 1 ? names.getFirst() : null;
    }

    @Nullable
    private static String documentMetadata(Result trace) {
        if (trace.kind() != Kind.COMPUTED || trace.stoppedAt() instanceof EsRelation == false) {
            return null;
        }
        for (Attribute attribute : trace.stoppedAt().output()) {
            if (attribute.id().equals(trace.traced().id())
                && attribute instanceof MetadataAttribute metadata
                && (metadata.name().equals(IdFieldMapper.NAME) || metadata.name().equals(MetadataAttribute.INDEX))) {
                return metadata.name();
            }
        }
        return null;
    }

    /**
     * Any value of {@code column} in a group, from a row that has one: {@code FIRST(column, null) WHERE column IS NOT NULL}. This
     * is how {@code FUSE} keeps every column but its score and {@code _fork}, and the rows of a group by the document are one
     * document, so any of them gives the document's value. A column added to the aggregation of {@code FUSE} has to be kept the
     * same way, which is the shape {@link #anyValueInput} and the fetch phase recognize.
     */
    public static Expression anyValueOf(Source source, Attribute column) {
        return new First(source, column, Literal.NULL).withFilter(new IsNotNull(source, column));
    }

    /**
     * The column that {@code aggregate} keeps any value of as {@code column}, or {@code null} if {@code column} is not such a copy.
     * That is a {@code FIRST} of a column without a sort or a window, and without a filter or one that keeps the rows where the
     * column has a value, as {@link #anyValueOf} builds it.
     */
    @Nullable
    private static Attribute anyValueInput(Aggregate aggregate, Attribute column) {
        for (NamedExpression output : aggregate.aggregates()) {
            if (output.id().equals(column.id())) {
                if (output instanceof Alias alias && alias.child() instanceof First first && first.field() instanceof Attribute input) {
                    boolean anyValue = first.sort().dataType() == DataType.NULL && first.hasWindow() == false;
                    boolean keepsTheRowsWithAValue = first.hasFilter() == false
                        || (first.filter() instanceof IsNotNull isNotNull && isNotNull.field().semanticEquals(input));
                    return anyValue && keepsTheRowsWithAValue ? input : null;
                }
                return null;
            }
        }
        return null;
    }

    private static Result atRelation(Attribute traced, EsRelation relation) {
        for (Attribute attribute : relation.output()) {
            if (attribute.id().equals(traced.id())) {
                // Synthetic columns, such as union-type conversions, and metadata are not stored fields of the document.
                if (attribute instanceof FieldAttribute field && field.synthetic() == false) {
                    return new Result(Kind.FIELD, field, relation, null, traced);
                }
                return new Result(Kind.COMPUTED, null, null, relation, traced);
            }
        }
        return new Result(Kind.BROKEN, null, null, relation, traced);
    }

    /**
     * Where {@link #followAliases} stopped.
     *
     * @param traced   the attribute it ended on: the source past every alias, or for a computed value the alias itself
     * @param computed whether an alias on the way is computed from an expression, so it has no source attribute
     */
    private record Followed(Attribute traced, boolean computed) {}

    /** Follows earlier definitions in the same node; a computed value has no source attribute. */
    private static Followed followAliases(List<? extends Expression> expressions, Attribute traced) {
        Alias alias;
        while ((alias = aliasFor(expressions, traced)) != null) {
            if (alias.child() instanceof Attribute source) {
                traced = source;
            } else {
                return new Followed(traced, true);
            }
        }
        return new Followed(traced, false);
    }

    @Nullable
    private static Alias aliasFor(List<? extends Expression> expressions, Attribute traced) {
        for (Expression expression : expressions) {
            if (expression instanceof Alias alias && alias.id().equals(traced.id())) {
                return alias;
            }
        }
        return null;
    }
}
