/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.logical.fetch;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.mapper.IdFieldMapper;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.aggregate.First;
import org.elasticsearch.xpack.esql.expression.function.aggregate.FirstDocId;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToString;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNotNull;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.fetch.PlanFetch.Declined;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.fetch.PlanFetch.Demand;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.DocPreserving;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.ExecutesOn;
import org.elasticsearch.xpack.esql.plan.logical.ExecutesOn.ExecuteLocation;
import org.elasticsearch.xpack.esql.plan.logical.Fork;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.UnaryPlan;
import org.elasticsearch.xpack.esql.plan.logical.fuse.FuseScoreEval;
import org.elasticsearch.xpack.esql.session.Configuration;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Plans the fetch phase for the rows of a {@code FORK}, with or without {@code FUSE} after it, when every branch ends in
 * a cut that the data nodes and the coordinator both apply, and a cut after the merge picks the rows the query returns.
 * <p>
 * {@code FROM idx METADATA _score | FORK (WHERE MATCH(a, "x") | SORT _score DESC | LIMIT 50)
 * (WHERE MATCH(b, "x") | SORT _score DESC | LIMIT 50) | SORT _score DESC | LIMIT 10 | KEEP a, b, _score} before:
 * <pre>{@code
 * Project[a, b, _score]
 * \_TopN[_score DESC, 10]
 *   \_Fork[a, b, _score, _fork]
 *     |_Project[a, b, _score, _fork] <- Eval[_fork = "fork1"] <- TopN[_score DESC, 50] <- ...
 *     \_Project[a, b, _score, _fork] <- Eval[_fork = "fork2"] <- TopN[_score DESC, 50] <- ...
 * }</pre>
 * and after:
 * <pre>{@code
 * Project[a, b, _score]
 * \_Fetch[_doc, fetched=[a, b]]
 *   \_TopN[_score DESC, 10]
 *     \_Fork[_doc, _score, _fork]
 *       |_Project[_doc, _score, _fork] <- Eval[_fork = "fork1"] <- TopN[_score DESC, 50] <- ...
 *       \_Project[_doc, _score, _fork] <- Eval[_fork = "fork2"] <- TopN[_score DESC, 50] <- ...
 * }</pre>
 * Each branch sends the documents of its rows with the columns its own cut and its commands read. The mapper puts an
 * exchange below the cut of each branch, and {@code ProjectAwayColumns} sends only what the projection at the top of the
 * branch keeps. The coordinator cuts every branch, merges their rows, cuts again, and fetches the other columns for the
 * rows of the final cut only.
 * <p>
 * With {@code FUSE}, {@code FROM idx METADATA _id, _index, _score | FORK (...) (...) | FUSE | SORT _score DESC | LIMIT 10
 * | KEEP a, b, _score} before:
 * <pre>{@code
 * Project[a, b, _score]
 * \_TopN[_score DESC, 10]
 *   \_Aggregate[BY _id, _index: SUM(_score) AS _score, FIRST(a) AS a, FIRST(b) AS b]
 *     \_FuseScoreEval[_score, _fork]
 *       \_Fork[a, b, _id, _index, _score, _fork]
 * }</pre>
 * and after:
 * <pre>{@code
 * Project[a, b, _score]
 * \_Fetch[_doc, fetched=[a, b]]
 *   \_TopN[_score DESC, 10]
 *     \_Aggregate[BY _id, _index: FIRST_DOC_ID(_doc) AS _doc, SUM(_score) AS _score]
 *       \_FuseScoreEval[_score, _fork]
 *         \_Fork[_doc, _id, _index, _score, _fork]
 * }</pre>
 * {@code FUSE} groups the rows by {@code _id} and {@code _index}, so the rows of a group are one document, once for each
 * branch that found it. The {@code FIRST} of a column takes any value of the group, which is the value of that document,
 * so the fetch loads it instead. {@link FirstDocId} keeps the {@code _doc} of the first row of each group. Any other
 * aggregation that groups by the document gets the same treatment. {@link FuseScoreEval} scores each row again and keeps
 * it, so the {@code _doc} of each row passes through it. It isn't {@link DocPreserving}, since it replaces {@code _score}
 * under the same id, so the rule accepts it by class, below the aggregation only.
 * <p>
 * A column of the merge is fetched when all of these hold:
 * <ul>
 *     <li>every branch defers it on its own, see {@link PlanFetch#demand}, and passes it on after its cut without
 *     reading it,</li>
 *     <li>it is the same field, or the same metadata, like {@code _source}, in every branch, so the document gives the
 *     same value whatever branch found it,</li>
 *     <li>nothing between the merge and the final cut reads it, nor the final cut itself. The aggregation by document
 *     may read it through one {@code FIRST} that takes any value, if nothing after the aggregation reads that
 *     {@code FIRST} before the fetch.</li>
 * </ul>
 * Every branch must read the same indices, which authorize the fetch.
 */
final class ForkFetch {
    private ForkFetch() {}

    /**
     * A {@code FORK} the rule can rewrite.
     *
     * @param between           the commands between the final cut and the merge, from the cut down
     * @param finalCut          the cut closest to the merge, above which the fetch runs
     * @param documentAggregate the aggregation in {@code between} that groups the rows by document, like the one of
     *                          {@code FUSE}, or {@code null}
     * @param relation          the relation of the first branch. Every branch reads the same indices.
     * @param deferred          the positions of the merged columns the branches no longer send
     * @param fetched           the columns the fetch appends. Each takes the id of the column it replaces after the final
     *                          cut, the merged column or its {@code FIRST}, unless {@code relabeled} replaces it.
     * @param relabeled         the {@code FIRST}s of {@code text} columns, computed from the fetched columns right after
     *                          the fetch. {@code FIRST} returns {@code keyword} for a {@code text} field.
     */
    record Candidate(
        Fork fork,
        List<UnaryPlan> between,
        UnaryPlan finalCut,
        @Nullable Aggregate documentAggregate,
        List<Branch> branches,
        EsRelation relation,
        Set<Integer> deferred,
        List<Attribute> fetched,
        List<Alias> relabeled
    ) implements PlanFetch.Shape {}

    /**
     * One branch of the merge.
     *
     * @param root            the projection that ends the branch, whose output lines up with the merge's
     * @param demand          the columns the branch would defer on its own
     * @param readAfterTheCut the columns the branch reads between its cut and its root, other than to pass them on
     */
    record Branch(Project root, EsRelation relation, Demand demand, AttributeSet readAfterTheCut) implements BranchShape {}

    /** What the checks of one branch found: the branch, or why the plan stays eager. */
    sealed interface BranchShape permits Declined, Branch {}

    /**
     * @param plan          the whole plan
     * @param path          the commands from the root of {@code plan} down to the one right above {@code fork}
     * @param fork          the merge the walk from the root ends at
     * @param configuration the configuration of the query, which the functions the rule adds take
     */
    static PlanFetch.Shape shape(LogicalPlan plan, List<UnaryPlan> path, Fork fork, Configuration configuration) {
        // the branches may send any number of rows, so the cut closest to the merge can always drop some
        int cutIndex = path.size() - 1;
        while (cutIndex >= 0 && PlanFetch.isCut(path.get(cutIndex)) == false) {
            cutIndex--;
        }
        if (cutIndex < 0) {
            return new Declined("no [TopN] cuts the rows of the [FORK]");
        }
        UnaryPlan finalCut = path.get(cutIndex);
        for (UnaryPlan node : path.subList(0, cutIndex)) {
            if (PlanFetch.isSupportedAfterCut(node) == false) {
                return new Declined("[" + node.nodeName() + "] runs after the cut");
            }
        }
        List<UnaryPlan> between = List.copyOf(path.subList(cutIndex + 1, path.size()));
        Aggregate documentAggregate = null;
        for (UnaryPlan node : between) {
            if (documentAggregate == null && node instanceof Aggregate aggregate && groupsByDocument(aggregate, fork)) {
                documentAggregate = aggregate;
                continue;
            }
            boolean scoresBeforeTheAggregate = documentAggregate != null && node instanceof FuseScoreEval;
            if (scoresBeforeTheAggregate == false && carriesDocOnTheCoordinator(node) == false) {
                return new Declined("[" + node.nodeName() + "] runs between the cut and the [FORK]");
            }
        }

        List<Branch> branches = new ArrayList<>(fork.children().size());
        for (LogicalPlan child : fork.children()) {
            switch (branch(child, fork.output().size())) {
                case Declined declined -> {
                    return declined;
                }
                case Branch branch -> branches.add(branch);
            }
        }
        EsRelation relation = branches.getFirst().relation();
        for (Branch branch : branches) {
            EsRelation other = branch.relation();
            if (other.indexPattern().equals(relation.indexPattern()) == false
                || PlanFetch.localIndices(other).equals(PlanFetch.localIndices(relation)) == false) {
                return new Declined("the branches of the [FORK] read different indices");
            }
        }

        AttributeSet requiredAfterTheCut = PlanFetch.requiredAfterCut(plan, finalCut);
        Reads reads = Reads.of(between, finalCut, documentAggregate);
        Set<Integer> deferred = new HashSet<>();
        List<Attribute> fetched = new ArrayList<>();
        List<Alias> relabeled = new ArrayList<>();
        for (int position = 0; position < fork.output().size(); position++) {
            Attribute column = sameDeferredColumn(branches, position);
            Attribute merged = fork.output().get(position);
            if (column == null || reads.ofTheMerge().contains(merged)) {
                continue;
            }
            // the column the commands after the merge read for this one
            Attribute replaced = merged;
            if (documentAggregate != null) {
                List<? extends NamedExpression> uses = documentAggregate.aggregates()
                    .stream()
                    .filter(aggregate -> aggregate.references().contains(merged))
                    .toList();
                if (uses.isEmpty()) {
                    deferred.add(position);
                    continue;
                }
                if (uses.size() > 1 || takesAnyValueOf(uses.getFirst(), merged) == false) {
                    continue;
                }
                replaced = uses.getFirst().toAttribute();
                if (reads.ofTheAggregate().contains(replaced)) {
                    continue;
                }
            }
            if (requiredAfterTheCut.contains(replaced) == false) {
                deferred.add(position);
            } else if (replaced.dataType() == column.dataType()) {
                deferred.add(position);
                fetched.add(column.withId(replaced.id()));
            } else if (column.dataType() == DataType.TEXT && replaced.dataType() == DataType.KEYWORD) {
                // TO_STRING passes the values of a text column on as they are
                Attribute text = column.withId(new NameId());
                deferred.add(position);
                fetched.add(text);
                ToString keyword = new ToString(replaced.source(), text, configuration);
                relabeled.add(new Alias(replaced.source(), replaced.name(), keyword, replaced.id()));
            } else {
                assert false : "[" + replaced + "] stands for [" + column + "] with another type";
            }
        }
        if (fetched.isEmpty()) {
            return new Declined("the cuts read every column, or the others cannot be fetched");
        }
        return new Candidate(fork, between, finalCut, documentAggregate, branches, relation, deferred, fetched, relabeled);
    }

    static LogicalPlan rewrite(LogicalPlan plan, Candidate candidate) {
        // every branch adds a _doc of its own at the same position, so the merge has one column of documents
        List<LogicalPlan> children = new ArrayList<>(candidate.branches().size());
        for (Branch branch : candidate.branches()) {
            children.add(narrowBranch(branch, candidate.deferred(), PlanFetch.newDocAttribute()));
        }
        Fork fork = candidate.fork();
        Attribute doc = PlanFetch.newDocAttribute();
        List<Attribute> merged = new ArrayList<>();
        merged.add(doc);
        AttributeSet.Builder deferredColumns = AttributeSet.builder();
        for (int position = 0; position < fork.output().size(); position++) {
            if (candidate.deferred().contains(position)) {
                deferredColumns.add(fork.output().get(position));
            } else {
                merged.add(fork.output().get(position));
            }
        }
        LogicalPlan below = fork.replaceSubPlansAndOutput(children, merged);
        for (UnaryPlan node : candidate.between().reversed()) {
            if (node == candidate.documentAggregate()) {
                Alias firstDoc = new Alias(node.source(), doc.name(), new FirstDocId(node.source(), doc));
                below = keepTheFirstDocument(candidate.documentAggregate(), below, firstDoc, deferredColumns.build());
                doc = firstDoc.toAttribute();
            } else if (node instanceof Project project) {
                List<NamedExpression> projections = new ArrayList<>(project.projections().size() + 1);
                projections.add(doc);
                projections.addAll(project.projections());
                below = new Project(project.source(), below, projections);
            } else {
                below = node.replaceChild(below);
            }
        }
        return PlanFetch.fetchAfterTheCut(
            plan,
            candidate.finalCut(),
            candidate.finalCut().replaceChild(below),
            doc,
            candidate.fetched(),
            candidate.relabeled(),
            candidate.relation()
        );
    }

    /**
     * Whether a detached {@code _doc} passes through {@code command} on the coordinator, after the cut of a branch or
     * the merge: a command of one input that keeps every row tied to its document, see {@link DocPreserving}.
     */
    private static boolean carriesDocOnTheCoordinator(UnaryPlan command) {
        return command instanceof DocPreserving
            && (command instanceof ExecutesOn executesOn && executesOn.executesOn() == ExecuteLocation.REMOTE) == false;
    }

    /**
     * Whether every group of {@code aggregate} is one document: it groups the rows of {@code fork} by their {@code _id}
     * and their {@code _index}, as every branch names them, and by nothing else. A key that can hold several values, like
     * {@code FUSE KEY BY _id, _index, tags}, gives a row several groups, which {@link FirstDocId} can't take.
     */
    private static boolean groupsByDocument(Aggregate aggregate, Fork fork) {
        if (aggregate.getClass() != Aggregate.class) {
            return false;
        }
        boolean byId = false;
        boolean byIndex = false;
        for (Expression grouping : aggregate.groupings()) {
            int position = grouping instanceof Attribute attribute ? positionInTheMerge(fork, attribute) : -1;
            if (position >= 0 && everyBranchHasMetadata(fork, position, IdFieldMapper.NAME)) {
                byId = true;
            } else if (position >= 0 && everyBranchHasMetadata(fork, position, MetadataAttribute.INDEX)) {
                byIndex = true;
            } else {
                return false;
            }
        }
        return byId && byIndex;
    }

    /** The position of {@code attribute} in the output of {@code fork}, or {@code -1}. */
    private static int positionInTheMerge(Fork fork, Attribute attribute) {
        for (int position = 0; position < fork.output().size(); position++) {
            if (fork.output().get(position).id().equals(attribute.id())) {
                return position;
            }
        }
        return -1;
    }

    private static boolean everyBranchHasMetadata(Fork fork, int position, String name) {
        for (LogicalPlan branch : fork.children()) {
            Attribute column = branch.output().get(position);
            if (column instanceof MetadataAttribute == false || column.name().equals(name) == false) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether {@code aggregate} takes any value of {@code merged} in its group, like the {@code FIRST} that {@code FUSE}
     * adds for each column: no sort, and at most a filter that keeps the rows with a value. The rows of a group are one
     * document, so any row gives the value the fetch loads.
     */
    private static boolean takesAnyValueOf(NamedExpression aggregate, Attribute merged) {
        if (aggregate instanceof Alias alias && alias.child() instanceof First first) {
            boolean anyValue = first.sort().dataType() == DataType.NULL && first.hasWindow() == false;
            boolean keepsTheRowsWithAValue = first.hasFilter() == false
                || (first.filter() instanceof IsNotNull isNotNull && isNotNull.field().semanticEquals(merged));
            return first.field().semanticEquals(merged) && anyValue && keepsTheRowsWithAValue;
        }
        return false;
    }

    /**
     * {@code aggregate} over {@code child}, keeping the first {@code _doc} of each group instead of the aggregates that
     * read the {@code deferred} columns: the {@code FIRST}s the fetch replaces, and those nothing reads after the cut.
     */
    private static Aggregate keepTheFirstDocument(Aggregate aggregate, LogicalPlan child, Alias firstDoc, AttributeSet deferred) {
        List<NamedExpression> aggregates = new ArrayList<>(aggregate.aggregates().size() + 1);
        aggregates.add(firstDoc);
        for (NamedExpression expression : aggregate.aggregates()) {
            if (expression.references().stream().noneMatch(deferred::contains)) {
                aggregates.add(expression);
            }
        }
        return aggregate.with(child, aggregate.groupings(), aggregates);
    }

    /**
     * Checks one branch of the merge: a projection on top, then commands that a detached {@code _doc} can pass through,
     * then a cut and, below it, the commands and the relation a plan of its own would need, see {@link PlanFetch}.
     */
    private static BranchShape branch(LogicalPlan child, int forkWidth) {
        if (child instanceof Project == false) {
            return new Declined("a [FORK] branch does not end in a projection");
        }
        Project root = (Project) child;
        if (root.output().size() != forkWidth) {
            assert false : "branch output " + root.output() + " doesn't line up with the merge";
            return new Declined("a [FORK] branch doesn't line up with the merge");
        }
        List<UnaryPlan> chain = new ArrayList<>();
        LogicalPlan leaf = root;
        while (leaf instanceof UnaryPlan unary) {
            chain.add(unary);
            leaf = unary.child();
        }
        if (leaf instanceof EsRelation == false) {
            return new Declined("a [FORK] branch reads [" + leaf.nodeName() + "] instead of an index relation");
        }
        EsRelation relation = (EsRelation) leaf;
        if (relation.indexMode() != IndexMode.STANDARD && relation.indexMode() != IndexMode.TIME_SERIES) {
            return new Declined("[" + relation.indexMode() + "] relation");
        }
        if (PlanFetch.isLocal(relation) == false) {
            return new Declined("a [FORK] branch reads a remote cluster");
        }
        int cutIndex = chain.size() - 1;
        while (cutIndex >= 0 && PlanFetch.isCut(chain.get(cutIndex)) == false) {
            cutIndex--;
        }
        if (cutIndex < 0) {
            return new Declined("no [TopN] cuts the rows of a [FORK] branch");
        }
        AttributeSet.Builder readAfterTheCut = AttributeSet.builder();
        for (UnaryPlan node : chain.subList(0, cutIndex)) {
            if (carriesDocOnTheCoordinator(node) == false) {
                return new Declined("[" + node.nodeName() + "] runs after the cut of a [FORK] branch");
            }
            if (node instanceof Project project) {
                // a projection reads only the columns it computes from, not the ones it passes on
                for (NamedExpression projection : project.projections()) {
                    if (projection instanceof Attribute == false) {
                        readAfterTheCut.addAll(projection.references());
                    }
                }
            } else {
                readAfterTheCut.addAll(node.references());
            }
        }
        for (UnaryPlan node : chain.subList(cutIndex + 1, chain.size())) {
            if (PlanFetch.isSupportedBeforeCut(node) == false) {
                return new Declined("[" + node.nodeName() + "] runs before the cut of a [FORK] branch");
            }
        }
        UnaryPlan cut = chain.get(cutIndex);
        return new Branch(root, relation, PlanFetch.demand(root, cut, relation), readAfterTheCut.build());
    }

    /**
     * The column of the documents that every branch carries at {@code position} and would defer, as the first branch
     * names it, or {@code null} when a branch reads it after its cut, computes it, or carries another column there.
     */
    @Nullable
    private static Attribute sameDeferredColumn(List<Branch> branches, int position) {
        Attribute first = null;
        for (Branch branch : branches) {
            Attribute column = branch.root().output().get(position);
            if (AttributeSet.of(branch.demand().deferred()).contains(column) == false || branch.readAfterTheCut().contains(column)) {
                return null;
            }
            if (first == null) {
                first = column;
            } else if (sameColumnOfTheDocument(first, column) == false) {
                return null;
            }
        }
        return first;
    }

    /**
     * Whether two columns the fetch can load give the same value for a document: the same field or the same metadata.
     * {@link Fetchability} accepts no other attribute. If it ever does, the column stays eager rather than failing the query.
     */
    private static boolean sameColumnOfTheDocument(Attribute one, Attribute other) {
        if (one.getClass() != other.getClass() || one.dataType() != other.dataType()) {
            return false;
        }
        return switch (one) {
            case FieldAttribute field -> field.fieldName().equals(((FieldAttribute) other).fieldName());
            case MetadataAttribute metadata -> metadata.name().equals(other.name());
            default -> {
                assert false : "the fetch can't load [" + one + "]";
                yield false;
            }
        };
    }

    /**
     * {@code branch} carrying {@code doc} from its relation up to its root, and without the merged columns the fetch
     * loads. The commands of the branch keep the deferred columns, and {@code ProjectAwayColumns} leaves them on the
     * data nodes, since the root no longer passes them on.
     */
    private static LogicalPlan narrowBranch(Branch branch, Set<Integer> deferred, Attribute doc) {
        Project root = branch.root();
        Project carried = (Project) PlanFetch.carryDoc(root, doc);
        List<NamedExpression> projections = new ArrayList<>(root.projections().size() + 1);
        projections.add(doc);
        for (int position = 0; position < root.projections().size(); position++) {
            if (deferred.contains(position) == false) {
                projections.add(root.projections().get(position));
            }
        }
        return new Project(root.source(), carried.child(), projections);
    }

    /**
     * The columns the commands between the final cut and the merge read before the fetch, and the final cut itself.
     *
     * @param ofTheMerge     the merged columns they read. With an aggregation by document, the commands below it, and its
     *                       groupings. Its aggregates read merged columns too, see {@link #shape}.
     * @param ofTheAggregate the columns of the aggregation by document that the commands above it read, and the final cut
     */
    private record Reads(AttributeSet ofTheMerge, AttributeSet ofTheAggregate) {
        static Reads of(List<UnaryPlan> between, UnaryPlan finalCut, @Nullable Aggregate documentAggregate) {
            AttributeSet.Builder ofTheMerge = AttributeSet.builder();
            AttributeSet.Builder ofTheAggregate = AttributeSet.builder().addAll(finalCut.references());
            boolean belowTheAggregate = documentAggregate == null;
            for (UnaryPlan node : between) {
                if (node == documentAggregate) {
                    documentAggregate.groupings().forEach(grouping -> ofTheMerge.addAll(grouping.references()));
                    belowTheAggregate = true;
                } else if (belowTheAggregate) {
                    ofTheMerge.addAll(node.references());
                } else {
                    ofTheAggregate.addAll(node.references());
                }
            }
            if (documentAggregate == null) {
                ofTheMerge.addAll(ofTheAggregate.build());
            }
            return new Reads(ofTheMerge.build(), ofTheAggregate.build());
        }
    }
}
