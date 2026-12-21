/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.logical.fetch;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.xpack.esql.approximation.ApproximationPlan;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.util.CollectionUtils;
import org.elasticsearch.xpack.esql.expression.function.blockloader.BlockLoaderExpression;
import org.elasticsearch.xpack.esql.index.IndexProperties;
import org.elasticsearch.xpack.esql.optimizer.LogicalOptimizerContext;
import org.elasticsearch.xpack.esql.plan.logical.DocPreserving;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.ExecutesOn;
import org.elasticsearch.xpack.esql.plan.logical.ExecutesOn.ExecuteLocation;
import org.elasticsearch.xpack.esql.plan.logical.Fetch;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.Fork;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.PipelineBreaker;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.TopN;
import org.elasticsearch.xpack.esql.plan.logical.UnaryPlan;
import org.elasticsearch.xpack.esql.plan.physical.EsQueryExec;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags.FetchPhaseMode;
import org.elasticsearch.xpack.esql.plugin.QuerySnapshots;
import org.elasticsearch.xpack.esql.rule.ParameterizedRule;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.elasticsearch.transport.RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY;
import static org.elasticsearch.transport.RemoteClusterAware.isRemoteIndexName;

/**
 * Plans the fetch phase for a {@code TopN} that the data nodes and the coordinator both apply.
 * <p>
 * A <em>cut</em> is a {@code TopN}: a pipeline breaker that only decides which rows survive. The mapper runs the cut on
 * every data node and once more on the coordinator over what they send. The global top N is always among the top N rows
 * of every part, but only the coordinator's cut knows the global winners.
 * <p>
 * A plain {@code LIMIT} keeps loading its columns eagerly. A data node stops reading after {@code LIMIT} rows, and without
 * a filter the coordinator queries only a few nodes at a time, so the coordinator drops few of the rows the data nodes
 * load. The fetch would add a round trip and save little.
 * <p>
 * Without the fetch phase every data node loads each column the query returns for every row that survives its own
 * cut, and the coordinator keeps only the global winners. With it the data nodes send the {@code _doc} of each row
 * plus the columns the cut needs, the coordinator cuts, and then loads the other columns for the winners only, from the
 * nodes that own them.
 * <p>
 * {@code FROM idx | WHERE x > 1 | SORT ts DESC | LIMIT 10 | KEEP a, b, ts} before:
 * <pre>{@code
 * Project[a, b, ts]
 * \_TopN[ts DESC, 10]
 *   \_Filter[x > 1]
 *     \_EsRelation[idx][a, b, ts, x]
 * }</pre>
 * and after:
 * <pre>{@code
 * Project[a, b, ts]
 * \_Fetch[_doc, fetched=[a, b]]
 *   \_Project[_doc, ts]
 *     \_TopN[ts DESC, 10]
 *       \_Filter[x > 1]
 *         \_EsRelation[idx][_doc, a, b, ts, x]
 * }</pre>
 * Nothing above the projection under {@link Fetch} reads {@code a} or {@code b} from the cut. The mapper puts the
 * exchange right below the cut, as for any cut over a relation, and {@code ProjectAwayColumns} sends only {@code _doc}
 * and {@code ts} across it. The data nodes plan their side as they plan any other. Node-level late materialization cuts
 * the rows of a node's shards once more, and loads the eager columns the cut doesn't read for the survivors only.
 * <p>
 * {@link #shape} finds where the fetch goes and the relation it reads by following {@code _doc} up from the relations,
 * see {@link #carryDocs}, then checks that the plan is one the fetch phase supports today. {@link #demand} decides which
 * columns cross the exchange as values. Both are about correctness only. {@link #paysOff} then decides whether an
 * accepted plan is likely faster with the fetch phase. Every other plan keeps loading its columns eagerly, unchanged, and
 * the rule logs why at debug level.
 * <p>
 * The rows of a {@code FORK} come from its branches, and each branch cuts its own rows like a plan of one input. The
 * merge passes {@code _doc} on when every branch carries one, so the fetch goes above the first cut after the merge. Each
 * branch runs as an execution of its own, which may end before that fetch starts. So the documents name the readers of
 * the query's snapshot, which stay open until the query ends, and the rule plans such a fetch only for a query that can
 * take a snapshot, see {@link QuerySnapshots#available}. Its cost is not modeled yet, so only {@link FetchPhaseMode#ALWAYS}
 * plans it.
 * <p>
 * {@link #mode} turns the rule on and picks its mode. {@link FetchPhaseMode#ALWAYS} skips {@link #paysOff}. The rule
 * runs in the last batch of the logical optimizer, so no other logical rule needs to know {@link Fetch}. Query
 * approximation checks the optimized plan again and turns it into plans that sample the rows. It doesn't know
 * {@link Fetch} either, so an approximated plan stays eager.
 */
public final class PlanFetch extends ParameterizedRule<LogicalPlan, LogicalPlan, LogicalOptimizerContext> {
    private static final Logger logger = LogManager.getLogger(PlanFetch.class);

    /**
     * The transport version every node needs before a coordinator plans a fetch phase. It names the newest wire format
     * the fetch phase depends on: the fetch request. Every node that reads it also reads the detached {@code _doc} of the
     * exchange and keeps the reader contexts a data node request asks for.
     */
    public static final TransportVersion PLANNER_MINIMUM = TransportVersion.fromName("esql_fetch_action");

    /**
     * The transport version every node needs before a coordinator plans a fetch that reads the readers of the query's
     * snapshot. A data node without it refuses to send documents without fetch contexts of its own.
     */
    public static final TransportVersion SNAPSHOT_MINIMUM = TransportVersion.fromName("esql_fetch_on_snapshot");

    @Override
    public LogicalPlan apply(LogicalPlan plan, LogicalOptimizerContext context) {
        FetchPhaseMode mode = mode(context.flags().fetchPhaseMode(), context.configuration().pragmas().fetchPhase());
        if (mode == FetchPhaseMode.DISABLED) {
            return plan;
        }
        if (context.minimumVersion().supports(PLANNER_MINIMUM) == false) {
            // the query still runs, eagerly, also when it asks for the fetch phase
            return declined(plan, "a node of the cluster can't read fetch requests");
        }
        if (ApproximationPlan.is(plan)) {
            // approximation checks the optimized plan again and fails on a Fetch
            return declined(plan, "the query is approximated");
        }
        Shape shape = shape(plan, context.minimumVersion());
        if (mode == FetchPhaseMode.AUTO && shape instanceof Candidate candidate) {
            shape = paysOff(candidate);
        }
        return switch (shape) {
            case Declined declined -> declined(plan, declined.reason());
            case Candidate candidate -> rewrite(plan, candidate);
        };
    }

    /**
     * The mode the rule plans a query with. The pragma decides when the query sets it: {@code true} plans the fetch for
     * every plan that can use it, {@code false} for none. Without the pragma the mode of the cluster decides.
     *
     * @param clusterMode the mode the cluster setting gives, see {@link EsqlFlags#fetchPhaseMode()}
     * @param pragma      the {@code fetch_phase} pragma, {@code null} when the query does not set it
     */
    static FetchPhaseMode mode(FetchPhaseMode clusterMode, @Nullable Boolean pragma) {
        if (pragma != null) {
            return pragma ? FetchPhaseMode.ALWAYS : FetchPhaseMode.DISABLED;
        }
        return clusterMode;
    }

    private static LogicalPlan declined(LogicalPlan plan, String reason) {
        logger.debug("fetch phase not planned: {}", reason);
        return plan;
    }

    /**
     * The split of the columns that cross the exchange.
     *
     * @param eager    columns that keep crossing the exchange as values, in the order of the cut's output
     * @param deferred columns the fetch loads after the cut, in the order of the cut's output
     */
    record Demand(List<Attribute> eager, List<Attribute> deferred) {}

    private sealed interface Shape permits Declined, Candidate {}

    /** What the checks of one branch of a {@code FORK} found: the branch, or why the plan stays eager. */
    private sealed interface BranchShape permits Declined, Branch {}

    private record Declined(String reason) implements Shape, BranchShape {}

    /**
     * A plan the rule can rewrite.
     *
     * @param cut          the cut the fetch goes above
     * @param rowsOfTheCut what takes the place of the cut: the cut over an input that carries {@code doc}, see
     *                     {@link #carryDocs}, and that no longer sends the deferred columns across the exchange
     * @param doc          the {@code _doc} column that reaches the cut
     * @param relation     the relation that authorizes the fetch: the one whose output holds {@code doc}, or the one of
     *                     the first branch of a {@code FORK}, since every branch reads the same indices
     * @param eager        the columns of the cut that keep crossing the exchange as values
     * @param fetched      the columns the fetch loads, each under the id of the column of the cut it replaces
     * @param fromAFork    whether the rows of the cut come from the branches of a {@code FORK}
     */
    private record Candidate(
        UnaryPlan cut,
        LogicalPlan rowsOfTheCut,
        Attribute doc,
        EsRelation relation,
        List<Attribute> eager,
        List<Attribute> fetched,
        boolean fromAFork
    ) implements Shape {}

    /**
     * Finds where the fetch goes and the relation it reads, then checks that the plan is one the fetch phase supports.
     * <p>
     * One fetch serves every row the query returns, so it goes where all of them pass: on the commands of one input
     * that end the plan. It goes right above the cut closest to the rows' source, and a later cut runs over the fetched
     * rows. Every relation produces a {@code _doc} column of its own, and the projections keep it, see
     * {@link #carryDocs}. The {@code _doc} that reaches the cut names the document of each of its rows, and the relation
     * whose output holds it is the one the fetch reads. A command that drops {@code _doc} before the cut, like an
     * aggregation, keeps the plan eager.
     * <p>
     * The fetch phase supports only some of those plans today:
     * <ul>
     *     <li>the commands after the cut can run on the coordinator, see {@link #isSupportedAfterCut},</li>
     *     <li>the commands before the cut form one chain down to the relation and run on the data nodes, see
     *     {@link #isSupportedBeforeCut}, or down to a {@code FORK}, see {@link #mergeShape},</li>
     *     <li>the relation is {@code STANDARD} or {@code TIME_SERIES}, on the local cluster,</li>
     *     <li>no column is named {@code _doc}, the name of the document column the rule adds,</li>
     *     <li>at least one column the query only needs after the cut can be fetched.</li>
     * </ul>
     * Nothing between the cut and the relation breaks the pipeline, so the mapper copies the cut to the data nodes and
     * puts the only exchange of the plan right below the coordinator's copy. A plan that already fetches is left as it
     * is. Any other plan keeps loading its columns eagerly, which is always correct.
     *
     * @param minimumVersion the oldest transport version of the nodes of the query
     */
    private static Shape shape(LogicalPlan plan, TransportVersion minimumVersion) {
        if (plan.anyMatch(node -> node instanceof Fetch)) {
            return new Declined("the plan already fetches");
        }
        if (namesADocColumn(plan)) {
            return new Declined("the query names a column [_doc]");
        }

        List<UnaryPlan> end = new ArrayList<>();
        LogicalPlan source = plan;
        while (source instanceof UnaryPlan unary) {
            end.add(unary);
            source = unary.child();
        }
        int cutIndex = end.size() - 1;
        while (cutIndex >= 0 && isCut(end.get(cutIndex)) == false) {
            cutIndex--;
        }
        if (cutIndex < 0) {
            return new Declined(
                source.children().isEmpty() ? "no [TopN] cuts the rows" : "no [TopN] cuts the rows of [" + source.nodeName() + "]"
            );
        }
        for (UnaryPlan node : end.subList(0, cutIndex)) {
            if (isSupportedAfterCut(node) == false) {
                return new Declined("[" + node.nodeName() + "] runs after the cut");
            }
        }
        UnaryPlan cut = end.get(cutIndex);

        LogicalPlan input = carryDocs(cut.child());
        List<Attribute> docs = docs(input.output());
        if (docs.isEmpty()) {
            LogicalPlan dropping = dropsTheDocs(input);
            return new Declined(
                dropping == null
                    ? "no index relation produces the rows of the cut"
                    : "[" + dropping.nodeName() + "] drops [_doc] before the cut"
            );
        }

        List<UnaryPlan> beforeTheCut = new ArrayList<>();
        LogicalPlan leaf = cut.child();
        while (leaf instanceof UnaryPlan unary) {
            beforeTheCut.add(unary);
            leaf = unary.child();
        }
        if (leaf instanceof Fork fork) {
            // one _doc leaves the merge, see carryDocs
            assert docs.size() == 1 : "several [_doc] reach the cut: " + docs;
            return mergeShape(plan, cut, beforeTheCut, fork, input, docs.getFirst(), minimumVersion);
        }
        for (UnaryPlan command : beforeTheCut) {
            if (isSupportedBeforeCut(command) == false) {
                return new Declined("[" + command.nodeName() + "] runs before the cut");
            }
        }
        if (leaf.children().isEmpty() == false) {
            return new Declined("[" + leaf.nodeName() + "] combines several plans");
        }
        // one chain over one relation
        assert docs.size() == 1 : "several [_doc] reach the cut: " + docs;
        Attribute doc = docs.getFirst();
        EsRelation relation = relationOf(input, doc);
        Declined unsupported = unsupported(relation);
        if (unsupported != null) {
            return unsupported;
        }

        Demand demand = demand(plan, cut, relation);
        if (demand.deferred().isEmpty()) {
            return new Declined("the cut reads every column, or the others cannot be fetched");
        }
        // the input carries _doc from the relation up. Nothing above the narrowed cut reads the deferred columns from it,
        // so they don't cross the exchange
        Project narrowed = new Project(cut.source(), cut.replaceChild(input), CollectionUtils.prependToCopy(doc, demand.eager()));
        return new Candidate(cut, narrowed, doc, relation, demand.eager(), demand.deferred(), false);
    }

    /** Why the fetch phase can't read {@code relation} yet, or {@code null} if it can. */
    @Nullable
    private static Declined unsupported(EsRelation relation) {
        if (relation.indexMode() != IndexMode.STANDARD && relation.indexMode() != IndexMode.TIME_SERIES) {
            return new Declined("[" + relation.indexMode() + "] relation");
        }
        if (isLocal(relation) == false) {
            return new Declined("the relation reads a remote cluster");
        }
        return null;
    }

    /**
     * One branch of a {@code FORK}.
     *
     * @param root            the projection that ends the branch, whose output lines up with the merge's
     * @param relation        the relation the branch reads
     * @param demand          the columns the branch would defer on its own, see {@link #demand}
     * @param readAfterTheCut the columns the branch reads between its cut and its root, other than to pass them on
     */
    private record Branch(Project root, EsRelation relation, Demand demand, AttributeSet readAfterTheCut) implements BranchShape {}

    /**
     * Checks a plan whose cut reads the rows of a {@code FORK}, and splits the columns of the merge.
     * <p>
     * The commands between the merge and the cut run on the coordinator, so they must keep the tie of each row to its
     * document, see {@link #carriesDocOnTheCoordinator}. Each branch must look like a plan the fetch phase supports on
     * its own: a projection on top, then commands a detached {@code _doc} passes through, then a cut and, below it,
     * the commands and the relation of {@link #shape}. One fetch loads the documents of every branch, so every branch
     * must read the same indices.
     * <p>
     * A column of the merge is fetched when all of these hold:
     * <ul>
     *     <li>every branch defers it on its own, see {@link #demand}, and passes it on after its cut without reading
     *     it,</li>
     *     <li>it is the same field, or the same metadata, like {@code _source}, in every branch, so the document gives
     *     the same value whatever branch found it,</li>
     *     <li>nothing between the merge and the cut reads it, nor the cut itself.</li>
     * </ul>
     * The branches no longer send a column the fetch loads, nor one that nothing after the cut reads. The merge drops
     * both.
     *
     * @param beforeTheCut the commands between the cut and the merge, from the cut down
     * @param input        the input of the cut, carrying {@code doc} through the merge, see {@link #carryDocs}
     * @param doc          the {@code _doc} column that leaves the merge
     */
    private static Shape mergeShape(
        LogicalPlan plan,
        UnaryPlan cut,
        List<UnaryPlan> beforeTheCut,
        Fork fork,
        LogicalPlan input,
        Attribute doc,
        TransportVersion minimumVersion
    ) {
        if (QuerySnapshots.available(plan, minimumVersion) == false) {
            return new Declined("the fetch of a [FORK] needs a snapshot, which the query can't take");
        }
        if (minimumVersion.supports(SNAPSHOT_MINIMUM) == false) {
            return new Declined("a node of the cluster can't fetch from the query's snapshot");
        }
        for (UnaryPlan command : beforeTheCut) {
            if (carriesDocOnTheCoordinator(command) == false) {
                return new Declined("[" + command.nodeName() + "] runs between the cut and the [FORK]");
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
                || localIndices(other).equals(localIndices(relation)) == false) {
                return new Declined("the branches of the [FORK] read different indices");
            }
        }

        AttributeSet requiredAfterTheCut = requiredAfterCut(plan, cut);
        AttributeSet.Builder readBeforeTheFetchBuilder = AttributeSet.builder().addAll(cut.references());
        beforeTheCut.forEach(command -> readBeforeTheFetchBuilder.addAll(command.references()));
        AttributeSet readBeforeTheFetch = readBeforeTheFetchBuilder.build();
        Set<Integer> dropped = new HashSet<>();
        List<Attribute> eager = new ArrayList<>();
        List<Attribute> fetched = new ArrayList<>();
        for (int position = 0; position < fork.output().size(); position++) {
            Attribute merged = fork.output().get(position);
            Attribute column = sameDeferredColumn(branches, position);
            if (column == null || readBeforeTheFetch.contains(merged)) {
                eager.add(merged);
                continue;
            }
            dropped.add(position);
            if (requiredAfterTheCut.contains(merged)) {
                fetched.add(column.withId(merged.id()));
            }
        }
        if (fetched.isEmpty()) {
            return new Declined("the cuts read every column, or the others cannot be fetched");
        }
        LogicalPlan narrowed = input.transformUp(Fork.class, carried -> withoutColumns(carried, dropped));
        return new Candidate(cut, cut.replaceChild(narrowed), doc, relation, eager, fetched, true);
    }

    /**
     * Checks one branch of a {@code FORK}: a projection on top, then commands that a detached {@code _doc} passes through,
     * then a cut and, below it, the commands and the relation a plan of its own would need, see {@link #shape}.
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
        Declined unsupported = unsupported(relation);
        if (unsupported != null) {
            return unsupported;
        }
        int cutIndex = chain.size() - 1;
        while (cutIndex >= 0 && isCut(chain.get(cutIndex)) == false) {
            cutIndex--;
        }
        if (cutIndex < 0) {
            return new Declined("no [TopN] cuts the rows of a [FORK] branch");
        }
        AttributeSet.Builder readAfterTheCut = AttributeSet.builder();
        for (UnaryPlan command : chain.subList(0, cutIndex)) {
            if (carriesDocOnTheCoordinator(command) == false) {
                return new Declined("[" + command.nodeName() + "] runs after the cut of a [FORK] branch");
            }
            if (command instanceof Project project) {
                // a projection reads only the columns it computes from, not the ones it passes on
                for (NamedExpression projection : project.projections()) {
                    if (projection instanceof Attribute == false) {
                        readAfterTheCut.addAll(projection.references());
                    }
                }
            } else {
                readAfterTheCut.addAll(command.references());
            }
        }
        for (UnaryPlan command : chain.subList(cutIndex + 1, chain.size())) {
            if (isSupportedBeforeCut(command) == false) {
                return new Declined("[" + command.nodeName() + "] runs before the cut of a [FORK] branch");
            }
        }
        UnaryPlan cut = chain.get(cutIndex);
        return new Branch(root, relation, demand(root, cut, relation), readAfterTheCut.build());
    }

    /**
     * Whether a detached {@code _doc} passes through {@code command} on the coordinator, after the cut of a branch or
     * the merge: a command of one input that keeps every row tied to its document, see {@link DocPreserving}.
     */
    private static boolean carriesDocOnTheCoordinator(UnaryPlan command) {
        return command instanceof DocPreserving && isSupportedAfterCut(command);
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
     * {@code fork}, which carries {@code _doc} first, without the merged columns at {@code positions}, and its branches
     * without the columns they send there. The commands of a branch keep those columns, and {@code ProjectAwayColumns}
     * leaves them on the data nodes, since the root of the branch no longer passes them on.
     *
     * @param positions positions in the output of the merge without {@code _doc}
     */
    private static Fork withoutColumns(Fork fork, Set<Integer> positions) {
        List<LogicalPlan> branches = new ArrayList<>(fork.children().size());
        for (LogicalPlan branch : fork.children()) {
            Project root = (Project) branch;
            branches.add(root.withProjections(withoutPositions(root.projections(), positions)));
        }
        return fork.replaceSubPlansAndOutput(branches, withoutPositions(fork.output(), positions));
    }

    /** {@code columns}, which start with {@code _doc}, without the ones at {@code positions}, counted after {@code _doc}. */
    private static <T> List<T> withoutPositions(List<T> columns, Set<Integer> positions) {
        List<T> kept = new ArrayList<>(columns.size() - positions.size());
        kept.add(columns.getFirst());
        for (int position = 0; position < columns.size() - 1; position++) {
            if (positions.contains(position) == false) {
                kept.add(columns.get(position + 1));
            }
        }
        return kept;
    }

    /**
     * {@code plan} with a {@code _doc} column of its own on every relation, which every projection keeps. A command
     * that passes the columns of its input on passes {@code _doc} on, so a {@code _doc} names the document of each row
     * wherever it still is. A command with an output of its own, like an aggregation, drops it.
     * <p>
     * A {@code FORK} lines the columns of its branches up by position, and each branch ends in a projection, which puts
     * the {@code _doc} of the branch first. When every branch carries one, the merge passes a {@code _doc} of its own on,
     * first too, which names the document of each row whatever branch found it. Otherwise it drops them.
     * <p>
     * Every column named {@code _doc} is one the rule adds, see {@link #namesADocColumn}.
     */
    static LogicalPlan carryDocs(LogicalPlan plan) {
        return plan.transformUp(LogicalPlan.class, node -> {
            if (node instanceof EsRelation relation) {
                return relation.withAttributes(CollectionUtils.prependToCopy(newDoc(), relation.output()));
            }
            if (node instanceof Project project) {
                return keepDocs(project);
            }
            if (node instanceof Fork fork) {
                return passADoc(fork);
            }
            return node;
        });
    }

    /** {@code project} with the {@code _doc} columns of its input first. */
    private static Project keepDocs(Project project) {
        List<Attribute> docs = docs(project.child().output());
        if (docs.isEmpty()) {
            return project;
        }
        List<NamedExpression> projections = new ArrayList<>(docs.size() + project.projections().size());
        projections.addAll(docs);
        projections.addAll(project.projections());
        return project.withProjections(projections);
    }

    /** {@code fork} with a {@code _doc} of its own first, if every branch carries exactly one, first. */
    private static Fork passADoc(Fork fork) {
        if (fork.children().isEmpty()) {
            return fork;
        }
        for (LogicalPlan branch : fork.children()) {
            List<Attribute> output = branch.output();
            if (output.size() != fork.output().size() + 1 || docs(output).equals(List.of(output.getFirst())) == false) {
                return fork;
            }
        }
        return fork.replaceSubPlansAndOutput(fork.children(), CollectionUtils.prependToCopy(newDoc(), fork.output()));
    }

    private static Attribute newDoc() {
        return new FieldAttribute(Source.EMPTY, null, null, EsQueryExec.DOC_ID_FIELD.getName(), EsQueryExec.DOC_ID_FIELD);
    }

    /** The {@code _doc} columns among {@code attributes}. */
    private static List<Attribute> docs(List<Attribute> attributes) {
        String docName = EsQueryExec.DOC_ID_FIELD.getName();
        return attributes.stream().filter(attribute -> attribute.name().equals(docName)).toList();
    }

    /** The command of {@code plan} that drops the {@code _doc} of its input, or {@code null} if no relation adds one. */
    @Nullable
    private static LogicalPlan dropsTheDocs(LogicalPlan plan) {
        for (LogicalPlan child : plan.children()) {
            if (docs(child.output()).isEmpty() == false) {
                return plan;
            }
        }
        for (LogicalPlan child : plan.children()) {
            LogicalPlan dropping = dropsTheDocs(child);
            if (dropping != null) {
                return dropping;
            }
        }
        return null;
    }

    /** The relation whose output holds {@code doc}: the documents it names are the ones of this relation. */
    private static EsRelation relationOf(LogicalPlan plan, Attribute doc) {
        List<EsRelation> relations = plan.collect(EsRelation.class)
            .stream()
            .filter(relation -> relation.outputSet().contains(doc))
            .toList();
        assert relations.size() == 1 : "[" + doc + "] comes from " + relations;
        return relations.getFirst();
    }

    /**
     * Whether the fetch phase is likely faster than loading the deferred columns eagerly. The fetch saves loading and
     * sending the deferred columns of the rows the data nodes keep and the coordinator drops. It costs one more round
     * trip after the coordinator cut, which nothing overlaps. With few or small deferred columns the round trip costs
     * more than it saves.
     * <ul>
     *     <li>The relation must have more than one shard. The data node that holds a single shard cuts its rows down to
     *     the global winners, and node-level late materialization already loads the deferred columns of those only.</li>
     *     <li>The fetch must defer {@code _source}. It is usually the largest column per row and the most expensive to
     *     load, stored or synthetic, so skipping it for the dropped rows is what pays for the round trip.</li>
     * </ul>
     * Once the round trip is paid, the fetch defers every column {@link #demand} allows, not only {@code _source}.
     */
    private static Shape paysOff(Candidate candidate) {
        if (candidate.fromAFork()) {
            return new Declined("the cost of the fetch phase of a [FORK] is not modeled yet");
        }
        if (hasOneShard(candidate.relation())) {
            return new Declined("the relation has one shard, whose node loads the deferred columns of the winners only");
        }
        if (candidate.fetched().stream().noneMatch(attribute -> attribute.dataType() == DataType.SOURCE)) {
            return new Declined("the fetch defers no [_source], so it saves too little to pay for its round trip");
        }
        return candidate;
    }

    /** Whether the shards of the relation add up to one. An index that doesn't report its shards counts as 0, unknown. */
    private static boolean hasOneShard(EsRelation relation) {
        int shards = 0;
        for (IndexProperties properties : relation.indexProperties().values()) {
            if (properties.numberOfShards() <= 0) {
                return false;
            }
            shards += properties.numberOfShards();
        }
        return shards == 1;
    }

    /**
     * Splits the columns that cross the exchange into the ones the coordinator needs as values to cut and the ones it
     * only needs for the rows that survive. A column of the cut's output crosses the exchange when the cut or a command
     * above it reads it, or the query returns it. It is deferred when all of these hold:
     * <ul>
     *     <li>the relation produces it, so the document is enough to load it,</li>
     *     <li>{@link Fetchability#isFetchable} accepts it,</li>
     *     <li>the cut does not read it. A sort key crosses the exchange even when the query does not return it.</li>
     *     <li>no command before the cut reads its values. The data node loads those for every row the command sees, so
     *     the fetch would read them a second time. In {@code SORT a + 1 | LIMIT 10 | KEEP a}, the sort key is an
     *     {@code EVAL} of {@code a}, so {@code a} is eager.</li>
     * </ul>
     * Everything else stays eager, which keeps the fetch partial rather than all or nothing: {@code _score}, values
     * computed before the cut, and fields that may be unmapped all keep crossing as values. Renames are not followed: a
     * rename after the cut reads its source column after the cut, so the source column is deferred.
     *
     * @param plan the whole plan. Its output and the commands above the cut read the columns that cross the exchange.
     * @param cut  the cut, a command of {@code plan}
     */
    static Demand demand(LogicalPlan plan, UnaryPlan cut, EsRelation relation) {
        AttributeSet requiredAfterCut = requiredAfterCut(plan, cut);
        AttributeSet relationOutput = relation.outputSet();
        AttributeSet readByCut = cut.references();
        AttributeSet loadedBeforeTheCut = loadedBeforeTheCut(cut.child());
        List<Attribute> eager = new ArrayList<>();
        List<Attribute> deferred = new ArrayList<>();
        for (Attribute attribute : cut.output()) {
            if (requiredAfterCut.contains(attribute) == false && readByCut.contains(attribute) == false) {
                continue;
            }
            boolean defer = relationOutput.contains(attribute)
                && Fetchability.isFetchable(attribute)
                && readByCut.contains(attribute) == false
                && loadedBeforeTheCut.contains(attribute) == false;
            (defer ? deferred : eager).add(attribute);
        }
        return new Demand(List.copyOf(eager), List.copyOf(deferred));
    }

    /** The columns the query returns, and the columns the commands above the cut read. */
    private static AttributeSet requiredAfterCut(LogicalPlan plan, UnaryPlan cut) {
        AttributeSet.Builder required = AttributeSet.builder().addAll(plan.outputSet());
        for (LogicalPlan node = plan; node != cut; node = ((UnaryPlan) node).child()) {
            required.addAll(node.references());
        }
        return required.build();
    }

    /**
     * The attributes whose values a command before the cut reads, so the data node loads them before the cut.
     * <p>
     * Filters don't count: Lucene usually answers them without loading values. Projections don't count either: they only
     * pass columns on. A field passed straight to a function the loader may compute itself, like {@code LENGTH(message)},
     * doesn't count. The data node may load the length and never the message, and only the data node can tell. Where
     * these guesses are wrong, the column is read twice, once before the cut and once by the fetch.
     */
    private static AttributeSet loadedBeforeTheCut(LogicalPlan beforeTheCut) {
        AttributeSet.Builder loaded = AttributeSet.builder();
        beforeTheCut.forEachDown(UnaryPlan.class, command -> {
            if (command instanceof Filter || command instanceof Project) {
                return;
            }
            for (Expression expression : command.expressions()) {
                collectValueReads(expression, loaded);
            }
        });
        return loaded.build();
    }

    private static void collectValueReads(Expression expression, AttributeSet.Builder reads) {
        if (expression instanceof Attribute attribute) {
            reads.add(attribute);
            return;
        }
        boolean mayFuseIntoTheLoad = expression instanceof BlockLoaderExpression;
        for (Expression child : expression.children()) {
            if (mayFuseIntoTheLoad && child instanceof FieldAttribute) {
                continue;
            }
            collectValueReads(child, reads);
        }
    }

    /**
     * A local {@code TopN} only cuts the rows of one node, so it doesn't pick the global winners. A plain {@code LIMIT}
     * is no cut, see the documentation of the class.
     */
    private static boolean isCut(LogicalPlan node) {
        return node instanceof TopN topN && topN.local() == false;
    }

    /**
     * The fetch runs right above the cut, and every command after it runs on the coordinator over the rows the fetch
     * completed, so any command can follow. A command that only runs on the data nodes can't follow a cut.
     */
    private static boolean isSupportedAfterCut(LogicalPlan command) {
        return (command instanceof ExecutesOn executesOn && executesOn.executesOn() == ExecuteLocation.REMOTE) == false;
    }

    /**
     * A command before the cut runs on the data nodes, where {@code _doc} names the document of each row. It must keep
     * that tie, see {@link DocPreserving}. {@code MV_EXPAND} repeats a row for each value, and every copy keeps the
     * {@code _doc} of its document. The mapper must also send the command to the data nodes with the relation, see
     * {@code Mapper#mapUnary}: not a command that only runs on the coordinator, and no pipeline breaker but the local
     * cuts the optimizer copies there.
     */
    private static boolean isSupportedBeforeCut(LogicalPlan command) {
        if (command instanceof ExecutesOn executesOn && executesOn.executesOn() == ExecuteLocation.COORDINATOR) {
            return false;
        }
        if (command instanceof DocPreserving == false) {
            return false;
        }
        return command instanceof PipelineBreaker == false
            || (command instanceof Limit limit && limit.local())
            || (command instanceof TopN topN && topN.local());
    }

    /** The rule adds a column named {@code _doc}. A column of the query with the same name would clash with it. */
    private static boolean namesADocColumn(LogicalPlan plan) {
        String docName = EsQueryExec.DOC_ID_FIELD.getName();
        return plan.anyMatch(node -> node.output().stream().anyMatch(attribute -> attribute.name().equals(docName)));
    }

    private static boolean isLocal(EsRelation relation) {
        if (relation.concreteIndices().isEmpty()) {
            return Arrays.stream(relation.indexPattern().split(",")).map(String::trim).noneMatch(PlanFetch::isRemoteIndexExpression);
        }
        return relation.concreteIndices().size() == 1
            && relation.concreteIndices().containsKey(LOCAL_CLUSTER_GROUP_KEY)
            && relation.concreteIndices().get(LOCAL_CLUSTER_GROUP_KEY).isEmpty() == false;
    }

    private static boolean isRemoteIndexExpression(String indexExpression) {
        return indexExpression.startsWith("-") ? isRemoteIndexName(indexExpression.substring(1)) : isRemoteIndexName(indexExpression);
    }

    private static LogicalPlan rewrite(LogicalPlan plan, Candidate candidate) {
        UnaryPlan cut = candidate.cut();
        Fetch fetch = new Fetch(
            cut.source(),
            candidate.rowsOfTheCut(),
            candidate.doc(),
            candidate.fetched(),
            candidate.relation().indexPattern(),
            localIndices(candidate.relation())
        );

        // the query returns what it returned before, never _doc
        LogicalPlan rewritten = plan.transformDown(LogicalPlan.class, node -> node == cut ? fetch : node);
        if (sameIds(rewritten.output(), plan.output()) == false) {
            rewritten = new Project(plan.source(), rewritten, plan.output());
        }
        logger.debug("fetch phase planned: eager {}, deferred {}", candidate.eager(), candidate.fetched());
        return rewritten;
    }

    private static List<String> localIndices(EsRelation relation) {
        List<String> local = relation.originalIndices().get(LOCAL_CLUSTER_GROUP_KEY);
        return local == null ? List.of() : List.copyOf(local);
    }

    private static boolean sameIds(List<Attribute> left, List<Attribute> right) {
        if (left.size() != right.size()) {
            return false;
        }
        for (int i = 0; i < left.size(); i++) {
            if (left.get(i).id().equals(right.get(i).id()) == false) {
                return false;
            }
        }
        return true;
    }
}
