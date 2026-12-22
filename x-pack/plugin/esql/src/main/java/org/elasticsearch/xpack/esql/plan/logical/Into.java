/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.plan.logical;

import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.mapper.IdFieldMapper;
import org.elasticsearch.transport.RemoteClusterAware;
import org.elasticsearch.xpack.esql.capabilities.PostAnalysisPlanVerificationAware;
import org.elasticsearch.xpack.esql.capabilities.PostAnalysisVerificationAware;
import org.elasticsearch.xpack.esql.capabilities.TelemetryAware;
import org.elasticsearch.xpack.esql.common.Failures;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.NodeStringMapper;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.into.IntoOptions;
import org.elasticsearch.xpack.esql.into.IntoStats;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamInput;
import org.elasticsearch.xpack.esql.plan.logical.inference.InferencePlan;
import org.elasticsearch.xpack.esql.plan.logical.join.IndependentSubqueryJoin;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;
import org.elasticsearch.xpack.esql.plan.logical.show.ShowInfo;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.function.BiConsumer;

import static org.elasticsearch.xpack.esql.common.Failure.fail;

/**
 * Terminal command that writes the query's rows into {@link #destination()}.
 * It is a {@link PipelineBreaker} so the mapper ends the data-node fragment at the write and
 * wraps it in a coordinator-side MERGE_STATS node. {@link #output()} is the one-row {@link IntoStats}
 * result returned to the caller. {@link #options()} are the {@code WITH} options, applied by every node that writes or merges.
 * Below a FORK or a subquery the merge runs on the coordinator, so the write does too.
 */
public class Into extends UnaryPlan
    implements
        TelemetryAware,
        PipelineBreaker,
        PostAnalysisPlanVerificationAware,
        PostAnalysisVerificationAware {
    public static final String UNSUPPORTED_SOURCE = "INTO currently only supports ROW, SHOW or local FROM or TS as a source";
    public static final String UNBOUNDED_SORT = "INTO cannot be preceded by an unbounded SORT [{}], since indices are not sorted: "
        + "add a LIMIT after the SORT, or remove the SORT";

    public static final NamedWriteableRegistry.Entry ENTRY = new NamedWriteableRegistry.Entry(LogicalPlan.class, "Into", Into::new);
    public static final String INVALID_TYPE_MSG_FORMAT = "INTO column [{}] must be of type [keyword] or [text], found [{}]";

    /** {@code NULL} is an all-null {@code _id} column, which leaves every id to the destination. */
    private static final Set<DataType> ID_TYPES = Set.of(DataType.KEYWORD, DataType.TEXT, DataType.NULL);

    /**
     * Remote sources are rejected because the write runs in the data-node fragment, which would execute on the remote cluster's nodes
     * and write there. Supporting them needs a coordinator-side write for data that exists only on the remote cluster, so INTO accepts
     * local sources only until every path for reading from a remote cluster supports that.
     */
    private static final Set<String> LOCAL_ONLY = Set.of(RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY);

    private final String destination;
    private final IntoOptions options;
    private final List<Attribute> output;

    public Into(Source source, LogicalPlan child, String destination, IntoOptions options) {
        this(source, child, destination, options, IntoStats.createAttributes(source));
    }

    public Into(Source source, LogicalPlan child, String destination, IntoOptions options, List<Attribute> output) {
        super(source, child);
        this.destination = Objects.requireNonNull(destination);
        this.options = Objects.requireNonNull(options);
        this.output = output;
    }

    /**
     * Reads the output too, rather than minting new {@link IntoStats} attributes: the coordinator plan built around this
     * node refers to them by id.
     */
    private Into(StreamInput in) throws IOException {
        this(
            Source.readFrom((PlanStreamInput) in),
            in.readNamedWriteable(LogicalPlan.class),
            in.readString(),
            new IntoOptions(in),
            in.readNamedWriteableCollectionAsList(Attribute.class)
        );
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        Source.EMPTY.writeTo(out);
        out.writeNamedWriteable(child());
        out.writeString(destination);
        options.writeTo(out);
        out.writeNamedWriteableCollection(output);
    }

    @Override
    public String getWriteableName() {
        return ENTRY.name;
    }

    public String destination() {
        return destination;
    }

    public IntoOptions options() {
        return options;
    }

    @Override
    public List<Attribute> output() {
        return output;
    }

    @Override
    public boolean expressionsResolved() {
        return true;
    }

    public Into withDestination(String newDestination) {
        return new Into(source(), child(), newDestination, options, output);
    }

    @Override
    public Into replaceChild(LogicalPlan newChild) {
        return new Into(source(), newChild, destination, options, output);
    }

    @Override
    protected NodeInfo<? extends LogicalPlan> info() {
        return NodeInfo.create(this, Into::new, child(), destination, options, output);
    }

    @Override
    protected AttributeSet computeReferences() {
        return child().resolved() ? child().outputSet() : AttributeSet.EMPTY;
    }

    @Override
    public BiConsumer<LogicalPlan, Failures> postAnalysisPlanVerification() {
        // A child feeds its parent, so the root is the last command. The verifier runs this check on every
        // node, and true means that node has this INTO as its input, so a command runs after it.
        // TODO: Support EXPLAIN after INTO for debugging
        return (p, failures) -> {
            if (p.children().contains(this)) {
                failures.add(fail(this, "INTO must be the last command of the query"));
            }
        };
    }

    private static boolean unsupportedSource(LogicalPlan child) {
        return child.anyMatch(p -> p instanceof LeafPlan && isSupportedSource(p) == false);
    }

    /** An explicit list, so that a source added later is not allowed by default without a test. */
    private static boolean isSupportedSource(LogicalPlan leaf) {
        return leaf instanceof Row || leaf instanceof ShowInfo
        // Analysis generates it, for example when a PROMQL expression is constant, so it is not a source the user named.
            || leaf instanceof LocalRelation
            || (leaf instanceof EsRelation relation && LOCAL_ONLY.containsAll(relation.originalIndices().keySet()))
            // A dataset. Its fragment runs on nodes of this cluster, which write to the destination as they do for an index.
            || leaf instanceof ExternalRelation;
    }

    @Override
    public void postAnalysisVerification(Failures failures) {
        // TODO: before INTO leaves snapshot, gate on a minimum TransportVersion in Verifier for mixed-version clusters. This must cover
        // the wire changes that are currently ungated: the options field of Into and IntoExec, and the four-column IntoStats page
        // that the write phase sends to the merge phase.
        // RejectUnsupportedIntoSource already saw the original producer. DESCRIBE has since replaced it with a LocalRelation.
        if (unsupportedSource(child())) {
            failures.add(fail(this, UNSUPPORTED_SOURCE));
        }
        OrderBy sort = unboundedSort(child());
        if (sort != null) {
            failures.add(fail(this, UNBOUNDED_SORT, sort.sourceText()));
        }
        for (Attribute column : child().output()) {
            if (column.name().equals(IdFieldMapper.NAME) && ID_TYPES.contains(column.dataType()) == false) {
                failures.add(fail(column, INVALID_TYPE_MSG_FORMAT, IdFieldMapper.NAME, column.dataType().typeName()));
            }
        }
    }

    /**
     * The SORT that reaches this INTO without a LIMIT after it, which the optimizer could not turn into a TopN. It walks through the
     * commands that keep the order of the rows like {@code PruneRedundantOrderBy} does, and into the branches of a FORK or a subquery, and
     * stops at an aggregation, which makes a SORT before it redundant, and at an inference command (RERANK, COMPLETION, ...), whose
     * surrogate puts a LIMIT of its row limit directly under it, so that a SORT before it becomes a TopN. It stays in the main query and
     * does not enter the subquery of an {@link IndependentSubqueryJoin}. A SORT in the subquery of a join is pruned, as the join reads the
     * subquery into a hash table that discards the order of its rows. A SORT in an IN subquery is left to the check after optimization,
     * which rejects it as it does for {@code _query}. This is checked here, as the generic check for an unbounded SORT runs after
     * optimization, says it is "not supported yet", and an index will never keep the order it is written in.
     */
    @Nullable
    public static OrderBy unboundedSort(LogicalPlan child) {
        Deque<LogicalPlan> toCheck = new ArrayDeque<>();
        toCheck.push(child);
        while (toCheck.isEmpty() == false) {
            LogicalPlan plan = toCheck.pop();
            if (plan instanceof OrderBy sort) {
                return sort;
            }
            // A branch of a FORK is only bounded by the limit that is pushed down from the root, and INTO adds none. A subquery branch
            // would silently get the maximum result size as its limit, which would drop rows from the write.
            if (plan instanceof MergePlan
                || (plan instanceof SortAgnostic && plan instanceof Aggregate == false && plan instanceof InferencePlan == false)) {
                IndependentSubqueryJoin.mainScopeChildren(plan).forEach(toCheck::push);
            }
        }
        return null;
    }

    @Override
    public void nodeString(StringBuilder sb, NodeStringFormat format, NodeStringMapper mapper) {
        sb.append(nodeName()).append('[').append(mapper.index(destination));
        options.appendNonDefault(sb);
        sb.append(']');
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), destination, options, output);
    }

    @Override
    public boolean equals(Object obj) {
        if (super.equals(obj) == false) {
            return false;
        }
        Into other = (Into) obj;
        return destination.equals(other.destination) && options.equals(other.options) && output.equals(other.output);
    }
}
