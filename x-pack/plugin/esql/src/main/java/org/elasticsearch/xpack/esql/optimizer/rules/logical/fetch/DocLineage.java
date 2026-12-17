/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.logical.fetch;

import org.elasticsearch.index.IndexMode;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.expression.function.blockloader.BlockLoaderExpression;
import org.elasticsearch.xpack.esql.plan.logical.DocPreserving;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.ExecutesOn;
import org.elasticsearch.xpack.esql.plan.logical.ExecutesOn.ExecuteLocation;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.PipelineBreaker;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.TopN;
import org.elasticsearch.xpack.esql.plan.logical.UnaryPlan;

import java.util.Arrays;

import static org.elasticsearch.transport.RemoteClusterAware.LOCAL_CLUSTER_GROUP_KEY;
import static org.elasticsearch.transport.RemoteClusterAware.isRemoteIndexName;

/**
 * Traces the columns of a plan back to the documents its rows come from, so the fetch phase knows which columns it can
 * load after a cut instead of the data nodes loading them for every row.
 * <p>
 * A column is <em>loadable</em> at a command when the document of each row gives its value there: the relation produces
 * it, {@link Fetchability} accepts it, and every command between the relation and that command passes it on without
 * reading its values. A command that reads the values of a column makes the data node load them for every row it sees,
 * so the fetch would read them a second time. From that command on, the column crosses the exchange as a value. In
 * {@code FROM idx | EVAL z = a + 1 | SORT ts | LIMIT 10 | KEEP a, z}, {@code a} is loadable at the relation but not above
 * the {@code EVAL}.
 * <p>
 * Each kind of command says how the trace passes through it, see {@link #of}. A command the trace doesn't know loses
 * it, and the plan keeps loading its columns eagerly, which is always correct.
 */
final class DocLineage {

    private DocLineage() {}

    /** What the trace found at a command: the documents of its rows, or why it lost them. */
    sealed interface Lineage permits Traced, Lost {}

    /**
     * Each row of the command is a document of {@code relation}.
     *
     * @param loadable the columns of the command's output that the document of each row can load again
     */
    record Traced(EsRelation relation, AttributeSet loadable) implements Lineage {}

    /** The trace lost the documents of the rows at a command, for {@code reason}. */
    record Lost(String reason) implements Lineage {}

    /**
     * The lineage of the rows a cut keeps. The cut runs on the data nodes and once more on the coordinator, which needs
     * the values of every column the cut reads. Those cross the exchange as values, even when the document could load them.
     */
    static Lineage ofCut(UnaryPlan cut) {
        return switch (of(cut.child())) {
            case Lost lost -> lost;
            case Traced traced -> new Traced(traced.relation(), passedOn(traced.loadable(), cut, cut.references()));
        };
    }

    /**
     * The lineage of the rows of {@code node}, a command before the cut:
     * <ul>
     *     <li>a {@code STANDARD} or {@code TIME_SERIES} relation on the local cluster: every column {@link Fetchability}
     *     accepts is loadable,</li>
     *     <li>a command that keeps the document of each row and runs on the data nodes, see {@link #isSupportedBeforeCut}:
     *     the loadable columns it passes on, without the ones whose values it reads, see {@link #valueReads},</li>
     *     <li>any other command loses the trace.</li>
     * </ul>
     */
    static Lineage of(LogicalPlan node) {
        if (node instanceof UnaryPlan command) {
            if (isSupportedBeforeCut(command) == false) {
                return new Lost("[" + command.nodeName() + "] runs before the cut");
            }
            return switch (of(command.child())) {
                case Lost lost -> lost;
                case Traced traced -> new Traced(traced.relation(), passedOn(traced.loadable(), command, valueReads(command)));
            };
        }
        if (node.children().isEmpty() == false) {
            return new Lost("[" + node.nodeName() + "] combines several plans");
        }
        if (node instanceof EsRelation relation) {
            return ofRelation(relation);
        }
        return new Lost("[" + node.nodeName() + "] is not an index relation");
    }

    private static Lineage ofRelation(EsRelation relation) {
        if (relation.indexMode() != IndexMode.STANDARD && relation.indexMode() != IndexMode.TIME_SERIES) {
            return new Lost("[" + relation.indexMode() + "] relation");
        }
        if (isLocal(relation) == false) {
            return new Lost("the relation reads a remote cluster");
        }
        AttributeSet.Builder loadable = AttributeSet.builder();
        for (Attribute attribute : relation.output()) {
            if (Fetchability.isFetchable(attribute)) {
                loadable.add(attribute);
            }
        }
        return new Traced(relation, loadable.build());
    }

    /** The loadable columns that {@code command} outputs, without the ones it reads the values of. */
    private static AttributeSet passedOn(AttributeSet loadable, LogicalPlan command, AttributeSet read) {
        return loadable.intersect(command.outputSet()).subtract(read);
    }

    /**
     * A command before the cut runs on the data nodes, where {@code _doc} names the document of each row. It must keep
     * that tie, see {@link DocPreserving}. {@code MV_EXPAND} repeats a row for each value, and every copy keeps the
     * {@code _doc} of its document. The mapper must also send the command to the data nodes with the relation, see
     * {@code Mapper#mapUnary}: not a command that only runs on the coordinator, and no pipeline breaker but the local
     * cuts the optimizer copies there.
     */
    private static boolean isSupportedBeforeCut(UnaryPlan command) {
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

    /**
     * The attributes whose values {@code command} reads, so the data node loads them for every row the command sees.
     * <p>
     * Filters don't count: Lucene usually answers them without loading values. Projections don't count either: they only
     * pass columns on. A field passed straight to a function the loader may compute itself, like {@code LENGTH(message)},
     * doesn't count. The data node may load the length and never the message, and only the data node can tell. Where
     * these guesses are wrong, the column is read twice, once before the cut and once by the fetch.
     */
    private static AttributeSet valueReads(UnaryPlan command) {
        if (command instanceof Filter || command instanceof Project) {
            return AttributeSet.EMPTY;
        }
        AttributeSet.Builder reads = AttributeSet.builder();
        for (Expression expression : command.expressions()) {
            collectValueReads(expression, reads);
        }
        return reads.build();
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

    private static boolean isLocal(EsRelation relation) {
        if (relation.concreteIndices().isEmpty()) {
            return Arrays.stream(relation.indexPattern().split(",")).map(String::trim).noneMatch(DocLineage::isRemoteIndexExpression);
        }
        return relation.concreteIndices().size() == 1
            && relation.concreteIndices().containsKey(LOCAL_CLUSTER_GROUP_KEY)
            && relation.concreteIndices().get(LOCAL_CLUSTER_GROUP_KEY).isEmpty() == false;
    }

    private static boolean isRemoteIndexExpression(String indexExpression) {
        return indexExpression.startsWith("-") ? isRemoteIndexName(indexExpression.substring(1)) : isRemoteIndexName(indexExpression);
    }
}
