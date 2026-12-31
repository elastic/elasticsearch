/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.planner.mapper;

import org.elasticsearch.compute.aggregation.AggregatorMode;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.xpack.esql.EsqlIllegalArgumentException;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.grouping.GroupingFunction;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.AbstractNestedPredicate;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.TemporaryNameGenerator;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.BinaryPlan;
import org.elasticsearch.xpack.esql.plan.logical.BranchPlan;
import org.elasticsearch.xpack.esql.plan.logical.Enrich;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.ExecutesOn.ExecuteLocation;
import org.elasticsearch.xpack.esql.plan.logical.ExternalRelation;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.Fork;
import org.elasticsearch.xpack.esql.plan.logical.Into;
import org.elasticsearch.xpack.esql.plan.logical.LeafPlan;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LimitBy;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.MergePlan;
import org.elasticsearch.xpack.esql.plan.logical.MetricsInfo;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.PipelineBreaker;
import org.elasticsearch.xpack.esql.plan.logical.SharedPrefixRef;
import org.elasticsearch.xpack.esql.plan.logical.TimeSeriesAggregate;
import org.elasticsearch.xpack.esql.plan.logical.TopN;
import org.elasticsearch.xpack.esql.plan.logical.TopNBy;
import org.elasticsearch.xpack.esql.plan.logical.TsInfo;
import org.elasticsearch.xpack.esql.plan.logical.UnaryPlan;
import org.elasticsearch.xpack.esql.plan.logical.UnionAll;
import org.elasticsearch.xpack.esql.plan.logical.WithSharedPrefix;
import org.elasticsearch.xpack.esql.plan.logical.join.HashJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.InlineJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.Join;
import org.elasticsearch.xpack.esql.plan.logical.join.JoinConfig;
import org.elasticsearch.xpack.esql.plan.logical.join.JoinTypes;
import org.elasticsearch.xpack.esql.plan.logical.join.SubqueryJoin;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;
import org.elasticsearch.xpack.esql.plan.physical.ExchangeExec;
import org.elasticsearch.xpack.esql.plan.physical.FragmentExec;
import org.elasticsearch.xpack.esql.plan.physical.HashJoinExec;
import org.elasticsearch.xpack.esql.plan.physical.IntoExec;
import org.elasticsearch.xpack.esql.plan.physical.LimitByExec;
import org.elasticsearch.xpack.esql.plan.physical.LimitExec;
import org.elasticsearch.xpack.esql.plan.physical.LocalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.LookupJoinExec;
import org.elasticsearch.xpack.esql.plan.physical.MergeExec;
import org.elasticsearch.xpack.esql.plan.physical.MetricsInfoExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.ProjectExec;
import org.elasticsearch.xpack.esql.plan.physical.TopNByExec;
import org.elasticsearch.xpack.esql.plan.physical.TopNExec;
import org.elasticsearch.xpack.esql.plan.physical.TsInfoExec;
import org.elasticsearch.xpack.esql.session.Versioned;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * <p>This class is part of the planner</p>
 *
 * <p>Translates the logical plan into a physical plan.  This is where we start to decide what will be executed on the data nodes and what
 * will be executed on the coordinator nodes.  This step creates {@link org.elasticsearch.xpack.esql.plan.physical.FragmentExec} instances,
 * which represent logical plan fragments to be sent to the data nodes and {@link org.elasticsearch.xpack.esql.plan.physical.ExchangeExec}
 * instances, which represent data being sent back from the data nodes to the coordinating node.</p>
 */
public class Mapper {

    /* Identifies the match position when a downstream operator needs it. */
    public static final String JOIN_MARKER_PREFIX = Attribute.rawTemporaryName("_join_marker");

    /** Fresh synthetic INTEGER lookup-ordinal attribute, see {@link #JOIN_MARKER_PREFIX}. */
    public static ReferenceAttribute newJoinMarker(Source source) {
        return new ReferenceAttribute(
            source,
            null,
            TemporaryNameGenerator.locallyUniqueTemporaryName(JOIN_MARKER_PREFIX),
            DataType.INTEGER,
            Nullability.TRUE,
            null,
            true
        );
    }

    public static boolean isJoinMarker(Attribute attr) {
        return attr.name() != null && attr.name().startsWith(JOIN_MARKER_PREFIX);
    }

    public PhysicalPlan map(Versioned<LogicalPlan> versionedPlan) {
        // We ignore the version for now, but it's fine to use later for plans that work
        // differently from some version and up.
        return mapInner(versionedPlan.inner(), Map.of());
    }

    private PhysicalPlan mapInner(LogicalPlan p, Map<String, PhysicalPlan> sharedPrefixes) {
        PhysicalPlan mapped;
        if (p instanceof WithSharedPrefix withShared) {
            mapped = mapWithSharedPrefix(withShared, sharedPrefixes);
        } else if (p instanceof LeafPlan leaf) {
            mapped = mapLeaf(leaf, sharedPrefixes);
        } else if (p instanceof UnaryPlan unary) {
            mapped = mapUnary(unary, sharedPrefixes);
        } else if (p instanceof BinaryPlan binary) {
            mapped = mapBinary(binary, sharedPrefixes);
        } else if (p instanceof MergePlan merge) {
            mapped = mapMergePlan(merge, sharedPrefixes);
        } else {
            mapped = MapperUtils.unsupported(p);
        }
        // Nodes built in this class (FragmentExec, LimitExec, joins, MergeExec) have no origin yet.
        // MapperUtils translations stamp themselves; stampOrigin leaves those alone.
        return MapperUtils.stampOrigin(mapped, p);
    }

    /**
     * Maps each shared prefix plan once and makes it available while mapping the consumer plan.
     */
    private PhysicalPlan mapWithSharedPrefix(WithSharedPrefix withShared, Map<String, PhysicalPlan> outerShared) {
        Map<String, PhysicalPlan> nextShared = new HashMap<>(outerShared);
        for (Map.Entry<String, LogicalPlan> entry : withShared.prefixes().entrySet()) {
            PhysicalPlan prefix = mapInner(entry.getValue(), outerShared);
            if (prefix instanceof FragmentExec) {
                prefix = new ExchangeExec(prefix.source(), prefix);
            }
            nextShared.put(entry.getKey(), prefix);
        }
        return mapInner(withShared.consumer(), nextShared);
    }

    private PhysicalPlan mapLeaf(LeafPlan leaf, Map<String, PhysicalPlan> sharedPrefixes) {
        if (leaf instanceof EsRelation esRelation) {
            return new FragmentExec(esRelation);
        }

        if (leaf instanceof ExternalRelation external) {
            return new FragmentExec(external);
        }

        if (leaf instanceof SharedPrefixRef ref) {
            return mapSharedPrefix(ref, sharedPrefixes);
        }

        return MapperUtils.mapLeaf(leaf);
    }

    /**
     * A {@code FORK} branch reads the plan it shares with sibling branches through a {@link MergeExec.Kind#SHARED} merge whose
     * sole child is the already-mapped shared plan. {@code SubPlansExecutor} runs that plan once for every merge sharing the
     * same {@code sharedId}, broadcasting its pages to each branch.
     */
    private PhysicalPlan mapSharedPrefix(SharedPrefixRef ref, Map<String, PhysicalPlan> sharedPrefixes) {
        PhysicalPlan prefix = sharedPrefixes.get(ref.prefixId());
        if (prefix == null) {
            throw new EsqlIllegalArgumentException("missing shared prefix [" + ref.prefixId() + "]");
        }
        assert prefix.output().size() == ref.output().size()
            : "a shared prefix and its reference have the same columns, got " + prefix.output() + " and " + ref.output();
        return new MergeExec(ref.source(), List.of(prefix), ref.output(), MergeExec.Kind.SHARED, ref.prefixId());
    }

    private PhysicalPlan mapUnary(UnaryPlan unary, Map<String, PhysicalPlan> sharedPrefixes) {
        PhysicalPlan mappedChild = mapInner(unary.child(), sharedPrefixes);

        if (mappedChild instanceof FragmentExec) {
            // COORDINATOR enrich must not be included to the fragment as it has to be executed on the coordinating node
            if (unary instanceof Enrich enrich && enrich.mode() == Enrich.Mode.COORDINATOR) {
                mappedChild = addExchangeForFragment(enrich.child(), mappedChild);
                return MapperUtils.mapUnary(unary, mappedChild);
            }
            // in case of a fragment, push to it any current streaming operator
            if (unary instanceof PipelineBreaker == false
                || (unary instanceof Limit limit && limit.local())
                || (unary instanceof TopN topN && topN.local())) {
                return new FragmentExec(unary);
            }
        }

        //
        // Pipeline breakers
        //
        if (unary instanceof Aggregate aggregate) {
            List<Attribute> intermediate = MapperUtils.intermediateAttributes(aggregate);

            if (aggregate instanceof TimeSeriesAggregate timeSeries && timeSeries.singlePass() && mappedChild instanceof FragmentExec) {
                return new FragmentExec(timeSeries);
            }

            // create both sides of the aggregate (for parallelism purposes), if no fragment is present
            // TODO: might be easier long term to end up with just one node and split if necessary instead of doing that always at this
            // stage
            mappedChild = addExchangeForFragment(aggregate, mappedChild);

            // exchange was added - use the intermediates for the output
            if (mappedChild instanceof ExchangeExec exchange) {
                mappedChild = new ExchangeExec(mappedChild.source(), intermediate, true, exchange.child());
            }
            // if no exchange was added (aggregation happening on the coordinator), try to only create a single-pass agg
            else if (aggregate.groupings()
                .stream()
                .noneMatch(group -> group.anyMatch(expr -> expr instanceof GroupingFunction.NonEvaluatableGroupingFunction))) {
                    return MapperUtils.aggExec(aggregate, mappedChild, AggregatorMode.SINGLE, intermediate);
                } else {
                    mappedChild = MapperUtils.aggExec(aggregate, mappedChild, AggregatorMode.INITIAL, intermediate);
                }

            // The final/reduction agg
            return MapperUtils.aggExec(aggregate, mappedChild, AggregatorMode.FINAL, intermediate);
        }

        if (unary instanceof Limit limit) {
            mappedChild = addExchangeForFragment(limit, mappedChild);
            return new LimitExec(limit.source(), mappedChild, limit.limit(), null);
        }

        if (unary instanceof LimitBy limitBy) {
            mappedChild = addExchangeForFragment(limitBy, mappedChild);
            return new LimitByExec(limitBy.source(), mappedChild, limitBy.limitPerGroup(), limitBy.groupings(), null);
        }

        if (unary instanceof TopN topN) {
            mappedChild = addExchangeForFragment(topN, mappedChild);
            var topNExec = new TopNExec(topN.source(), mappedChild, topN.order(), topN.limit(), null);

            if (mappedChild instanceof ExchangeExec exchangeExec) {
                // If the data nodes run a TopN, the TopN in the coordinator will receive already sorted data
                boolean sortedInput = exchangeExec.child() instanceof FragmentExec fragmentExec && fragmentExec.fragment() instanceof TopN;
                return sortedInput ? topNExec.withSortedInput() : topNExec;
            }

            return topNExec;
        }

        if (unary instanceof TopNBy topNBy) {
            mappedChild = addExchangeForFragment(topNBy, mappedChild);
            var topNByExec = new TopNByExec(topNBy.source(), mappedChild, topNBy.order(), topNBy.limitPerGroup(), topNBy.groupings(), null);
            if (mappedChild instanceof ExchangeExec) {
                return topNByExec.withSortedOutput();
            }
            return topNByExec;
        }

        // MetricsInfo uses a two-phase approach like Aggregate: INITIAL on data nodes extracts
        // metric metadata from shards, FINAL on the coordinator merges rows from all data nodes.
        if (unary instanceof MetricsInfo metricsInfo) {
            mappedChild = addExchangeForFragment(metricsInfo, mappedChild);
            return new MetricsInfoExec(
                metricsInfo.source(),
                mappedChild,
                metricsInfo.output(),
                metricsInfo.output(),
                MetricsInfoExec.Mode.FINAL
            );
        }

        // TsInfo: same two-phase pattern as MetricsInfo but per time-series granularity.
        if (unary instanceof TsInfo tsInfo) {
            mappedChild = addExchangeForFragment(tsInfo, mappedChild);
            return new TsInfoExec(tsInfo.source(), mappedChild, tsInfo.output(), tsInfo.output(), TsInfoExec.Mode.FINAL, tsInfo.limit());
        }

        // Child documents are read from the parent row, so the command has to stay inside the data-node fragment.
        if (unary instanceof NestedExpand) {
            throw new VerificationException(
                "NESTED_EXPAND must run on the data nodes, so it cannot follow [{}]",
                unary.child().sourceText()
            );
        }

        // A nested predicate reads the elements of each row, so its WHERE or EVAL has to stay inside the data-node fragment.
        if ((unary instanceof Filter || unary instanceof Eval) && AbstractNestedPredicate.usedBy(unary)) {
            throw new VerificationException("NESTED_ANY must run on the data nodes, so it cannot follow [{}]", unary.child().sourceText());
        }

        // Into: two-phase WRITE (data nodes, or coordinator when the rows are already there or come from a remote cluster) then
        // MERGE_STATS (coordinator).
        if (unary instanceof Into into) {
            if (mappedChild instanceof FragmentExec && Into.readsRemoteCluster(into.child())) {
                // The fragment also runs on the remote cluster, where a write would index into that cluster.
                mappedChild = new ExchangeExec(mappedChild.source(), mappedChild);
            }
            PhysicalPlan write = mappedChild instanceof FragmentExec
                ? addExchangeForFragment(into, mappedChild)
                : MapperUtils.mapIntoWrite(into, mappedChild);
            return new IntoExec(
                into.source(),
                write,
                into.destination(),
                into.options(),
                List.of(),
                into.output(),
                IntoExec.Mode.MERGE_STATS
            );
        }

        //
        // Pipeline operators
        //
        return MapperUtils.mapUnary(unary, mappedChild);
    }

    private PhysicalPlan mapBinary(BinaryPlan bp, Map<String, PhysicalPlan> sharedPrefixes) {
        if (bp instanceof HashJoin hashJoin) {
            PhysicalPlan left = mapInner(bp.left(), sharedPrefixes);
            if (left instanceof FragmentExec) {
                if (hashJoin.executesOn() != ExecuteLocation.COORDINATOR && bp.right() instanceof LocalRelation) {
                    // The join runs next to the left side's rows, with its build side's data sent along in the fragment.
                    return new FragmentExec(bp);
                }
                // The join runs on the coordinator: bring the left side's rows here, as for a coordinator LOOKUP JOIN.
                left = new ExchangeExec(left.source(), left);
            }
            PhysicalPlan right = mapInner(bp.right(), sharedPrefixes);
            if (right instanceof LocalSourceExec localData) {
                return MapperUtils.mapHashJoin(hashJoin, left, localData);
            }
            return MapperUtils.unsupported(bp);
        }
        if (bp instanceof SubqueryJoin) {
            // The optimizer replaces it with a HashJoin. Mapped as a plain join, a subquery on a lookup index would run as a LOOKUP JOIN.
            throw new IllegalStateException("JOIN on a subquery must be replaced with a hash join before mapping");
        }
        if (bp instanceof Join join) {
            JoinConfig config = join.config();
            if (config.type() != JoinTypes.LEFT) {
                throw new EsqlIllegalArgumentException("unsupported join type [" + config.type() + "]");
            }

            if (join.executesOn() == ExecuteLocation.REMOTE) {
                // This is generally wrong in case of pipeline breakers upstream from the join, but we validate against these.
                // The only potential pipeline breakers upstream should be limits duplicated past the join from PushdownAndCombineLimits,
                // but they are okay to perform on the data nodes because they only serve to reduce the number of rows processed and
                // don't affect correctness due to another limit being downstream.
                return new FragmentExec(bp);
            }

            PhysicalPlan left = mapInner(bp.left(), sharedPrefixes);

            // only broadcast joins supported for now - hence push down as a streaming operator
            if (left instanceof FragmentExec) {
                if (join.executesOn() == ExecuteLocation.COORDINATOR) {
                    // Transfer left-side data here via exchange in order to execute join against coordinator lookup index
                    left = new ExchangeExec(left.source(), left);
                } else {
                    return new FragmentExec(bp);
                }
            }

            PhysicalPlan right = mapInner(bp.right(), sharedPrefixes);
            // if the right is data we can use a hash join directly
            if (right instanceof LocalSourceExec localData) {
                boolean inlineStats = join instanceof InlineJoin;
                List<Attribute> addedFields = join.rightOutputFields();
                if (inlineStats) {
                    // Let the INLINE STATS projection drop the match position and move grouping keys last in one pass.
                    addedFields.addFirst(newJoinMarker(join.source()));
                }
                var hashJoin = new HashJoinExec(
                    join.source(),
                    left,
                    localData,
                    config.leftFields(),
                    config.rightFields(),
                    addedFields,
                    false
                );
                // On data nodes ProjectAwayColumns sets the fragment order.
                return inlineStats ? new ProjectExec(join.source(), hashJoin, join.output()) : hashJoin;
            }
            if (right instanceof FragmentExec fragment) {
                boolean isIndexModeLookup = isIndexModeLookup(fragment);
                if (isIndexModeLookup) {
                    return new LookupJoinExec(
                        join.source(),
                        left,
                        right,
                        config.leftFields(),
                        config.rightFields(),
                        join.rightOutputFields(),
                        config.joinOnConditions()
                    );
                }
            }
        }
        return MapperUtils.unsupported(bp);
    }

    private static boolean isIndexModeLookup(FragmentExec fragment) {
        // we support 2 cases:
        // EsRelation in index_mode=lookup
        boolean isIndexModeLookup = fragment.fragment() instanceof EsRelation relation && relation.indexMode() == IndexMode.LOOKUP;
        // or Filter(EsRelation) in index_mode=lookup
        isIndexModeLookup = isIndexModeLookup
            || fragment.fragment() instanceof Filter filter
                && filter.child() instanceof EsRelation relation
                && relation.indexMode() == IndexMode.LOOKUP;
        return isIndexModeLookup;
    }

    private PhysicalPlan mapMergePlan(MergePlan merge, Map<String, PhysicalPlan> sharedPrefixes) {
        // after removing the implicit limit attached to each branch, the branch plan may not have a coordinator plan anymore, however
        // ComputeService.executePlan has trouble with executing plan without coordinator plan, adding exchange solves the issue
        int childSize = merge.children().size();

        // BranchPlan carries metadata about which branches are view subplans vs bare index relations. View-branch
        // fragments must not receive the raw Lucene esFilter (integrateEsFilterIntoFragment skips them); we mark
        // them here so the distinction survives into the physical plan.
        boolean isBranchPlan = merge instanceof BranchPlan;

        List<PhysicalPlan> newChildren = new ArrayList<>(childSize);
        List<LogicalPlan> logicalChildren = merge.children();
        BranchPlan vua = isBranchPlan ? (BranchPlan) merge : null;
        // Use a positional list of keys so we can look up isViewBranch per child index.
        List<String> viewKeys = isBranchPlan ? vua.namedSubqueries().keySet().stream().toList() : null;

        for (int i = 0; i < childSize; i++) {
            PhysicalPlan child = mapInner(logicalChildren.get(i), sharedPrefixes);
            if (isBranchPlan && vua.isViewBranch(viewKeys.get(i))) {
                // Actual view branch: mark every FragmentExec in the subtree so integrateEsFilterIntoFragment skips them.
                // Bare-index branches (key "main") and literal-subquery branches ("unnamed_view_<hash>") are excluded.
                child = child.transformDown(FragmentExec.class, FragmentExec::asFromViewBranch);
            }
            if (child instanceof FragmentExec) {
                child = new ExchangeExec(child.source(), child);
            }
            newChildren.add(child);
        }

        // BranchPlan extends UnionAll, so it maps as UNION. A new MergePlan sibling fails here
        // instead of inheriting UNION placement.
        MergeExec.Kind kind = switch (merge) {
            case Fork ignored -> MergeExec.Kind.FORK;
            case UnionAll ignored -> MergeExec.Kind.UNION;
            default -> throw new IllegalStateException("unexpected MergePlan subclass: " + merge.getClass().getName());
        };
        return new MergeExec(merge.source(), newChildren, merge.output(), kind);
    }

    /**
     * Wraps a bare {@link FragmentExec} in an {@link ExchangeExec} so that ComputeService routes it to data nodes.
     * Subplans(from IN subquery) that contain only streaming operators (no pipeline breakers like Limit/Aggregate)
     * map to a bare FragmentExec and need this wrapping before execution. So does the main plan of a query that returns
     * unlimited results, as it has no implicit Limit to make the exchange.
     */
    public static PhysicalPlan ensureExchangeForSubPlan(PhysicalPlan plan) {
        if (plan instanceof FragmentExec) {
            return new ExchangeExec(plan.source(), plan);
        }
        return plan;
    }

    private PhysicalPlan addExchangeForFragment(LogicalPlan logical, PhysicalPlan child) {
        // in case of fragment, preserve the streaming operator (order-by, limit or topN) for local replanning
        // no need to do it for an aggregate since it gets split
        // and clone it as a physical node along with the exchange
        if (child instanceof FragmentExec) {
            child = new FragmentExec(logical);
            child = new ExchangeExec(child.source(), child);
        }
        return child;
    }

}
