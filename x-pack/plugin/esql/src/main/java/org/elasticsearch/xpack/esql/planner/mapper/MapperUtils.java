/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.planner.mapper;

import org.elasticsearch.compute.aggregation.AggregatorMode;
import org.elasticsearch.xpack.esql.EsqlIllegalArgumentException;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNotNull;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.ChangePoint;
import org.elasticsearch.xpack.esql.plan.logical.Dissect;
import org.elasticsearch.xpack.esql.plan.logical.Enrich;
import org.elasticsearch.xpack.esql.plan.logical.EqlRelation;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.Fetch;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.Grok;
import org.elasticsearch.xpack.esql.plan.logical.Highlight;
import org.elasticsearch.xpack.esql.plan.logical.InsertEmptyBuckets;
import org.elasticsearch.xpack.esql.plan.logical.Into;
import org.elasticsearch.xpack.esql.plan.logical.IpLocation;
import org.elasticsearch.xpack.esql.plan.logical.LeafPlan;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.MMR;
import org.elasticsearch.xpack.esql.plan.logical.MvExpand;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.PackDims;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.RegisteredDomain;
import org.elasticsearch.xpack.esql.plan.logical.Sample;
import org.elasticsearch.xpack.esql.plan.logical.SampledAggregate;
import org.elasticsearch.xpack.esql.plan.logical.SampledTimeSeriesAggregate;
import org.elasticsearch.xpack.esql.plan.logical.SparklineGenerateEmptyBuckets;
import org.elasticsearch.xpack.esql.plan.logical.Subquery;
import org.elasticsearch.xpack.esql.plan.logical.TimeSeriesAggregate;
import org.elasticsearch.xpack.esql.plan.logical.TimeSeriesCollapse;
import org.elasticsearch.xpack.esql.plan.logical.TopNPreFilter;
import org.elasticsearch.xpack.esql.plan.logical.UnaryPlan;
import org.elasticsearch.xpack.esql.plan.logical.UnpackDims;
import org.elasticsearch.xpack.esql.plan.logical.UriParts;
import org.elasticsearch.xpack.esql.plan.logical.UserAgent;
import org.elasticsearch.xpack.esql.plan.logical.fuse.FuseScoreEval;
import org.elasticsearch.xpack.esql.plan.logical.inference.Completion;
import org.elasticsearch.xpack.esql.plan.logical.inference.Decision;
import org.elasticsearch.xpack.esql.plan.logical.inference.DenseVector;
import org.elasticsearch.xpack.esql.plan.logical.inference.Rerank;
import org.elasticsearch.xpack.esql.plan.logical.join.HashJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.JoinTypes;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;
import org.elasticsearch.xpack.esql.plan.logical.show.ShowInfo;
import org.elasticsearch.xpack.esql.plan.physical.AggregateExec;
import org.elasticsearch.xpack.esql.plan.physical.ChangePointExec;
import org.elasticsearch.xpack.esql.plan.physical.DissectExec;
import org.elasticsearch.xpack.esql.plan.physical.DistinctByExec;
import org.elasticsearch.xpack.esql.plan.physical.EnrichExec;
import org.elasticsearch.xpack.esql.plan.physical.EqlSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.EvalExec;
import org.elasticsearch.xpack.esql.plan.physical.FetchExec;
import org.elasticsearch.xpack.esql.plan.physical.FilterExec;
import org.elasticsearch.xpack.esql.plan.physical.FuseScoreEvalExec;
import org.elasticsearch.xpack.esql.plan.physical.GrokExec;
import org.elasticsearch.xpack.esql.plan.physical.HashJoinExec;
import org.elasticsearch.xpack.esql.plan.physical.HighlightExec;
import org.elasticsearch.xpack.esql.plan.physical.InsertEmptyBucketsExec;
import org.elasticsearch.xpack.esql.plan.physical.IntoExec;
import org.elasticsearch.xpack.esql.plan.physical.IpLocationExec;
import org.elasticsearch.xpack.esql.plan.physical.LocalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.MMRExec;
import org.elasticsearch.xpack.esql.plan.physical.MvExpandExec;
import org.elasticsearch.xpack.esql.plan.physical.NestedExpandExec;
import org.elasticsearch.xpack.esql.plan.physical.PackDimsExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.ProjectExec;
import org.elasticsearch.xpack.esql.plan.physical.RegisteredDomainExec;
import org.elasticsearch.xpack.esql.plan.physical.SampleExec;
import org.elasticsearch.xpack.esql.plan.physical.SampledAggregateExec;
import org.elasticsearch.xpack.esql.plan.physical.SampledTimeSeriesAggregateExec;
import org.elasticsearch.xpack.esql.plan.physical.ShowExec;
import org.elasticsearch.xpack.esql.plan.physical.SparklineGenerateEmptyBucketsExec;
import org.elasticsearch.xpack.esql.plan.physical.TimeSeriesAggregateExec;
import org.elasticsearch.xpack.esql.plan.physical.TimeSeriesCollapseExec;
import org.elasticsearch.xpack.esql.plan.physical.TopNPreFilterExec;
import org.elasticsearch.xpack.esql.plan.physical.UnpackDimsExec;
import org.elasticsearch.xpack.esql.plan.physical.UriPartsExec;
import org.elasticsearch.xpack.esql.plan.physical.UserAgentExec;
import org.elasticsearch.xpack.esql.plan.physical.inference.CompletionExec;
import org.elasticsearch.xpack.esql.plan.physical.inference.DecisionExec;
import org.elasticsearch.xpack.esql.plan.physical.inference.DenseVectorExec;
import org.elasticsearch.xpack.esql.plan.physical.inference.RerankExec;
import org.elasticsearch.xpack.esql.planner.AbstractPhysicalOperationProviders;

import java.util.ArrayList;
import java.util.List;

/**
 * Class for sharing code across Mappers.
 */
public class MapperUtils {
    private MapperUtils() {}

    /**
     * Records {@code logical}'s id on {@code physical} when the physical node does not already name an origin.
     * 1:1 translations call this once; a node that already has an origin is left alone so a second stamp
     * does not duplicate the id.
     */
    static <P extends PhysicalPlan> P stampOrigin(P physical, LogicalPlan logical) {
        if (physical != null && logical != null && physical.planOrigin().isEmpty()) {
            physical.withOrigin(logical.planId());
        }
        return physical;
    }

    static PhysicalPlan mapLeaf(LeafPlan p) {
        return stampOrigin(mapLeafUnstamped(p), p);
    }

    private static PhysicalPlan mapLeafUnstamped(LeafPlan p) {
        if (p instanceof LocalRelation local) {
            return new LocalSourceExec(local.source(), local.output(), local.supplier());
        }

        // Commands
        if (p instanceof ShowInfo showInfo) {
            return new ShowExec(showInfo.source(), showInfo.output(), showInfo.values());
        }

        if (p instanceof EqlRelation eql) {
            return new EqlSourceExec(
                eql.source(),
                eql.query(),
                eql.indexPattern().indexPattern(),
                eql.options(),
                eql.mode(),
                eql.output(),
                eql.pushedLimit(),
                eql.preResolvedFieldCaps(),
                eql.requestFilter()
            );
        }

        return unsupported(p);
    }

    static PhysicalPlan mapUnary(UnaryPlan p, PhysicalPlan child) {
        return stampOrigin(mapUnaryUnstamped(p, child), p);
    }

    private static PhysicalPlan mapUnaryUnstamped(UnaryPlan p, PhysicalPlan child) {
        if (p instanceof Filter f) {
            return new FilterExec(f.source(), child, f.condition());
        }

        if (p instanceof Project pj) {
            return new ProjectExec(pj.source(), child, pj.projections());
        }

        if (p instanceof Eval eval) {
            return new EvalExec(eval.source(), child, eval.fields());
        }

        if (p instanceof PackDims pack) {
            return new PackDimsExec(pack.source(), child, pack.dims(), pack.packed());
        }

        if (p instanceof UnpackDims unpack) {
            return new UnpackDimsExec(unpack.source(), child, unpack.packed(), unpack.dims());
        }

        if (p instanceof InsertEmptyBuckets insertEmptyBuckets) {
            return new InsertEmptyBucketsExec(
                insertEmptyBuckets.source(),
                child,
                insertEmptyBuckets.buckets(),
                insertEmptyBuckets.groups(),
                insertEmptyBuckets.defaultValues(),
                null
            );
        }

        if (p instanceof Dissect dissect) {
            return new DissectExec(dissect.source(), child, dissect.input(), dissect.parser(), dissect.extractedFields());
        }

        if (p instanceof Grok grok) {
            return new GrokExec(grok.source(), child, grok.input(), grok.parser(), grok.extractedFields());
        }

        if (p instanceof Rerank rerank) {
            return new RerankExec(
                rerank.source(),
                child,
                rerank.inferenceId(),
                rerank.queryText(),
                rerank.rerankFields(),
                rerank.scoreAttribute(),
                rerank.timeout()
            );
        }

        if (p instanceof Completion completion) {
            return new CompletionExec(
                completion.source(),
                child,
                completion.inferenceId(),
                completion.prompt(),
                completion.targetField(),
                completion.taskSettings(),
                completion.timeout()
            );
        }

        if (p instanceof Decision decision) {
            return new DecisionExec(
                decision.source(),
                child,
                decision.inferenceId(),
                decision.inputFields(),
                decision.questions(),
                decision.confidence(),
                decision.generatedAttributes(),
                decision.timeout()
            );
        }

        if (p instanceof DenseVector denseVector) {
            return new DenseVectorExec(
                denseVector.source(),
                child,
                denseVector.inferenceId(),
                denseVector.fields(),
                denseVector.generatedAttributes(),
                denseVector.timeout(),
                denseVector.inputType(),
                denseVector.endpointTaskType()
            );
        }

        if (p instanceof Enrich enrich) {
            return new EnrichExec(
                enrich.source(),
                child,
                enrich.mode(),
                enrich.policy().getType(),
                enrich.matchField(),
                enrich.resolvedPolicyName(),
                enrich.policy().getMatchField(),
                enrich.concreteIndices(),
                enrich.enrichFields()
            );
        }

        if (p instanceof MMR mmr) {
            return new MMRExec(mmr.source(), child, mmr.diversifyField(), mmr.limit(), mmr.queryVector(), mmr.options());
        }

        if (p instanceof MvExpand mvExpand) {
            return new MvExpandExec(mvExpand.source(), child, mvExpand.target(), mvExpand.expanded());
        }

        if (p instanceof NestedExpand expand) {
            return new NestedExpandExec(expand.source(), child, expand.path(), expand.expanded(), expand.paths(), null);
        }

        if (p instanceof Fetch fetch) {
            return new FetchExec(
                fetch.source(),
                child,
                fetch.doc(),
                fetch.fetchedAttributes(),
                fetch.computed(),
                fetch.indexPattern(),
                fetch.originalIndices(),
                null
            );
        }

        if (p instanceof Highlight highlight) {
            return new HighlightExec(
                highlight.source(),
                child,
                highlight.prefix(),
                highlight.query(),
                highlight.fields(),
                highlight.options(),
                highlight.generatedAttributes(),
                highlight.indexKey(),
                highlight.fieldMappings()
            );
        }

        if (p instanceof TimeSeriesCollapse collapse) {
            return new TimeSeriesCollapseExec(
                collapse.source(),
                child,
                collapse.value(),
                collapse.step(),
                collapse.dimensions(),
                collapse.start(),
                collapse.end(),
                collapse.stepMillis()
            );
        }

        if (p instanceof ChangePoint changePoint) {
            return new ChangePointExec(
                changePoint.source(),
                child,
                changePoint.value(),
                changePoint.key(),
                changePoint.targetType(),
                changePoint.targetPvalue(),
                changePoint.groupings()
            );
        }

        if (p instanceof FuseScoreEval fuse) {
            return new FuseScoreEvalExec(fuse.source(), child, fuse.score(), fuse.discriminator(), fuse.fuseConfig());
        }

        if (p instanceof Sample sample) {
            return new SampleExec(sample.source(), child, sample.probability());
        }

        if (p instanceof TopNPreFilter preFilter) {
            return new TopNPreFilterExec(
                preFilter.source(),
                child,
                preFilter.key(),
                preFilter.limit(),
                preFilter.asc(),
                preFilter.nullsFirst()
            );
        }

        if (p instanceof SparklineGenerateEmptyBuckets sparklineGenerateEmptyBuckets) {
            return new SparklineGenerateEmptyBucketsExec(
                sparklineGenerateEmptyBuckets.source(),
                child,
                sparklineGenerateEmptyBuckets.values(),
                sparklineGenerateEmptyBuckets.groupings(),
                sparklineGenerateEmptyBuckets.dateBucketRounding(),
                sparklineGenerateEmptyBuckets.minDate(),
                sparklineGenerateEmptyBuckets.maxDate(),
                sparklineGenerateEmptyBuckets.passthroughAttributes(),
                sparklineGenerateEmptyBuckets.output()
            );
        }

        if (p instanceof Subquery) {
            // A Subquery node is just a placeholder for the subquery plan, so we just return the child plan
            return child;
        }

        if (p instanceof UriParts uriParts) {
            return new UriPartsExec(
                uriParts.source(),
                child,
                uriParts.getInput(),
                uriParts.outputFieldNames(),
                uriParts.generatedAttributes()
            );
        }

        if (p instanceof RegisteredDomain rd) {
            return new RegisteredDomainExec(rd.source(), child, rd.getInput(), rd.outputFieldNames(), rd.generatedAttributes());
        }

        if (p instanceof IpLocation ip) {
            return new IpLocationExec(
                ip.source(),
                child,
                ip.getInput(),
                ip.outputFieldNames(),
                ip.generatedAttributes(),
                ip.databaseFile(),
                ip.firstOnly()
            );
        }

        if (p instanceof UserAgent ua) {
            return new UserAgentExec(
                ua.source(),
                child,
                ua.getInput(),
                ua.outputFieldNames(),
                ua.generatedAttributes(),
                ua.extractDeviceType(),
                ua.regexFile()
            );
        }

        return unsupported(p);
    }

    static List<Attribute> intermediateAttributes(Aggregate aggregate) {
        List<Attribute> intermediateAttributes = AbstractPhysicalOperationProviders.intermediateAttributes(
            aggregate.aggregates(),
            aggregate.groupings()
        );
        return intermediateAttributes;
    }

    static AggregateExec aggExec(Aggregate aggregate, PhysicalPlan child, AggregatorMode aggMode, List<Attribute> intermediateAttributes) {
        AggregateExec exec = switch (aggregate) {
            case SampledTimeSeriesAggregate ts -> new SampledTimeSeriesAggregateExec(
                aggregate.source(),
                child,
                aggregate.groupings(),
                aggregate.aggregates(),
                aggMode,
                intermediateAttributes,
                null,
                ts.timeBucket(),
                ts.sampleProbability(),
                ts.seed()
            );
            case TimeSeriesAggregate ts -> new TimeSeriesAggregateExec(
                aggregate.source(),
                child,
                aggregate.groupings(),
                aggregate.aggregates(),
                aggMode,
                intermediateAttributes,
                null,
                ts.timeBucket()
            );
            case SampledAggregate sample -> new SampledAggregateExec(
                sample.source(),
                child,
                sample.groupings(),
                sample.aggregates(),
                sample.originalAggregates(),
                sample.sampleProbability(),
                sample.seed(),
                aggMode,
                intermediateAttributes,
                AbstractPhysicalOperationProviders.intermediateAttributes(sample.originalAggregates(), sample.groupings()),
                null
            );
            default -> new AggregateExec(
                aggregate.source(),
                child,
                aggregate.groupings(),
                aggregate.aggregates(),
                aggMode,
                intermediateAttributes,
                null
            );
        };
        return stampOrigin(exec, aggregate);
    }

    static PhysicalPlan mapIntoWrite(Into into, PhysicalPlan child) {
        return new IntoExec(
            into.source(),
            child,
            into.destination(),
            into.options(),
            into.child().output(),
            into.output(),
            IntoExec.Mode.WRITE
        );
    }

    /**
     * Maps {@code hashJoin}, whose build side is the data in {@code right}, over {@code left}, the probe side mapped where the join
     * runs, and projects the result to the join's output.
     */
    static PhysicalPlan mapHashJoin(HashJoin hashJoin, PhysicalPlan left, LocalSourceExec right) {
        return new ProjectExec(hashJoin.source(), mapHashJoinUnprojected(hashJoin, left, right), hashJoin.output());
    }

    /**
     * Maps {@code hashJoin} like {@link #mapHashJoin}, without the projection to the join's output, so its output also has the join
     * marker. A data node maps it this way: there a projection would reference every column of the probe side, which would make
     * {@code InsertFieldExtraction} load all of them. As for a {@code LOOKUP JOIN}, the plan above reads only the columns it needs, and
     * the projection {@code ProjectAwayColumns} adds to the fragment fixes the columns sent back.
     */
    static PhysicalPlan mapHashJoinUnprojected(HashJoin hashJoin, PhysicalPlan left, LocalSourceExec right) {
        ReferenceAttribute marker = Mapper.newJoinMarker(hashJoin.source());
        List<Attribute> addedFields = new ArrayList<>(hashJoin.addedFields());
        // The lookup operator appends the match position before the column loaders append the build values.
        addedFields.addFirst(marker);
        PhysicalPlan join = new HashJoinExec(
            hashJoin.source(),
            left,
            right,
            hashJoin.leftFields(),
            hashJoin.rightFields(),
            addedFields,
            hashJoin.repeatedKeys()
        );
        // `INNER` tells operator to filter out non-matched outputs
        if (hashJoin.config().type() == JoinTypes.INNER) {
            join = new FilterExec(hashJoin.source(), join, new IsNotNull(hashJoin.source(), marker));
        }
        if (hashJoin.unique()) {
            // `UNIQUE` tells operator to throw on duplicate matches
            join = new DistinctByExec(hashJoin.source(), join, marker, true);
        }
        return join;
    }

    static PhysicalPlan unsupported(LogicalPlan p) {
        throw new EsqlIllegalArgumentException("unsupported logical plan node [" + p.nodeName() + "]");
    }

    public static boolean hasScoreAttribute(List<? extends Attribute> attributes) {
        for (Attribute attr : attributes) {
            if (MetadataAttribute.isScoreAttribute(attr)) {
                return true;
            }
        }
        return false;
    }
}
