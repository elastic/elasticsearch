/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.fetch;

import org.elasticsearch.compute.lucene.IndexedByShardId;
import org.elasticsearch.compute.operator.EvalOperator.EvalOperatorFactory;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.index.analysis.AnalysisRegistry;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.evaluator.EvalMapper;
import org.elasticsearch.xpack.esql.optimizer.LocalPhysicalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.InsertFieldExtraction;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.PushExpressionsToFieldLoad;
import org.elasticsearch.xpack.esql.plan.physical.EsQueryExec;
import org.elasticsearch.xpack.esql.plan.physical.EvalExec;
import org.elasticsearch.xpack.esql.plan.physical.ExchangeSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.FieldExtractExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.ProjectExec;
import org.elasticsearch.xpack.esql.planner.EsPhysicalOperationProviders.DefaultShardContext;
import org.elasticsearch.xpack.esql.planner.EsPhysicalOperationProviders.ShardContext;
import org.elasticsearch.xpack.esql.planner.Layout;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.elasticsearch.xpack.esql.session.Configuration;
import org.elasticsearch.xpack.esql.stats.SearchContextStats;
import org.elasticsearch.xpack.esql.stats.SearchStats;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.IntStream;

/**
 * What a node does for the columns of a fetch request that it computes. It plans them like any data driver: a call that the
 * loader of its shards can compute is read by the loader, and the rest is evaluated after the columns it needs are loaded.
 * The columns the pages of the driver carry, after its {@code _doc} and the position of its slice, are the ones the node
 * loads, then the computed ones.
 */
final class FetchComputation {
    /** The source emits the {@code _doc} and the position of the slice before the first column the reader loads. */
    private static final int FIRST_LOADED_CHANNEL = 2;

    private final Attribute doc;
    private final Attribute slice;
    private final List<Attribute> loaded;
    private final List<Alias> evaluated;
    private final int[] responseChannels;

    private FetchComputation(Attribute doc, Attribute slice, List<Attribute> loaded, List<Alias> evaluated, int[] responseChannels) {
        this.doc = doc;
        this.slice = slice;
        this.loaded = loaded;
        this.evaluated = evaluated;
        this.responseChannels = responseChannels;
    }

    /**
     * @param attributes the columns of the response that the node loads and sends as they are
     * @param computed   the columns of the response that the node computes, after the loaded ones
     * @param shards     the shards of the request, which decide what their loaders can compute
     */
    static FetchComputation plan(
        PlannerSettings plannerSettings,
        EsqlFlags flags,
        Configuration configuration,
        List<Attribute> attributes,
        List<Alias> computed,
        List<DefaultShardContext> shards
    ) {
        Attribute doc = new FieldAttribute(Source.EMPTY, null, null, EsQueryExec.DOC_ID_FIELD.getName(), EsQueryExec.DOC_ID_FIELD);
        Attribute slice = new ReferenceAttribute(Source.EMPTY, null, "$slice", DataType.INTEGER, Nullability.FALSE, new NameId(), true);
        if (computed.isEmpty()) {
            int[] channels = IntStream.range(0, attributes.size()).map(i -> i + FIRST_LOADED_CHANNEL).toArray();
            return new FetchComputation(doc, slice, attributes, List.of(), channels);
        }
        List<Attribute> response = new ArrayList<>(attributes);
        computed.forEach(alias -> response.add(alias.toAttribute()));
        PhysicalPlan plan = new ProjectExec(
            Source.EMPTY,
            new EvalExec(Source.EMPTY, new ExchangeSourceExec(Source.EMPTY, List.of(doc), false), computed),
            response
        );
        SearchStats stats = SearchContextStats.fromShards(shards);
        FoldContext foldCtx = configuration.newFoldContext();
        var context = new LocalPhysicalOptimizerContext(plannerSettings, flags, configuration, foldCtx, stats);
        plan = new PushExpressionsToFieldLoad(true).apply(plan, context);
        plan = new InsertFieldExtraction().apply(plan, context);

        List<Attribute> loaded = new ArrayList<>();
        List<Alias> evaluated = new ArrayList<>();
        plan.forEachDown(node -> {
            switch (node) {
                case FieldExtractExec extract -> loaded.addAll(extract.attributesToExtract());
                case EvalExec eval -> evaluated.addAll(eval.fields());
                default -> {
                }
            }
        });
        // the source emits the _doc and the position of the slice, the reader adds what it loads, and each computed column follows
        Layout.Builder layout = loadedLayout(doc, slice, loaded);
        for (Alias alias : evaluated) {
            layout.append(alias.toAttribute());
        }
        Layout built = layout.build();
        int[] channels = new int[response.size()];
        for (int i = 0; i < channels.length; i++) {
            Layout.ChannelAndType channel = built.get(response.get(i).id());
            if (channel == null) {
                throw new IllegalStateException("fetch can't find [" + response.get(i) + "] in " + built);
            }
            channels[i] = channel.channel();
        }
        return new FetchComputation(doc, slice, loaded, evaluated, channels);
    }

    private static Layout.Builder loadedLayout(Attribute doc, Attribute slice, List<Attribute> loaded) {
        return new Layout.Builder().append(doc).append(slice).append(loaded);
    }

    /** The columns the reader loads for the node. */
    List<Attribute> loaded() {
        return loaded;
    }

    /** The channels of the pages after the operators that make up the response, in the order of its columns. */
    int[] responseChannels() {
        return responseChannels;
    }

    /** What computes the columns that the loaders did not, one operator for each, so a column can read the one before it. */
    List<Operator.OperatorFactory> evaluators(
        FoldContext foldCtx,
        IndexedByShardId<? extends ShardContext> shardContexts,
        AnalysisRegistry analysisRegistry,
        PlannerSettings plannerSettings
    ) {
        List<Operator.OperatorFactory> operators = new ArrayList<>(evaluated.size());
        Layout.Builder visible = loadedLayout(doc, slice, loaded);
        for (Alias alias : evaluated) {
            var evaluator = EvalMapper.toEvaluator(
                foldCtx,
                alias.child(),
                visible.build(),
                shardContexts,
                analysisRegistry,
                plannerSettings
            );
            operators.add(new EvalOperatorFactory(evaluator));
            visible.append(alias.toAttribute());
        }
        return operators;
    }
}
