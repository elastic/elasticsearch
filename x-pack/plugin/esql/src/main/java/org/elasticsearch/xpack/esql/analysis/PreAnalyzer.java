/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis;

import org.elasticsearch.common.lucene.BytesRefs;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.util.Holder;
import org.elasticsearch.xpack.esql.expression.function.EsqlFunctionRegistry;
import org.elasticsearch.xpack.esql.expression.function.FunctionDefinition;
import org.elasticsearch.xpack.esql.expression.function.UnresolvedFunction;
import org.elasticsearch.xpack.esql.expression.function.inference.Embedding;
import org.elasticsearch.xpack.esql.expression.function.inference.InferenceFunction;
import org.elasticsearch.xpack.esql.expression.function.inference.TextEmbedding;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.TopSnippets;
import org.elasticsearch.xpack.esql.plan.IndexPattern;
import org.elasticsearch.xpack.esql.plan.LinkedIndexPattern;
import org.elasticsearch.xpack.esql.plan.logical.DatasetShadowRelation;
import org.elasticsearch.xpack.esql.plan.logical.Describe;
import org.elasticsearch.xpack.esql.plan.logical.Enrich;
import org.elasticsearch.xpack.esql.plan.logical.ExecutesOn.ExecuteLocation;
import org.elasticsearch.xpack.esql.plan.logical.Highlight;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.TimeSeriesAggregate;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedEqlRelation;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedExternalRelation;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedRelation;
import org.elasticsearch.xpack.esql.plan.logical.ViewShadowRelation;
import org.elasticsearch.xpack.esql.plan.logical.inference.InferencePlan;
import org.elasticsearch.xpack.esql.plan.logical.join.LookupJoin;
import org.elasticsearch.xpack.esql.plan.logical.promql.PromqlCommand;
import org.elasticsearch.xpack.esql.plugin.QuerySnapshots;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * This class is part of the planner.  Acts somewhat like a linker, to find the indices and enrich policies referenced by the query.
 */
public class PreAnalyzer {

    /**
     * The list of inference function definitions that are supported by the PreAnalyzer.
     */
    static final List<FunctionDefinition> INFERENCE_FUNCTION_DEFINITIONS = List.of(TextEmbedding.DEFINITION, Embedding.DEFINITION);

    public record LookupIndexPattern(IndexPattern indexPattern, ExecuteLocation mode) {}

    public record PreAnalysis(
        Map<IndexPattern, IndexMode> indexes,
        List<Enrich> enriches,
        List<LookupIndexPattern> lookupIndices,
        Set<LinkedIndexPattern> linkedIndices,  // CPS only, patterns from local view names that could match remote indices
        boolean useAggregateMetricDoubleWhenNotSupported,
        boolean useDenseVectorWhenNotSupported,
        boolean hasTimeSeriesAggregation,
        boolean requiresAllDimensionFields,
        boolean needsAnalyzerGroups,
        boolean needsFieldSemantics,
        boolean needsGrantedNames,  // the query may read a snapshot, which opens on the names security grants
        List<String> externalSourcePaths,
        List<String> inferenceIds,
        Set<IndexPattern> eqlPatterns  // patterns of EQL source commands; used to retain their field-caps for reuse
    ) {
        /** The same pre-analysis, but building the field semantics of the resolved indices. */
        public PreAnalysis withFieldSemantics() {
            return new PreAnalysis(
                indexes,
                enriches,
                lookupIndices,
                linkedIndices,
                useAggregateMetricDoubleWhenNotSupported,
                useDenseVectorWhenNotSupported,
                hasTimeSeriesAggregation,
                requiresAllDimensionFields,
                needsAnalyzerGroups,
                true,
                needsGrantedNames,
                externalSourcePaths,
                inferenceIds,
                eqlPatterns
            );
        }

        /** The same pre-analysis, but asking for the names under which the query may read its indices. */
        public PreAnalysis withGrantedNames() {
            return new PreAnalysis(
                indexes,
                enriches,
                lookupIndices,
                linkedIndices,
                useAggregateMetricDoubleWhenNotSupported,
                useDenseVectorWhenNotSupported,
                hasTimeSeriesAggregation,
                requiresAllDimensionFields,
                needsAnalyzerGroups,
                needsFieldSemantics,
                true,
                externalSourcePaths,
                inferenceIds,
                eqlPatterns
            );
        }

        public static final PreAnalysis EMPTY = new PreAnalysis(
            Map.of(),
            List.of(),
            List.of(),
            Set.of(),
            false,
            false,
            false,
            false,
            false,
            false,
            false,
            List.of(),
            List.of(),
            Set.of()
        );
    }

    public PreAnalysis preAnalyze(LogicalPlan plan) {
        if (plan.analyzed()) {
            return PreAnalysis.EMPTY;
        }

        return doPreAnalyze(plan);
    }

    protected PreAnalysis doPreAnalyze(LogicalPlan plan) {
        Map<IndexPattern, IndexMode> indexes = new HashMap<>();
        plan.forEachUp(UnresolvedRelation.class, p -> {
            if (p.indexMode() != IndexMode.LOOKUP) {
                if (indexes.containsKey(p.indexPattern()) == false || indexes.get(p.indexPattern()) == p.indexMode()) {
                    indexes.put(p.indexPattern(), p.indexMode());
                } else {
                    IndexMode m1 = p.indexMode();
                    IndexMode m2 = indexes.get(p.indexPattern());
                    throw new IllegalStateException(
                        "index pattern '" + p.indexPattern() + "' found with different index mode: " + m2 + " != " + m1
                    );
                }
            }
        });
        // The EQL source command resolves its schema through the same field-caps path as FROM: its pattern
        // joins the same indexes map, so preAnalyzeMainIndices resolves it once into the shared IndexResolution.
        // EQL is always STANDARD mode; reject a collision with a same-pattern non-STANDARD relation, matching the
        // UnresolvedRelation conflict above. Reachable via a mixed subquery (e.g. FROM (TS idx), (EQL idx "…")),
        // where it throws exactly as the FROM/TS twin does.
        // Under a request filter or a time range on its pattern, an EQL pattern gets its own key (IndexPattern#forEqlSource) and is not
        // shared, but the collision is checked on the unscoped key so that neither decides whether the query is valid.
        Set<IndexPattern> eqlPatterns = new LinkedHashSet<>();
        plan.forEachUp(UnresolvedEqlRelation.class, p -> {
            eqlPatterns.add(p.indexPattern());
            IndexMode existing = indexes.get(p.indexPattern().withoutEqlSource());
            if (existing != null && existing != IndexMode.STANDARD) {
                throw new IllegalStateException(
                    "index pattern '" + p.indexPattern() + "' found with different index mode: " + existing + " != " + IndexMode.STANDARD
                );
            }
            indexes.putIfAbsent(p.indexPattern(), IndexMode.STANDARD);
        });
        List<LookupIndexPattern> lookupIndices = new ArrayList<>();
        plan.forEachUp(LookupJoin.class, lj -> {
            if (lj.right() instanceof UnresolvedRelation ur) {
                lookupIndices.add(new LookupIndexPattern(ur.indexPattern(), lj.executesOn()));
            }
        });

        // CPS: collect ViewShadowRelation and DatasetShadowRelation patterns into one linked-indices set.
        // Both shadow kinds ride inside BranchPlan branches (built by ViewResolver and DatasetRewriter
        // respectively); both drive the same lenient flat field-caps pass (EsqlSession.preAnalyzeLinkedIndices),
        // keyed by the shadow's LinkedIndexPattern. A LinkedHashSet preserves emission order for deterministic
        // test output and deduplicates so two shadows with the same indexPattern only produce one lenient call.
        Set<LinkedIndexPattern> linkedIndexPatterns = new LinkedHashSet<>();
        plan.forEachUp(ViewShadowRelation.class, p -> linkedIndexPatterns.add(p.linkedIndexPattern()));
        plan.forEachUp(DatasetShadowRelation.class, p -> linkedIndexPatterns.add(p.linkedIndexPattern()));

        List<Enrich> unresolvedEnriches = new ArrayList<>();
        plan.forEachUp(Enrich.class, unresolvedEnriches::add);

        // External source paths. Every tablePath is a non-null Literal post-parsing; non-Literal here
        // is a precondition violation and throws.
        List<String> icebergPaths = new ArrayList<>();
        plan.forEachUp(UnresolvedExternalRelation.class, p -> {
            if (p.tablePath() instanceof Literal literal && literal.value() != null) {
                String path = BytesRefs.toString(literal.value());
                icebergPaths.add(path);
            } else {
                throw new IllegalStateException(
                    "UnresolvedExternalRelation tablePath is not a non-null Literal: ["
                        + (p.tablePath() == null ? "null" : p.tablePath().sourceText())
                        + "]"
                );
            }
        });

        List<String> inferenceIds = new ArrayList<>();
        // Inference commands require a literal inference_id at parse time, unlike
        // UnresolvedFunction calls where the ID may be dynamic. A command that has yet to settle on an endpoint contributes
        // every candidate it may end up using, so all of them are resolved in the single pass that follows.
        plan.forEachUp(InferencePlan.class, inferencePlan -> inferenceIds.addAll(candidateInferenceIds(inferencePlan)));

        /*
         * Enable aggregate_metric_double and dense_vector when we see certain functions
         * or the TS command. This allowed us to release these when not all nodes understand
         * these types. These functions are only supported on newer nodes, so we use them
         * as a signal that the query is only for nodes that support these types.
         *
         * This was a workaround that was required to enable these in 9.2.0. These days
         * we enable these field types if all nodes in all clusters support them. But this
         * work around persists to support force-enabling them on queries that might touch
         * nodes that don't have 9.2.1 or 9.3.0. If all nodes in the cluster have 9.2.1 or 9.3.0
         * this code doesn't do anything.
         */
        Holder<Boolean> useAggregateMetricDoubleWhenNotSupported = new Holder<>(false);
        Holder<Boolean> useDenseVectorWhenNotSupported = new Holder<>(false);
        indexes.forEach((ip, mode) -> {
            if (mode.isTsdb()) {
                useAggregateMetricDoubleWhenNotSupported.set(true);
            }
        });
        // Null where the type option does not exist, so release builds allocate and track nothing.
        Holder<Boolean> callsTopSnippets = TopSnippets.TYPE_OPTION_ENABLED ? new Holder<>(false) : null;
        plan.forEachDown(p -> p.forEachExpression(UnresolvedFunction.class, fn -> {
            FunctionDefinition inferenceFunction = inferenceFunctionDefinition(fn.name());
            if (inferenceFunction != null) {
                String inferenceId = inferenceId(fn, inferenceFunction);
                if (inferenceId != null) {
                    inferenceIds.add(inferenceId);
                }
            }
            if (fn.name().equalsIgnoreCase("knn")
                || fn.name().equalsIgnoreCase("to_dense_vector")
                || fn.name().equalsIgnoreCase("v_cosine")
                || fn.name().equalsIgnoreCase("v_hamming")
                || fn.name().equalsIgnoreCase("v_l1_norm")
                || fn.name().equalsIgnoreCase("v_l2_norm")
                || fn.name().equalsIgnoreCase("v_dot_product")
                || fn.name().equalsIgnoreCase("v_magnitude")) {
                useDenseVectorWhenNotSupported.set(true);
            }
            if (fn.name().equalsIgnoreCase("to_aggregate_metric_double")) {
                useAggregateMetricDoubleWhenNotSupported.set(true);
            }
            if (callsTopSnippets != null && fn.name().equalsIgnoreCase("top_snippets")) {
                callsTopSnippets.set(true);
            }
        }));

        Holder<Boolean> hasTimeSeriesAggregation = new Holder<>(false);
        Holder<Boolean> requiresAllDimensionFields = new Holder<>(false);
        plan.forEachUp(TimeSeriesAggregate.class, p -> hasTimeSeriesAggregation.set(true));
        plan.forEachUp(PromqlCommand.class, p -> {
            hasTimeSeriesAggregation.set(true);
            requiresAllDimensionFields.set(true);
        });
        // Only a HIGHLIGHT analyzing with the mapping analyzers reads which indices use which one; skip the cost otherwise.
        boolean needsAnalyzerGroups = plan.anyMatch(p -> p instanceof Highlight h && h.hasAnalyzerOption() == false);
        // DESCRIBE reads the field semantics; column_metadata asks for them with withFieldSemantics(). TOP_SNIPPETS needs them to tell
        // semantic_text from text, but only where its type option exists. Skip them otherwise.
        boolean needsFieldSemantics = plan.anyMatch(Describe.class::isInstance) || (callsTopSnippets != null && callsTopSnippets.get());

        // mark plan as preAnalyzed (if it were marked, there would be no analysis)
        plan.forEachUp(LogicalPlan::setPreAnalyzed);

        return new PreAnalysis(
            indexes,
            unresolvedEnriches,
            lookupIndices,
            linkedIndexPatterns,
            useAggregateMetricDoubleWhenNotSupported.get(),
            useDenseVectorWhenNotSupported.get(),
            hasTimeSeriesAggregation.get(),
            requiresAllDimensionFields.get(),
            needsAnalyzerGroups,
            needsFieldSemantics,
            QuerySnapshots.mayBeNeeded(plan),
            icebergPaths,
            inferenceIds,
            eqlPatterns
        );
    }

    /** Binds the wildcard so the ids stay typed: {@code forEachUp} hands back a raw {@link InferencePlan}. */
    private static List<String> candidateInferenceIds(InferencePlan<?> plan) {
        return plan.candidateInferenceIds();
    }

    private static FunctionDefinition inferenceFunctionDefinition(String name) {
        for (FunctionDefinition def : INFERENCE_FUNCTION_DEFINITIONS) {
            if (name.equalsIgnoreCase(def.name())) {
                return def;
            }
        }
        return null;
    }

    private static String inferenceId(UnresolvedFunction func, FunctionDefinition def) {
        EsqlFunctionRegistry.FunctionDescription functionDescription = EsqlFunctionRegistry.description(def);

        for (int i = 0; i < functionDescription.args().size(); i++) {
            EsqlFunctionRegistry.ArgSignature arg = functionDescription.args().get(i);
            if (i >= func.arguments().size()) {
                // Argument is missing. We will fail later during verifier, so just return null here.
                return null;
            }

            if (arg.name().equals(InferenceFunction.INFERENCE_ID_PARAMETER_NAME)) {
                Expression inferenceId = func.arguments().get(i);
                if (inferenceId != null && inferenceId.foldable() && DataType.isString(inferenceId.dataType())) {
                    return BytesRefs.toString(inferenceId.fold(FoldContext.small()));
                }
            }
        }

        return null;
    }
}
